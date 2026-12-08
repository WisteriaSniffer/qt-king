package mirror

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"qt-king/internal/db"
)

const (
	rangesPerQuery     = 8
	checkpointInterval = 15 * time.Second
)

type rangeSample struct {
	covered, exactAt int64
	source, replica  Digest
}

type exactBatch struct {
	it     *item
	first  int
	ranges []Range
	audit  uint8 // each query has at most eight ranges
}

type batchResult struct {
	miss string
	exactBatch
	scn             [2]int64
	reused          map[int]Digest
	covered         int64
	source, replica []Digest
}

type batchStore interface {
	ExactBatch(context.Context, *Table, []Range, int64) ([]Digest, error)
}

func readBatch(ctx context.Context, store Store, t *Table, ranges []Range, snap int64) ([]Digest, error) {
	if s, ok := store.(batchStore); ok && len(ranges) > 1 {
		return s.ExactBatch(ctx, t, ranges, snap)
	}
	out := make([]Digest, len(ranges))
	for i, r := range ranges {
		d, err := store.Digest(ctx, t, r, snap, true)
		if err != nil {
			return nil, err
		}
		out[i] = d
	}
	return out, nil
}

// A newly sampled SCN can briefly be ahead of what an observer accepts.
// Keep the original witness, including its exact ranges, on every retry.
func (w *worker) readPreparedBatch(ctx context.Context, store Store, t *Table, ranges []Range, scn int64) ([]Digest, error) {
	rows, err := readBatch(ctx, store, t, ranges, scn)
	if scn <= 0 || db.ErrorNumber(err) != 4344 {
		return rows, err
	}
	w.e.Logf("在线准备：%s 的历史读暂时返回 4344，按原 SCN %d 重试", t.FQN(), scn)
	for _, wait := range []time.Duration{10 * time.Millisecond, 50 * time.Millisecond, 200 * time.Millisecond, 800 * time.Millisecond} {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		rows, err = readBatch(ctx, store, t, ranges, scn)
		if db.ErrorNumber(err) != 4344 {
			break
		}
	}
	return rows, err
}

func (w *worker) readExact(ctx context.Context, b exactBatch) (batchResult, error) {
	result := batchResult{exactBatch: b}
	var err error
	if result.covered, err = w.snapshot(ctx); err != nil {
		return result, err
	}
	snap := result.covered
	if w.mode == Final || w.mode == Audit {
		snap = 0
	}
	targetSnap := int64(0)
	prep := w.e.Prepared
	if w.versionOK && w.e.collect && prep.eligible(b.it) {
		// The two historical timestamps are sampled after the physical
		// bindings. Wall clocks on different clusters are never compared.
		s0, err0 := w.ce.CurrentTime(ctx)
		s1, err1 := w.ee.CurrentTime(ctx)
		if err0 == nil && err1 == nil && s0 > 0 && s1 > 0 {
			snap, targetSnap, result.covered = s0, s1, s0
			result.scn = [2]int64{s0, s1}
		}
	}
	var reuse map[int]Digest
	if w.versionOK && !w.e.collect {
		reuse = w.reusable(ctx, b)
	}
	var audit map[int]Digest
	if w.mode == Final || w.e.measureRepairs {
		for i, d := range reuse {
			// Include the same exact samples in the timed rehearsal. Only a
			// stopped source can establish that a prediction was wrong.
			if b.audit&(1<<i) != 0 {
				if w.mode == Final {
					if audit == nil {
						audit = map[int]Digest{}
					}
					audit[i] = d
				}
				delete(reuse, i)
			}
		}
	}
	result.reused = reuse
	result.source = make([]Digest, len(b.ranges))
	result.replica = make([]Digest, len(b.ranges))
	var misses []Range
	for i, r := range b.ranges {
		if d, ok := reuse[i]; ok {
			result.source[i], result.replica[i] = d, d
		} else {
			misses = append(misses, r)
		}
	}
	if len(misses) == 0 {
		return result, nil
	}
	read := readBatch
	if result.scn[0] > 0 {
		read = w.readPreparedBatch
	}
	var source, target []Digest
	replicaDone := make(chan error, 1)
	go func() {
		replicaDone <- w.timed(eeDigestMs, func() (err error) {
			target, err = read(ctx, w.ee, b.it.replicaTable, misses, targetSnap)
			return err
		})
	}()
	err = w.timed(ceDigestMs, func() (err error) { source, err = read(ctx, w.ce, b.it.t, misses, snap); return err })
	if err = errors.Join(err, <-replicaDone); err != nil {
		return result, err
	}
	if len(source) != len(misses) || len(target) != len(misses) {
		return result, errors.New("两端分块摘要数与请求不符")
	}
	j := 0
	for i := range b.ranges {
		if _, ok := reuse[i]; !ok {
			result.source[i], result.replica[i] = source[j], target[j]
			j++
		}
	}
	for i, d := range audit {
		if result.source[i] != d || result.replica[i] != d {
			result.miss = fmt.Sprintf("%s 第 %d 块行版本预测未变，停写后的精确内容已变化", b.it.st.ID(), b.first+i+1)
			break
		}
	}
	return result, nil
}

func (rs *runState) readWorkers() int {
	if (rs.mode == Final || rs.mode == Audit) && rs.e.FinalWorkers > 0 {
		return rs.e.FinalWorkers
	}
	return max(1, rs.e.Workers)
}

func (rs *runState) batches(ctx context.Context, ce Store, items []*item) ([]exactBatch, error) {
	trial := rs.e.trial
	w := &worker{runState: rs, ce: ce}
	var jobs []exactBatch
	for _, it := range items {
		st := it.st
		loaded := false
		if trial != nil {
			var err error
			if loaded, err = trial.loadTable(it); err != nil {
				return nil, err
			}
		}
		n := w.rowsPerChunk(it.t)
		if !loaded && len(st.Chunks) == 1 && st.Chunks[0].Verified == 0 && (trial != nil || it.t.Rows > int64(n)) {
			snap, err := w.snapshot(ctx)
			if err != nil {
				return nil, err
			}
			if rs.mode == Final || rs.mode == Audit {
				snap = 0
			}
			bounds, err := w.bounds(ctx, it.t, Range{}, snap, n)
			if err != nil {
				return nil, err
			}
			if len(bounds) != 0 {
				w.split(st, 0, bounds)
			} else {
				st.Chunks[0].sized = true
			}
		}
		if trial != nil && !loaded {
			if err := trial.startTable(it); err != nil {
				return nil, err
			}
		}
		if trial == nil && len(st.Chunks) == 1 && rs.e.Prepared == nil {
			continue // The regular table worker handles an unsplit table.
		}
		width := min(rangesPerQuery, (len(st.Chunks)+rs.readWorkers()-1)/rs.readWorkers())
		var lo *string
		var job *exactBatch
		for i := range st.Chunks {
			hi := st.Chunks[i].Hi
			r := Range{Lo: lo, Hi: hi}
			lo = hi
			if trial != nil && trial.done(st.ID(), i, rs.round) {
				job = nil
				continue
			}
			if job == nil || len(job.ranges) >= width {
				jobs = append(jobs, exactBatch{it: it, first: i})
				job = &jobs[len(jobs)-1]
			}
			job.ranges = append(job.ranges, r)
		}
	}
	if p := rs.e.Prepared; p != nil && !rs.e.collect && (rs.mode == Final || rs.e.measureRepairs) {
		p.markAudits(jobs)
	}
	return jobs, nil
}

// Only reads run concurrently within a table. The table worker re-reads every
// discrepancy before repair and retains ownership of its unique-key retry pass.
func (rs *runState) scanExact(ctx context.Context, ce Store, items []*item) (err error) {
	trial := rs.e.trial
	if trial != nil {
		if err := trial.checkInventory(items, rs.round); err != nil {
			return err
		}
		trial.bound = true
		defer func() { err = errors.Join(err, trial.flush()) }()
	}
	jobs, err := rs.batches(ctx, ce, items)
	if err != nil || len(jobs) == 0 {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	queue := make(chan exactBatch)
	results := make(chan batchResult)
	go func() {
		defer close(queue)
		for _, job := range jobs {
			select {
			case queue <- job:
			case <-ctx.Done():
				return
			}
		}
	}()
	var wg sync.WaitGroup
	for range min(rs.readWorkers(), len(jobs)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := &worker{runState: rs}
			var err error
			if w.ce, w.ee, err = rs.e.Open(ctx); err != nil {
				cancel(err)
				return
			}
			defer w.close()
			if p := rs.e.Prepared; p != nil {
				stamp, ok := pairStamp(ctx, w.ce, w.ee)
				if ok && stamp != p.Stamp {
					cancel(errPreparedWorker)
					return
				}
				w.versionOK = ok
				if w.versionOK && !rs.e.collect {
					for i, s := range []Store{w.ce, w.ee} {
						at, err := s.CurrentTime(ctx)
						if err != nil || at <= 0 {
							w.versionOK = false
							break
						}
						w.versionClock[i] = at
					}
				}
			}
			for job := range queue {
				result, err := w.readExact(ctx, job)
				if err != nil {
					cancel(fmt.Errorf("%s 第 %d 块起的精确读取失败：%w", job.it.st.ID(), job.first+1, err))
					return
				}
				select {
				case results <- result:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() { wg.Wait(); close(results) }()
	for result := range results {
		rs.progress()
		if result.miss != "" && rs.e.versionEnabled() {
			path := filepath.Join(rs.e.VersionHome, "diagnostics", "row-versions", "disabled.json")
			if err := writeJSON(path, map[string]string{"reason": result.miss, "round": rs.round.ID}); err != nil {
				cancel(fmt.Errorf("保存行版本漏判记录：%w", err))
				continue
			}
			rs.e.Logf("行版本快速核对已停用：%s", result.miss)
		}
		rs.scannedReused += len(result.reused)
		rs.count(func(r *Round) { r.Batches++ })
		if rs.e.collect && rs.e.Prepared != nil {
			rs.e.Prepared.remember(result)
		}
		st := result.it.st
		for j, source := range result.source {
			i, target := result.first+j, result.replica[j]
			if source.Exact == "" || target.Exact == "" {
				cancel(errors.New("分块精确摘要为空"))
				break
			}
			if trial != nil {
				if err := trial.record(st.ID(), i, source.Exact == target.Exact, rs.round); err != nil {
					cancel(err)
					break
				}
			} else if !rs.write() || source.Exact == target.Exact {
				s := &rangeSample{covered: result.covered, source: source, replica: target}
				if _, reused := result.reused[j]; reused {
					s.exactAt = rs.e.Prepared.Tables[st.ID()].Points[i].SCN[0]
				}
				st.Chunks[i].sample = s
			}
		}
		if trial != nil && time.Since(trial.lastSave) >= checkpointInterval {
			if err := trial.flush(); err != nil {
				cancel(err)
			}
		}
	}
	return context.Cause(ctx)
}
