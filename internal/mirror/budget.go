package mirror

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// WriteCost is sampled only on successful repairs in this direction and scope.
type WriteCost struct {
	NSPerRow  float64 `json:"nsPerRow,omitempty"`
	NSPerByte float64 `json:"nsPerByte,omitempty"`
}

// Older binaries kept measurements in the round log but not in Global. Accept
// a bounded tail only when it reaches this scope's latest successful round.
func legacyWriteCost(home string, g *Global, reverse bool) WriteCost {
	var cost WriteCost
	if g.Last == nil || !g.Last.OK || g.Last.ID == "" || g.Last.Reverse != reverse {
		return cost
	}
	cost.observe(g.Last)
	if cost.NSPerByte > 0 {
		return cost
	}
	epoch, err := time.Parse(time.RFC3339, g.Epoch.At)
	if err != nil {
		return cost
	}
	f, err := os.Open(filepath.Join(home, "logs", "rounds.jsonl"))
	if err != nil {
		return cost
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return cost
	}
	const tailBytes = 8 << 20
	offset := max(0, info.Size()-tailBytes)
	if _, err := f.Seek(offset, 0); err != nil {
		return cost
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), tailBytes)
	if offset > 0 {
		scanner.Scan() // the first line may be partial
	}
	var history WriteCost
	for scanner.Scan() {
		var r Round
		if json.Unmarshal(scanner.Bytes(), &r) != nil {
			continue
		}
		end, err := time.Parse(time.RFC3339Nano, r.End)
		if err != nil || end.Before(epoch) || r.Reverse != reverse {
			continue
		}
		history.observe(&r)
		if r.ID == g.Last.ID && r.End == g.Last.End {
			return history
		}
	}
	return cost
}

func (c *WriteCost) observe(r *Round) {
	ms := r.EEWriteMs
	if r.Reverse {
		ms = r.CEWriteMs
	}
	if !r.OK || r.Foreign > 0 || ms <= 0 || r.RowsWritten+r.RowsDeleted == 0 {
		return
	}
	ns := float64(ms) * float64(time.Millisecond)
	c.NSPerRow = ns / float64(r.RowsWritten+r.RowsDeleted)
	if r.BytesWritten > 0 {
		c.NSPerByte = ns / float64(r.BytesWritten)
	}
}

// Measure just the pending primary keys and payload. Source reads share the
// digest's historical snapshot. The current replica must still have the same owner.
func (w *worker) measureChanges(ctx context.Context, it *item, r Range, snap, replicaRows int64, n int) error {
	var rows, bytes int64
	var read, want int
	// 副本多出很多行时分段比较，见 replicaParts。
	err := w.replicaParts(ctx, it.replicaTable, r, replicaRows, n, func(part Range) (bool, error) {
		src, err := w.ce.RowDigests(ctx, it.t, part, snap)
		if err != nil {
			return false, err
		}
		dst, err := w.ee.RowDigests(ctx, it.replicaTable, part, 0)
		if err != nil {
			return false, err
		}
		var keys []string
		for key := range dst {
			if _, ok := src[key]; !ok {
				rows++
			}
		}
		for key, hash := range src {
			if value, ok := dst[key]; !ok || value != hash {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		want += len(keys)
		for start := 0; start < len(keys); start += fetchKeys {
			batch := keys[start:min(start+fetchKeys, len(keys))]
			err := w.withPayload(ctx, it.t, func() error {
				return w.ce.Rows(ctx, it.t, part, batch, snap, func(row [][]byte) error {
					read++
					for _, v := range row {
						bytes += int64(len(v))
					}
					return nil
				})
			})
			if err != nil {
				return false, err
			}
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	if read != want || int64(read)+rows == 0 {
		return errors.New("差异行与摘要不符，无法估算最终修正")
	}
	w.count(func(r *Round) {
		r.PendingRows += rows + int64(read)
		r.PendingBytes += bytes
	})
	return nil
}

func (c WriteCost) estimate(scan time.Duration, r *Round) (time.Duration, error) {
	if r.Differ > 0 && (r.PendingRows == 0 || c.NSPerRow <= 0 || (r.PendingBytes > 0 && c.NSPerByte <= 0)) {
		return 0, errors.New("存在待修正的数据，当前方向缺少实测写入速度；等一轮同步完成后重新预览")
	}
	writes := max(float64(r.PendingRows)*c.NSPerRow, float64(r.PendingBytes)*c.NSPerByte)
	// Reserve two additional SQL round trips per dirty chunk for its post-write checks.
	rtt := max(r.CERoundTripMs, r.EERoundTripMs) * float64(time.Millisecond)
	ns := (float64(scan) + writes + 2*float64(r.Differ)*rtt) * 1.25
	if math.IsNaN(ns) || math.IsInf(ns, 0) || ns >= float64(math.MaxInt64) || ns <= 0 {
		return 0, errors.New("最终核对耗时超出可估算的范围")
	}
	return time.Duration(ns), nil
}

var errOverFinalBudget = errors.New("超出最终核对预算")

// CheckFinalBudget performs an end-to-end, online read at the online concurrency
// limit. Never extrapolate a speedup from adding connections after shutdown.
func (e Engine) CheckFinalBudget(ctx context.Context, limit time.Duration) error {
	if limit <= 0 {
		return errors.New("MAX_FINAL 须大于零")
	}
	g, err := LoadGlobal(e.Home)
	if err != nil {
		return err
	}
	if !g.Scope.Equal(e.Scope) {
		return errors.New("最终核对预算缺少当前范围的分块基线")
	}
	e.measureRepairs = true
	if e.FinalWorkers > 0 {
		e.Workers = min(e.Workers, e.FinalWorkers)
	}
	start := time.Now()
	parent := ctx
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	r, err := e.Run(ctx, Plan)
	elapsed := time.Since(start)
	if err := parent.Err(); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%w：在线精确比对未在预算 %s 内完成：%w", errOverFinalBudget, limit, ctx.Err())
	}
	if err != nil {
		return err
	}
	if r.Foreign > 0 {
		return errors.New("目标端存在同步工具之外的写入，请在停服前核对差异")
	}
	if !r.OK || r.Chunks == 0 || r.Verified+r.Differ != r.Chunks || r.Skipped+r.Created+r.Dropped+r.Renamed+r.Rebuilt > 0 {
		return fmt.Errorf("分块或表结构尚未全部覆盖，等同步完成后重新预览：%s", strings.Join(r.Problems, "；"))
	}
	cost := g.WriteCost
	if r.Differ > 0 && (cost.NSPerRow == 0 || (r.PendingBytes > 0 && cost.NSPerByte == 0)) {
		history := legacyWriteCost(e.Home, g, e.Reverse)
		if cost.NSPerRow == 0 {
			cost.NSPerRow = history.NSPerRow
		}
		if cost.NSPerByte == 0 {
			cost.NSPerByte = history.NSPerByte
		}
	}
	estimate, err := cost.estimate(elapsed, r)
	if err != nil {
		return err
	}
	if e.Logf != nil {
		e.Logf("最终核对预算：在线实测 %s，%d 块，其中复用 %d 块，差异 %d 块、%d 行、%d 字节；两端往返 %.1f/%.1f 毫秒，含余量估计 %s，上限 %s",
			elapsed.Round(time.Millisecond), r.Chunks, r.PreparedReused, r.Differ, r.PendingRows, r.PendingBytes, r.CERoundTripMs, r.EERoundTripMs, estimate.Round(time.Millisecond), limit)
	}
	if estimate > limit {
		return fmt.Errorf("%w：预计最终核对 %s 超过 MAX_FINAL=%s", errOverFinalBudget, estimate.Round(time.Millisecond), limit)
	}
	return nil
}
