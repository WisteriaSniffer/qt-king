package mirror

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"qt-king/internal/db"
)

const preparationFormat = 2

var errPreparedWorker = errors.New("并行连接读到的租户或结构版本与本轮控制连接不同，请核对入口并重新预览")

// A point is a pair of independent exact historical reads. An SCN is meaningful
// only on the physical tenant which provided that read.
type preparedPoint struct {
	Bounds Range
	SCN    [2]int64
	Digest Digest
}
type preparedTable struct {
	Source, Replica, Definition string
	Points                      map[int]preparedPoint
}

// FinalPreparation binds equal content read at two independent snapshots to
// the physical tenants and the scope of one cutover.
type FinalPreparation struct {
	Format        int
	Scope         Scope
	Reverse       bool
	Stamp         [2]string
	Tables        map[string]*preparedTable
	At            int64
	RoundID       string
	CounterHashes []string `json:",omitempty"` // in execution order, only on a seed for the opposite direction
}

type finalVersionStore interface {
	finalStamp(context.Context) (string, error)
	rangeVersions(context.Context, *Table, []Range) ([]versionStats, error)
}

func (s SQLStore) finalStamp(ctx context.Context) (string, error) {
	rows, err := s.S.Query(ctx, "SELECT t.TENANT_ID,t.TENANT_NAME,t.CREATE_TIME,t.SWITCHOVER_EPOCH,t.TENANT_ROLE,t.SWITCHOVER_STATUS,s.SVR_IP,s.SVR_PORT,s.REFRESHED_SCHEMA_VERSION,s.RECEIVED_SCHEMA_VERSION,OB_VERSION(),VERSION() FROM oceanbase.DBA_OB_TENANTS t JOIN oceanbase.GV$OB_SERVER_SCHEMA_INFO s ON s.TENANT_ID=t.TENANT_ID WHERE t.TENANT_TYPE='USER' ORDER BY s.SVR_IP,s.SVR_PORT")
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("缺少租户结构版本")
	}
	var version string
	identity := make([][]*string, 0, len(rows))
	for _, r := range rows {
		if len(r) != 12 {
			return "", errors.New("租户结构版本查询格式不符")
		}
		for _, v := range r {
			if db.Str(v) == "" {
				return "", errors.New("租户结构版本查询缺少字段")
			}
		}
		v, err := strconv.ParseUint(db.Str(r[8]), 10, 64)
		if err != nil || v == 0 || db.Str(r[8]) != db.Str(r[9]) || version != "" && version != db.Str(r[8]) || db.Str(r[4]) != "PRIMARY" || db.Str(r[5]) != "NORMAL" {
			return "", errors.New("各节点尚未确认同一个可写租户结构版本")
		}
		version = db.Str(r[8])
		// Keep endpoint, membership, role, epoch and server build bound
		// separately from the converged schema revision.
		node := append([]*string(nil), r[:8]...)
		identity = append(identity, append(node, r[10:]...))
	}
	b, _ := json.Marshal(identity)
	return fmt.Sprintf("%x/%s", sha256.Sum256(b), version), nil
}

func (s SQLStore) rangeVersions(ctx context.Context, t *Table, ranges []Range) ([]versionStats, error) {
	queries := make([]string, len(ranges))
	for i, r := range ranges {
		queries[i] = fmt.Sprintf("SELECT %d, COUNT(*), COUNT(ORA_ROWSCN), MAX(ORA_ROWSCN)", i) + t.versionFrom() + t.Where(r)
	}
	rows, err := s.S.Query(ctx, strings.Join(queries, " UNION ALL "))
	if err != nil {
		return nil, err
	}
	if len(rows) != len(ranges) {
		return nil, errors.New("行版本读数缺块")
	}
	out := make([]versionStats, len(rows))
	seen := make([]bool, len(rows))
	for _, r := range rows {
		if len(r) != 4 {
			return nil, errors.New("行版本读数缺列")
		}
		i, err := strconv.Atoi(db.Str(r[0]))
		if err != nil || i < 0 || i >= len(out) || seen[i] {
			return nil, errors.New("行版本块编号无效或重复")
		}
		out[i], err = parseVersionStats(r[1:])
		if err != nil {
			return nil, err
		}
		seen[i] = true
	}
	return out, nil
}

func (p *FinalPreparation) eligible(it *item) bool {
	if p == nil || it.st.SourceID == "" || it.st.ReplicaID == "" || it.st.Fingerprint == "" || it.t.Key < 0 || it.t.ID() != it.replicaTable.ID() || it.st.UnknownCE {
		return false
	}
	for _, c := range it.t.Columns {
		// Out-of-row and JSON partial updates are deliberately kept on the
		// full-content path, including equal-length changes.
		if c.Kind == TextLOB || c.Kind == BlobLOB || strings.EqualFold(c.Name, "ORA_ROWSCN") {
			return false
		}
	}
	return true
}
func (p *FinalPreparation) remember(b batchResult) {
	if b.scn[0] <= 0 || b.scn[1] <= 0 {
		return
	}
	for j, d := range b.source {
		r := b.ranges[j]
		if (r.Lo == nil || utf8.ValidString(*r.Lo)) && (r.Hi == nil || utf8.ValidString(*r.Hi)) && d.Exact != "" && d == b.replica[j] {
			t := p.Tables[b.it.st.ID()]
			if t == nil {
				t = &preparedTable{b.it.st.SourceID, b.it.st.ReplicaID, b.it.st.Fingerprint, make(map[int]preparedPoint)}
				p.Tables[b.it.st.ID()] = t
			}
			t.Points[b.first+j] = preparedPoint{b.ranges[j], b.scn, d}
		}
	}
}
func (p *FinalPreparation) table(it *item) *preparedTable {
	if !p.eligible(it) {
		return nil
	}
	t := p.Tables[it.st.ID()]
	if t == nil || t.Source != it.st.SourceID || t.Replica != it.st.ReplicaID || t.Definition != it.st.Fingerprint {
		return nil
	}
	return t
}

// Count across tables so that a catalog of many small tables is also sampled.
// The timed preview and the stopped pass choose from the same range ordering.
func (p *FinalPreparation) markAudits(jobs []exactBatch) {
	const stride = 32
	var count, lastJob, lastRange int
	for j := range jobs {
		b := &jobs[j]
		t := p.table(b.it)
		if t == nil {
			continue
		}
		for i := range b.ranges {
			if _, ok := t.Points[b.first+i]; !ok {
				continue
			}
			count++
			lastJob, lastRange = j, i
			if count%stride == 0 {
				b.audit |= 1 << i
			}
		}
	}
	if count > 0 && count < stride {
		jobs[lastJob].audit |= 1 << lastRange
	}
}

func (e *Engine) versionEnabled() bool {
	if e.VersionHome == "" {
		return false
	}
	_, err := os.Lstat(filepath.Join(e.VersionHome, "diagnostics", "row-versions", "disabled.json"))
	return errors.Is(err, os.ErrNotExist)
}
func pairStamp(ctx context.Context, source, target Store) (out [2]string, ok bool) {
	for i, s := range []Store{source, target} {
		reader, yes := s.(finalVersionStore)
		if !yes {
			return out, false
		}
		stamp, err := reader.finalStamp(ctx)
		if err != nil || stamp == "" {
			return out, false
		}
		out[i] = stamp
	}
	return out, true
}

// Test every candidate against the SCN of its own exact historical read. Equal
// successive maxima alone cannot identify a snapshot. Deleted rows change the
// count; a compensating insert or an updated inline value must have a later SCN.
func (w *worker) reusable(ctx context.Context, b exactBatch) map[int]Digest {
	out := map[int]Digest{}
	t := w.e.Prepared.table(b.it)
	if t == nil {
		return out
	}
	var indices []int
	var ranges []Range
	for i, r := range b.ranges {
		p, ok := t.Points[b.first+i]
		c := &b.it.st.Chunks[b.first+i]
		if !c.Foreign && c.Failed == "" && ok && p.Digest.Exact != "" && p.SCN[0] > 0 && p.SCN[1] > 0 && p.SCN[0] <= w.versionClock[0] && p.SCN[1] <= w.versionClock[1] && reflect.DeepEqual(r, p.Bounds) {
			indices = append(indices, i)
			ranges = append(ranges, r)
		}
	}
	if len(ranges) == 0 {
		return out
	}
	source, ok1 := w.ce.(finalVersionStore)
	target, ok2 := w.ee.(finalVersionStore)
	if !ok1 || !ok2 {
		return out
	}
	var src, dst []versionStats
	replicaDone := make(chan error, 1)
	go func() {
		replicaDone <- w.timed(eeDigestMs, func() (err error) {
			dst, err = target.rangeVersions(ctx, b.it.replicaTable, ranges)
			return err
		})
	}()
	err := w.timed(ceDigestMs, func() (err error) {
		src, err = source.rangeVersions(ctx, b.it.t, ranges)
		return err
	})
	if errors.Join(err, <-replicaDone) != nil || len(src) != len(indices) || len(dst) != len(indices) {
		return out
	}
	for j, i := range indices {
		p := t.Points[b.first+i]
		if src[j].Rows == p.Digest.Count && dst[j].Rows == p.Digest.Count &&
			src[j].Max <= uint64(p.SCN[0]) && dst[j].Max <= uint64(p.SCN[1]) {
			out[i] = p.Digest
		}
	}
	return out
}

// PrepareIfOverBudget keeps the ordinary exact path when it fits. All other
// preflight errors, including missing coverage or write costs, remain blocking.
func (e Engine) PrepareIfOverBudget(ctx context.Context, limit time.Duration, catchUp func(context.Context) error) (*FinalPreparation, error) {
	e.Prepared, e.collect = nil, false
	err := e.CheckFinalBudget(ctx, limit)
	if !errors.Is(err, errOverFinalBudget) || !e.EnablePrepared || !e.versionEnabled() {
		return nil, err
	}
	if e.Logf != nil {
		e.Logf("全量精确核对超过预算，业务仍在原端，开始在线准备并重新测量")
	}
	return e.PrepareFinal(ctx, limit, catchUp)
}

// PrepareFinal first reads exact snapshots while the application is online.
// The budget still measures a second, representative pass and all pending
// repairs, under MAX_FINAL. No preparation from a preview is reused on execute.
func (e Engine) PrepareFinal(ctx context.Context, limit time.Duration, catchUp func(context.Context) error) (*FinalPreparation, error) {
	e.Prepared, e.collect = nil, false
	if !e.EnablePrepared || !e.versionEnabled() {
		return nil, e.CheckFinalBudget(ctx, limit)
	}
	now := time.Now
	if e.Now != nil {
		now = e.Now
	}
	p := &FinalPreparation{Format: preparationFormat, Scope: e.Scope, Reverse: e.Reverse, Tables: make(map[string]*preparedTable), At: now().UnixNano()}
	probe := e
	probe.Prepared, probe.collect = p, true
	r, err := probe.Run(ctx, Plan)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errors.Is(err, errPreparedWorker) {
		return nil, err
	}
	if r != nil && r.Foreign > 0 {
		return nil, errors.New("目标端存在工具之外的写入，停止在线分块准备")
	}
	if err != nil || r == nil || !r.OK || r.Created+r.Dropped+r.Renamed+r.Rebuilt+r.Skipped > 0 {
		if e.Logf != nil {
			e.Logf("在线分块准备没有取得完整证据，按全量精确核对测量停服预算")
		}
		return nil, e.CheckFinalBudget(ctx, limit)
	}
	if catchUp != nil && r.Differ > 0 {
		if err := catchUp(ctx); err != nil {
			return nil, fmt.Errorf("停服前在线追平：%w", err)
		}
		// Repairs changed the replica SCNs. Rebuild both historical witnesses
		// once; continuing writers are handled by the final current reads.
		return e.PrepareFinal(ctx, limit, nil)
	}
	if len(p.Tables) == 0 {
		return nil, e.CheckFinalBudget(ctx, limit)
	}
	e.Prepared = p
	if err := e.CheckFinalBudget(ctx, limit); err != nil {
		return nil, err
	}
	return p, nil
}

func savePreparation(home, file string, p *FinalPreparation) (string, error) {
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	if err = writeJSON(filepath.Join(stateDir(home), file), p); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}
func readPreparation(home, file, hash string) (*FinalPreparation, error) {
	if hash == "" {
		return nil, nil
	}
	var p FinalPreparation
	ok, err := readJSON(filepath.Join(stateDir(home), file), &p)
	if err != nil || !ok {
		return nil, err
	}
	b, err := json.Marshal(&p)
	if err != nil {
		return nil, err
	}
	if p.Format != preparationFormat || fmt.Sprintf("%x", sha256.Sum256(b)) != hash {
		return nil, errors.New("保存的分块依据与同步状态不符")
	}
	return &p, nil
}

// Only carry evidence which agrees with the successful, stopped final round.
// The next direction still checks both live physical tenants and each range.
func (p *FinalPreparation) bindFinal(home string, g *Global, items []*item) (string, error) {
	out := *p
	out.RoundID = g.Last.ID
	out.Tables = make(map[string]*preparedTable)
	for _, it := range items {
		t := p.table(it)
		if t == nil {
			continue
		}
		copyTable := *t
		copyTable.Points = make(map[int]preparedPoint)
		var lo *string
		for i, c := range it.st.Chunks {
			q, ok := t.Points[i]
			if ok && !c.Foreign && c.Failed == "" && q.Digest.Exact == c.Exact && c.Rows == q.Digest.Count && reflect.DeepEqual(q.Bounds, Range{lo, c.Hi}) {
				copyTable.Points[i] = q
			}
			lo = c.Hi
		}
		if len(copyTable.Points) > 0 {
			out.Tables[it.st.ID()] = &copyTable
		}
	}
	if len(out.Tables) == 0 {
		return "", nil
	}
	return savePreparation(home, "final-preparation.json", &out)
}

// SeedPrepared hands the next direction only the ranges certified by this
// successful final round. The next full pass still checks both live endpoints.
func SeedPrepared(source, dest, roundID string, counterDDL ...string) error {
	if roundID == "" {
		return nil
	}
	g, err := LoadGlobal(source)
	if err != nil {
		return err
	}
	if g.Last == nil || !g.Last.OK || g.Last.ID != roundID || g.Last.Mode != Final.String() || g.Last.Foreign != 0 || g.Last.Verified != g.Last.Chunks {
		return nil
	}
	p, err := readPreparation(source, "final-preparation.json", g.PreparedFinal)
	if err != nil || p == nil {
		return err
	}
	if p.RoundID != roundID || !p.Scope.Equal(g.Scope) || p.Reverse != g.Last.Reverse {
		return nil
	}
	p.Reverse = !p.Reverse
	p.CounterHashes = nil
	for _, stmt := range counterDDL {
		if !counterStatement.MatchString(stmt) {
			return errors.New("换向记录包含无法识别的自增语句")
		}
		p.CounterHashes = append(p.CounterHashes, fmt.Sprintf("%x", sha256.Sum256([]byte(stmt))))
	}
	p.Stamp[0], p.Stamp[1] = p.Stamp[1], p.Stamp[0]
	for _, t := range p.Tables {
		t.Source, t.Replica = t.Replica, t.Source
		for i, q := range t.Points {
			q.SCN[0], q.SCN[1] = q.SCN[1], q.SCN[0]
			t.Points[i] = q
		}
	}
	d, err := LoadGlobal(dest)
	if err != nil {
		return err
	}
	d.PreparedSeed, err = savePreparation(dest, "prepared-seed.json", p)
	if err != nil {
		return err
	}
	return SaveGlobal(dest, d)
}
