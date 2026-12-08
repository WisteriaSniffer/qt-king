package mirror

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"qt-king/internal/bytebudget"
	"qt-king/internal/db"
)

// Mode 是一轮同步的方式。
type Mode int

const (
	Incremental Mode = iota // 到期的块做轻量检查，变化的块和轮到的块做精确核对
	Full                    // 核对并修正全部块；换向首轮可重新验证已交接的历史精确结果
	Plan                    // 只读比对全部块
	Final                   // 停服、排空会话后，以强一致当前读核对每一块
	Audit                   // 发布中断后，以两端强一致当前读只读核对全部业务数据
)

func (m Mode) String() string {
	return [...]string{"增量", "全量", "只读比对", "停服最终核对", "停服当前只读核对"}[m]
}

const (
	needNone = iota
	needLight
	needExact
)

const (
	errStructure  = "按源端的定义建表后，两端的结构仍然不一致"
	errStructure0 = "按 CE 的定义建表后，两端的结构仍然不一致" // 旧版本写进状态文件的同一个问题
	maxBatchBytes = 16 << 20                 // 一个写入事务的目标大小
	maxBatchRows  = 2000
	payloadBudget = 4 * maxBatchBytes
	fetchKeys     = 500  // 一次按主键读取多少行
	deleteKeys    = 1000 // 一条删除语句带多少个主键
	chunkBytes    = 256 << 20
	snapshotAge   = time.Minute
)

// Engine 执行同步。Open 为每个并发任务各开一对连接。
type Engine struct {
	Home         string
	Open         func(ctx context.Context) (ce, ee Store, err error)
	Scope        Scope
	Guard        func(ctx context.Context) error // 写入之前的保险，返回错误则本轮不执行
	ChunkRows    int
	Workers      int
	FinalWorkers int // 停服核对的并行读取数；在线比对使用 Workers
	Interval     time.Duration
	VerifyPeriod time.Duration
	MaxLag       time.Duration
	VersionHome  string // profile root containing the shared row-version diagnostics
	AllowDrops   bool   // 允许一轮里删除副本上的大量表
	// Reverse 为真时方向对调：源是企业版，副本是 CE。青藤运行在企业版上的期间用它把改动写回 CE。
	// Open 始终先返回源、后返回副本；下面代码里的 ce 指源，ee 指副本。
	Reverse bool
	// Portable 把源端的建表语句改写成副本能执行的形式，为空时原样执行。
	Portable       func(ddl string) (string, error)
	Now            func() time.Time
	Logf           func(format string, args ...any)
	trial          *rehearsal
	EnablePrepared bool
	Prepared       *FinalPreparation // exact historical reads bound to one cutover attempt
	collect        bool
	measureRepairs bool // 在线预算读取差异行的大小，绝不修正副本
}

// 提示里对两端的称呼。CE 两边带空格，拼进句子之后由 tidy 去掉多余的。
const (
	nameCE = " CE "
	nameEE = "企业版"
)

// sides 返回提示里对源和副本的称呼。
func (e *Engine) sides() (source, replica string) {
	if e.Reverse {
		return nameEE, nameCE
	}
	return nameCE, nameEE
}

// tidy 去掉拼接称呼时多出来的空格：句首句尾的、连续的，以及中文标点后面的。
func tidy(text string) string {
	text = strings.TrimSpace(text)
	for _, mark := range []string{" ", "：", "，", "。", "；", "、", "（"} {
		text = strings.ReplaceAll(text, mark+" ", mark)
	}
	return text
}

type item struct {
	st           *TableState
	t            *Table
	replicaTable *Table // 只读预览改名时，副本数据仍在旧表名下
}

type runState struct {
	scannedReused   int   // candidates retained by the read pass, before table workers confirm them
	sourceFloor     int64 // new source time after a direction change, in that tenant's clock
	e               *Engine
	mode            Mode
	g               *Global
	round           *Round
	mu              sync.Mutex
	payload         *bytebudget.Budget
	lastProgress    time.Time
	progressSeq     int
	versionHintsOff bool
}

// 只在实际工作完成后记进度。部署脚本用方向、轮次和递增序号识别新进展。
func (rs *runState) progress() {
	if !rs.write() {
		return
	}
	rs.mu.Lock()
	if time.Since(rs.lastProgress) < checkpointInterval {
		rs.mu.Unlock()
		return
	}
	rs.lastProgress = time.Now()
	rs.progressSeq++
	seq := rs.progressSeq
	rs.mu.Unlock()
	direction := "正向"
	if rs.e.Reverse {
		direction = "反向"
	}
	rs.e.Logf("同步进度 %s %s %d", direction, rs.round.ID, seq)
}

func (rs *runState) count(fn func(r *Round)) {
	rs.mu.Lock()
	fn(rs.round)
	rs.mu.Unlock()
}

func (rs *runState) problem(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	rs.e.Logf("问题：%s", msg)
	rs.count(func(r *Round) {
		if len(r.Problems) < 50 {
			r.Problems = append(r.Problems, msg)
		}
	})
}

func (rs *runState) write() bool { return rs.mode != Plan && rs.mode != Audit }

// Run 执行一轮。返回的 Round 说明做了什么；只有在这一轮根本无法开始时才返回错误。
func (input *Engine) Run(ctx context.Context, mode Mode) (*Round, error) {
	opts := *input
	e := &opts
	if e.Now == nil {
		e.Now = time.Now
	}
	if e.Logf == nil {
		e.Logf = func(string, ...any) {}
	}
	g, err := LoadGlobal(e.Home)
	if err != nil {
		return nil, err
	}
	if mode == Incremental && g.Epoch.Start == 0 {
		if !e.Reverse {
			return nil, errors.New("还没有做过全量写入，先执行 qt-king sync full --execute")
		}
		mode = Full // 反向同步没有单独的全量步骤：切到企业版之后的第一轮就是全量核对
	}
	scopeChanged := g.Epoch.Start != 0 && !g.Scope.Equal(e.Scope)
	if scopeChanged && (mode == Incremental || mode == Final) {
		return nil, errors.New("同步范围已变，请先执行 qt-king sync full --execute 重建基线")
	}
	if mode == Incremental && (g.ServedBusiness || g.Last == nil || !g.Last.OK) {
		mode = Full
	}
	fromCutover := false
	if mode == Full && e.EnablePrepared && e.Prepared == nil && g.PreparedSeed != "" && (g.ServedBusiness || g.Epoch.Start == 0) {
		seed, loadErr := readPreparation(e.Home, "prepared-seed.json", g.PreparedSeed)
		if loadErr != nil {
			e.Logf("换向分块依据无法读取，执行全量精确核对：%v", loadErr)
		}
		if seed != nil {
			e.Prepared = seed
			fromCutover = true
		}
	}
	rs := &runState{e: e, mode: mode, g: g, payload: bytebudget.New(payloadBudget), lastProgress: time.Now(),
		round: &Round{ID: rand.Text(), Mode: mode.String(), Start: e.Now().Format(time.RFC3339Nano)}}
	if mode == Incremental && e.VersionHome != "" {
		_, err := os.Lstat(filepath.Join(e.VersionHome, "diagnostics", "row-versions", "disabled.json"))
		rs.versionHintsOff = !errors.Is(err, os.ErrNotExist)
	}
	if rs.write() && e.Guard != nil {
		if err := e.Guard(ctx); err != nil {
			return nil, err
		}
	}
	ce, ee, err := e.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer ce.Close()
	defer ee.Close()
	for _, side := range []struct {
		store Store
		into  *float64
	}{{ce, &rs.round.CERoundTripMs}, {ee, &rs.round.EERoundTripMs}} {
		took, err := side.store.RoundTrip(ctx)
		if err != nil {
			return nil, err
		}
		*side.into = float64(took.Microseconds()) / 1000
	}
	if mode == Full && (g.ServedBusiness || e.Reverse && g.Epoch.Start == 0) {
		rs.sourceFloor, err = ce.CurrentTime(ctx)
		if err != nil {
			return nil, err
		}
		if rs.sourceFloor <= 0 {
			return nil, errors.New("新源端未返回有效的换向时点")
		}
	}
	now, err := rs.coverageTime(ctx, ce)
	if err != nil {
		return nil, err
	}
	if rs.write() {
		// 写入期间或进程中断时，其他读取者不能沿用上一轮的成功标记。
		g.Last = rs.round
		g.PreparedFinal, g.PreparedSeed = "", ""
		if err := SaveGlobal(e.Home, g); err != nil {
			return nil, err
		}
		if scopeChanged {
			states, err := LoadTables(e.Home)
			if err != nil {
				return nil, err
			}
			if e.Reverse && len(states) > 0 {
				return nil, errors.New("反向同步范围已变，为保留本轮 CE 基线和冲突记录，请核对原连接和业务库清单")
			}
			for id := range states {
				if err := removeTable(e.Home, id); err != nil {
					return nil, err
				}
			}
		}
		reason := ""
		switch {
		case g.Epoch.Start == 0 && e.Reverse:
			reason = "切到企业版后的第一轮核对"
		case g.Epoch.Start == 0:
			reason = "首次全量写入"
		case scopeChanged:
			reason = "两端身份或库清单发生变化"
		case g.ServedBusiness:
			_, replica := e.sides()
			reason = tidy(replica + "承载过业务")
		}
		if reason != "" {
			g.Epoch = Epoch{Start: now, Reason: reason, At: e.Now().Format(time.RFC3339)}
			g.Scope = e.Scope
			g.WriteCost, g.LastExact = WriteCost{}, nil
			if e.Prepared == nil {
				e.Logf("基线作废，全部数据将重新精确核对。原因：%s", reason)
			} else {
				e.Logf("重建基线，按当前方向重新核对全部块。原因：%s", reason)
			}
			if err := SaveGlobal(e.Home, g); err != nil {
				return nil, err
			}
		}
	}

	if p := e.Prepared; p != nil {
		stamp, ok := pairStamp(ctx, ce, ee)
		age := e.Now().Sub(time.Unix(0, p.At))
		if !e.EnablePrepared || p.Format != preparationFormat || !e.collect && (p.At <= 0 || age < 0 || e.VerifyPeriod <= 0 || age > e.VerifyPeriod) {
			ok = false
		}
		if mode == Plan && e.collect && ok && e.versionEnabled() {
			p.Stamp = stamp
		} else if (mode != Plan && mode != Final && mode != Full) || !ok || !p.Scope.Equal(e.Scope) || p.Reverse != e.Reverse || !e.versionEnabled() {
			e.Prepared = nil
		} else if fromCutover && len(p.CounterHashes) > 0 {
			tables := len(p.Tables)
			if err := p.afterCounters(ctx, [2]Store{ce, ee}, stamp); err != nil {
				e.Logf("无法确认换向期间的自增变更，全部重新精确核对：%v", err)
				e.Prepared = nil
			} else {
				e.Logf("已核实本轮 %d 条自增语句，保留 %d 张表的候选块，另有 %d 张候选表将重新精确核对", len(p.CounterHashes), len(p.Tables), tables-len(p.Tables))
			}
		} else if p.Stamp != stamp {
			e.Logf("租户身份或结构版本发生变化，全部重新精确核对")
			e.Prepared = nil
		}
	}
	items, err := rs.structure(ctx, ce, ee)
	if err == nil {
		rs.schedule(items)
		if mode == Final || mode == Audit || mode == Plan || e.Prepared != nil {
			err = rs.scanExact(ctx, ce, items)
			if p := e.Prepared; err == nil && p != nil {
				stamp, ok := pairStamp(ctx, ce, ee)
				if !ok || stamp != p.Stamp || !e.versionEnabled() {
					if e.collect {
						clear(p.Tables)
					}
					e.Prepared = nil
					if rs.scannedReused > 0 {
						// No repair has begun. Discard all samples and redo the
						// exact reads before allowing the table writers to run.
						for _, it := range items {
							for i := range it.st.Chunks {
								it.st.Chunks[i].sample = nil
							}
						}
						rs.scannedReused = 0
						err = rs.scanExact(ctx, ce, items)
					}
				}
			}
		}
		if err == nil && e.trial == nil {
			rs.work(ctx, items)
		}
	}
	if err == nil && (mode == Final || mode == Full) && e.Prepared != nil && rs.round.PreparedReused > 0 {
		stamp, ok := pairStamp(ctx, ce, ee)
		if !ok || stamp != e.Prepared.Stamp || !e.versionEnabled() {
			e.Prepared = nil
			if mode == Full {
				// Business is already writing the new source. A current-read
				// audit is meaningful only after the final writers are drained.
				err = errors.New("换向首轮的分块依据在修正期间失效，下一轮将重新精确核对全部范围")
			} else {
				e.Logf("分块依据在修正期间失效，发布前重新精确核对全部当前数据")
				audit, aerr := e.Run(ctx, Audit)
				if aerr != nil {
					err = aerr
				} else if !audit.OK {
					err = errors.New("分块依据失效后的全量精确复核失败")
				} else {
					rs.round.PreparedReused = 0
				}
			}
		}
	}
	if err != nil {
		rs.problem("%v", err)
		rs.round.Failed++
	}
	if ctx.Err() != nil {
		rs.problem("本轮被中断")
		rs.round.Failed++
	}
	for _, it := range items {
		rs.round.Chunks += len(it.st.Chunks)
	}
	rs.round.Tables = len(items)
	if mode == Audit && (rs.round.Created+rs.round.Dropped+rs.round.Rebuilt+rs.round.Renamed+rs.round.Differ != 0) {
		rs.problem("两端当前的表或行不一致")
		rs.round.Failed++
	}
	if (mode == Final || mode == Audit) && (rs.round.Verified != rs.round.Chunks || rs.round.Chunks == 0 || rs.round.Foreign != 0) {
		rs.problem("停服后还有未核对的块或工具之外的写入")
		rs.round.Failed++
	}
	rs.round.End = e.Now().Format(time.RFC3339Nano)
	rs.round.OK = rs.round.Failed == 0
	if e.Reverse {
		rs.round.reversed()
	}
	if !rs.write() {
		if errors.Is(err, errPreparedWorker) {
			return rs.round, err
		}
		return rs.round, nil
	}
	if rs.round.Foreign > 0 && !e.Reverse {
		// 副本被工具之外的写入改过，其余的块也不能再信任。
		at := now
		if fresh, err := ce.Snapshot(context.WithoutCancel(ctx)); err == nil {
			at = fresh + 2e9
		}
		source, replica := e.sides()
		g.Epoch = Epoch{Start: at, Reason: tidy(replica + "上出现了工具之外的写入"), At: rs.round.End}
		g.WriteCost, g.LastExact = WriteCost{}, nil
		e.Logf("%s", tidy(fmt.Sprintf("基线作废：有 %d 块在%s没有变化的情况下与%s不一致", rs.round.Foreign, source, replica)))
	}
	g.Last = rs.round
	if rs.round.OK {
		g.LastOK = rs.round.End
		g.ServedBusiness = false
		if rs.round.Foreign == 0 {
			g.WriteCost.observe(rs.round)
			if (mode == Final || mode == Full) && rs.round.PreparedReused == 0 && rs.round.Verified == rs.round.Chunks && rs.round.Chunks > 0 {
				g.LastExact = rs.round
			}
		}
	}
	if mode == Final && rs.round.OK && rs.round.PreparedReused > 0 && e.Prepared != nil {
		key, err := e.Prepared.bindFinal(e.Home, g, items)
		if err != nil {
			e.Logf("换向将重新精确核对，未能保存分块依据：%v", err)
		} else {
			g.PreparedFinal = key
		}
	}
	if err := SaveGlobal(e.Home, g); err != nil {
		return rs.round, err
	}
	return rs.round, appendRound(e.Home, rs.round)
}

func entryID(e *Entry) string { return e.Schema + "." + e.Name }

func index(entries []Entry) map[string]*Entry {
	out := make(map[string]*Entry, len(entries))
	for i := range entries {
		out[entryID(&entries[i])] = &entries[i]
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// structure 按源端修正副本的库和表，返回可以同步数据的表。
func (rs *runState) structure(ctx context.Context, ce, ee Store) ([]*item, error) {
	e, round, write := rs.e, rs.round, rs.write()
	source, replica := e.sides()
	ceSchemas, err := ce.Schemas(ctx, e.Scope.Schemas)
	if err != nil {
		return nil, err
	}
	eeSchemas, err := ee.Schemas(ctx, e.Scope.Schemas)
	if err != nil {
		return nil, err
	}
	for _, name := range e.Scope.Schemas {
		if ceSchemas[name] == "" {
			return nil, errors.New(tidy(fmt.Sprintf("%s上没有库 %s，核对 .env 里的 SCHEMAS", source, name)))
		}
	}
	ceCat, err := ce.Catalog(ctx, e.Scope.Schemas)
	if err != nil {
		return nil, err
	}
	if len(ceCat) == 0 {
		return nil, errors.New(tidy(source + "的表清单是空的。清单不完整时不做任何修正"))
	}
	if err := ce.VerifyInventory(ctx, e.Scope.Schemas, ceCat); err != nil {
		return nil, err
	}
	rs.progress()
	eeCat, err := ee.Catalog(ctx, e.Scope.Schemas)
	if err != nil {
		return nil, err
	}
	if rs.mode == Audit || e.measureRepairs || e.trial != nil {
		if err := ee.VerifyInventory(ctx, e.Scope.Schemas, eeCat); err != nil {
			return nil, err
		}
		for _, name := range e.Scope.Schemas {
			if eeSchemas[name] == "" {
				return nil, fmt.Errorf("副本缺少业务库 %s", name)
			}
		}
	}
	states, err := LoadTables(e.Home)
	if err != nil {
		return nil, err
	}
	ceBy, eeBy := index(ceCat), index(eeCat)
	if !write && !rs.g.Scope.Equal(e.Scope) {
		states = map[string]*TableState{}
	}
	// A transient failure to read DBA_OBJECTS must not erase an established
	// identity or turn a rotation into a create/drop operation.
	for _, id := range sortedKeys(states) {
		st := states[id]
		if (ceBy[id] != nil && st.SourceID != "" && ceBy[id].ID == "") ||
			(eeBy[id] != nil && st.ReplicaID != "" && eeBy[id].ID == "") {
			return nil, fmt.Errorf("%s 本轮未能确认此前记录的表对象编号，请重新读取两端对象目录", id)
		}
	}
	if write {
		for _, id := range sortedKeys(eeBy) {
			if ceBy[id] == nil {
				entry := eeBy[id]
				if err := ce.ConfirmAbsent(ctx, entry.Schema, entry.Name); err != nil {
					return nil, err
				}
			}
		}
		for _, name := range e.Scope.Schemas {
			if eeSchemas[name] == "" {
				e.Logf("%s", tidy(fmt.Sprintf("%s上新建库 %s", replica, name)))
				if err := ee.Run(ctx, ceSchemas[name]); err != nil {
					return nil, err
				}
			}
		}
	}
	ceByObject := map[string]*Entry{}
	for i := range ceCat {
		if ceCat[i].ID != "" {
			ceByObject[ceCat[i].Schema+"/"+ceCat[i].ID] = &ceCat[i]
		}
	}

	// 源端改了名的表，在副本上同样改名，已经同步过的数据不用重传。
	for _, id := range sortedKeys(states) {
		st := states[id]
		cur := ceByObject[st.Schema+"/"+st.SourceID]
		if st.SourceID == "" || cur == nil || cur.Name == st.Name {
			continue
		}
		renamed := entryID(cur)
		if eeBy[id] == nil || eeBy[renamed] != nil {
			continue
		}
		if write && e.Reverse && (st.ReplicaID == "" || eeBy[id].ID != st.ReplicaID) {
			return nil, fmt.Errorf("%s 的 CE 表对象无法与基线对应，保留现表等待核对", id)
		}
		if write && e.Reverse && st.hasForeignWrite() {
			if err := rs.confirmCEBaseline(ctx, ee, eeBy[id], st); err != nil {
				return nil, err
			}
		}
		round.Renamed++
		moved := *eeBy[id]
		if write {
			e.Logf("%s", tidy(fmt.Sprintf("表 %s 在%s上改名为 %s，%s同样改名", id, source, cur.Name, replica)))
			// Stage the same evidence under the new name before the DDL. A crash
			// after a successful rename must not orphan any protected CE chunks.
			renamedState := *st
			renamedState.Name = cur.Name
			if err := saveTable(e.Home, &renamedState); err != nil {
				return nil, err
			}
			if err := ee.Run(ctx, "RENAME TABLE "+db.Ident(st.Schema)+"."+db.Ident(st.Name)+" TO "+db.Ident(cur.Schema)+"."+db.Ident(cur.Name)); err != nil {
				return nil, err
			}
			if err := removeTable(e.Home, id); err != nil {
				return nil, err
			}
			moved.Name = cur.Name
		}
		delete(eeBy, id)
		eeBy[renamed] = &moved
		delete(states, id)
		st.Name = cur.Name
		states[renamed] = st
	}

	// 副本上多出来的表删掉。
	var drops []string
	for _, id := range sortedKeys(eeBy) {
		if ceBy[id] == nil {
			drops = append(drops, id)
		}
	}
	round.Dropped = len(drops)
	if write && len(drops) > 0 {
		if limit := max(10, len(eeBy)/5); len(drops) > limit && !e.AllowDrops {
			return nil, errors.New(tidy(fmt.Sprintf("%s上有 %d 张表在%s上不存在（例如 %s），超过了一轮允许删除的 %d 张。确认无误后加 --allow-drops 重新执行",
				replica, len(drops), source, drops[0], limit)))
		}
		for _, id := range drops {
			if e.Reverse {
				if err := rs.confirmCEBaseline(ctx, ee, eeBy[id], states[id]); err != nil {
					return nil, err
				}
			}
		}
		for _, id := range drops {
			e.Logf("%s", tidy(fmt.Sprintf("%s上删除%s没有的表 %s", replica, source, id)))
			if err := ee.Run(ctx, "DROP TABLE "+db.Ident(eeBy[id].Schema)+"."+db.Ident(eeBy[id].Name)); err != nil {
				return nil, err
			}
			delete(eeBy, id)
		}
	}
	for _, id := range sortedKeys(states) {
		if ceBy[id] == nil {
			delete(states, id)
			if write {
				if err := removeTable(e.Home, id); err != nil {
					return nil, err
				}
			}
		}
	}

	// 缺的表建出来，定义不同的表删掉重建。
	var items []*item
	created := map[string]*item{}
	skip := func(st *TableState, id, reason string) {
		round.Skipped++
		round.Failed++ // 有表没有同步，这一轮就不算成功
		rs.problem("%s 无法同步：%s", id, reason)
		if write {
			st.Error = reason
			saveTable(e.Home, st)
		}
	}
	for _, id := range sortedKeys(ceBy) {
		c := ceBy[id]
		st := states[id]
		if st == nil {
			st = &TableState{Schema: c.Schema, Name: c.Name, UnknownCE: e.Reverse && eeBy[id] != nil}
		}
		if c.Table == nil {
			skip(st, id, c.Problem)
			continue
		}
		target := eeBy[id]
		if target != nil && target.Fingerprint == c.Fingerprint {
			if len(st.Chunks) > 0 {
				sameTarget := target.ID != "" && st.ReplicaID == target.ID && st.Fingerprint == c.Fingerprint
				sameSource := c.ID != "" && st.SourceID == c.ID
				switch {
				case !sameTarget || (!e.Reverse && !sameSource):
					st = &TableState{Schema: c.Schema, Name: c.Name, UnknownCE: e.Reverse}
				case !sameSource:
					// CE is still the same object. Its common digest can authorize
					// an EE-side deletion, but the new source needs a fresh read.
					for i := range st.Chunks {
						if st.Chunks[i].Failed == "" {
							st.Chunks[i].Failed = "企业版源表对象需重新精确核对"
						}
					}
				}
			}
			st.SourceID, st.ReplicaID, st.Fingerprint, st.Error = c.ID, target.ID, c.Fingerprint, ""
			replicaTable := c.Table
			if target.Name != c.Name {
				physical := *c.Table
				physical.Name = target.Name
				replicaTable = &physical
			}
			items = append(items, &item{st: st, t: c.Table, replicaTable: replicaTable})
			continue
		}
		if target != nil && (st.Error == errStructure || st.Error == errStructure0) && st.Fingerprint == c.Fingerprint {
			skip(st, id, errStructure) // 已经按这个定义重建过一次，不再反复删表
			continue
		}
		if target != nil && e.Reverse {
			// 正向可以把企业版上定义不同的表删掉重建，副本坏了还能从 CE 再灌一遍。
			// 反向的副本是 CE：表删掉之后如果重建或重灌不成功，平时的正式库就少了一张表的数据，所以不自动做。
			skip(st, id, "这张表的定义在企业版上与 CE 不同。反向同步不删除重建 CE 的表，请核对企业版上是否做过 DDL")
			continue
		}
		ddl, err := ce.CreateSQL(ctx, c.Schema, c.Name)
		if err == nil && e.Portable != nil {
			ddl, err = e.Portable(ddl)
		}
		if err != nil {
			skip(st, id, err.Error())
			continue
		}
		if target == nil {
			round.Created++
		} else {
			round.Rebuilt++
		}
		if !write {
			continue
		}
		if target != nil {
			e.Logf("%s", tidy(fmt.Sprintf("表 %s 的定义与%s不同，删除后重建", id, source)))
			if err := ee.Run(ctx, "DROP TABLE "+db.Ident(c.Schema)+"."+db.Ident(c.Name)); err != nil {
				return nil, err
			}
		}
		if err := ee.Run(ctx, ddl); err != nil {
			skip(st, id, err.Error())
			continue
		}
		rs.progress()
		fresh := &TableState{Schema: c.Schema, Name: c.Name, SourceID: c.ID, Fingerprint: c.Fingerprint}
		created[id] = &item{st: fresh, t: c.Table, replicaTable: c.Table}
	}
	if len(created) > 0 {
		again, err := ee.Catalog(ctx, e.Scope.Schemas)
		if err != nil {
			return nil, err
		}
		after := index(again)
		for _, id := range sortedKeys(created) {
			it := created[id]
			if after[id] == nil || after[id].Fingerprint != it.st.Fingerprint {
				skip(it.st, id, errStructure)
				continue
			}
			it.st.ReplicaID = after[id].ID
			items = append(items, it)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].st.ID() < items[j].st.ID() })
	return items, nil
}

// A source table can disappear between reverse rounds. Ensure a pending drop
// cannot discard CE-only rows, including changes not yet observed by a worker.
func (rs *runState) confirmCEBaseline(ctx context.Context, ce Store, entry *Entry, st *TableState) error {
	if st == nil || len(st.Chunks) == 0 || entry.Table == nil || st.Fingerprint != entry.Fingerprint ||
		st.ReplicaID == "" || st.ReplicaID != entry.ID {
		return fmt.Errorf("%s 没有对应的 CE 表基线，保留 CE 表", entryID(entry))
	}
	var lo *string
	for i := range st.Chunks {
		c := &st.Chunks[i]
		d, err := ce.Digest(ctx, entry.Table, Range{Lo: lo, Hi: c.Hi}, 0, true)
		if err != nil {
			return err
		}
		if c.Exact == "" || (!c.Seeded && c.Verified < rs.g.Epoch.Start) || d.Exact != c.Exact {
			c.Foreign = true
			c.Failed = "CE 表仍有未确认的数据，保留 CE 表"
			rs.round.Foreign++
			return errors.Join(fmt.Errorf("%s 第 %d 块：%s", st.ID(), i+1, c.Failed), saveTable(rs.e.Home, st))
		}
		lo = c.Hi
	}
	return nil
}

// schedule 决定本轮每一块做什么。
func (rs *runState) schedule(items []*item) {
	e := rs.e
	now := e.Now().Unix()
	var settled []*Chunk
	total := 0
	for _, it := range items {
		if len(it.st.Chunks) == 0 {
			it.st.Chunks = []Chunk{{}}
		}
		for i := range it.st.Chunks {
			c := &it.st.Chunks[i]
			c.retry = false
			total++
			switch {
			case rs.mode != Incremental || c.Seeded || c.Foreign || c.Verified == 0 || c.Verified < rs.g.Epoch.Start || c.Failed != "":
				c.need = needExact
			case c.Hi == nil || c.NextLight <= now || (e.MaxLag > 0 && !time.Unix(0, c.AsOf).Add(e.MaxLag).After(e.Now().Add(e.Interval))):
				c.need = needLight // 最后一块承接新增的行，每轮都看
				settled = append(settled, c)
			default:
				c.need = needNone
				settled = append(settled, c)
			}
		}
	}
	if rs.mode != Incremental || e.VerifyPeriod <= 0 || e.Interval <= 0 {
		return
	}
	// 把全部块摊到各轮里做精确核对，最久没有核对的先做，一个周期内轮完一遍。
	rounds := int(e.VerifyPeriod / e.Interval)
	quota := total
	if rounds > 0 {
		quota = (total + rounds - 1) / rounds
	}
	sort.SliceStable(settled, func(i, j int) bool { return settled[i].lastExactRead() < settled[j].lastExactRead() })
	for i := 0; i < quota && i < len(settled); i++ {
		settled[i].need = needExact
	}
}

func (rs *runState) work(ctx context.Context, items []*item) {
	var wg sync.WaitGroup
	next, done := 0, 0
	take := func() *item {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		if next >= len(items) || ctx.Err() != nil {
			return nil
		}
		next++
		return items[next-1]
	}
	for i := 0; i < rs.readWorkers(); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := &worker{runState: rs}
			defer w.close()
			for it := take(); it != nil; it = take() {
				if w.ce == nil {
					var err error
					if w.ce, w.ee, err = rs.e.Open(ctx); err != nil {
						rs.problem("%s 没有处理：%v", it.st.ID(), err)
						rs.count(func(r *Round) { r.Failed++ })
						return
					}
					if rs.write() && rs.e.Prepared != nil && rs.scannedReused > 0 {
						if stamp, ok := pairStamp(ctx, w.ce, w.ee); !ok || stamp != rs.e.Prepared.Stamp {
							rs.problem("%s 没有处理：无法确认写连接与本轮分块依据属于相同租户及结构版本", it.st.ID())
							rs.count(func(r *Round) { r.Failed++ })
							return
						}
					}
				}
				if err := w.table(ctx, it); err != nil {
					rs.problem("%s：%v", it.st.ID(), err)
					rs.count(func(r *Round) { r.Failed++ })
					w.close() // 连接可能已经失效，下一张表重新连接
				}
				rs.count(func(*Round) { done++ })
			}
		}()
	}
	wg.Wait()
	if done < len(items) && ctx.Err() == nil {
		rs.problem("有 %d 张表本轮没有处理", len(items)-done)
		rs.round.Failed++
	}
}

type worker struct {
	versionClock [2]int64
	versionOK    bool
	*runState
	ce, ee   Store
	snap     int64
	snapAt   time.Time
	deferred conflictKeys
}

func (w *worker) close() {
	if w.ce != nil {
		w.ce.Close()
		w.ee.Close()
		w.ce, w.ee, w.snap = nil, nil, 0
	}
}

func (w *worker) snapshot(ctx context.Context) (int64, error) {
	if w.snap != 0 && time.Since(w.snapAt) < snapshotAge {
		return w.snap, nil
	}
	snap, err := w.coverageTime(ctx, w.ce)
	if err == nil {
		w.snap, w.snapAt = snap, time.Now()
	}
	return snap, err
}

func (rs *runState) coverageTime(ctx context.Context, ce Store) (int64, error) {
	if rs.mode == Final || rs.mode == Audit {
		return ce.CurrentTime(ctx)
	}
	at, err := ce.Snapshot(ctx)
	if err != nil || rs.sourceFloor == 0 || at >= rs.sourceFloor {
		return at, err
	}
	// Online reads deliberately lag the source clock. On a fast handoff an
	// earlier snapshot could copy back values preceding the stopped final.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for at < rs.sourceFloor {
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("新源端的历史读时点尚未覆盖换向：%w", ctx.Err())
		case <-time.After(max(10*time.Millisecond, min(time.Duration(rs.sourceFloor-at), time.Second))):
		}
		at, err = ce.Snapshot(ctx)
		if err != nil {
			return 0, err
		}
	}
	return at, nil
}

func (w *worker) timed(field func(r *Round) *int64, fn func() error) error {
	start := time.Now()
	err := fn()
	w.count(func(r *Round) { *field(r) += time.Since(start).Milliseconds() })
	return err
}

func ceDigestMs(r *Round) *int64 { return &r.CEDigestMs }
func eeDigestMs(r *Round) *int64 { return &r.EEDigestMs }
func ceReadMs(r *Round) *int64   { return &r.CEReadMs }
func eeWriteMs(r *Round) *int64  { return &r.EEWriteMs }

// rowsPerChunk 让行很宽的表每块少放一些行。
func (w *worker) rowsPerChunk(t *Table) int {
	n := w.e.ChunkRows
	if t.Rows > 0 && t.Bytes > 0 {
		if avg := t.Bytes / t.Rows; avg > 0 && int64(n)*avg > chunkBytes {
			n = min(n, max(200, int(chunkBytes/avg)))
		}
	}
	return n
}

func (w *worker) table(ctx context.Context, it *item) error {
	st := it.st
	n := w.rowsPerChunk(it.t)
	defer w.deferred.close()
	save := func() error {
		if !w.write() {
			return nil
		}
		return saveTable(w.e.Home, st)
	}
	lastSave := time.Now()
	pass := func(retry bool) error {
		for i := 0; i < len(st.Chunks); {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if c := &st.Chunks[i]; (retry && !c.retry) || (!retry && c.need == needNone) {
				i++
				continue
			}
			split, err := w.chunk(ctx, it, i, n, !retry)
			if err != nil {
				// 这一块可能已经改了一半，下一轮必须重新精确核对。其余的块保持原样。
				st.Chunks[i].Failed = err.Error()
				return errors.Join(err, save())
			}
			if split {
				continue // 这一块被切开了，从切出来的第一块重新开始
			}
			w.progress()
			i++
			if w.write() && time.Since(lastSave) >= checkpointInterval {
				if err := save(); err != nil {
					return err
				}
				lastSave = time.Now()
			}
		}
		return nil
	}
	if err := pass(false); err != nil {
		return err
	}
	if w.deferred.file != nil {
		for _, c := range st.Chunks {
			if c.Failed != "" && !c.retry {
				return save()
			}
		}
		// 第一遍已走完，分批清理冲突行的旧版本，然后重新读取并核对相关块。
		if err := w.deferred.each(ctx, func(batch []string) error {
			if err := w.timed(eeWriteMs, func() error { return w.ee.Delete(ctx, it.t, batch) }); err != nil {
				return err
			}
			w.progress()
			return nil
		}); err != nil {
			return err
		}
		if err := pass(true); err != nil {
			return err
		}
	}
	if w.write() && st.UnknownCE {
		covered := true
		for _, c := range st.Chunks {
			covered = covered && c.Exact != "" && c.Failed == ""
		}
		st.UnknownCE = !covered
	}
	return save()
}

func (w *worker) backoff(streak int) int64 {
	interval := w.e.Interval
	if interval <= 0 {
		return 0
	}
	wait := interval << min(streak, 16)
	if w.e.VerifyPeriod > 0 && wait > w.e.VerifyPeriod {
		wait = w.e.VerifyPeriod
	}
	return int64((wait - interval/2) / time.Second)
}

// chunk 处理一块。split 为真表示这一块太大被切开了，调用方应从同一位置重新开始。
func (w *worker) chunk(ctx context.Context, it *item, i, n int, allowDefer bool) (split bool, err error) {
	st, t := it.st, it.t
	c := &st.Chunks[i]
	r := Range{Hi: c.Hi}
	if i > 0 {
		r.Lo = st.Chunks[i-1].Hi
	}
	sample := c.sample
	c.sample = nil
	var covered int64
	if sample != nil {
		covered = sample.covered
	} else {
		covered, err = w.snapshot(ctx)
		if err != nil {
			return false, err
		}
	}
	now := w.e.Now().Unix()
	snap := covered
	if w.mode == Final || w.mode == Audit {
		// covered 记录停写后的 CE 时钟。最终核对中的所有数据查询都使用强一致当前读。
		snap = 0
	}

	if c.need == needLight && !c.retry {
		var d Digest
		if err := w.timed(ceDigestMs, func() (err error) { d, err = w.ce.Digest(ctx, t, r, snap, false); return }); err != nil {
			return false, err
		}
		w.count(func(r *Round) { r.Light++ })
		if c.Light != "" && d.Light == c.Light && !w.lobRequiresExact(ctx, t, r, c) {
			c.AsOf, c.need = covered, needNone
			c.Streak++
			c.NextLight = now + w.backoff(c.Streak)
			w.count(func(r *Round) { r.Unchanged++ })
			return false, nil
		}
	}

	// 从没核对过的块先按行数切开，免得对整张大表算一次用不上的摘要。
	if c.Verified == 0 && !c.sized {
		c.sized = true
		bounds, err := w.bounds(ctx, t, r, snap, n)
		if err != nil {
			return false, err
		}
		if len(bounds) > 0 {
			w.split(st, i, bounds)
			return true, nil
		}
	}

	var ceD, eeD Digest
	if sample != nil {
		ceD, eeD = sample.source, sample.replica
	} else {
		var eeErr error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			eeErr = w.timed(eeDigestMs, func() (err error) { eeD, err = w.ee.Digest(ctx, it.replicaTable, r, 0, true); return })
		}()
		err = w.timed(ceDigestMs, func() (err error) { ceD, err = w.ce.Digest(ctx, t, r, snap, true); return })
		wg.Wait()
		if err = errors.Join(err, eeErr); err != nil {
			return false, err
		}
	}

	trusted := !w.g.ServedBusiness && c.Exact != "" && (c.Seeded || c.Verified >= w.g.Epoch.Start)
	// Without a common table baseline it is safe to fill missing CE rows only
	// when every existing CE row already matches the source.
	checkTarget := w.write() || w.e.measureRepairs || w.e.collect
	if checkTarget && st.UnknownCE && c.Exact == "" {
		c.Foreign = false // Re-evaluate all current CE rows below, including an empty range.
	}
	if checkTarget && st.UnknownCE && c.Exact == "" && eeD.Exact != ceD.Exact && eeD.Count > 0 {
		err := w.replicaParts(ctx, it.replicaTable, r, eeD.Count, n, func(part Range) (bool, error) {
			target, err := w.ee.RowDigests(ctx, it.replicaTable, part, 0)
			if err != nil {
				return false, err
			}
			// 两次快照之间源端尾段可能已经增长。这里只需证明副本已有的每一行。
			keys := sortedKeys(target)
			for len(keys) > 0 {
				batch := keys[:min(len(keys), fetchKeys)]
				source, err := w.ce.RowDigests(ctx, t, part, snap, batch...)
				if err != nil {
					return false, err
				}
				for _, key := range batch {
					if digest, ok := source[key]; !ok || digest != target[key] {
						c.Foreign = true
						return false, nil
					}
				}
				keys = keys[len(batch):]
			}
			return true, nil
		})
		if err != nil {
			return false, err
		}
	}
	foreignCE := w.e.Reverse && eeD.Exact != ceD.Exact && eeD.Exact != c.Exact && (c.Foreign || (trusted && !c.retry))
	if foreignCE && checkTarget {
		c.Foreign = true
		w.count(func(r *Round) { r.Foreign++ })
		return false, fmt.Errorf("%s 第 %d 块的 CE 内容偏离上次一致的摘要，已保留原数据，请核对差异后再重试", st.ID(), i+1)
	}
	limit := 2 * n
	if c.Hi == nil {
		limit = n + n/2
	}
	if ceD.Count > int64(limit) && !foreignCE {
		bounds, err := w.bounds(ctx, t, r, snap, n)
		if err != nil {
			return false, err
		}
		if len(bounds) > 0 {
			w.split(st, i, bounds)
			return true, nil
		}
	}

	ceChanged := trusted && ceD.Exact != c.Exact
	if ceChanged && c.Light == ceD.Light {
		w.count(func(r *Round) { r.Missed++ })
	}
	repaired := false
	if eeD.Exact != ceD.Exact {
		if trusted && !ceChanged {
			w.count(func(r *Round) { r.Foreign++ })
			source, replica := w.e.sides()
			w.problem("%s", tidy(fmt.Sprintf("%s 第 %d 块：%s没有变化，%s却不一致，可能有工具之外的写入", st.ID(), i+1, source, replica)))
		}
		if !w.write() {
			if w.e.measureRepairs {
				if err := w.measureChanges(ctx, it, r, snap, eeD.Count, n); err != nil {
					return false, err
				}
			}
			if w.mode == Audit {
				w.problem("%s 第 %d 块的当前行内容或行数不同", st.ID(), i+1)
			}
			w.count(func(r *Round) { r.Differ++ })
			return false, nil
		}
		conflict, err := w.repair(ctx, t, r, snap, ceD, eeD, allowDefer, n)
		if err != nil {
			return false, err
		}
		if conflict {
			c.retry = true
			w.count(func(r *Round) { r.Conflicts++ })
			return false, nil
		}
		if err := w.timed(eeDigestMs, func() (err error) { eeD, err = w.ee.Digest(ctx, t, r, 0, true); return }); err != nil {
			return false, err
		}
		if eeD.Exact != ceD.Exact {
			c.Failed, c.need, c.retry = "修正后两端仍然不一致", needNone, false
			w.problem("%s 第 %d 块：%s", st.ID(), i+1, c.Failed)
			w.count(func(r *Round) { r.Failed++ })
			return false, nil
		}
		repaired = true
	}
	w.count(func(r *Round) {
		r.Verified++
		if sample != nil && sample.exactAt > 0 && !repaired {
			r.PreparedReused++
		}
		if repaired {
			r.Repaired++
		}
	})
	if !w.write() {
		return false, nil
	}
	if repaired || ceChanged {
		c.Changed, c.Streak = now, 0
	}
	c.Rows, c.Light, c.Exact, c.AsOf, c.Verified = ceD.Count, ceD.Light, ceD.Exact, covered, covered
	c.ExactRead = 0
	if sample != nil && !repaired {
		c.ExactRead = sample.exactAt
	}
	c.Failed, c.need, c.retry, c.Foreign, c.Seeded = "", needNone, false, false, false
	c.NextLight = now + w.backoff(c.Streak)
	return false, nil
}

// split 把第 i 块按给定的边界切开。切出来的块都没有核对记录，本轮精确核对。
func (w *worker) split(st *TableState, i int, bounds []string) {
	old := st.Chunks[i]
	fresh := make([]Chunk, 0, len(st.Chunks)+len(bounds))
	fresh = append(fresh, st.Chunks[:i]...)
	for j := range bounds {
		fresh = append(fresh, Chunk{Hi: &bounds[j], need: needExact, retry: old.retry, sized: true})
	}
	fresh = append(fresh, Chunk{Hi: old.Hi, need: needExact, retry: old.retry, sized: true})
	st.Chunks = append(fresh, st.Chunks[i+1:]...)
	w.count(func(r *Round) { r.Split += len(bounds) })
}

// bounds 在范围内每 n 行取一个主键作为新的块边界。
func (w *worker) bounds(ctx context.Context, t *Table, r Range, snap int64, n int) ([]string, error) {
	var out []string
	lo := r.Lo
	for {
		var k *string
		if err := w.timed(ceReadMs, func() (err error) { k, err = w.ce.Split(ctx, t, Range{Lo: lo, Hi: r.Hi}, snap, n); return }); err != nil {
			return nil, err
		}
		if k == nil || (r.Hi != nil && *k == *r.Hi) {
			return out, nil
		}
		out = append(out, *k)
		w.progress()
		lo = k
	}
}

// replicaParts 把一段范围交给 visit 处理。块的边界是按源端的行数切的，副本在同一段里的行数没有上限：
// 源端的表清空或同名重建后只写回少量行、放弃企业版期间的数据后切回，副本都会多出很多行。
// 副本的行数超过四块的量时，按副本自己的主键每 n 行切一段，一段一段交出去，
// 这样逐行比较时读进内存的行数、一条删除语句涉及的行数都有上限。visit 返回 false 表示不必再往下看。
func (w *worker) replicaParts(ctx context.Context, t *Table, r Range, replicaRows int64, n int, visit func(Range) (bool, error)) error {
	if n < 1 || replicaRows <= 4*int64(n) {
		_, err := visit(r)
		return err
	}
	lo := r.Lo
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var hi *string
		if err := w.timed(eeDigestMs, func() (err error) { hi, err = w.ee.Split(ctx, t, Range{Lo: lo, Hi: r.Hi}, 0, n); return }); err != nil {
			return err
		}
		if hi == nil || (r.Hi != nil && *hi == *r.Hi) {
			_, err := visit(Range{Lo: lo, Hi: r.Hi})
			return err
		}
		more, err := visit(Range{Lo: lo, Hi: hi})
		if err != nil || !more {
			return err
		}
		w.progress()
		lo = hi
	}
}

// repair 按 CE 在 snap 时点的内容修正企业版的一块。conflict 为真表示有行因唯一键冲突没有写入。
// n 是这张表每块的行数，副本在这一段里的行数远多于它时分段处理，见 replicaParts。
func (w *worker) repair(ctx context.Context, t *Table, r Range, snap int64, ceD, eeD Digest, allowDefer bool, n int) (conflict bool, err error) {
	if ceD.Count == 0 {
		rows := eeD.Count
		if r.Lo == nil && r.Hi == nil {
			rows = 0 // 整张表为空时是一条 TRUNCATE，不用分段
		}
		err := w.replicaParts(ctx, t, r, rows, n, func(part Range) (bool, error) {
			return true, w.timed(eeWriteMs, func() error { return w.ee.DeleteRange(ctx, t, part) })
		})
		if err == nil {
			w.count(func(r *Round) { r.RowsDeleted += eeD.Count })
		}
		return false, err
	}
	var writing time.Duration
	write := func(rows [][][]byte, size int64, replace bool) error {
		begin := time.Now()
		err := w.timed(eeWriteMs, func() error { return w.ee.Write(ctx, t, rows, replace) })
		writing += time.Since(begin)
		if errors.Is(err, ErrDuplicate) && allowDefer {
			conflict = true
			return w.deferred.add(stateDir(w.e.Home), t.Key, rows)
		}
		if err == nil {
			w.count(func(r *Round) { r.RowsWritten += int64(len(rows)); r.BytesWritten += size })
			w.progress()
		}
		return err
	}
	copyRows := func(keys []string, replace bool) error {
		return w.withPayload(ctx, t, func() error {
			start, before := time.Now(), writing
			err := copyBatches(func(visit func([][]byte) error) error {
				return w.ce.Rows(ctx, t, r, keys, snap, visit)
			}, func(batch [][][]byte, size int64) error { return write(batch, size, replace) })
			w.count(func(r *Round) { r.CEReadMs += (time.Since(start) - (writing - before)).Milliseconds() })
			return err
		})
	}
	if eeD.Count == 0 {
		err = copyRows(nil, false)
	} else {
		err = w.replicaParts(ctx, t, r, eeD.Count, n, func(part Range) (bool, error) {
			var ceRows, eeRows map[string]string
			if err := w.timed(ceDigestMs, func() (err error) { ceRows, err = w.ce.RowDigests(ctx, t, part, snap); return }); err != nil {
				return false, err
			}
			if err := w.timed(eeDigestMs, func() (err error) { eeRows, err = w.ee.RowDigests(ctx, t, part, 0); return }); err != nil {
				return false, err
			}
			var extra, put []string
			for k := range eeRows {
				if _, ok := ceRows[k]; !ok {
					extra = append(extra, k)
				}
			}
			for k, d := range ceRows {
				if eeRows[k] != d {
					put = append(put, k)
				}
			}
			sort.Strings(extra)
			sort.Strings(put)
			// 先删多出来的行。主键按不区分大小写比较时，它们可能与要写入的行是同一个键。
			for start := 0; start < len(extra); start += deleteKeys {
				batch := extra[start:min(start+deleteKeys, len(extra))]
				if err := w.timed(eeWriteMs, func() error { return w.ee.Delete(ctx, t, batch) }); err != nil {
					return false, err
				}
				w.count(func(r *Round) { r.RowsDeleted += int64(len(batch)) })
			}
			for start := 0; start < len(put); start += fetchKeys {
				if err := copyRows(put[start:min(start+fetchKeys, len(put))], true); err != nil {
					return false, err
				}
			}
			return true, nil
		})
	}
	if err != nil {
		return false, err
	}
	return conflict, nil
}
