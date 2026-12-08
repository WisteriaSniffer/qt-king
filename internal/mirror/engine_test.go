package mirror

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type world struct {
	t      *testing.T
	clock  *fakeClock
	ce, ee *memDB
	e      *Engine
}

func newWorld(t *testing.T) *world {
	clock := &fakeClock{t: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	defs := map[string]*memTable{}
	define(defs, "plain", -1, "id:int", "name:varchar")
	define(defs, "plain2", -1, "id:int", "name:varchar", "note:varchar")
	define(defs, "named", -1, "code:char", "v:varchar")
	define(defs, "blob", -1, "id:int", "body:longblob")
	define(defs, "uniq", 1, "id:int", "code:varchar")
	define(defs, "drift", -1, "id:int", "name:varchar")
	define(defs, "unsupported", -1, "id:int", "name:varchar")
	ce, ee := newMem(clock, defs), newMem(clock, defs)
	ce.schemas["app"] = true
	w := &world{t: t, clock: clock, ce: ce, ee: ee}
	w.e = &Engine{Home: t.TempDir(), Scope: Scope{CE: "4.2.0.0/qt", EE: "4.2.5.7/csqt", Schemas: []string{"app"}},
		Open:      func(context.Context) (Store, Store, error) { return ce, ee, nil },
		ChunkRows: 100, Workers: 2, Interval: 10 * time.Minute, VerifyPeriod: 24 * time.Hour, Now: clock.Now}
	return w
}

func (w *world) fill(db *memDB, id, def string, from, to int) {
	if db.tables[id] == nil {
		schema, name, _ := strings.Cut(id, ".")
		db.create(schema, name, def)
	}
	for i := from; i <= to; i++ {
		db.put(id, fmt.Sprint(i), fmt.Sprintf("v%d", i))
	}
}

func (w *world) run(mode Mode) *Round {
	w.t.Helper()
	r, err := w.e.Run(context.Background(), mode)
	if err != nil {
		w.t.Fatalf("这一轮没有开始：%v", err)
	}
	return r
}

// next 把时钟拨到下一个间隔再跑一轮。
func (w *world) next(mode Mode) *Round {
	w.t.Helper()
	w.clock.Advance(w.e.Interval)
	return w.run(mode)
}

func (w *world) mustMatch() {
	w.t.Helper()
	if diff := same(w.ce, w.ee); diff != "" {
		w.t.Fatalf("两端不一致：%s", diff)
	}
}

func (w *world) ready() *Readiness {
	w.t.Helper()
	r, err := Assess(w.e.Home, w.e.Scope, w.e.VerifyPeriod, 30*time.Minute, w.clock.Now())
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

func mustOK(t *testing.T, r *Round) {
	t.Helper()
	if !r.OK {
		t.Fatalf("这一轮没有成功：%+v", r)
	}
}

func TestDeploymentProgressIdentifiesRoundDirectionAndNewWork(t *testing.T) {
	var lines []string
	e := &Engine{Reverse: true, Logf: func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	}}
	rs := runState{e: e, round: &Round{ID: "r1"}, mode: Full}
	rs.progress()
	rs.progress()
	rs.lastProgress = time.Now().Add(-checkpointInterval)
	rs.progress()
	if got := strings.Join(lines, "\n"); got != "同步进度 反向 r1 1\n同步进度 反向 r1 2" {
		t.Fatal(got)
	}
}

func TestFullLoadThenIncremental(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 1050)
	w.ce.create("app", "t2", "named")
	for _, k := range []string{"alpha", "Beta", "gamma"} {
		w.ce.put("app.t2", k, "x")
	}
	w.ce.create("app", "t3", "blob")
	w.ce.put("app.t3", "1", strings.Repeat("a", 4096))
	w.ce.put("app.t3", "2", "\x00NULL")

	r := w.run(Full)
	mustOK(t, r)
	w.mustMatch()
	if r.Created != 3 || r.RowsWritten != 1055 || r.Chunks < 11 {
		t.Fatalf("全量写入的计量不对：%+v", r)
	}
	if got := w.ready(); !got.Ready {
		t.Fatalf("全量写入后应当可以切换：%v", got.Reasons)
	}

	w.ce.put("app.t1", "500", "changed")
	delete(w.ce.tables["app.t1"].rows, "7")
	w.fill(w.ce, "app.t1", "plain", 1051, 1060)
	r = w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.RowsWritten != 11 || r.RowsDeleted != 1 || r.Unchanged == 0 || r.Repaired != 3 {
		t.Fatalf("增量只应处理变化的行：%+v", r)
	}

	r = w.next(Incremental)
	mustOK(t, r)
	if r.RowsWritten != 0 || r.RowsDeleted != 0 || r.Repaired != 0 {
		t.Fatalf("没有变化时不应写入：%+v", r)
	}
}

func TestIncrementalNeedsBaseline(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 10)
	if _, err := w.e.Run(context.Background(), Incremental); err == nil || !strings.Contains(err.Error(), "sync full") {
		t.Fatalf("没有基线时增量应当拒绝：%v", err)
	}
}

func TestIncrementalRechecksRecreatedReplica(t *testing.T) {
	w := newWorld(t)
	w.e.VerifyPeriod = 0 // The rotating audit must not hide a stale binding.
	w.fill(w.ce, "app.log", "plain", 1, 350)
	mustOK(t, w.run(Full))
	w.ee.create("app", "log", "plain")
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.RowsWritten != 350 || r.Verified != r.Chunks {
		t.Fatalf("new replica reused the previous object's chunks: %+v", r)
	}
}

func TestReplicaIsRestoredAfterEnterprisePeriod(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 350)
	mustOK(t, w.run(Full))

	// 企业版承载业务期间：删了一行、加了一行、改了一行、轮转出一张表。CE 没有任何变化。
	delete(w.ee.tables["app.t1"].rows, "20")
	w.ee.put("app.t1", "9001", "written on enterprise")
	w.ee.put("app.t1", "130", "edited on enterprise")
	w.fill(w.ee, "app.t1_2026_12_05", "plain", 1, 5)
	g, _ := LoadGlobal(w.e.Home)
	g.ServedBusiness = true
	SaveGlobal(w.e.Home, g)
	if w.ready().Ready {
		t.Fatal("企业版承载过业务后，重建基线之前不应可切换")
	}

	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Dropped != 1 || r.Light != 0 || r.Verified != r.Chunks {
		t.Fatalf("切回后应当对全部块精确核对：%+v", r)
	}
	g, _ = LoadGlobal(w.e.Home)
	if g.Epoch.Reason != "企业版承载过业务" || g.ServedBusiness {
		t.Fatalf("基线没有按预期重建：%+v", g.Epoch)
	}
	if got := w.ready(); !got.Ready {
		t.Fatalf("重建后应当可以切换：%v", got.Reasons)
	}
}

func TestForeignWriteInvalidatesBaseline(t *testing.T) {
	w := newWorld(t)
	w.e.VerifyPeriod = w.e.Interval // 每轮都把全部块精确核对一遍
	w.fill(w.ce, "app.t1", "plain", 1, 250)
	mustOK(t, w.run(Full))

	w.ee.put("app.t1", "42", "someone else wrote this")
	r := w.next(Incremental)
	w.mustMatch()
	if r.Foreign != 1 || r.Repaired != 1 {
		t.Fatalf("应当发现并修正工具之外的写入：%+v", r)
	}
	g, _ := LoadGlobal(w.e.Home)
	if !strings.Contains(g.Epoch.Reason, "工具之外") {
		t.Fatalf("基线应当作废：%+v", g.Epoch)
	}
	if w.ready().Ready {
		t.Fatal("基线作废后不应可切换")
	}
	mustOK(t, w.next(Incremental))
	if got := w.ready(); !got.Ready {
		t.Fatalf("重新核对后应当可以切换：%v", got.Reasons)
	}
}

func TestExactRotationCatchesWhatLightMisses(t *testing.T) {
	w := newWorld(t)
	w.e.Workers = 1
	w.fill(w.ce, "app.a", "plain", 1, 3) // 每轮轮到精确核对的名额只有一块，先落在这张表上
	w.ce.create("app", "t3", "blob")
	w.ce.put("app.t3", "1", "aaaa")
	mustOK(t, w.run(Full))

	w.ce.put("app.t3", "1", "bbbb") // 长度不变，轻量检查看不出来
	if r := w.next(Incremental); r.Repaired != 0 || r.Unchanged != 1 {
		t.Fatalf("这个变化不应被轻量检查发现：%+v", r)
	}
	w.e.VerifyPeriod = w.e.Interval
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Missed != 1 || r.Repaired != 1 || r.Foreign != 0 {
		t.Fatalf("精确核对应当发现并修正：%+v", r)
	}
}

func TestRenameOnSourceIsFollowedWithoutRecopy(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.log", "plain", 1, 300)
	mustOK(t, w.run(Full))

	// 夜间轮转：旧表改名，再建一张同名的新表。
	w.ce.tables["app.log_2026_12_04"] = w.ce.tables["app.log"]
	delete(w.ce.tables, "app.log")
	w.fill(w.ce, "app.log", "plain", 1, 2)

	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Renamed != 1 || r.Created != 1 || r.RowsWritten != 2 {
		t.Fatalf("改名的表不应重传：%+v", r)
	}
	if !strings.Contains(strings.Join(w.ee.ran, "\n"), "RENAME TABLE `app`.`log` TO `app`.`log_2026_12_04`") {
		t.Fatalf("企业版上没有执行改名：%v", w.ee.ran)
	}
}

func TestUniqueConflictAcrossChunksIsResolved(t *testing.T) {
	w := newWorld(t)
	w.ce.create("app", "u", "uniq")
	for i := 1; i <= 250; i++ {
		w.ce.put("app.u", fmt.Sprint(i), fmt.Sprintf("code-%d", i))
	}
	mustOK(t, w.run(Full))

	// 两行互换唯一列的值，它们在不同的块里：先处理的那一块写入时一定冲突。
	w.ce.put("app.u", "10", "code-210")
	w.ce.put("app.u", "210", "code-10")
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Conflicts == 0 {
		t.Fatalf("这个场景应当经过冲突处理：%+v", r)
	}
}

func TestConflictCleanupWaitsForWholeTableAndCanRetry(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.u", "uniq", 1, 1000)
	mustOK(t, w.run(Full))
	for i := 1; i <= 1000; i++ {
		w.ce.put("app.u", fmt.Sprint(i), fmt.Sprintf("v%d", 1+(i-1+500)%1000))
	}
	initial := w.ee.writes
	w.ee.fail = func(op string) error {
		if op == "write" && w.ee.writes == initial+3 {
			return errors.New("第一遍中断")
		}
		return nil
	}
	partial := w.next(Full)
	if partial.OK || partial.Conflicts < 2 || len(w.ee.tables["app.u"].rows) != 1000 {
		t.Fatalf("第一遍失败前清理了冲突行：%+v", partial)
	}
	w.ee.fail = nil
	completed := w.next(Full)
	mustOK(t, completed)
	w.mustMatch()
	if completed.Conflicts != 10 || completed.RowsWritten != 1000 {
		t.Fatalf("重试没有修复全部十块：%+v", completed)
	}
}

func TestConflictSpoolPreservesBinaryKeysInBoundedBatches(t *testing.T) {
	var spool conflictKeys
	defer spool.close()
	rows := make([][][]byte, 2*deleteKeys+23)
	for i := range rows {
		rows[i] = [][]byte{{0, 0xff, byte(i >> 8), byte(i)}}
	}
	if err := spool.add(t.TempDir(), 0, rows); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(spool.file.Name()); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("冲突临时文件应在打开后立即取消目录项", err)
	}
	seen := 0
	err := spool.each(context.Background(), func(keys []string) error {
		if len(keys) == 0 || len(keys) > deleteKeys {
			t.Fatalf("一次回放了 %d 个键", len(keys))
		}
		for _, k := range keys {
			if k != string(rows[seen][0]) {
				t.Fatal("二进制键发生变化", seen)
			}
			seen++
		}
		return nil
	})
	if err != nil || seen != len(rows) {
		t.Fatal("回放数量", seen, err)
	}
}

func TestMassDropNeedsConfirmation(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 5)
	for i := 0; i < 12; i++ {
		w.fill(w.ee, fmt.Sprintf("app.old%d", i), "plain", 1, 1)
	}
	r := w.run(Full)
	if r.OK || len(w.ee.tables) != 12 || !strings.Contains(strings.Join(r.Problems, ""), "--allow-drops") {
		t.Fatalf("大量删表应当先停下来：%+v", r)
	}
	w.e.AllowDrops = true
	mustOK(t, w.next(Full))
	w.mustMatch()
}

func TestEmptySourceCatalogChangesNothing(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 50)
	mustOK(t, w.run(Full))
	saved := w.ce.tables
	w.ce.tables = map[string]*memTable{}
	r := w.next(Incremental)
	if r.OK || len(w.ee.tables) != 1 || len(w.ee.tables["app.t1"].rows) != 50 {
		t.Fatalf("CE 的清单为空时不应删除任何东西：%+v", r)
	}
	if w.ready().Ready {
		t.Fatal("失败的一轮之后不应可切换")
	}
	w.ce.tables = saved
	mustOK(t, w.next(Incremental))
}

func TestDefinitionChangeRebuildsTable(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 120)
	mustOK(t, w.run(Full))
	delete(w.ce.tables, "app.t1")
	w.ce.create("app", "t1", "plain2")
	w.ce.put("app.t1", "1", "a", "note")
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Rebuilt != 1 || len(w.ee.tables["app.t1"].cols) != 3 {
		t.Fatalf("定义变化的表应当重建：%+v", r)
	}
}

func TestStructureDriftIsNotRebuiltForever(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "drift", 1, 5)
	creates := func() int { return strings.Count(strings.Join(w.ee.ran, "\n"), "CREATE TABLE") }
	if r := w.run(Full); r.OK || creates() != 1 {
		t.Fatalf("建表后结构仍不一致应当算失败：%+v", r)
	}
	if r := w.next(Full); r.OK || creates() != 1 || r.Skipped != 1 {
		t.Fatalf("不应反复删表重建：%+v，建表 %d 次", r, creates())
	}
	if got := w.ready(); got.Ready || len(got.Failures) != 1 {
		t.Fatalf("有无法同步的表时不应可切换：%+v", got)
	}
}

func TestUnsupportedTableBlocksReadiness(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 5)
	w.fill(w.ce, "app.nokey", "unsupported", 1, 5)
	r := w.run(Full)
	if r.Skipped != 1 || w.ee.tables["app.nokey"] != nil {
		t.Fatalf("没有主键的表不同步：%+v", r)
	}
	if got := w.ready(); got.Ready {
		t.Fatal("有表没有同步时不应可切换")
	}
}

func TestPlanWritesNothing(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 50)
	w.fill(w.ce, "app.t2", "plain", 1, 50)
	w.fill(w.ee, "app.t2", "plain", 1, 40)
	w.fill(w.ee, "app.gone", "plain", 1, 3)
	r := w.run(Plan)
	if r.Created != 1 || r.Dropped != 1 || r.Differ != 1 {
		t.Fatalf("只读比对的结论不对：%+v", r)
	}
	if len(w.ee.ran) != 0 || w.ee.writes != 0 || len(w.ee.tables["app.t2"].rows) != 40 {
		t.Fatal("只读比对改动了企业版")
	}
	if files, _ := filepath.Glob(filepath.Join(w.e.Home, "*", "*")); len(files) != 0 {
		t.Fatalf("只读比对写了状态文件：%v", files)
	}
}

func TestGuardBlocksTheRound(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 5)
	w.e.Guard = func(context.Context) error { return errors.New("青藤的配置没有指向 CE") }
	if _, err := w.e.Run(context.Background(), Full); err == nil || len(w.ee.ran) != 0 {
		t.Fatalf("保险没有通过时不应执行：%v", err)
	}
	if _, err := os.Stat(filepath.Join(w.e.Home, "state")); !os.IsNotExist(err) {
		t.Fatal("保险没有通过时不应写状态")
	}
}

func TestFailedChunkIsRetriedNextRound(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 450)
	w.ee.fail = func(op string) error {
		if op == "write" && w.ee.writes == 3 {
			return errors.New("connection lost")
		}
		return nil
	}
	r := w.run(Full)
	if r.OK || r.Failed == 0 {
		t.Fatalf("写入失败的一轮不应算成功：%+v", r)
	}
	if got := w.ready(); got.Ready || len(got.Failures) == 0 {
		t.Fatalf("有失败的块时不应可切换：%+v", got)
	}
	w.ee.fail = nil
	mustOK(t, w.next(Incremental))
	w.mustMatch()
	if got := w.ready(); !got.Ready {
		t.Fatalf("重试成功后应当可以切换：%v", got.Reasons)
	}
}

func TestEmptiedSourceTableEmptiesReplica(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 230)
	mustOK(t, w.run(Full))
	w.ce.tables["app.t1"].rows = map[string][][]byte{}
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.RowsDeleted != 230 {
		t.Fatalf("清空的表应当在企业版上同样清空：%+v", r)
	}
}

func TestExactVerificationRotatesThroughAllChunks(t *testing.T) {
	w := newWorld(t)
	w.e.VerifyPeriod = 3 * w.e.Interval
	w.fill(w.ce, "app.t1", "plain", 1, 1150) // 12 块
	mustOK(t, w.run(Full))
	st, _ := LoadTables(w.e.Home)
	baseline := st["app.t1"].Chunks[0].Verified
	for i := 0; i < 3; i++ {
		r := w.next(Incremental)
		mustOK(t, r)
		if r.Verified != 4 || r.RowsWritten != 0 {
			t.Fatalf("12 块、3 轮一个周期，每轮应当精确核对 4 块：%+v", r)
		}
	}
	st, _ = LoadTables(w.e.Home)
	for i, c := range st["app.t1"].Chunks {
		if c.Verified <= baseline {
			t.Fatalf("一个周期过后第 %d 块还没有重新核对", i+1)
		}
	}
}

func TestReadinessExpires(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 50)
	mustOK(t, w.run(Full))
	w.clock.Advance(31 * time.Minute)
	if got := w.ready(); got.Ready || !strings.Contains(strings.Join(got.Reasons, ""), "允许的落后") {
		t.Fatalf("最近一轮太旧时不应可切换：%+v", got.Reasons)
	}
	mustOK(t, w.run(Incremental))
	if err := Invalidate(w.e.Home, "已切回 CE", w.clock.Now()); err != nil {
		t.Fatal(err)
	}
	if got := w.ready(); got.Ready || got.Unverified != got.Chunks {
		t.Fatalf("作废基线后全部块都应当待核对：%+v", got)
	}
}

func TestSourceChangesDuringCopyAreCaughtLater(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 80)
	mustOK(t, w.run(Full))
	w.ce.put("app.t1", "5", "first change")
	once := false
	w.ce.onRows = func(*Table, Range) {
		if !once {
			once = true
			w.ce.put("app.t1", "5", "changed again while copying") // 内存库没有历史时点：读到的行比摘要新，复核必然不一致
		}
	}
	if r := w.next(Incremental); r.OK {
		t.Fatalf("复核不一致的块不能记为成功：%+v", r)
	}
	w.ce.onRows = nil
	mustOK(t, w.next(Incremental))
	w.mustMatch()
}

// The two stores model a row committed between the last online snapshot and writer drain.
type historicalSource struct {
	Store
	old Store
}

func (s historicalSource) at(snap int64) Store {
	if snap != 0 {
		return s.old
	}
	return s.Store
}
func (s historicalSource) Digest(ctx context.Context, t *Table, r Range, snap int64, exact bool) (Digest, error) {
	return s.at(snap).Digest(ctx, t, r, snap, exact)
}
func (s historicalSource) Rows(ctx context.Context, t *Table, r Range, keys []string, snap int64, fn func([][]byte) error) error {
	return s.at(snap).Rows(ctx, t, r, keys, snap, fn)
}
func (s historicalSource) RowDigests(ctx context.Context, t *Table, r Range, snap int64, keys ...string) (map[string]string, error) {
	return s.at(snap).RowDigests(ctx, t, r, snap, keys...)
}
func (s historicalSource) Split(ctx context.Context, t *Table, r Range, snap int64, n int) (*string, error) {
	return s.at(snap).Split(ctx, t, r, snap, n)
}

func TestFinalRoundIncludesLastCommitAndChecksEveryChunk(t *testing.T) {
	w := newWorld(t)
	old := newMem(w.clock, w.ce.defs)
	w.fill(old, "app.t", "plain", 1, 249)
	w.fill(w.ce, "app.t", "plain", 1, 250)
	w.e.Open = func(context.Context) (Store, Store, error) { return historicalSource{Store: w.ce, old: old}, w.ee, nil }
	online := w.run(Full)
	mustOK(t, online)
	if len(w.ee.tables["app.t"].rows) != 249 {
		t.Fatal("online round should use the prior snapshot")
	}
	final := w.run(Final)
	mustOK(t, final)
	w.mustMatch()
	if final.ID == online.ID || final.RowsWritten != 1 || final.Verified != final.Chunks || !w.ready().Ready {
		t.Fatalf("invalid final evidence: %+v", final)
	}
}

func TestReadinessUsesCurrentScopeAndOldestCoverage(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t", "plain", 1, 250)
	mustOK(t, w.run(Full))
	tables, err := LoadTables(w.e.Home)
	if err != nil {
		t.Fatal(err)
	}
	st := tables["app.t"]
	// Advance the clock instead of backdating verification before the baseline.
	w.clock.Advance(40 * time.Minute)
	st.Chunks[0].AsOf = st.Chunks[0].Verified
	for i := 1; i < len(st.Chunks); i++ {
		st.Chunks[i].AsOf = w.clock.Now().UnixNano()
	}
	if err := saveTable(w.e.Home, st); err != nil {
		t.Fatal(err)
	}
	g, _ := LoadGlobal(w.e.Home)
	g.Last.End = w.clock.Now().Format(time.RFC3339Nano)
	if err := SaveGlobal(w.e.Home, g); err != nil {
		t.Fatal(err)
	}
	if got := w.ready(); got.Ready || !strings.Contains(strings.Join(got.Reasons, ""), "最久一块") {
		t.Fatalf("stale block accepted: %+v", got)
	}
	w.e.MaxLag = 30 * time.Minute
	mustOK(t, w.run(Incremental))
	if !w.ready().Ready {
		t.Fatal("scheduler did not refresh stale ranges")
	}
	w.e.Scope.EE = "a different EE endpoint"
	if w.ready().Ready {
		t.Fatal("new target reused the old baseline")
	}
	if _, err := w.e.Run(context.Background(), Incremental); err == nil {
		t.Fatal("incremental accepted a changed scope")
	}
	mustOK(t, w.run(Full))
	if !w.ready().Ready {
		t.Fatal("explicit full did not rebuild the new baseline")
	}
	w.e.Scope.NamespaceUID = "another namespace"
	if w.ready().Ready {
		t.Fatal("new cluster reused the old baseline")
	}
}

func TestInvisibleSchemaPreventsAllTargetWrites(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t", "plain", 1, 1)
	w.e.Scope.Schemas = []string{"app", "missing"}
	r := w.run(Full)
	if r.OK || len(w.ee.ran) != 0 {
		t.Fatalf("partial inventory produced target DDL: %q %+v", w.ee.ran, r)
	}
}

func TestRoundRecordsLatencyToBothSides(t *testing.T) {
	w := newWorld(t)
	w.ce.rtt, w.ee.rtt = 1500*time.Microsecond, 33*time.Millisecond
	w.fill(w.ce, "app.t1", "plain", 1, 5)
	r := w.run(Full)
	mustOK(t, r)
	if r.CERoundTripMs != 1.5 || r.EERoundTripMs != 33 {
		t.Fatalf("每一轮应当记下到两端的语句往返耗时：%v %v", r.CERoundTripMs, r.EERoundTripMs)
	}
	g, _ := LoadGlobal(w.e.Home)
	if g.Last == nil || g.Last.EERoundTripMs != 33 {
		t.Fatal("耗时应当随这一轮的记录保存下来")
	}
}

func TestPublicationAuditUsesCurrentReadsAndNeverRepairsOrAdvancesState(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t", "blob", 1, 20)
	mustOK(t, w.run(Full))
	last := w.run(Final)
	mustOK(t, last)
	old := newMem(w.clock, w.ce.defs)
	w.fill(old, "app.t", "blob", 1, 20)
	w.e.Open = func(context.Context) (Store, Store, error) { return historicalSource{Store: w.ce, old: old}, w.ee, nil }
	w.ce.put("app.t", "1", "XX") // same length as the old value v1
	r := w.run(Audit)
	if r.OK || r.Differ == 0 || r.RowsDeleted+r.RowsWritten != 0 || string(w.ee.tables["app.t"].rows["1"][1]) != "v1" {
		t.Fatalf("audit missed or repaired a late write: %+v", r)
	}
	g, err := LoadGlobal(w.e.Home)
	if err != nil || g.Last.ID != last.ID {
		t.Fatalf("audit replaced the final round: %v", err)
	}
	w.ce.put("app.t", "1", "v1")
	w.fill(w.ee, "app.extra", "plain", 1, 1)
	r = w.run(Audit)
	if r.OK || r.Dropped != 1 || w.ee.tables["app.extra"] == nil {
		t.Fatal("audit accepted or removed an extra table")
	}
	delete(w.ee.tables, "app.extra")
	mustOK(t, w.run(Audit))
}
