package mirror

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// measuredReplica 记下引擎一次从副本读回多少行的摘要、一条范围删除涉及多少行。
type measuredReplica struct {
	*memDB
	seen          sync.Mutex
	largestMap    int
	largestDelete int
	rangeDeletes  int
	truncates     int
}

func (m *measuredReplica) RowDigests(ctx context.Context, t *Table, r Range, snap int64, keys ...string) (map[string]string, error) {
	out, err := m.memDB.RowDigests(ctx, t, r, snap, keys...)
	m.seen.Lock()
	m.largestMap = max(m.largestMap, len(out))
	m.seen.Unlock()
	return out, err
}

func (m *measuredReplica) DeleteRange(ctx context.Context, t *Table, r Range) error {
	m.memDB.mu.Lock()
	rows := 0
	if mt := m.memDB.tables[t.ID()]; mt != nil {
		rows = len(mt.keys(r))
	}
	m.memDB.mu.Unlock()
	m.seen.Lock()
	if r.Lo == nil && r.Hi == nil {
		m.truncates++
	} else {
		m.rangeDeletes++
		m.largestDelete = max(m.largestDelete, rows)
	}
	m.seen.Unlock()
	return m.memDB.DeleteRange(ctx, t, r)
}

// measured 把副本换成带计数的一层。四块的量是分段处理的门槛，也是一次读回的上限。
func measured(w *world) (*measuredReplica, int) {
	replica := &measuredReplica{memDB: w.ee}
	w.e.Open = func(context.Context) (Store, Store, error) { return w.ce, replica, nil }
	return replica, 4 * w.e.ChunkRows
}

// 源端的表同名重建后只写回几行，副本还留着原来的全部内容。
func TestRecreatedSourceTableIsRepairedInBoundedParts(t *testing.T) {
	w := newWorld(t)
	replica, limit := measured(w)
	w.fill(w.ce, "app.big", "plain", 1, 5000)
	mustOK(t, w.run(Full))
	w.mustMatch()
	replica.largestMap = 0
	delete(w.ce.tables, "app.big") // 清空或删除后重建：同名、同结构的新表对象
	w.fill(w.ce, "app.big", "plain", 1, 3)
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.RowsDeleted != 4997 {
		t.Fatalf("应删除 4997 行，实际 %d", r.RowsDeleted)
	}
	if replica.largestMap == 0 || replica.largestMap > limit {
		t.Fatalf("一次从副本读回 %d 行的摘要，上限应为 %d", replica.largestMap, limit)
	}
}

// 源端重建后是空表：整张表仍然用一条清空语句，不逐段删除。
func TestRecreatedEmptySourceTableIsStillTruncated(t *testing.T) {
	w := newWorld(t)
	replica, _ := measured(w)
	w.fill(w.ce, "app.big", "plain", 1, 5000)
	mustOK(t, w.run(Full))
	delete(w.ce.tables, "app.big")
	w.ce.create("app", "big", "plain")
	mustOK(t, w.next(Incremental))
	w.mustMatch()
	if replica.truncates != 1 || replica.rangeDeletes != 0 {
		t.Fatalf("整表清空 %d 次，范围删除 %d 次", replica.truncates, replica.rangeDeletes)
	}
}

// 放弃企业版期间的数据后切回：企业版多出来的行都在源端最后一块的范围里。
func TestReplicaTailBeyondSourceIsRemovedInBoundedParts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source int // 源端行数：1050 时最后一块有 50 行，1000 时最后一块是空的
	}{{"最后一块有行", 1050}, {"最后一块为空", 1000}} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t)
			replica, limit := measured(w)
			w.fill(w.ce, "app.big", "plain", 1, tc.source)
			mustOK(t, w.run(Full))
			replica.largestMap, replica.largestDelete, replica.rangeDeletes = 0, 0, 0
			w.fill(w.ee, "app.big", "plain", tc.source+1, tc.source+5000) // 只写在副本上的行
			g, err := LoadGlobal(w.e.Home)
			if err != nil {
				t.Fatal(err)
			}
			g.ServedBusiness = true
			if err := SaveGlobal(w.e.Home, g); err != nil {
				t.Fatal(err)
			}
			r := w.next(Incremental)
			mustOK(t, r)
			w.mustMatch()
			if r.RowsDeleted != 5000 {
				t.Fatalf("应删除 5000 行，实际 %d", r.RowsDeleted)
			}
			if replica.largestMap > limit || replica.largestDelete > limit {
				t.Fatalf("一次读回 %d 行、一条语句删除 %d 行，上限应为 %d", replica.largestMap, replica.largestDelete, limit)
			}
			if tc.source == 1000 && replica.rangeDeletes < 5000/limit {
				t.Fatalf("5000 行只用了 %d 条范围删除", replica.rangeDeletes)
			}
		})
	}
}

// 副本行数没有超过门槛时，做法与原来完全一样：整块一次比较。
func TestOrdinaryRepairStillComparesTheWholeChunkAtOnce(t *testing.T) {
	w := newWorld(t)
	replica, limit := measured(w)
	w.fill(w.ce, "app.t", "plain", 1, 1000)
	mustOK(t, w.run(Full))
	replica.largestMap = 0
	w.ee.put("app.t", "150", "changed-on-replica")
	delete(w.ce.tables["app.t"].rows, "160")
	w.ce.put("app.t", "170", "changed-on-source")
	g, _ := LoadGlobal(w.e.Home)
	g.ServedBusiness = true
	if err := SaveGlobal(w.e.Home, g); err != nil {
		t.Fatal(err)
	}
	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if replica.largestMap != w.e.ChunkRows || replica.largestMap > limit {
		t.Fatalf("一次读回 %d 行，应为整块的 %d 行", replica.largestMap, w.e.ChunkRows)
	}
}

// 切换预览量待修正的数据时同样分段，量出来的行数不变。
func TestFinalBudgetMeasuresALargeReplicaTailInBoundedParts(t *testing.T) {
	w := newWorld(t)
	replica, limit := measured(w)
	w.fill(w.ce, "app.big", "plain", 1, 1050)
	mustOK(t, w.run(Full))
	replica.largestMap = 0
	w.fill(w.ee, "app.big", "plain", 1051, 6050)
	g, err := LoadGlobal(w.e.Home)
	if err != nil {
		t.Fatal(err)
	}
	g.ServedBusiness = true
	g.WriteCost = WriteCost{NSPerRow: 100, NSPerByte: 1}
	if err := SaveGlobal(w.e.Home, g); err != nil {
		t.Fatal(err)
	}
	var logs []string
	w.e.Logf = func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }
	writes := w.ee.writes
	if err := w.e.CheckFinalBudget(context.Background(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if text := strings.Join(logs, "\n"); !strings.Contains(text, "差异 1 块、5000 行") {
		t.Fatalf("待修正的行数不对：%s", text)
	}
	if replica.largestMap == 0 || replica.largestMap > limit {
		t.Fatalf("一次从副本读回 %d 行的摘要，上限应为 %d", replica.largestMap, limit)
	}
	if w.ee.writes != writes || len(w.ee.tables["app.big"].rows) != 6050 {
		t.Fatal("预算测量改动了副本")
	}
}

// 反向同步遇到没有共同基线、行数又远多于企业版的 CE 表：不必把整张表读进内存就能认出它不能覆盖。
func TestUntrackedLargeCETableIsRecognisedInBoundedParts(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.events", "plain", 1, 5000)
	w.fill(w.ee, "app.events", "plain", 1, 50)
	w.ee.schemas["app"] = true
	var logs []string
	r := reverseOf(w, &logs)
	ce := &measuredReplica{memDB: w.ce}
	r.Open = func(context.Context) (Store, Store, error) { return w.ee, ce, nil }
	round := runOn(t, r, Full)
	if round.OK || round.Foreign != 1 || len(w.ce.tables["app.events"].rows) != 5000 {
		t.Fatalf("没有基线的 CE 表被改动或没有被认出：%+v", round)
	}
	if ce.largestMap == 0 || ce.largestMap > 4*r.ChunkRows || ce.rangeDeletes+ce.truncates != 0 {
		t.Fatalf("一次从 CE 读回 %d 行的摘要，上限应为 %d", ce.largestMap, 4*r.ChunkRows)
	}
}

// 边界取好后企业版的尾段增长到 5000 行。先按 CE 已有主键证明归属，
// 再允许按新的源端行数拆块。最后一批中出现不同的 CE 行也必须阻止写入。
func TestUntrackedCETailProbesOnlyExistingKeysBeforeResplit(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		w := newWorld(t)
		w.fill(w.ee, "app.tail", "plain", 101, 5100)
		w.fill(w.ce, "app.tail", "plain", 101, 701)
		if foreign {
			w.ce.put("app.tail", "701", "CE 专有")
		}
		var logs []string
		e := reverseOf(w, &logs)
		src := &measuredReplica{memDB: w.ee}
		tb := &Table{Schema: "app", Name: "tail", Columns: w.ee.defs["plain"].cols}
		st := &TableState{Schema: "app", Name: "tail", UnknownCE: true, Chunks: []Chunk{
			{Hi: ptr("100")}, {sized: true, need: needExact},
		}}
		rs := &runState{e: e, g: &Global{}, mode: Full, round: &Round{}}
		worker := worker{runState: rs, ce: src, ee: w.ce}
		split, err := worker.chunk(context.Background(), &item{t: tb, replicaTable: tb, st: st}, 1, 1000, true)
		if split == foreign || (err != nil) != foreign || src.largestMap != fetchKeys || w.ce.writes != 0 {
			t.Fatalf("foreign=%t split=%t 最大源端摘要数=%d 写入=%d err=%v", foreign, split, src.largestMap, w.ce.writes, err)
		}
	}
}
