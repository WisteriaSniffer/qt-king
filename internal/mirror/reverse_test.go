package mirror

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// reverseOf 造出方向对调的引擎：源是企业版，副本是 CE，状态放在另一个目录。
func reverseOf(w *world, logs *[]string) *Engine {
	return &Engine{Home: w.t.TempDir(), Scope: w.e.Scope, Reverse: true,
		Open:      func(context.Context) (Store, Store, error) { return w.ee, w.ce, nil },
		ChunkRows: w.e.ChunkRows, Workers: w.e.Workers, Interval: w.e.Interval, VerifyPeriod: w.e.VerifyPeriod, Now: w.clock.Now,
		Logf: func(format string, args ...any) { *logs = append(*logs, fmt.Sprintf(format, args...)) }}
}

func runOn(t *testing.T, e *Engine, mode Mode) *Round {
	t.Helper()
	r, err := e.Run(context.Background(), mode)
	if err != nil {
		t.Fatalf("这一轮没有开始：%v", err)
	}
	return r
}

func TestReverseReplacementMustProveItsCEBaseline(t *testing.T) {
	for _, replace := range []string{"CE", "source", "lost CE identity", "both definitions"} {
		t.Run(replace, func(t *testing.T) {
			w := newWorld(t)
			w.fill(w.ce, "app.log", "plain", 1, 2)
			mustOK(t, w.run(Full))
			var logs []string
			rev := reverseOf(w, &logs)
			rev.VerifyPeriod = 0
			mustOK(t, runOn(t, rev, Full))
			switch replace {
			case "CE":
				w.ce.create("app", "log", "plain")
				w.fill(w.ce, "app.log", "plain", 1, 2)
			case "source":
				w.ee.create("app", "log", "plain")
				w.fill(w.ee, "app.log", "plain", 1, 2)
			case "lost CE identity":
				w.ce.noIDs = true
			case "both definitions":
				// A shared definition change can preserve both table IDs and row bytes.
				for _, side := range []*memDB{w.ce, w.ee} {
					old := side.tables["app.log"].id
					side.create("app", "log", "drift").id = old
					w.fill(side, "app.log", "drift", 1, 2)
				}
			}
			delete(w.ee.tables["app.log"].rows, "2")
			for _, mode := range []Mode{Incremental, Final} {
				r := runOn(t, rev, mode)
				_, kept := w.ce.tables["app.log"].rows["2"]
				if replace == "source" {
					mustOK(t, r)
					if kept {
						t.Fatal("source-only replacement lost the valid CE baseline")
					}
				} else if r.OK || !kept {
					t.Fatalf("%s reused a CE baseline after %s: %+v", mode, replace, r)
				}
			}
		})
	}
}

func TestReverseRoundsWriteEnterpriseChangesBackToCE(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 350)
	w.fill(w.ce, "app.log", "plain", 1, 120)
	w.fill(w.ce, "app.old_2026_11_04", "plain", 1, 3)
	mustOK(t, w.run(Full))
	forward, _ := LoadGlobal(w.e.Home)

	// 切到企业版完成：反向基线从头建。第一轮把全部块精确核对一遍，两端相同，什么都不写。
	var logs []string
	rev := reverseOf(w, &logs)
	if err := Reset(rev.Home); err != nil {
		t.Fatal(err)
	}
	if got, _ := AssessReverse(rev.Home, rev.Scope, rev.VerifyPeriod, 30*time.Minute, w.clock.Now()); got.Ready || !strings.Contains(strings.Join(got.Reasons, "；"), "切到企业版之后还没有完成第一轮核对") {
		t.Fatalf("反向基线还没建时不应可切回：%v", got.Reasons)
	}
	r := runOn(t, rev, Incremental)
	mustOK(t, r)
	if !r.Reverse || r.Mode != Full.String() || r.Verified != r.Chunks || r.RowsWritten+r.RowsDeleted != 0 {
		t.Fatalf("反向的第一轮应当是全量核对，并且不写任何东西：%+v", r)
	}

	// 青藤在企业版上运行：删一行、加一行、改一行；夜间轮转把 log 改名并新建；清理任务删掉到期的归档表。
	delete(w.ee.tables["app.t1"].rows, "20")
	w.ee.put("app.t1", "9001", "written on enterprise")
	w.ee.put("app.t1", "130", "edited on enterprise")
	w.ee.tables["app.log_2026_12_06"] = w.ee.tables["app.log"]
	delete(w.ee.tables, "app.log")
	w.fill(w.ee, "app.log", "plain", 1, 2)
	delete(w.ee.tables, "app.old_2026_11_04")

	w.clock.Advance(rev.Interval)
	r = runOn(t, rev, Incremental)
	mustOK(t, r)
	if diff := same(w.ee, w.ce); diff != "" {
		t.Fatalf("CE 没有追上企业版：%s", diff)
	}
	if !r.Reverse || r.Mode != Incremental.String() || r.Renamed != 1 || r.Created != 1 || r.Dropped != 1 || r.RowsDeleted != 1 {
		t.Fatalf("反向的增量轮次计量不对：%+v", r)
	}
	ran := strings.Join(w.ce.ran, "\n")
	for _, want := range []string{"RENAME TABLE `app`.`log` TO `app`.`log_2026_12_06`", "DROP TABLE `app`.`old_2026_11_04`"} {
		if !strings.Contains(ran, want) {
			t.Errorf("CE 上没有执行 %s：%v", want, w.ce.ran)
		}
	}
	said := strings.Join(logs, "\n")
	for _, want := range []string{"表 app.log 在企业版上改名为 log_2026_12_06，CE 同样改名", "CE 上删除企业版没有的表 app.old_2026_11_04", "基线作废，全部数据将重新精确核对。原因：切到企业版后的第一轮核对"} {
		if !strings.Contains(said, want) {
			t.Errorf("日志里缺少：%s\n%s", want, said)
		}
	}
	if got, _ := AssessReverse(rev.Home, rev.Scope, rev.VerifyPeriod, 30*time.Minute, w.clock.Now()); !got.Ready {
		t.Fatalf("CE 追上之后应当可以安排切回：%v", got.Reasons)
	}

	// 切回停服之后的最终一轮：企业版上最后提交的一行也要写回 CE，每一块都精确核对。
	w.ee.put("app.t1", "9002", "last commit before the stop")
	w.clock.Advance(time.Minute)
	r = runOn(t, rev, Final)
	mustOK(t, r)
	if diff := same(w.ee, w.ce); diff != "" || r.Verified != r.Chunks || r.RowsWritten != 1 {
		t.Fatalf("最终一轮之后 CE 应当与企业版完全相同：%s %+v", diff, r)
	}

	// 下一次切到企业版时清掉上一段留下的反向状态，第一轮又是全量核对。
	if err := Reset(rev.Home); err != nil {
		t.Fatal(err)
	}
	w.clock.Advance(rev.Interval)
	if r = runOn(t, rev, Incremental); !r.OK || r.Mode != Full.String() || r.Light != 0 || r.Verified != r.Chunks {
		t.Fatalf("清掉状态后的第一轮应当全量核对：%+v", r)
	}

	// 反向的状态另放一处，正向的基线记录没有被动过。
	after, _ := LoadGlobal(w.e.Home)
	if after.Last.ID != forward.Last.ID || after.Epoch != forward.Epoch {
		t.Fatalf("反向同步改动了正向的状态：%+v", after)
	}
}

func TestReverseRoundRecordsTimingsBySide(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 50)
	mustOK(t, w.run(Full))
	w.ce.rtt, w.ee.rtt = 2*time.Millisecond, 7*time.Millisecond
	var logs []string
	rev := reverseOf(w, &logs)
	r := runOn(t, rev, Full)
	mustOK(t, r)
	// 往返耗时按“哪一端”记，不按“源和副本”记。
	if r.CERoundTripMs != 2 || r.EERoundTripMs != 7 || r.CEReadMs != 0 || r.EEWriteMs != 0 {
		t.Fatalf("反向轮次的耗时没有按两端对调：%+v", r)
	}
}

func TestReverseCleanupOfArchivesCreatedDuringTheCutover(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.monitor", "plain", 1, 2)
	archives := []string{"monitor_2026_11_04", "monitor_2026_11_05", "monitor_2026_11_06"}
	w.ce.create("app", archives[0], "plain")
	mustOK(t, w.run(Full))
	var logs []string
	rev := reverseOf(w, &logs)
	mustOK(t, runOn(t, rev, Incremental))
	for _, table := range archives[1:] {
		w.ee.create("app", table, "plain")
	}
	r := runOn(t, rev, Incremental)
	mustOK(t, r)
	if r.Created != 2 || same(w.ee, w.ce) != "" {
		t.Fatal("both new empty archives must exist on CE before testing deletion")
	}
	for _, table := range archives {
		delete(w.ee.tables, "app."+table)
	}
	r = runOn(t, rev, Incremental)
	mustOK(t, r)
	if r.Dropped != len(archives) || same(w.ee, w.ce) != "" || len(w.ce.tables["app.monitor"].rows) != 2 {
		t.Fatalf("source cleanup did not propagate independently of table creation: %+v", r)
	}
	r = runOn(t, rev, Final)
	mustOK(t, r)
	if r.Dropped != 0 || r.Verified != r.Chunks || r.Tables != 1 {
		t.Fatalf("final round after cleanup: %+v", r)
	}
}

func TestReverseUsesThePortableDefinition(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 5)
	mustOK(t, w.run(Full))
	var logs []string
	rev := reverseOf(w, &logs)
	var seen []string
	rev.Portable = func(ddl string) (string, error) {
		seen = append(seen, ddl)
		if strings.Contains(ddl, "`bad`") {
			return "", fmt.Errorf("表选项里有认不出来的写法")
		}
		return ddl, nil
	}
	mustOK(t, runOn(t, rev, Full))
	w.fill(w.ee, "app.fresh", "plain", 1, 4)
	w.fill(w.ee, "app.bad", "plain", 1, 4)
	w.clock.Advance(rev.Interval)
	before, err := LoadGlobal(rev.Home)
	if err != nil {
		t.Fatal(err)
	}
	plan := runOn(t, rev, Plan)
	after, err := LoadGlobal(rev.Home)
	if err != nil || after.Last.ID != before.Last.ID || plan.OK || plan.Created != 1 || plan.Skipped != 1 ||
		len(seen) != 2 || w.ce.tables["app.fresh"] != nil || w.ce.tables["app.bad"] != nil {
		t.Fatalf("read-only plan did not validate both definitions: %+v %v", plan, err)
	}
	seen = nil
	r := runOn(t, rev, Incremental)
	if r.OK || r.Skipped != 1 || len(seen) != 2 {
		t.Fatalf("改写不了的表应当跳过并让这一轮失败：%+v %v", r, seen)
	}
	if w.ce.tables["app.fresh"] == nil || len(w.ce.tables["app.fresh"].rows) != 4 || w.ce.tables["app.bad"] != nil {
		t.Fatalf("能改写的表应当照常建出来并写入，改写不了的不建")
	}
	if !strings.Contains(strings.Join(r.Problems, "；"), "app.bad 无法同步：表选项里有认不出来的写法") {
		t.Fatalf("问题里应当指出是哪张表：%v", r.Problems)
	}
}

func TestReversePlanChecksTheNewTableAfterAVirtualRename(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.log", "plain", 1, 3)
	mustOK(t, w.run(Full))
	var logs []string
	rev := reverseOf(w, &logs)
	mustOK(t, runOn(t, rev, Full))
	w.ee.tables["app.archive"] = w.ee.tables["app.log"]
	delete(w.ee.tables, "app.log")
	w.fill(w.ee, "app.log", "plain", 1, 1)
	var checked []string
	rev.Portable = func(ddl string) (string, error) {
		checked = append(checked, ddl)
		return PortableCreate("CREATE TABLE `log` (`id` int PRIMARY KEY) PARTITION BY HASH (`id`) PARTITIONS 4")
	}
	for _, mode := range []Mode{Plan, Incremental} {
		checked = nil
		r := runOn(t, rev, mode)
		if r.OK || r.Renamed != 1 || r.Dropped != 0 || r.Skipped != 1 || r.Verified == 0 ||
			len(checked) != 1 || !strings.Contains(checked[0], "`app`.`log`") {
			t.Fatalf("%v checked the wrong table after a rename: %+v %v", mode, r, checked)
		}
		if mode == Plan && (w.ce.tables["app.archive"] != nil || w.ce.tables["app.log"] == nil) {
			t.Fatal("the plan renamed the physical CE table")
		}
	}
}

func TestReverseNeverRebuildsATableOnCE(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t1", "plain", 1, 40)
	w.fill(w.ce, "app.t2", "plain", 1, 10)
	mustOK(t, w.run(Full))
	var logs []string
	rev := reverseOf(w, &logs)
	mustOK(t, runOn(t, rev, Full))

	// 企业版期间有人改了 t1 的定义（按约定这段时间不该做升级）。正向遇到这种情况会删表重建，反向不能这样对 CE。
	delete(w.ee.tables, "app.t1")
	w.ee.create("app", "t1", "plain2")
	w.ee.put("app.t1", "1", "v1", "note")
	w.ee.put("app.t2", "11", "written on enterprise")
	w.clock.Advance(rev.Interval)
	r := runOn(t, rev, Incremental)
	if r.OK || r.Skipped != 1 || r.Rebuilt != 0 || !strings.Contains(strings.Join(r.Problems, "；"), "app.t1 无法同步：这张表的定义在企业版上与 CE 不同") {
		t.Fatalf("定义不同的表应当报出来并让这一轮失败：%+v", r)
	}
	if got := w.ce.tables["app.t1"]; got == nil || got.def != "plain" || len(got.rows) != 40 {
		t.Fatalf("CE 上的表不应被删除或重建")
	}
	if strings.Contains(strings.Join(w.ce.ran, "\n"), "DROP TABLE") {
		t.Fatalf("CE 上不应执行删表：%v", w.ce.ran)
	}
	// 其余的表照常写回。
	if len(w.ce.tables["app.t2"].rows) != 11 {
		t.Fatal("定义没有变的表应当照常写回 CE")
	}
	if got, _ := AssessReverse(rev.Home, rev.Scope, rev.VerifyPeriod, 30*time.Minute, w.clock.Now()); got.Ready {
		t.Fatal("有表没有写回时不应报告可以无损切回")
	}
}

func TestReverseProtectsCEChangesFromFirstRoundThroughRetries(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.events", "plain", 1, 40)
	w.fill(w.ce, "app.other", "plain", 1, 1)
	mustOK(t, w.run(Full))
	mustOK(t, w.run(Final))
	var logs []string
	rev := reverseOf(w, &logs)
	if err := StartReverse(w.e.Home, rev.Home); err != nil {
		t.Fatal(err)
	}
	w.ce.put("app.events", "41", "only on CE")
	for i, mode := range []Mode{Incremental, Full, Final} {
		if i == 1 {
			w.ee.put("app.events", "2", "new on EE")
		}
		r := runOn(t, rev, mode)
		if r.OK || r.Foreign != 1 || r.RowsDeleted+r.RowsWritten != 0 || w.ce.tables["app.events"].rows["41"] == nil {
			t.Fatalf("mode %s overwrote a CE conflict: %+v", mode, r)
		}
		if ready, err := AssessReverse(rev.Home, rev.Scope, rev.VerifyPeriod, time.Hour, w.clock.Now()); err != nil || ready.Ready || len(ready.Failures) == 0 {
			t.Fatalf("conflict was not reported: %+v %v", ready, err)
		}
	}
	delete(w.ce.tables["app.events"].rows, "41")
	mustOK(t, runOn(t, rev, Final))
	if diff := same(w.ee, w.ce); diff != "" {
		t.Fatal(diff)
	}
}

func TestReverseDropProvesCurrentCEContentBeforeDeleting(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.keep", "plain", 1, 1)
	w.fill(w.ce, "app.archive", "plain", 1, 3)
	mustOK(t, w.run(Full))
	var logs []string
	rev := reverseOf(w, &logs)
	mustOK(t, runOn(t, rev, Full))
	w.ce.put("app.archive", "4", "only on CE")
	delete(w.ee.tables, "app.archive")
	for _, m := range []Mode{Incremental, Final} {
		r := runOn(t, rev, m)
		if r.OK || w.ce.tables["app.archive"] == nil || w.ce.tables["app.archive"].rows["4"] == nil {
			t.Fatalf("unverified CE table dropped: %+v", r)
		}
	}
	delete(w.ce.tables["app.archive"].rows, "4")
	mustOK(t, runOn(t, rev, Final))
	if w.ce.tables["app.archive"] != nil {
		t.Fatal("legitimate source archive removal never propagated")
	}
	w.fill(w.ce, "app.unrelated", "plain", 1, 1)
	r := runOn(t, rev, Final)
	if r.OK || w.ce.tables["app.unrelated"] == nil {
		t.Fatal("dropped an untracked CE table")
	}
}

func TestUntrackedDivergentCERowsSurviveScopeChangesAndRetries(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.events", "plain", 1, 2)
	w.fill(w.ee, "app.events", "plain", 1, 1)
	w.ee.schemas["app"] = true
	var logs []string
	r := reverseOf(w, &logs)
	if round := runOn(t, r, Full); round.OK || round.Foreign != 1 || w.ce.tables["app.events"].rows["2"] == nil {
		t.Fatal("overwrote an existing table without a baseline")
	}
	r.Scope.NamespaceUID = "different"
	if _, err := r.Run(context.Background(), Full); err == nil {
		t.Fatal("cleared conflicts by changing reverse scope")
	}
	r.Scope = w.e.Scope
	mustHave := runOn(t, r, Final)
	if mustHave.OK || w.ce.tables["app.events"].rows["2"] == nil {
		t.Fatal("lost CE data on retry")
	}
}
