package mirror

import (
	"strings"
	"testing"
)

// 产品每晚 05:04 的清理任务会删掉 30 天之前的监控归档表（db_backup.py 的
// clean_agent_monitor_db：表名日期不晚于“今天减 30 天”的 agent_monitor_YYYY_MM_DD 逐张 DROP）。
// 下面几个测试按这个任务的做法在 CE 上删表，核对同步在企业版上的处理。

func drops(statements []string) []string {
	var out []string
	for _, s := range statements {
		if strings.HasPrefix(s, "DROP TABLE") {
			out = append(out, s)
		}
	}
	return out
}

func monitorWorld(t *testing.T) *world {
	t.Helper()
	w := newWorld(t)
	w.fill(w.ce, "app.log", "plain", 1, 120)
	w.fill(w.ce, "app.log_2026_11_04", "plain", 1, 250)
	w.fill(w.ce, "app.log_2026_11_05", "plain", 1, 30)
	w.fill(w.ce, "app.other", "plain", 1, 40)
	mustOK(t, w.run(Full))
	mustOK(t, w.next(Incremental))
	w.mustMatch()
	if got := w.ready(); !got.Ready {
		t.Fatalf("清理前的副本应当可用于切换：%v", got.Reasons)
	}
	return w
}

func TestTableDroppedByNightlyCleanupIsDroppedOnReplica(t *testing.T) {
	w := monitorWorld(t)
	delete(w.ce.tables, "app.log_2026_11_04")
	w.ee.ran = nil

	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Mode != Incremental.String() || r.Dropped != 1 || r.Created != 0 || r.Renamed != 0 || r.Rebuilt != 0 {
		t.Fatalf("应当只是一轮普通的增量里删掉一张表：%+v", r)
	}
	if r.RowsWritten != 0 || r.RowsDeleted != 0 {
		t.Fatalf("删表不应带来别的表的数据改动：%+v", r)
	}
	if got := drops(w.ee.ran); len(got) != 1 || got[0] != "DROP TABLE `app`.`log_2026_11_04`" {
		t.Fatalf("企业版上执行的删表语句：%v", got)
	}
	if w.ee.tables["app.log_2026_11_04"] != nil || len(w.ee.tables) != 3 {
		t.Fatalf("企业版上剩下的表不对：%d 张", len(w.ee.tables))
	}
	states, err := LoadTables(w.e.Home)
	if err != nil || states["app.log_2026_11_04"] != nil || len(states) != 3 {
		t.Fatalf("被删的表不应再留着同步状态：%d 份，%v", len(states), err)
	}
	if got := w.ready(); !got.Ready {
		t.Fatalf("删表之后副本应当仍然可用于切换：%v", got.Reasons)
	}

	// 之后的各轮不再有删表动作。
	w.ee.ran = nil
	r = w.next(Incremental)
	mustOK(t, r)
	if r.Dropped != 0 || len(drops(w.ee.ran)) != 0 {
		t.Fatalf("同一张表被重复处理：%+v %v", r, w.ee.ran)
	}
}

// 同步停了一夜再恢复时，23:59 的轮转和 05:04 的清理会在同一轮里被看到。
func TestRotationAndCleanupSeenInOneRound(t *testing.T) {
	w := monitorWorld(t)
	w.ce.tables["app.log_2026_12_04"] = w.ce.tables["app.log"]
	delete(w.ce.tables, "app.log")
	w.fill(w.ce, "app.log", "plain", 1, 3)
	delete(w.ce.tables, "app.log_2026_11_04")
	w.ee.ran = nil

	r := w.next(Incremental)
	mustOK(t, r)
	w.mustMatch()
	if r.Renamed != 1 || r.Created != 1 || r.Dropped != 1 || r.RowsWritten != 3 {
		t.Fatalf("改名、新建、删表各一张，只写新表的 3 行：%+v", r)
	}
	if got := drops(w.ee.ran); len(got) != 1 || got[0] != "DROP TABLE `app`.`log_2026_11_04`" {
		t.Fatalf("企业版上执行的删表语句：%v", got)
	}
}

// 清理任务正好在一轮同步进行到一半时删表：这一轮读不到那张表，下一轮把它处理掉。
func TestTableDroppedWhileARoundIsRunningIsHandledByTheNextRound(t *testing.T) {
	const archive = "app.log_2026_11_04"
	const changedName = "changed tonight"
	w := monitorWorld(t)
	w.ce.put("app.other", "7", changedName)
	dropped := false
	w.ce.fail = func(op string) error {
		if op == "digest" && !dropped {
			dropped = true
			delete(w.ce.tables, archive) // 表清单已经读过，这张表还在本轮的计划里
		}
		return nil
	}
	first := w.next(Incremental)
	w.ce.fail = nil
	if !dropped {
		t.Fatal("这一轮没有读到任何块，场景没有成立")
	}
	if first.Mode != Incremental.String() || first.OK || first.Failed == 0 || !strings.Contains(strings.Join(first.Problems, "\n"), archive) {
		t.Fatalf("增量轮次应当记录已消失的归档表并报告失败：%+v", first)
	}
	if w.ready().Ready {
		t.Fatal("归档表读取失败后应当禁止切换")
	}
	if row := w.ee.tables["app.other"].rows["7"]; len(row) != 2 || string(row[1]) != changedName {
		t.Fatalf("同一轮应当将 app.other 的第 7 行更新为 %q，实际为 %q", changedName, row)
	}

	second := w.next(Incremental)
	mustOK(t, second)
	w.mustMatch()
	if second.Mode != Full.String() || second.Tables != len(w.ce.tables) || second.Chunks == 0 || second.Verified != second.Chunks || second.Light != 0 {
		t.Fatalf("失败后的第一轮应当对剩余所有表的全部块精确核对：%+v", second)
	}
	if second.Dropped != 1 || w.ee.tables[archive] != nil {
		t.Fatalf("下一轮应当把企业版上的那张表删掉：%+v", second)
	}
	if got := w.ready(); !got.Ready {
		t.Fatalf("处理完之后副本应当可用于切换：%v", got.Reasons)
	}
}
