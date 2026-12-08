package cutover

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"qt-king/internal/backup"
	"qt-king/internal/db"
	"qt-king/internal/dbtest"
	"qt-king/internal/record"
)

// 打开了反向同步的一轮切换：企业版期间 CE 是副本，切回前按企业版把 CE 核对一致。
func reverseEnv(t *testing.T) *env {
	e := newEnv(t)
	e.sw.Cfg.ReverseSync = true
	bindTestArchive(t, e)
	return e
}

// Use the production archive writer/reader with an empty in-memory CE schema.
func bindTestArchive(t *testing.T, e *env) {
	t.Helper()
	bindTestArchiveAt(t, e, filepath.Join(t.TempDir(), "ce.qtb"), false)
}

func bindTestArchiveAt(t *testing.T, e *env, path string, verity bool) {
	t.Helper()
	t.Setenv("QT_KING_RECOVERY_DIR", filepath.Join(e.sw.Home, "recovery-locks"))
	point, err := NewRecoveryPoint(ctx, e.sw.Cl, e.sw.Dest, e.sw.Cfg, path)
	if err != nil {
		t.Fatal(err)
	}
	source := &dbtest.Fake{Name: "CE", Handlers: []dbtest.Handler{
		e.ce.Handlers[0], e.ce.Handlers[1],
		{Match: "SVR_IP, SVR_PORT, VALUE", Rows: dbtest.Rows(dbtest.Row("node", 2882, 1800))},
		{Match: "information_schema.SCHEMATA", Rows: dbtest.Rows(dbtest.Row("qt", "utf8mb4", "utf8mb4_bin"))},
		{Match: "SHOW CREATE DATABASE", Rows: dbtest.Rows(dbtest.Row("qt", "CREATE DATABASE `qt` DEFAULT CHARACTER SET utf8mb4"))},
		{Match: "OBJECT_TYPE, OBJECT_ID", Rows: dbtest.Rows(dbtest.Row("qt", "qt", "DATABASE", "42", "2026-01-01"))},
		{Match: "UNIX_TIMESTAMP(NOW(6))", Rows: dbtest.Rows(dbtest.Row(1796478000000000))},
		{Match: "information_schema."}, {Match: "oceanbase.DBA_OBJECTS"},
	}}
	e.sw.OpenRecoveryCE = func(context.Context) (db.Session, error) { return source, nil }
	source.Handlers = append(source.Handlers, e.ce.Handlers[2]) // active business sessions
	b, err := backup.Create(ctx, backup.Source{Open: e.sw.OpenRecoveryCE, Side: e.sw.Cfg.CE},
		e.sw.Cfg.Schemas, path, backup.Options{Workers: 1, FSVerity: verity})
	if err != nil {
		t.Fatal(err)
	}
	if err := point.Bind(e.sw.Dest, b); err != nil {
		t.Fatal(err)
	}
}

func TestLosslessReturnRunsTheFinalReverseRoundBeforePublishing(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	rec, _ := LoadRecord(e.sw.Home)
	if rec == nil || !rec.Reverse || rec.Phase != "ee" || e.replica.reverseResets != 1 {
		t.Fatalf("切到企业版后应当记下反向同步，并清掉上一段的反向状态：%+v 清了 %d 次", rec, e.replica.reverseResets)
	}
	if said := strings.Join(e.logs, "\n"); !strings.Contains(said, "常驻服务把企业版的改动写回 CE") || !strings.Contains(said, "本轮已通读核验 CE 在线归档") {
		t.Error("切换日志没有说明这一轮打开了反向同步，或者没有提醒先做备份")
	}
	e.ee.next["t_agent"] = 900 // 企业版期间发出去的编号

	// 最终一轮反向同步发生的那一刻：组件都已停下，配置还指向企业版，阶段是 stopping-ce。
	var at string
	e.replica.onReverseFinal = func() {
		at = e.direction() + " " + e.phase()
		if err := stoppedWriters(ctx, e.sw.Cl); err != nil {
			at += " 组件还在运行"
		}
	}
	e.mustRun(false)
	if at != "198.51.100.231:3306 stopping-ce" {
		t.Fatalf("最终一轮反向同步应当在停服之后、发布之前执行，实际是：%s", at)
	}
	if e.direction() != "ob-svc:2881" || e.phase() != "" || e.replica.reverseFinals != 1 || e.ce.next["t_agent"] != 900 || len(e.replica.invalidated) != 1 {
		t.Fatalf("切回后：地址 %s，阶段 %q，反向最终一轮 %d 次，CE 的自增 %d", e.direction(), e.phase(), e.replica.reverseFinals, e.ce.next["t_agent"])
	}
	changes, _ := record.ReadChanges(e.sw.Log.Path)
	text := record.Markdown(changes)
	if !strings.Contains(text, "切回前按企业版修正 CE：反向同步的最终一轮") || !strings.Contains(text, "轮次 reverse-1") {
		t.Errorf("变更记录里没有写 CE 的这一步：\n%s", text)
	}
	for _, c := range changes {
		if c.Status != "done" {
			t.Errorf("变更记录没有收尾：%+v", c)
		}
	}
}

func TestFinalBudgetBlocksBothDirectionsBeforeAnyWorkloadPatch(t *testing.T) {
	e := reverseEnv(t)
	blocked := errors.New("final estimate exceeds limit")
	e.replica.budgetErr = blocked
	e.sw.Execute = true
	patches := len(e.kube.patches)
	if err := e.sw.Run(ctx, true); !errors.Is(err, blocked) || len(e.kube.patches) != patches || e.phase() != "" {
		t.Fatalf("outbound budget: %v, phase %q", err, e.phase())
	}
	e.replica.budgetErr = nil
	e.mustRun(true)
	patches = len(e.kube.patches)
	e.replica.budgetErr = blocked
	e.sw.AcceptLoss = true
	if err := e.sw.Run(ctx, false); !errors.Is(err, blocked) || len(e.kube.patches) != patches || e.phase() != "ee" {
		t.Fatalf("return budget: %v, phase %q", err, e.phase())
	}
	b := e.replica.budgets
	if len(b) != 3 || b[0] || b[1] || !b[2] {
		t.Fatalf("budget directions: %v", b)
	}
}

func TestLosslessReturnWaitsForEnterpriseConnectivity(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	before, err := LoadRecord(e.sw.Home)
	if err != nil || before == nil {
		t.Fatalf("missing enterprise cutover record: %v", err)
	}
	patches := len(e.kube.patches)
	e.eeDown = errors.New("enterprise endpoint unavailable")
	for _, execute := range []bool{false, true} {
		for _, acceptLoss := range []bool{false, true} {
			e.sw.Execute, e.sw.AcceptLoss = execute, acceptLoss
			if err := e.sw.Run(ctx, false); err == nil || len(e.kube.patches) != patches ||
				e.phase() != "ee" || e.replica.reverseFinals != 0 {
				t.Fatalf("execute=%t accept-loss=%t err=%v phase=%s", execute, acceptLoss, err, e.phase())
			}
		}
	}
	after, err := LoadRecord(e.sw.Home)
	if err != nil || after == nil || after.Cycle != before.Cycle || after.Snapshot != before.Snapshot {
		t.Fatalf("outage changed the return cycle: %v", err)
	}
	e.eeDown, e.sw.AcceptLoss = nil, false
	e.mustRun(false)
	if e.phase() != "" || e.direction() != "ob-svc:2881" || e.replica.reverseFinals != 1 {
		t.Fatal("original cycle did not complete a lossless return after connectivity was restored")
	}
}

func TestReturnIsRefusedWhileCEIsBehind(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.replica.reverseReady = errors.New("CE 还没有追上企业版：最近一轮没有成功")
	patches := len(e.kube.patches)
	for _, execute := range []bool{false, true} {
		e.sw.Execute = execute
		err := e.sw.Run(ctx, false)
		if err == nil || !strings.Contains(err.Error(), "CE 还没有追上企业版") || !strings.Contains(err.Error(), "--accept-loss") {
			t.Fatalf("CE 落后时不应切回（execute=%v）：%v", execute, err)
		}
	}
	if len(e.kube.patches) != patches || e.phase() != "ee" || e.direction() != "198.51.100.231:3306" || e.replica.reverseFinals != 0 {
		t.Fatalf("拒绝切回时不应停任何组件：补丁 %d → %d，阶段 %s", patches, len(e.kube.patches), e.phase())
	}
}

func TestReverseReturnWithMirroredRotationAndCleanup(t *testing.T) {
	e := reverseEnv(t)
	const oldArchive = "t_agent_2026_11_04"
	const renamed = "t_agent_2026_11_05"
	const nextArchive = "t_agent_2026_11_06"
	e.ce.next[oldArchive], e.ee.next[oldArchive] = 40000, 40000
	e.mustRun(true)
	for _, side := range []*fakeSide{e.ce, e.ee} {
		delete(side.next, oldArchive)
		side.next[renamed], side.next[nextArchive] = 1, 1
		side.next["t_agent"] = 2
	}
	e.ee.objects[renamed] = counter{ObjectID: "id-t_agent", DDL: "renamed"}
	e.ee.objects["t_agent"] = counter{ObjectID: "new-agent", DDL: "created"}
	e.ee.next[renamed], e.ee.next[nextArchive] = 558, 1601
	e.ce.next["unrelated_audit"], e.ee.next["unrelated_audit"] = 1, 5_000_000_000
	e.ce.columnTypes["unrelated_audit"], e.ee.columnTypes["unrelated_audit"] = "bigint", "bigint"
	rec, err := LoadRecord(e.sw.Home)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckReturnCounters(ctx, e.ce, e.ee, rec); err != nil {
		t.Fatalf("mirrored table changes blocked status: %v", err)
	}
	e.sw.Execute = false
	e.mustRun(false)
	if e.ce.next["t_agent"] != 2 {
		t.Fatal("preview changed a counter")
	}
	e.sw.Execute = true
	e.mustRun(false)
	for table, want := range map[string]uint64{"t_agent": 1601, renamed: 558, nextArchive: 1601, "unrelated_audit": 5_000_000_000} {
		if e.ce.next[table] != want {
			t.Errorf("%s next=%d, want %d", table, e.ce.next[table], want)
		}
	}
	if _, exists := e.ce.next[oldArchive]; exists || !e.logged("两端均已清理") {
		t.Fatal("the removed archive must stay absent and be accounted for")
	}
}

func TestMirroredRenameKeepsBoundsOnTheSurvivingObject(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	for _, side := range []*fakeSide{e.ce, e.ee} {
		delete(side.next, "t_agent")
		side.next["history"] = 7
	}
	e.ee.objects["history"] = counter{ObjectID: "id-t_agent", DDL: "renamed"}
	e.bounds(map[string]uint64{"qt.t_agent": 1001})
	e.mustRun(false)
	if e.ce.next["history"] != 1001 {
		t.Fatalf("the renamed table lost its ID floor: %v", e.ce.next)
	}
}

func TestReturnStatusAndSwitchBlockUnsafeLiveCounters(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.sw.AcceptLoss = true
	rec, err := LoadRecord(e.sw.Home)
	if err != nil {
		t.Fatal(err)
	}
	e.kube.patches = nil
	check := func(reason string) {
		t.Helper()
		for _, err := range []error{CheckReturnCounters(ctx, e.ce, e.ee, rec), e.sw.Run(ctx, false)} {
			if err == nil || !strings.Contains(err.Error(), reason) {
				t.Fatalf("expected %s, got %v", reason, err)
			}
		}
		if len(e.kube.patches) != 0 || e.phase() != "ee" {
			t.Fatal("unsafe counters reached the stop step")
		}
	}
	e.ee.next["new_table"] = 11
	check("只有企业版有 qt.new_table")
	e.ce.next["new_table"] = 1
	e.ce.next["ce_only"] = 1
	check("只有 CE 有 qt.ce_only")
	delete(e.ce.next, "ce_only")
	e.ee.next["new_table"] = 5_000_000_000
	e.ee.columnTypes["new_table"] = "bigint"
	check("超过自增列上限")
}

func TestResumeReversePublicationRechecksTheCurrentData(t *testing.T) {
	for _, object := range []string{"configmap/titan-java-config", "secret/" + DBSecret} {
		t.Run(object, func(t *testing.T) {
			e := reverseEnv(t)
			e.mustRun(true)
			e.kube.failPatch = object
			if err := e.sw.Run(ctx, false); err == nil || e.phase() != "publishing-ce" {
				t.Fatalf("expected publication checkpoint: %v", err)
			}
			patches := len(e.kube.patches)
			e.ee.sessions = 1
			if err := e.sw.Run(ctx, false); err == nil || len(e.kube.patches) != patches {
				t.Fatalf("resume accepted an active business session: %v", err)
			}
			e.mustRun(false)
			wantFinals, wantAudits := 1, 1
			if object == "configmap/titan-java-config" {
				wantFinals, wantAudits = 2, 0
			}
			if e.phase() != "" || e.replica.reverseFinals != wantFinals || e.replica.audits != wantAudits || e.direction() != "ob-svc:2881" {
				t.Fatalf("return used finals=%d audits=%d", e.replica.reverseFinals, e.replica.audits)
			}
		})
	}
}

func TestReturnRejectsReplacedFinalEvenWithAcceptLoss(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.kube.failPatch = "configmap/titan-java-config"
	if err := e.sw.Run(ctx, false); err == nil {
		t.Fatal("expected a failed patch")
	}
	e.replica.reverseFinals++ // 当前范围的最后一次最终核对已不是断点里的那一轮。
	e.sw.AcceptLoss = true
	e.kube.patches = nil
	err := e.sw.Run(ctx, false)
	if err == nil || !strings.Contains(err.Error(), "发布断点不符") || len(e.kube.patches) != 0 || stoppedWriters(ctx, e.sw.Cl) != nil {
		t.Fatalf("accepted a different reverse final: %v", err)
	}
}

func TestAcceptedLossSurvivesAnInterruptedReturn(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.replica.reverseFinalErr = errors.New("final failed")
	e.sw.AcceptLoss = true
	e.kube.failPatch = "configmap/titan-java-config"
	if err := e.sw.Run(ctx, false); err == nil {
		t.Fatal("expected a failed patch")
	}
	rec, err := LoadRecord(e.sw.Home)
	if err != nil || rec.ReturnException != returnAcceptedLoss || rec.ReverseFinal != "" {
		t.Fatalf("lost acceptance at publication checkpoint: %+v %v", rec, err)
	}
	e.replica.onReverseFinal = func() { t.Fatal("re-ran an explicitly waived final after publication began") }
	e.sw.AcceptLoss = false
	e.mustRun(false)
}

func TestLegacyReturnWithoutEvidenceRequiresExplicitLossAcceptance(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.kube.failPatch = "secret/" + DBSecret
	if err := e.sw.Run(ctx, false); err == nil {
		t.Fatal("expected a partial return publication")
	}
	rec, err := LoadRecord(e.sw.Home)
	if err != nil {
		t.Fatal(err)
	}
	rec.ReverseFinal, rec.ReturnException = "", ""
	if err := writeJSON(e.sw.recordPath(), rec); err != nil {
		t.Fatal(err)
	}
	e.kube.patches = nil
	if err := e.sw.Run(ctx, false); err == nil || !strings.Contains(err.Error(), "缺少反向最终轮次") || len(e.kube.patches) != 0 {
		t.Fatalf("legacy checkpoint silently resumed: %v", err)
	}
	e.sw.AcceptLoss = true
	e.mustRun(false)
	if !e.logged("已按 --accept-loss 确认旧切回断点") {
		t.Fatal("missing acceptance in switch log")
	}
}

func TestCanceledPartialCutoutCanResumeItsReturnWithoutAReverseFinal(t *testing.T) {
	e := reverseEnv(t)
	e.kube.failPatch = "secret/" + DBSecret
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "publishing-ee" {
		t.Fatalf("expected partially published cutout: %v", err)
	}
	e.kube.failPatch = "configmap/titan-java-config"
	if err := e.sw.Run(ctx, false); err == nil || e.phase() != "publishing-ce" {
		t.Fatalf("expected failed rollback of the cutout: %v", err)
	}
	rec, err := LoadRecord(e.sw.Home)
	if err != nil || rec.ReturnException != returnCanceledExit || rec.ReverseFinal != "" {
		t.Fatalf("missing canceled cutout checkpoint: %+v %v", rec, err)
	}
	e.mustRun(false)
	if e.replica.reverseFinals != 0 || e.phase() != "" {
		t.Fatal("canceled cutout erroneously required a reverse sync")
	}
}

func TestRetryCanFinishAPartiallyMirroredFinal(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.replica.onReverseFinal = func() { e.ee.next["new_archive"] = 33 }
	e.replica.reverseFinalErr = errors.New("create interrupted")
	if err := e.sw.Run(ctx, false); err == nil || e.phase() != "stopping-ce" {
		t.Fatal("expected an interrupted final")
	}
	e.replica.reverseFinalErr = nil
	e.replica.onReverseFinal = func() { e.ce.next["new_archive"] = 1 }
	e.mustRun(false)
	if e.ce.next["new_archive"] != 33 {
		t.Fatal("final could not repair the incomplete table set before aligning counters")
	}
}

func TestFailedFinalReverseRoundKeepsWritersStoppedAndConfigOnEnterprise(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.replica.reverseFinalErr = errors.New("app.t1 第 3 块：修正后两端仍然不一致")
	err := e.sw.Run(ctx, false)
	if err == nil || !strings.Contains(err.Error(), "CE 与企业版还不一致") {
		t.Fatalf("最终一轮反向同步失败时应当停下：%v", err)
	}
	if e.direction() != "198.51.100.231:3306" || e.phase() != "stopping-ce" || stoppedWriters(ctx, e.sw.Cl) != nil {
		t.Fatalf("应当保持停服、配置仍指向企业版：%s %s", e.direction(), e.phase())
	}
	// 排除问题后重新执行同一条命令：不再问“CE 追上没有”，直接重做最终一轮，然后切回。
	e.replica.reverseFinalErr, e.replica.reverseReady = nil, errors.New("停服期间常驻的反向轮次不执行，这一项不应再查")
	e.mustRun(false)
	if e.direction() != "ob-svc:2881" || e.phase() != "" || e.replica.reverseFinals != 1 {
		t.Fatalf("重跑后应当完成切回：%s %q %d", e.direction(), e.phase(), e.replica.reverseFinals)
	}
}

func TestAcceptLossReturnsEvenWhenCEIsBehind(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.replica.reverseReady = errors.New("CE 还没有追上企业版：最近一轮没有成功")
	e.replica.budgetErr = errors.New("没有无损预算基线")
	e.replica.reverseFinalErr = errors.New("CE 拒绝了一条建表语句")
	e.sw.AcceptLoss = true
	e.mustRun(false)
	if e.direction() != "ob-svc:2881" || e.phase() != "" {
		t.Fatalf("加了 --accept-loss 应当完成切回：%s %q", e.direction(), e.phase())
	}
	said := strings.Join(e.logs, "\n")
	for _, want := range []string{"按 --accept-loss 继续，没有写回 CE 的改动可能丢失", "反向同步的最终一轮没有成功，按 --accept-loss 继续切回，没有写回 CE 的改动丢弃"} {
		if !strings.Contains(said, want) {
			t.Errorf("日志里应当写明丢了什么：缺少“%s”", want)
		}
	}
	changes, _ := record.ReadChanges(e.sw.Log.Path)
	failed := 0
	for _, c := range changes {
		if strings.Contains(c.Statement, "反向同步的最终一轮") && c.Status != "done" {
			failed++
		}
	}
	if failed != 1 {
		t.Errorf("没有成功的那一步应当在变更记录里如实标出：\n%s", record.Markdown(changes))
	}
}

func TestReverseSyncChoiceIsFixedWhenTheRoundStarts(t *testing.T) {
	// 切出时没有打开：之后改 .env 不影响这一轮，切回仍然丢弃企业版期间的改动。
	e := newEnv(t)
	e.mustRun(true)
	if !strings.Contains(strings.Join(e.logs, "\n"), "这一轮没有打开反向同步（REVERSE_SYNC=off）：切回 CE 时企业版期间的改动丢弃") {
		t.Error("关着的时候切换日志应当写明这段数据会丢")
	}
	e.sw.Cfg.ReverseSync = true
	e.replica.reverseReady = errors.New("不应查这一项")
	e.mustRun(false)
	if e.replica.reverseFinals != 0 || e.replica.reverseResets != 0 || e.phase() != "" {
		t.Fatalf("切出时没有打开反向同步的轮次不应反写 CE：%d %d", e.replica.reverseFinals, e.replica.reverseResets)
	}
	// 切出时打开了：之后关掉也不影响，切回仍然要求 CE 一致。
	e = reverseEnv(t)
	e.mustRun(true)
	e.sw.Cfg.ReverseSync = false
	e.mustRun(false)
	if e.replica.reverseFinals != 1 {
		t.Fatalf("切出时打开了反向同步的轮次，切回前应当做最终一轮：%d", e.replica.reverseFinals)
	}
}

func TestReverseRoundsOnlyRunWhileQingtengIsOnEnterprise(t *testing.T) {
	e := newEnv(t)
	if _, err := ReverseOwner(e.sw.Home, ""); err == nil {
		t.Fatal("青藤在 CE 上时不应反写 CE")
	}
	e.mustRun(true) // 没有打开反向同步
	if _, err := ReverseOwner(e.sw.Home, ""); err == nil || !strings.Contains(err.Error(), "没有打开反向同步") {
		t.Fatalf("没有打开的轮次不应反写 CE：%v", err)
	}
	e.mustRun(false)

	e = reverseEnv(t)
	e.mustRun(true)
	rec, _ := LoadRecord(e.sw.Home)
	if _, err := ReverseOwner(e.sw.Home, ""); err != nil {
		t.Fatalf("企业版期间常驻的反向轮次应当可以执行：%v", err)
	}
	if _, err := ReverseOwner(e.sw.Home, rec.Cycle); err == nil {
		t.Fatal("最终一轮只能在切回停服之后执行")
	}
	if err := SyncOwner(e.sw.Home, ""); err == nil {
		t.Fatal("企业版期间正向同步必须停着")
	}
	for phase, final := range map[string]bool{"stopping-ce": true, "publishing-ce": false, "resuming-ce": false, "resuming-ee": false, "stopping-ee": false} {
		rec.Phase = phase
		if err := writeJSON(e.sw.recordPath(), rec); err != nil {
			t.Fatal(err)
		}
		if _, err := ReverseOwner(e.sw.Home, ""); err == nil {
			t.Errorf("阶段 %s 不应执行常驻的反向轮次", phase)
		}
		if _, err := ReverseOwner(e.sw.Home, rec.Cycle); (err == nil) != final {
			t.Errorf("阶段 %s 的最终一轮：%v", phase, err)
		}
		if _, err := ReverseOwner(e.sw.Home, "another-cycle"); err == nil {
			t.Errorf("阶段 %s 不应接受别的轮次", phase)
		}
	}
}

func TestAfterAFailedFinalReverseRoundTheOperatorCanGoBackToEnterprise(t *testing.T) {
	e := reverseEnv(t)
	e.mustRun(true)
	e.replica.reverseFinalErr = errors.New("app.t1 第 3 块：修正后两端仍然不一致")
	if err := e.sw.Run(ctx, false); err == nil {
		t.Fatal("最终一轮反向同步失败时应当停下")
	}
	// 决定先不切回：配置一直指向企业版，把组件原样拉起来继续运行，保留本轮反向冲突记录继续核对。
	e.mustRun(true)
	if e.direction() != "198.51.100.231:3306" || e.phase() != "ee" || stoppedWriters(ctx, e.sw.Cl) == nil || e.replica.reverseResets != 1 {
		t.Fatalf("应当回到企业版继续运行：%s %s，清反向状态 %d 次", e.direction(), e.phase(), e.replica.reverseResets)
	}
	for _, r := range e.kube.controllers() {
		if got := e.kube.loaded[r]; r != "deployment/db-controller" && got[2] != "198.51.100.231:3306" {
			t.Fatalf("%s 加载的不是企业版：%v", r, got)
		}
	}
	if _, err := ReverseOwner(e.sw.Home, ""); err != nil {
		t.Fatalf("回到企业版后常驻的反向轮次应当恢复：%v", err)
	}
}

func TestAReturnStoppedBeforePublishingCanBeAbandoned(t *testing.T) {
	// 没有打开反向同步的轮次也一样：切回卡在“等旧连接断开”，配置还没动，可以先回企业版。
	e := newEnv(t)
	e.mustRun(true)
	e.ee.sessions = 1000
	if err := e.sw.Run(ctx, false); err == nil || e.phase() != "stopping-ce" || e.direction() != "198.51.100.231:3306" {
		t.Fatalf("企业版上还有会话时切回应当停在发布之前：%v %s", err, e.phase())
	}
	e.ee.sessions = 0
	e.mustRun(true)
	if e.phase() != "ee" || e.direction() != "198.51.100.231:3306" || stoppedWriters(ctx, e.sw.Cl) == nil || e.replica.rounds != 1 || len(e.replica.invalidated) != 0 {
		t.Fatalf("放弃切回后应当回到企业版期间，不重做切出时的最终一轮，也不作废基线：%s", e.phase())
	}
	if !strings.Contains(strings.Join(e.logs, "\n"), "放弃这次切回，在企业版上把组件恢复起来") {
		t.Error("切换日志应当写明这是放弃切回")
	}
	// 之后照常切回。
	e.mustRun(false)
	if e.phase() != "" || e.direction() != "ob-svc:2881" {
		t.Fatalf("放弃过一次之后仍应能正常切回：%q %s", e.phase(), e.direction())
	}
}

func TestCancelAfterAllOutgoingPatchesNeverStartsAnOldReverseCycle(t *testing.T) {
	e := reverseEnv(t)
	e.kube.onEnvPatch = func() { e.kube.upgradeLog = "9999999999" }
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "publishing-ee" || e.direction() != "198.51.100.231:3306" {
		t.Fatalf("expected all outgoing patches before the first restart: %v", err)
	}
	e.sw.SkipHookCheck = true
	e.replica.onReverseFinal = func() { t.Fatal("used reverse state from a previous EE cycle") }
	e.mustRun(false)
	if e.phase() != "" || e.direction() != "ob-svc:2881" {
		t.Fatal("did not cancel the unpublished service handover")
	}
}
