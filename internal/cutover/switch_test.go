package cutover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qt-king/internal/record"
)

var ctx = context.Background()

func (e *env) mustRun(toEE bool) {
	e.t.Helper()
	if err := e.sw.Run(ctx, toEE); err != nil {
		e.t.Fatalf("切换失败：%v", err)
	}
}

func (e *env) phase() string {
	rec, err := LoadRecord(e.sw.Home)
	if err != nil {
		e.t.Fatal(err)
	}
	if rec == nil {
		return ""
	}
	return rec.Phase
}

func TestRoundTrip(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	if e.direction() != "198.51.100.231:3306" || e.phase() != "ee" || e.replica.rounds != 1 {
		t.Fatalf("切到企业版后：地址 %s，阶段 %s，最终一轮 %d 次", e.direction(), e.phase(), e.replica.rounds)
	}
	// 五个对象都换了，其余内容按原样保留。
	if login, _ := loginEnv(e.kube.value(EnvCM), ""); login != "qtapp@csqt#tgbs" || e.kube.value(DBSecret) != cipherOf("Fixture!Pass1") {
		t.Fatalf("账号或密文没有换成候选：%s", login)
	}
	if !strings.Contains(e.kube.value("patrol-config"), "addr: 'tcp://198.51.100.231:3306/db' # reference") ||
		!strings.Contains(e.kube.value("patrol-config"), "addr: independent:9000") ||
		!strings.Contains(e.kube.value("titan-java-config"), "mysql.password={{ secret_ref }}\r\n") ||
		str(e.kube.objects["configmap/titan-java-config"], "data", "sibling") != "preserve" {
		t.Fatalf("配置里与数据库地址无关的内容被改动了：\n%s", e.kube.value("patrol-config"))
	}
	if e.ee.next["t_agent"] != 500 {
		t.Fatalf("企业版的自增值应当上调到 CE 的 500：%d", e.ee.next["t_agent"])
	}
	// 每个组件都恢复到原副本数，加载的是企业版的地址。
	for _, r := range e.kube.controllers() {
		if got := e.kube.loaded[r]; r != "deployment/db-controller" && (got[2] != "198.51.100.231:3306" || got[3] != "qtapp@csqt#tgbs") {
			t.Fatalf("%s 加载的不是企业版：%v", r, got)
		}
	}
	if num(e.kube.objects["deployment/titan-user-srv"], 0, "spec", "replicas") != 2 || has(e.kube.objects["daemonset/titan-web"], "spec", "template", "spec", "nodeSelector") {
		t.Fatal("组件没有恢复到原来的副本数或节点选择条件")
	}
	// 企业版期间产品写入了新数据：企业版的自增走到了 CE 前面。
	e.ee.next["t_agent"], e.ee.next["agent_monitor_2026_12_05"] = 900, 77

	before := len(e.kube.patches)
	e.mustRun(true) // 已在企业版，重跑只核对
	if len(e.kube.patches) != before {
		t.Fatal("已在目标方向时不应再改动任何东西")
	}

	e.mustRun(false)
	if e.direction() != "ob-svc:2881" || e.phase() != "" || e.kube.value(EnvCM) != envText || e.kube.value(DBSecret) != cipherOf("ce-secret") {
		t.Fatalf("切回后配置没有还原：%s，阶段 %q", e.direction(), e.phase())
	}
	if e.ce.next["t_agent"] != 900 {
		t.Fatalf("CE 的自增值应当上调到企业版的 900：%d", e.ce.next["t_agent"])
	}
	if len(e.replica.invalidated) != 1 {
		t.Fatalf("切回后应当作废副本的基线：%v", e.replica.invalidated)
	}
	changes, _ := record.ReadChanges(e.sw.Log.Path)
	text := record.Markdown(changes)
	for _, want := range []string{"停止 daemonset/titan-web", "切到企业版：更新配置对象", "切回 CE：更新配置对象", "恢复 deployment/titan-wisteria", "上调 1 张表的自增下一值"} {
		if !strings.Contains(text, want) {
			t.Errorf("变更记录里没有“%s”", want)
		}
	}
	for _, c := range changes {
		if c.Status != "done" {
			t.Errorf("变更记录没有收尾：%+v", c)
		}
	}
}

func TestStopAndResumeOrder(t *testing.T) {
	e := newEnv(t)
	stop, resume, unknown, err := Orders(e.sw.Dest)
	if err != nil {
		t.Fatal(err)
	}
	wantStop := "cronjob/task daemonset/titan-web deployment/titan-user-srv statefulset/titan-job-srv deployment/titan-patrol deployment/titan-wisteria deployment/titan-backup"
	wantResume := "deployment/titan-wisteria deployment/titan-user-srv statefulset/titan-job-srv deployment/titan-patrol daemonset/titan-web deployment/titan-backup cronjob/task"
	if strings.Join(stop, " ") != wantStop || strings.Join(resume, " ") != wantResume || len(unknown) != 0 {
		t.Fatalf("顺序不对：\n停 %v\n启 %v\n未知 %v", stop, resume, unknown)
	}
}

func TestPreviewChangesNothing(t *testing.T) {
	e := newEnv(t)
	e.sw.Execute = false
	e.mustRun(true)
	if len(e.kube.patches) != 0 || e.phase() != "" || e.replica.rounds != 0 || len(e.ee.Execs) != 0 {
		t.Fatalf("预览改动了东西：%v", e.kube.patches)
	}
}

func TestUnknownComponentNeedsConfirmation(t *testing.T) {
	e := newEnv(t)
	e.kube.objects["deployment/titan-new-srv"] = Obj{"kind": "Deployment", "metadata": meta("titan-new-srv"),
		"spec": map[string]any{"replicas": 1.0, "template": template("titan-java-config", "titan-new-srv")}}
	e.kube.render("deployment/titan-new-srv")
	// 快照是在这个组件出现之前取的，所以要重新取。
	os.RemoveAll(e.sw.Dest)
	if err := Snapshot(ctx, e.sw.Cl, e.sw.Dest, "ob-svc:2881"); err != nil {
		t.Fatal(err)
	}
	Prepare(e.sw.Dest, e.sw.Cfg.AppHost, e.sw.Cfg.AppPort)
	PrepareAuth(e.sw.Dest, e.sw.Cfg.AppLogin, cipherOf(e.sw.Cfg.AppPassword))
	e.kube.patches = nil
	err := e.sw.Run(ctx, true)
	if err == nil || !strings.Contains(err.Error(), "titan-new-srv") || len(e.kube.patches) != 0 {
		t.Fatalf("没有核对过的组件应当先确认：%v", err)
	}
	e.sw.AcceptUnknown = true
	e.mustRun(true)
}

func TestNotReadyReplicaBlocksBeforeStop(t *testing.T) {
	e := newEnv(t)
	e.replica.ready = errors.New("基线尚未完成")
	if err := e.sw.Run(ctx, true); err == nil || len(e.kube.patches) != 0 || e.phase() != "" {
		t.Fatalf("副本不可切换时不应停服：%v", err)
	}
}

func TestUnreachableEnterpriseIsAnIncident(t *testing.T) {
	e := newEnv(t)
	e.eeDown = errors.New("dial tcp: i/o timeout")
	err := e.sw.Run(ctx, true)
	if err == nil || !strings.Contains(err.Error(), "按故障处理") || len(e.kube.patches) != 0 {
		t.Fatalf("企业版连不上时应当在停服前退出：%v", err)
	}
	// 已经在企业版上时同样：切回需要企业版，连不上就不停服。
	e.eeDown = nil
	e.mustRun(true)
	e.eeDown, e.kube.patches = errors.New("dial tcp: i/o timeout"), nil
	if err := e.sw.Run(ctx, false); err == nil || len(e.kube.patches) != 0 || e.direction() != "198.51.100.231:3306" {
		t.Fatalf("企业版连不上时不提供绕过它切回的办法：%v", err)
	}
}

func TestProbeFailureKeepsEverythingRunning(t *testing.T) {
	e := newEnv(t)
	e.kube.probeReply = "4.2.5.7\t5.7.25-OceanBase-v4.2.5.7\tcsqt\tsomeone_else\n"
	if err := e.sw.Run(ctx, true); err == nil || !strings.Contains(err.Error(), "账号") || len(e.kube.patches) != 0 {
		t.Fatalf("登录到别的账号时应当拒绝：%v", err)
	}
	e.kube.probeReply = "4.2.0.0\t5.7.25-OceanBase_CE-v4.2.0.0\tcsqt\tqtapp\n"
	if err := e.sw.Run(ctx, true); err == nil || len(e.kube.patches) != 0 {
		t.Fatalf("中转指向社区版时应当拒绝：%v", err)
	}
	e.kube.probeReply = "4.2.5.7\t5.7.25-OceanBase-v4.2.5.7\tcsqt\tqtapp\n"
	e.kube.execErr["obclient-0"] = errors.New("无法在指定容器里执行")
	if err := e.sw.Run(ctx, true); err == nil || !strings.Contains(err.Error(), "obclient-0/obclient") || len(e.kube.patches) != 0 {
		t.Fatalf("第二个网络出口登录失败时 CE 应当保持运行：%v", err)
	}
	e.sw.Cfg.AppPassword = "Another#pass_1"
	delete(e.kube.execErr, "obclient-0")
	if err := e.sw.Run(ctx, true); err == nil || !strings.Contains(err.Error(), "密文不一致") {
		t.Fatalf("口令与待发布的密文不符时应当拒绝：%v", err)
	}
}

func TestFinalRoundFailureHoldsWritersAndKeepsCE(t *testing.T) {
	e := newEnv(t)
	e.replica.finalErr = errors.New("修正后两端仍然不一致")
	if err := e.sw.Run(ctx, true); err == nil {
		t.Fatal("最终一轮失败时应当停下")
	}
	if e.direction() != "ob-svc:2881" || e.phase() != "stopping-ee" || stoppedWriters(ctx, e.sw.Cl) != nil {
		t.Fatalf("应当保持停服、配置仍指向 CE：%s %s", e.direction(), e.phase())
	}
	// 放弃这次切换：切回把停掉的组件恢复起来，不需要企业版。
	e.eeDown = errors.New("down")
	e.mustRun(false)
	if e.phase() != "" || num(e.kube.objects["deployment/titan-user-srv"], 0, "spec", "replicas") != 2 || len(e.replica.invalidated) != 0 {
		t.Fatal("没有发布过的切换，放弃后应当原样恢复，副本的基线不受影响")
	}
}

func TestLingeringSessionsBlockPublish(t *testing.T) {
	e := newEnv(t)
	e.ce.sessions = 3 // 前三次查询还有旧连接，之后断开
	e.mustRun(true)
	e2 := newEnv(t)
	e2.ce.sessions = 1000
	if err := e2.sw.Run(ctx, true); err == nil || !strings.Contains(err.Error(), "等待旧连接断开") || e2.direction() != "ob-svc:2881" || e2.replica.rounds != 0 {
		t.Fatalf("旧连接不断开时不应同步和发布：%v", err)
	}
}

func TestPartialPublishResumes(t *testing.T) {
	e := newEnv(t)
	e.kube.failPatch = "secret/" + DBSecret // 三份配置已提交，密文这一步失败
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "publishing-ee" {
		t.Fatalf("发布到一半失败应当留下断点：%v %s", err, e.phase())
	}
	if e.direction() != "198.51.100.231:3306" || e.kube.value(DBSecret) != cipherOf("ce-secret") {
		t.Fatal("这个场景应当是三份配置已换、密文未换")
	}
	// 断点之后副本被别的同步改过：不能接着发布。
	e.replica.rounds++
	if err := e.sw.Run(ctx, true); err == nil || !strings.Contains(err.Error(), "最终一轮") {
		t.Fatalf("最终一轮之后副本又被同步，应当拒绝继续：%v", err)
	}
	e.replica.rounds--
	e.mustRun(true)
	if e.phase() != "ee" || e.replica.rounds != 1 {
		t.Fatalf("重跑应当从断点继续，且不重复最终一轮：%s %d", e.phase(), e.replica.rounds)
	}
	e.mustRun(false)
}

func TestPartialPublishCanRollBack(t *testing.T) {
	e := newEnv(t)
	e.kube.failPatch = "configmap/" + EnvCM
	if err := e.sw.Run(ctx, true); err == nil {
		t.Fatal("应当失败")
	}
	e.mustRun(false)
	if e.direction() != "ob-svc:2881" || e.kube.value(DBSecret) != cipherOf("ce-secret") || e.phase() != "" {
		t.Fatal("发布到一半时应当可以直接切回")
	}
}

func TestForeignConfigChangeAborts(t *testing.T) {
	e := newEnv(t)
	data := e.kube.objects["configmap/titan-php-config"]["data"].(map[string]any)
	data["build.properties"] = strings.Replace(phpText, "ob-svc", "somewhere-else", 1)
	if err := e.sw.Run(ctx, true); err == nil || !strings.Contains(err.Error(), "titan-php-config") || len(e.kube.patches) != 0 {
		t.Fatalf("活动配置被别人改过时应当在停服前退出：%v", err)
	}
}

func TestHookUpgradeStopsBeforeResume(t *testing.T) {
	e := newEnv(t)
	e.kube.onEnvPatch = func() { e.kube.upgradeLog = "1800000000" } // 发布钩子启动了升级
	err := e.sw.Run(ctx, true)
	if err == nil || !strings.Contains(err.Error(), "升级") || e.phase() != "publishing-ee" || stoppedWriters(ctx, e.sw.Cl) != nil {
		t.Fatalf("钩子启动升级时应当停在恢复之前：%v %s", err, e.phase())
	}
	// 人工核对升级已受控之后，跳过钩子检查重跑，从断点继续。
	e.sw.SkipHookCheck = true
	e.mustRun(true)
	if e.phase() != "ee" {
		t.Fatal("重跑应当完成恢复")
	}
}

func TestHookRestartingAComponentIsReported(t *testing.T) {
	e := newEnv(t)
	e.kube.onEnvPatch = func() { // 钩子把 Web 拉了起来
		delete(dict(e.kube.objects["daemonset/titan-web"], "spec", "template", "spec"), "nodeSelector")
	}
	err := e.sw.Run(ctx, true)
	if err == nil || !strings.Contains(err.Error(), "发布后有组件被拉起") {
		t.Fatalf("发布后有组件被拉起应当明确指出：%v", err)
	}
}

func TestSwitchBackToleratesTablesRotatedOnEnterprise(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	e.ee.next["agent_monitor_2026_12_05"] = 40 // 企业版上夜里轮转出来的表，CE 没有
	delete(e.ee.next, "t_rule")                // 企业版上被清理掉的表
	e.mustRun(false)
	// CE 少了切出时的表则不行。
	e2 := newEnv(t)
	e2.mustRun(true)
	delete(e2.ce.next, "t_rule")
	e2.kube.patches = nil
	if err := e2.sw.Run(ctx, false); err == nil || !strings.Contains(err.Error(), "qt.t_rule") || len(e2.kube.patches) != 0 {
		t.Fatalf("CE 少了切出时的自增表，应当在停服前指出：%v", err)
	}
}

func (e *env) bounds(next map[string]uint64) {
	e.t.Helper()
	rec, err := LoadRecord(e.sw.Home)
	if err != nil {
		e.t.Fatal(err)
	}
	e.sw.BoundsFile = filepath.Join(e.sw.Home, "bounds.json")
	if err := writeJSON(e.sw.BoundsFile, idBounds{Cycle: rec.Cycle, Next: next}); err != nil {
		e.t.Fatal(err)
	}
}

// rotate 模拟产品的夜间轮转：原表改名（计数器跟着走），再建一张同名的新表。
func (e *env) rotate() {
	e.ee.objects["archive"] = counter{ObjectID: "id-t_agent", DDL: "renamed"}
	e.ee.objects["t_agent"] = counter{ObjectID: "replacement", DDL: "created"}
	e.ee.next["archive"], e.ee.next["t_agent"] = 558, 1
}

func (e *env) logged(want ...string) bool {
	text := strings.Join(e.logs, "\n")
	for _, w := range want {
		if !strings.Contains(text, w) {
			return false
		}
	}
	return true
}

// 过夜之后切回不需要人工提供数值：原表改了名，计数器按对象编号找到，CE 调到它的值。
func TestReturnFollowsRotatedTableWithoutManualInput(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	e.rotate()
	e.sw.Execute, e.kube.patches, e.logs = false, nil, nil
	e.mustRun(false)
	if len(e.kube.patches) != 0 || !e.logged("发号历史不完整：qt.t_agent", "已改名为 archive", "558") {
		t.Fatalf("预览应当列出这张表和采用的值，并且不改动任何东西：%v", e.logs)
	}
	e.sw.Execute = true
	e.mustRun(false)
	if e.ce.next["t_agent"] != 558 {
		t.Fatalf("CE 应当调到改名后原表的计数器 558：%d", e.ce.next["t_agent"])
	}
	changes, _ := record.ReadChanges(e.sw.Log.Path)
	if text := record.Markdown(changes); !strings.Contains(text, "有 1 张表在企业版上的发号历史不完整") || !strings.Contains(text, "qt.t_agent") {
		t.Fatal("按已知最大值处理的表应当记入变更记录")
	}
}

// 连续轮转两次：原表归档、中间一代也归档、当前是第三代。中间一代发过的编号最大，不能漏掉。
func TestReturnCoversEveryGenerationOfARotatedTable(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	e.ee.objects["archive_day1"] = counter{ObjectID: "id-t_agent", DDL: "renamed"}
	e.ee.objects["archive_day2"] = counter{ObjectID: "second", DDL: "renamed"}
	e.ee.objects["t_agent"] = counter{ObjectID: "third", DDL: "created"}
	e.ee.next["archive_day1"], e.ee.next["archive_day2"], e.ee.next["t_agent"] = 558, 1601, 4
	e.logs = nil
	e.mustRun(false)
	if e.ce.next["t_agent"] != 1601 || !e.logged("qt.t_agent", "另计入本轮归档 archive_day2") {
		t.Fatalf("CE 应当调到三代里最大的 1601：%d %v", e.ce.next["t_agent"], e.logs)
	}
	if e.ce.next["t_rule"] != 1 {
		t.Fatalf("没有被轮转的表不受别的表影响：%d", e.ce.next["t_rule"])
	}
}

func TestReturnOnlyUsesThisTablesDatedArchives(t *testing.T) {
	for _, originalRetained := range []bool{true, false} {
		e := newEnv(t)
		// An archive which already existed at cutover is a separate CE table.
		e.ce.next["t_agent_2026_12_01"], e.ee.next["t_agent_2026_12_01"] = 20000, 20000
		e.mustRun(true)
		if originalRetained {
			e.ee.next["t_agent_2026_12_05"] = 558
			e.ee.objects["t_agent_2026_12_05"] = counter{ObjectID: "id-t_agent", DDL: "renamed"}
		}
		e.ee.objects["t_agent"] = counter{ObjectID: "third", DDL: "created"}
		e.ee.next["t_agent"] = 4
		e.ee.next["t_agent_2026_12_06"] = 1601
		e.ee.next["t_agent_2026_99_99"] = 900000
		e.ee.next["unrelated_audit"] = 5_000_000_000
		e.ee.columnTypes["unrelated_audit"] = "bigint unsigned"
		if !originalRetained {
			e.bounds(map[string]uint64{"qt.t_agent": 1601})
		}
		e.mustRun(false)
		if got := e.ce.next["t_agent"]; got != 1601 {
			t.Fatalf("original retained=%t: CE next is %d, want 1601", originalRetained, got)
		}
	}
}

func TestAmbiguousArchiveSeriesRequiresPerTableBounds(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	e.ee.objects["batch_day1"] = counter{ObjectID: "id-t_agent", DDL: "renamed"}
	e.ee.objects["batch_day2"] = counter{ObjectID: "id-t_rule", DDL: "renamed"}
	e.ee.next["batch_day1"], e.ee.next["batch_day2"], e.ee.next["batch_day3"] = 558, 70, 800
	e.ee.objects["t_agent"] = counter{ObjectID: "new-agent", DDL: "created"}
	e.ee.objects["t_rule"] = counter{ObjectID: "new-rule", DDL: "created"}
	e.bounds(map[string]uint64{"qt.t_agent": 800})
	e.kube.patches = nil
	if err := e.sw.Run(ctx, false); err == nil || !strings.Contains(err.Error(), "batch_day3") || len(e.kube.patches) != 0 {
		t.Fatalf("ambiguous archive passed preflight: %v", err)
	}
	e.bounds(map[string]uint64{"qt.t_agent": 800, "qt.t_rule": 70})
	e.mustRun(false)
	if e.ce.next["t_agent"] != 800 || e.ce.next["t_rule"] != 70 {
		t.Fatalf("per-table bounds not preserved: %v", e.ce.next)
	}
}

func TestReturnChecksCounterCapacityBeforeStopping(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	e.ee.next["t_agent"] = 5_000_000_000
	e.ee.columnTypes["t_agent"] = "bigint"
	e.kube.patches = nil
	if err := e.sw.Run(ctx, false); err == nil || !strings.Contains(err.Error(), "2147483647") || len(e.kube.patches) != 0 || e.ce.next["t_agent"] != 500 {
		t.Fatalf("out-of-range EE value must stop before any change: %v", err)
	}
	e.ee.next["t_agent"] = 558
	e.ce.columnTypes["t_agent"] = "int unsigned"
	e.bounds(map[string]uint64{"qt.t_agent": 4_294_967_296})
	if err := e.sw.Run(ctx, false); err == nil || !strings.Contains(err.Error(), "4294967295") || len(e.kube.patches) != 0 {
		t.Fatalf("out-of-range explicit bound must stop before any change: %v", err)
	}
	e.bounds(map[string]uint64{"qt.t_agent": 4_294_967_295})
	e.mustRun(false)
	if got := e.ce.next["t_agent"]; got != 4_294_967_295 {
		t.Fatalf("unsigned boundary: got %d", got)
	}
}

func TestIntegerCounterWidths(t *testing.T) {
	for typ, want := range map[string]uint64{"tinyint": 127, "smallint": 32767, "mediumint": 8388607, "int": 2147483647, "bigint": 9223372036854775807} {
		if n, ok := integerLimit(typ, typ); !ok || n != want {
			t.Fatalf("%s: %d", typ, n)
		}
		if n, ok := integerLimit(typ, typ+"(20) unsigned"); !ok || n != 2*want+1 {
			t.Fatalf("%s unsigned: %d", typ, n)
		}
	}
	if _, ok := integerLimit("decimal", "decimal(10,0)"); ok {
		t.Fatal("unsupported auto-increment type was accepted")
	}
}

// 企业版上的表被删除、清空或计数器回退时，取已知的最大值并说明原因，不拒绝切回。
func TestIncompleteHistoryUsesLargestKnownValue(t *testing.T) {
	for mode, want := range map[string]struct {
		next   uint64
		reason string
	}{
		"drop":              {500, "已被删除"},
		"truncate":          {510, "做过 DDL"},
		"counter-regressed": {500, "比切出时小"},
	} {
		t.Run(mode, func(t *testing.T) {
			e := newEnv(t)
			e.mustRun(true)
			switch mode {
			case "drop":
				delete(e.ee.next, "t_agent")
			case "truncate":
				e.ee.objects["t_agent"] = counter{ObjectID: "id-t_agent", DDL: "later"}
				e.ee.next["t_agent"] = 510
			case "counter-regressed":
				e.ee.next["t_agent"] = 1
			}
			e.logs = nil
			e.mustRun(false)
			if e.ce.next["t_agent"] != want.next || !e.logged("发号历史不完整：qt.t_agent", want.reason) {
				t.Fatalf("CE 的下一值是 %d，应为 %d；说明：%v", e.ce.next["t_agent"], want.next, e.logs)
			}
		})
	}
}

// --id-bounds 是可选的：只能往上调，并且只对本轮有效。
func TestOptionalBoundCanOnlyRaise(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	e.rotate()
	e.kube.patches = nil
	e.bounds(map[string]uint64{"qt.t_agent": 550})
	if err := e.sw.Run(ctx, false); err == nil || !strings.Contains(err.Error(), "558") || len(e.kube.patches) != 0 {
		t.Fatalf("给出的值低于已观察到的 558 时应当拒绝：%v", err)
	}
	if err := writeJSON(e.sw.BoundsFile, idBounds{Cycle: "previous", Next: map[string]uint64{"qt.t_agent": 701}}); err != nil {
		t.Fatal(err)
	}
	if err := e.sw.Run(ctx, false); err == nil || len(e.kube.patches) != 0 {
		t.Fatal("别的轮次的文件不能用于本轮")
	}
	e.bounds(map[string]uint64{"qt.t_agent": 701})
	e.mustRun(false)
	if e.ce.next["t_agent"] != 701 || !e.logged("按 --id-bounds 给出的 701 处理") {
		t.Fatalf("应当采用给出的 701：%d", e.ce.next["t_agent"])
	}
}

// 恢复备份服务要等 Wisteria 写出共享文件，期间会重试。变更记录里只应有一条，不是每次重试一条。
func TestWaitingForSharedConfigIsRecordedOnce(t *testing.T) {
	e := newEnv(t)
	e.kube.execErr["titan-wisteria-0"] = errors.New("共享文件还没有生成")
	sleep, retries := e.sw.Sleep, 0
	e.sw.Sleep = func(d time.Duration) {
		if d == 5*time.Second { // 重试的间隔
			if retries++; retries == 3 {
				delete(e.kube.execErr, "titan-wisteria-0")
			}
		}
		sleep(d)
	}
	e.mustRun(true)
	changes, _ := record.ReadChanges(e.sw.Log.Path)
	var entries []record.Change
	for _, c := range changes {
		if c.Statement == "恢复 "+Backup {
			entries = append(entries, c)
		}
	}
	if retries < 3 || len(entries) != 1 || entries[0].Status != "done" {
		t.Fatalf("重试了 %d 次，变更记录里有 %d 条：%+v", retries, len(entries), entries)
	}
}

func TestStoppedProbePodIsNotRequiredToResume(t *testing.T) {
	e := newEnv(t)
	e.kube.failPatch = "secret/" + DBSecret
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "publishing-ee" {
		t.Fatal("expected partial publish", err)
	}
	_, auth, err := e.sw.Candidate()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.sw.Probe(ctx, auth); err == nil {
		t.Fatal("the stopped probe pod should be unavailable")
	}
	e.sw.Cfg.AppPassword = "Different123"
	if err := e.sw.Run(ctx, true); err == nil {
		t.Fatal("accepted a new password")
	}
	e.sw.Cfg.AppPassword = "Fixture!Pass1"
	e.sw.Cfg.ProbeContainers = append(e.sw.Cfg.ProbeContainers, "another/client")
	if err := e.sw.Run(ctx, true); err == nil {
		t.Fatal("accepted different egress")
	}
	e.sw.Cfg.ProbeContainers = e.sw.Cfg.ProbeContainers[:2]
	e.mustRun(true)
}

func TestStoppedRetryAfterFailedFinalRound(t *testing.T) {
	e := newEnv(t)
	e.replica.finalErr = errors.New("temporary")
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "stopping-ee" {
		t.Fatal(err)
	}
	e.replica.finalErr = nil
	e.replica.ready = errors.New("last round failed")
	e.mustRun(true)
	if e.replica.rounds != 1 || e.phase() != "ee" {
		t.Fatal("retry did not finish")
	}
}

func TestUnreadableUpgradeMarkStopsBeforeResume(t *testing.T) {
	e := newEnv(t)
	e.kube.markErr = errors.New("kubectl unavailable")
	if err := e.sw.Run(ctx, true); err == nil || len(e.kube.patches) != 0 {
		t.Fatalf("preflight ignored error: %v", err)
	}
	e.kube.markErr = nil
	e.kube.onEnvPatch = func() { e.kube.markErr = errors.New("permission denied") }
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "publishing-ee" || stoppedWriters(ctx, e.sw.Cl) != nil {
		t.Fatalf("resumed after read failure: %v", err)
	}
	e.kube.markErr = nil
	e.mustRun(true)
}

func TestAnotherSnapshotCannotTakeOverTheCycle(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	other := filepath.Join(e.sw.Home, "snapshots", "s2")
	// 企业版期间取不了新快照：它只能在配置指向 CE 时取。
	if err := Snapshot(ctx, e.sw.Cl, other, "ob-svc:2881"); err == nil {
		t.Fatal("配置指向企业版时不能取快照")
	}
	e.sw.Dest = other
	if err := e.sw.Run(ctx, false); err == nil {
		t.Fatal("切回必须使用切出前的快照")
	}
}

func TestOperateGuards(t *testing.T) {
	e := newEnv(t)
	cl, dest := e.sw.Cl, e.sw.Dest
	user := e.kube.objects["deployment/titan-user-srv"]
	user["spec"].(map[string]any)["replicas"] = 5.0
	if _, err := Operate(ctx, cl, dest, true, "deployment/titan-user-srv", rollback); err == nil || !strings.Contains(err.Error(), "副本数") {
		t.Fatalf("副本数漂移时应当拒绝：%v", err)
	}
	job := e.kube.objects["statefulset/titan-job-srv"]
	job["spec"].(map[string]any)["persistentVolumeClaimRetentionPolicy"] = map[string]any{"whenScaled": "Delete"}
	if _, err := Operate(ctx, cl, dest, true, "statefulset/titan-job-srv", rollback); err == nil || !strings.Contains(err.Error(), "PVC") {
		t.Fatalf("缩容会删 PVC 时应当拒绝：%v", err)
	}
	if _, err := Operate(ctx, cl, dest, true, "deployment/db-controller", rollback); err == nil {
		t.Fatal("没有引用青藤配置的组件不应由本工具停启")
	}
	e.kube.objects["deployment/titan-patrol"]["metadata"].(map[string]any)["uid"] = "rebuilt"
	if _, err := Operate(ctx, cl, dest, true, "deployment/titan-patrol", rollback); err == nil || !strings.Contains(err.Error(), "重建") {
		t.Fatalf("控制器被重建时应当拒绝：%v", err)
	}
	// 停 Web 用节点选择条件，恢复时原样撤销。
	if _, err := Operate(ctx, cl, dest, true, "daemonset/titan-web", rollback); err != nil {
		t.Fatal(err)
	}
	if dict(e.kube.objects["daemonset/titan-web"], "spec", "template", "spec", "nodeSelector")[hold] != "yes" {
		t.Fatal("停 Web 应当加上维护用的选择条件")
	}
	if _, err := Operate(ctx, cl, dest, false, "daemonset/titan-web", rollback); err != nil || has(e.kube.objects["daemonset/titan-web"], "spec", "template", "spec", "nodeSelector") {
		t.Fatalf("恢复 Web 应当撤销选择条件：%v", err)
	}
}

func TestLoginIsTheOnlyEnvEdit(t *testing.T) {
	for _, c := range []struct{ before, login, after string }{
		{"a: 1\nmysql_username: root@qt\nb: 2\n", "app@biz#main", "a: 1\nmysql_username: \"app@biz#main\"\nb: 2\n"},
		{"a: 1\r\nmysql_username: 'root@qt'  # 注释\r\n", "app@biz", "a: 1\r\nmysql_username: \"app@biz\"  # 注释\r\n"},
		{"a: 1\nb: 2", "app@biz", "a: 1\nb: 2\nmysql_username: \"app@biz\"\n"},
		{"a: 1\n", "root@qt", "a: 1\n"}, // 没写时产品默认就是 root@qt
	} {
		got, err := loginEnv(c.before, c.login)
		if err != nil || got != c.after {
			t.Errorf("改写 %q 得到 %q（%v），应为 %q", c.before, got, err, c.after)
		}
		if back, _ := loginEnv(got, ""); back != c.login {
			t.Errorf("读回的登录名是 %q", back)
		}
	}
	for _, bad := range []string{"- list\n", "a: 1\n---\nb: 2\n", "mysql_username: a\nmysql_username: b\n", "mysql_username: [a]\n"} {
		if _, err := loginEnv(bad, "app@biz"); err == nil {
			t.Errorf("应当拒绝：%q", bad)
		}
	}
	if _, err := loginEnv("a: 1\n", "no-tenant"); err == nil {
		t.Error("登录名必须带租户")
	}
}

func TestCandidateRules(t *testing.T) {
	e := newEnv(t)
	dest := e.sw.Dest
	if err := Prepare(dest, "198.51.100.231", 3306); err != nil { // 重复准备不改变结果
		t.Fatal(err)
	}
	if err := Prepare(dest, "198.51.100.232", 3306); err == nil {
		t.Fatal("候选已指向一个地址后，不能再悄悄改成另一个")
	}
	if err := Prepare(dest, "ob-svc", 2881); err == nil {
		t.Fatal("候选不能指向原来的 CE")
	}
	if _, err := MakeCipher(ctx, e.sw.Cl, "has space"); err == nil {
		t.Fatal("口令含有备份程序不支持的字符时应当拒绝")
	}
	e.mustRun(true)
	if err := PrepareAuth(dest, "other@csqt", cipherOf("Other#pass_1")); err == nil {
		t.Fatal("发布版本锁定后凭据不能更换")
	}
}

// 容器里执行的探针程序必须与 Python 工具里经过现场验证的版本逐字相同。
func TestProbeProgramsMatchThePythonTools(t *testing.T) {
	script := `import json, sys
sys.path.insert(0, "scripts")
import qtcut, qtswitch
print(json.dumps([qtcut.JAVA_PROBE, qtcut.PHP_PROBE, qtcut.PATROL_PROBE, qtcut.MSS_PROBE, qtswitch.CHECK_CIPHER, qtswitch.STOP_ORDER, qtswitch.RESUME_ORDER]))`
	cmd := exec.Command("python3", "-B", "-c", script)
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Skip("没有可用的 python3 或 Python 工具已移除")
	}
	var py []any
	if err := json.Unmarshal(out, &py); err != nil {
		t.Fatal(err)
	}
	for i, got := range []string{javaProbe, phpProbe, patrolProbe, mssProbe, checkCipher} {
		if got != py[i].(string) {
			t.Errorf("第 %d 个探针程序与 Python 版本不同", i+1)
		}
	}
	for i, got := range [][]string{stopOrder, resumeOrder} {
		var want []string
		for _, v := range py[5+i].([]any) {
			want = append(want, v.(string))
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("停启顺序与 Python 版本不同：%v", got)
		}
	}
}

func TestImmutablePendingConfigurationFailsBeforeAnyStop(t *testing.T) {
	for _, outbound := range []bool{true, false} {
		for _, resource := range []string{"configmap/titan-java-config", "secret/" + DBSecret} {
			e := newEnv(t)
			if !outbound {
				e.mustRun(true)
			}
			e.kube.objects[resource]["immutable"] = true
			e.kube.patches = nil
			for _, execute := range []bool{false, true} {
				e.sw.Execute = execute
				err := e.sw.Run(ctx, outbound)
				if err == nil || !strings.Contains(err.Error(), "不可变") || len(e.kube.patches) != 0 || stoppedWriters(ctx, e.sw.Cl) == nil {
					t.Fatalf("direction=%v immutable=%s execute=%v: %v", outbound, resource, execute, err)
				}
			}
		}
	}
	// An object already published by this cycle may legitimately be immutable on retry.
	e := newEnv(t)
	e.kube.failPatch = "secret/" + DBSecret
	if err := e.sw.Run(ctx, true); err == nil {
		t.Fatal("expected interrupted publish")
	}
	e.kube.objects["configmap/titan-java-config"]["immutable"] = true
	e.mustRun(true)
}

func TestBothDirectionsRevalidateInterruptedPublication(t *testing.T) {
	for _, outbound := range []bool{true, false} {
		for _, checkpoint := range []string{"first", "mixed", "applied"} {
			t.Run(fmt.Sprintf("%t/%s", outbound, checkpoint), func(t *testing.T) {
				e := reverseEnv(t)
				if !outbound {
					e.mustRun(true)
				}
				switch checkpoint {
				case "first":
					e.kube.failPatch = "configmap/titan-java-config"
				case "mixed":
					e.kube.failPatch = "secret/" + DBSecret
				case "applied":
					e.kube.onEnvPatch = func() { e.kube.upgradeLog = "9999999999" }
				}
				if err := e.sw.Run(ctx, outbound); err == nil {
					t.Fatal("failed to stop at publish checkpoint")
				}
				e.kube.patches = nil
				e.sw.SkipHookCheck = true
				if checkpoint == "first" {
					if outbound {
						e.replica.finalErr = errors.New("fresh source row")
					} else {
						e.replica.reverseFinalErr = errors.New("fresh source row")
					}
				} else {
					e.replica.auditErr = errors.New("late disconnected write")
				}
				if err := e.sw.Run(ctx, outbound); err == nil || len(e.kube.patches) != 0 || stoppedWriters(ctx, e.sw.Cl) != nil {
					t.Fatalf("resumed with unchecked late changes: %v", err)
				}
				e.replica.finalErr, e.replica.reverseFinalErr, e.replica.auditErr = nil, nil, nil
				e.mustRun(outbound)
			})
		}
	}
}

func TestAlreadyPausedWorkloadsStayPausedAcrossRetriesAndReturn(t *testing.T) {
	for _, outbound := range []bool{true, false} {
		e := newEnv(t)
		if !outbound {
			e.mustRun(true)
		}
		r := "deployment/titan-user-srv"
		dict(e.kube.objects[r], "spec")["replicas"] = 0.0
		dict(e.kube.objects["cronjob/task"], "spec")["suspend"] = true
		e.sw.Execute = false
		if err := e.sw.Run(ctx, outbound); err != nil {
			t.Fatal(err)
		}
		e.sw.Execute = true
		e.kube.failPatch = "secret/" + DBSecret
		if err := e.sw.Run(ctx, outbound); err == nil {
			t.Fatal("expected interruption")
		}
		rec, err := LoadRecord(e.sw.Home)
		if err != nil || rec.Workloads[r] != workloadHeld || rec.Workloads["cronjob/task"] != workloadHeld {
			t.Fatalf("lost pause evidence: %+v %v", rec, err)
		}
		e.mustRun(outbound)
		if outbound {
			e.mustRun(false)
		}
		e.mustRun(false)
		if !paused(e.kube.objects[r]) || !paused(e.kube.objects["cronjob/task"]) {
			t.Fatal("manually paused resource restarted")
		}
	}
}

func TestManualScaleWhileOurStopPatchFailsDoesNotTransferOwnership(t *testing.T) {
	e := newEnv(t)
	r := "deployment/titan-user-srv"
	e.kube.failPatch = r
	if err := e.sw.Run(ctx, true); err == nil || e.phase() != "stopping-ee" {
		t.Fatalf("missing stop checkpoint: %v", err)
	}
	obj := e.kube.objects[r]
	if has(obj, "metadata", "annotations", stopOwner) {
		t.Fatal("a failed patch marked the workload")
	}
	dict(obj, "spec")["replicas"] = 0.0
	e.mustRun(true)
	if !paused(obj) {
		t.Fatal("a manual zero became owned by the switch")
	}
	e.mustRun(false)
	if !paused(obj) || has(obj, "metadata", "annotations", stopOwner) {
		t.Fatal("return restarted a manually scaled workload")
	}
}

func TestStableLegacyRoundCanReturnButAmbiguousLegacyStopCannotStartWorkloads(t *testing.T) {
	for _, midStop := range []bool{false, true} {
		e := newEnv(t)
		e.mustRun(true)
		if midStop {
			e.kube.failPatch = "secret/" + DBSecret
			if err := e.sw.Run(ctx, false); err == nil {
				t.Fatal("expected incomplete return")
			}
		}
		rec, err := LoadRecord(e.sw.Home)
		if err != nil {
			t.Fatal(err)
		}
		rec.Workloads = nil
		if err := writeJSON(e.sw.recordPath(), rec); err != nil {
			t.Fatal(err)
		}
		e.kube.patches = nil
		err = e.sw.Run(ctx, false)
		if midStop {
			if err == nil || !strings.Contains(err.Error(), "旧版停启断点") || len(e.kube.patches) > 0 {
				t.Fatalf("legacy resume guessed stop ownership: %v", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
}
