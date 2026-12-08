package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/cutover"
	"qt-king/internal/lock"
	"qt-king/internal/mirror"
	"qt-king/internal/qtcfg"
	"qt-king/internal/record"
	"qt-king/internal/service"
	"qt-king/internal/tidy"
)

func TestSyncLoopRetriesBusyCutoverBeforeTheNextDeadline(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	var calls []bool
	runSyncLoop(ctx, time.Hour, time.Millisecond, func() string { return "ee/cycle" }, func(scheduled bool) bool {
		calls = append(calls, scheduled)
		switch len(calls) {
		case 1, 2:
			return false // regular tick during cutover, then a busy wakeup
		case 3:
			stop()
			return true
		default:
			t.Fatal("unexpected extra dispatch")
			return false
		}
	})
	if len(calls) != 3 || !calls[0] || calls[1] || calls[2] {
		t.Fatalf("dispatches before the next hourly tick: %v", calls)
	}
}

func TestDaemonIgnoresAnUnclearedRequestButWakesForTheReturn(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	polls := 0
	var seen []int
	runSyncLoop(ctx, time.Hour, time.Millisecond, func() string {
		polls++
		if polls < 4 {
			return "ee/cycle"
		}
		return "ce/cycle"
	}, func(scheduled bool) bool {
		seen = append(seen, polls)
		if polls >= 4 {
			stop()
		}
		return true
	})
	if len(seen) != 2 || seen[0] != 1 || seen[1] != 4 {
		t.Fatal("dispatched stale request or missed new direction", seen)
	}
}

func TestEarlyDaemonRoundRechecksTheRequestUnderTheWriterLock(t *testing.T) {
	home := t.TempDir()
	state := filepath.Join(home, "state")
	if err := os.MkdirAll(state, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"first-sync.json": `{"id":"notice","cycle":"test","reverse":false}`, "last-return.json": `"test"`} {
		if err := os.WriteFile(filepath.Join(state, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	a := &app{home: home, cfg: &config.Config{Kubectl: filepath.Join(home, "unavailable")}}
	run := func() bool { return a.round(t.Context(), &mirror.Engine{Home: home}, false) }
	release, err := lock.Acquire(home, "cutover in progress")
	if err != nil {
		t.Fatal(err)
	}
	blocked := run()
	release()
	if blocked {
		t.Fatal("dispatched before cutover released its lock")
	}
	if !run() {
		t.Fatal("did not dispatch after release")
	}
	if run() {
		t.Fatal("same notification dispatched twice")
	}
}

func TestActiveCutoverBlocksManualAndDaemonWritesAfterRestart(t *testing.T) {
	ctx, home := context.Background(), t.TempDir()
	if err := os.Mkdir(filepath.Join(home, "state"), 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, "state", "cutover.json")
	fakeKube := filepath.Join(home, "kubectl")
	if err := os.WriteFile(fakeKube, []byte("#!/bin/sh\ntouch \"$0.attempted\"\nprintf '%s\\n' '{\"metadata\":{\"uid\":\"namespace\"}}'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a := &app{home: home, execute: true, cfg: &config.Config{Kubectl: fakeKube}}
	scope := a.scope()
	scope.NamespaceUID = "namespace"
	if err := mirror.SaveGlobal(home, &mirror.Global{Epoch: mirror.Epoch{Start: 1}, Scope: scope, Last: &mirror.Round{ID: "original", OK: true}}); err != nil {
		t.Fatal(err)
	}
	report := filepath.Join(home, "state", "sync.json")
	original, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	engine := &mirror.Engine{Home: home, Scope: scope, Open: func(context.Context) (mirror.Store, mirror.Store, error) {
		t.Fatal("opened databases during cutover")
		return nil, nil, nil
	}}
	for _, phase := range []string{"stopping-ee", "publishing-ee", "resuming-ee", "ee", "stopping-ce", "publishing-ce", "resuming-ce"} {
		rec := cutover.Record{Phase: phase, Cycle: "current", ChangeID: "change", Snapshot: "original", NamespaceUID: "namespace"}
		data, _ := json.Marshal(rec)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		for _, mode := range []mirror.Mode{mirror.Full, mirror.Incremental} {
			if err := a.sync(ctx, mode); err == nil || !strings.Contains(err.Error(), phase) {
				t.Fatalf("%s: %v", phase, err)
			}
		}
		a.round(ctx, engine, true)
		if err := a.tenant(ctx, true); err == nil || !strings.Contains(err.Error(), phase) {
			t.Fatalf("tenant alignment ignored %s: %v", phase, err)
		}
		if err := cutover.SyncOwner(home, "previous"); err == nil {
			t.Fatal("foreign cycle acquired the replica")
		}
		if err := cutover.SyncOwner(home, "current"); (err == nil) != (phase == "stopping-ee") {
			t.Fatalf("wrong final authorization for %s: %v", phase, err)
		}
	}
	for _, bad := range []string{"{", "null", "{}"} {
		if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		if err := a.sync(ctx, mirror.Full); err == nil {
			t.Fatal("corrupt cutover record permitted a write")
		}
		a.round(ctx, engine, true)
	}
	if _, err := os.Stat(fakeKube + ".attempted"); !os.IsNotExist(err) {
		t.Fatal("a blocked writer tried to access Kubernetes")
	}
	after, err := os.ReadFile(report)
	if err != nil || !bytes.Equal(original, after) {
		t.Fatalf("a blocked writer changed the sync report: %v", err)
	}
}

func TestDaemonRequiresExplicitExecution(t *testing.T) {
	a := app{home: t.TempDir()}
	if err := a.daemon(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(service.Unit(a.home), " sync daemon --execute --home ") {
		t.Fatal("installed service must opt in to writes")
	}
}

func TestFailedPreflightInvalidatesPriorSuccess(t *testing.T) {
	home := t.TempDir()
	a := &app{home: home, cfg: &config.Config{Kubectl: filepath.Join(home, "offline")}}
	if err := mirror.SaveGlobal(home, &mirror.Global{Epoch: mirror.Epoch{Start: 1}, Scope: a.scope(), Last: &mirror.Round{OK: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.runRound(context.Background(), a.engine(nil), mirror.Incremental, ""); err == nil {
		t.Fatal("accepted unreadable cluster")
	}
	g, err := mirror.LoadGlobal(home)
	if err != nil || g.Last == nil || g.Last.OK || g.Last.Failed != 1 {
		t.Fatalf("still presenting old success: %+v %v", g, err)
	}
}

func TestEveryReverseWriterChecksTheCutoutScopeBeforeOpeningStores(t *testing.T) {
	home := t.TempDir()
	if err := os.Mkdir(filepath.Join(home, "state"), 0700); err != nil {
		t.Fatal(err)
	}
	kubectl := filepath.Join(home, "kubectl")
	if err := os.WriteFile(kubectl, []byte("#!/bin/sh\necho '{\"metadata\":{\"uid\":\"original-ns\"}}'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Kubectl: kubectl, Schemas: []string{"app", "extra"},
		CE: config.Side{Host: "ce", Port: 2881, Tenant: "a", Version: "4.2"},
		EE: config.Side{Host: "ee", Port: 2883, Tenant: "b", Cluster: "cluster", Version: "4.3"}}
	a := &app{home: home, cfg: cfg}
	rec := cutover.Record{Cycle: "cycle", Snapshot: "snap", ChangeID: "cutout", NamespaceUID: "original-ns", Schemas: []string{"app"}, Reverse: true,
		Routes: map[string]string{"CE": "ce:2881/a//4.2", "EE": "ee:2883/b/cluster/4.3"}}
	writeRecord := func() {
		t.Helper()
		data, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, "state", "cutover.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, mode := range []mirror.Mode{mirror.Incremental, mirror.Full, mirror.Final} {
		rec.Phase = "ee"
		cycle := ""
		if mode == mirror.Final {
			rec.Phase, cycle = "stopping-ce", rec.Cycle
		}
		writeRecord()
		engine := a.reverseEngine(nil)
		engine.Open = func(context.Context) (mirror.Store, mirror.Store, error) {
			t.Fatal("opened stores for an unauthorized schema")
			return nil, nil, nil
		}
		if _, err := a.runRound(context.Background(), engine, mode, cycle); err == nil || !strings.Contains(err.Error(), "SCHEMAS") {
			t.Fatalf("%v ignored the saved scope: %v", mode, err)
		}
		g, err := mirror.LoadGlobal(a.reverseHome())
		if err != nil || g.Epoch.Start != 0 || g.Last != nil {
			t.Fatalf("a rejected attempt established a baseline: %+v %v", g, err)
		}
	}
	cfg.Schemas = []string{"app"}
	rec.Phase = "ee"
	rec.NamespaceUID = "another-ns"
	writeRecord()
	expectRejection := func(reason string) {
		t.Helper()
		_, err := a.runRound(context.Background(), a.reverseEngine(nil), mirror.Full, "")
		if err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("expected %s, got %v", reason, err)
		}
	}
	expectRejection("命名空间 UID")
	rec.NamespaceUID = "original-ns"
	writeRecord()
	cfg.CE.Tenant = "other"
	expectRejection("数据库的连接目标")
	cfg.CE.Tenant = "a"
	cfg.EE.Cluster = "other"
	if err := mirror.SaveGlobal(a.reverseHome(), &mirror.Global{Epoch: mirror.Epoch{Start: 1}, Last: &mirror.Round{OK: true}}); err != nil {
		t.Fatal(err)
	}
	expectRejection("数据库的连接目标")
	g, err := mirror.LoadGlobal(a.reverseHome())
	if err != nil || g.Last == nil || g.Last.OK || !g.Last.Reverse {
		t.Fatalf("the blocked full round left the previous success visible: %+v %v", g, err)
	}
	out := captured(t, func() {
		if err := a.status(context.Background()); err == nil {
			t.Fatal("status allowed the changed connection")
		}
	})
	if !strings.Contains(out, "回切预检有阻塞") || !strings.Contains(out, "连接目标与本轮切出记录不一致") {
		t.Fatalf("status omitted the scope mismatch: %s", out)
	}
	cfg.EE.Cluster = "cluster"
	engine := a.reverseEngine(nil)
	reachedGuard := errors.New("reached normal egress check")
	engine.Guard = func(context.Context) error { return reachedGuard }
	if _, err := a.runRound(context.Background(), engine, mirror.Full, ""); !errors.Is(err, reachedGuard) {
		t.Fatalf("matching recorded scope failed: %v", err)
	}
}

func TestReverseFinalProofComesFromTheCurrentReverseScope(t *testing.T) {
	home := t.TempDir()
	kubectl := filepath.Join(home, "kubectl")
	if err := os.WriteFile(kubectl, []byte("#!/bin/sh\necho '{\"metadata\":{\"uid\":\"ns\"}}'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a := &app{home: home, cfg: &config.Config{Kubectl: kubectl, Schemas: []string{"app"}}}
	scope := a.scope()
	scope.NamespaceUID = "ns"
	g := &mirror.Global{Scope: scope, Last: &mirror.Round{ID: "forward", Mode: mirror.Final.String(), OK: true, Chunks: 2, Verified: 2}}
	if err := mirror.SaveGlobal(home, g); err != nil {
		t.Fatal(err)
	}
	r := replica{a}
	if _, err := r.Last(context.Background(), true); err == nil {
		t.Fatal("used the forward final as reverse proof")
	}
	for _, change := range []string{"forward", "scope", "incomplete", "failed", "valid"} {
		g.Scope = scope
		g.Last = &mirror.Round{ID: "reverse", Reverse: true, Mode: mirror.Final.String(), OK: true, Chunks: 2, Verified: 2}
		switch change {
		case "forward":
			g.Last.Reverse = false
		case "scope":
			g.Scope.Schemas = []string{"other"}
		case "incomplete":
			g.Last.Verified--
		case "failed":
			g.Last.Failed++
		}
		if err := mirror.SaveGlobal(a.reverseHome(), g); err != nil {
			t.Fatal(err)
		}
		id, err := r.Last(context.Background(), true)
		if (err == nil) != (change == "valid") || (err == nil && id != "reverse") {
			t.Fatalf("%s returned %q, %v", change, id, err)
		}
	}
}

func TestInventoryCommandPrintsTheListAndKeepsAPrivateCopy(t *testing.T) {
	home, replies := t.TempDir(), t.TempDir()
	// kubectl 的替身：要读哪个资源，就返回同名的文件。
	script := filepath.Join(replies, "kubectl")
	body := "#!/bin/sh\nfor a in \"$@\"; do f=\"" + replies + "/$(printf %s \"$a\" | tr '/,' '__').json\"; [ -f \"$f\" ] && exec cat \"$f\"; done\necho \"no reply for $*\" >&2\nexit 1\n"
	if err := os.WriteFile(script, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	reply := func(resource string, value any) {
		data, _ := json.Marshal(value)
		if err := os.WriteFile(filepath.Join(replies, strings.NewReplacer("/", "_", ",", "_").Replace(resource)+".json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	file := func(cm, text string) {
		reply("configmap/"+cm, map[string]any{"data": map[string]any{qtcfg.Files[cm]: text}})
	}
	file("titan-java-config", "mysql.ip=ob-svc\nmysql.port=2881\nmysql.clusterNodes=ob-svc:2881\n")
	file("titan-php-config", "db.web.ip=ob-svc\ndb.web.port=2881\ndb.agent_monitor.ip=ob-svc\ndb.agent_monitor.port=2881\n")
	file("patrol-config", "application:\n  mysqlConfig:\n    addr: 'tcp://ob-svc:2881/db'\n")
	reply("configmap/titan-env", map[string]any{"data": map[string]any{"titan-env.yml": "mysql_username: root@qt\n"}})
	reply("namespace/qtsa", map[string]any{"metadata": map[string]any{"uid": "namespace"}})
	reply("nodes", map[string]any{"items": []any{map[string]any{"kind": "Node", "metadata": map[string]any{"name": "node0"},
		"status": map[string]any{"addresses": []any{map[string]any{"type": "InternalIP", "address": "192.0.2.10"}}}}}})
	reply("deployments,statefulsets,daemonsets,cronjobs,jobs,replicasets,pods,services,endpoints", map[string]any{"items": []any{}})

	a := &app{home: home, cfg: &config.Config{Home: home, Kubectl: script, Namespace: "qtsa", CEEndpoint: "ob-svc:2881",
		CE: config.Side{Host: "192.0.2.1", Port: 2881, Tenant: "qt", Password: "ce-secret-pw"},
		EE: config.Side{Host: "127.0.0.1", Port: 2883, Tenant: "csqt", Password: "ee-secret-pw"}}}
	stdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	err = a.inventory(context.Background())
	w.Close()
	os.Stdout = stdout
	var printed bytes.Buffer
	if _, cerr := printed.ReadFrom(r); cerr != nil || err != nil {
		t.Fatal(err, cerr)
	}
	saved, _ := filepath.Glob(filepath.Join(home, "inventory", "inventory-*.md"))
	if len(saved) != 1 {
		t.Fatalf("应当留下一份清单：%v", saved)
	}
	kept, err := os.ReadFile(saved[0])
	if err != nil || string(kept) != printed.String() {
		t.Fatalf("保存的清单与输出不一致：%v", err)
	}
	for _, want := range []string{"# 环境清单：qtsa", "| 192.0.2.10 | node0 |", "| 青藤现在连的数据库 | CE（ob-svc:2881，登录名 root@qt） |"} {
		if !strings.Contains(printed.String(), want) {
			t.Errorf("清单里缺少 %s\n%s", want, printed.String())
		}
	}
	if strings.Contains(printed.String(), "secret-pw") {
		t.Error("清单里出现了口令")
	}
	for path, mode := range map[string]os.FileMode{saved[0]: 0600, filepath.Dir(saved[0]): 0700} {
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != mode {
			t.Errorf("%s 的权限应为 %o：%v", path, mode, err)
		}
	}
}

func captured(t *testing.T, fn func()) string {
	t.Helper()
	stdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	fn()
	w.Close()
	os.Stdout = stdout
	var out bytes.Buffer
	if _, err := out.ReadFrom(r); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestDaemonSwitchesDirectionOnlyWhileARoundWithReverseSyncIsOnEnterprise(t *testing.T) {
	ctx, home := context.Background(), t.TempDir()
	if err := os.Mkdir(filepath.Join(home, "state"), 0700); err != nil {
		t.Fatal(err)
	}
	fakeKube := filepath.Join(home, "kubectl")
	if err := os.WriteFile(fakeKube, []byte("#!/bin/sh\nprintf '%s\\n' '{\"metadata\":{\"uid\":\"namespace\"}}'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	a := &app{home: home, execute: true, cfg: &config.Config{Kubectl: fakeKube, Schemas: []string{"qt"},
		CE: config.Side{Host: "ce", Port: 2881, Tenant: "qt", Version: "4.2"},
		EE: config.Side{Host: "ee", Port: 2883, Tenant: "qt", Cluster: "cluster", Version: "4.3"}}}
	forward := &mirror.Engine{Home: home, Scope: a.scope(), Open: func(context.Context) (mirror.Store, mirror.Store, error) {
		t.Fatal("企业版期间正向同步打开了数据库")
		return nil, nil, nil
	}}
	save := func(phase string, reverse bool) {
		data, _ := json.Marshal(cutover.Record{Phase: phase, Cycle: "current", ChangeID: "change", Snapshot: "original", NamespaceUID: "namespace", Reverse: reverse,
			Schemas: []string{"qt"}, Routes: map[string]string{"CE": "ce:2881/qt//4.2", "EE": "ee:2883/qt/cluster/4.3"}})
		if err := os.WriteFile(filepath.Join(home, "state", "cutover.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	// 青藤在企业版上，这一轮打开了反向同步：常驻服务跑的是反向的一轮。
	// 这里没有填 APP_HOST，反向的保险在连数据库之前就拦住了，正好看出走的是哪一条路。
	save("ee", true)
	if out := captured(t, func() { a.round(ctx, forward, true) }); !strings.Contains(out, "反向同步本轮没有执行：反向同步需要 .env 里的 APP_HOST 和 APP_PORT") {
		t.Fatalf("企业版期间应当执行反向的一轮：%s", out)
	}
	if out := captured(t, func() { a.execute = false; a.sync(ctx, mirror.Incremental); a.execute = true }); !strings.Contains(out, "方向已对调") || !strings.Contains(out, "按企业版修正") {
		t.Fatalf("手工同步的预览应当说明方向已对调：%s", out)
	}
	// 反向的状态放在 reverse/ 下，不碰正向的。
	if _, err := os.Stat(filepath.Join(home, "state", "sync.json")); !os.IsNotExist(err) {
		t.Fatal("反向的一轮不应写正向的状态文件")
	}

	// 没有打开反向同步的轮次，以及切换进行到别的阶段时：两个方向都不写。
	for _, c := range []struct {
		phase   string
		reverse bool
	}{{"ee", false}, {"stopping-ce", true}, {"publishing-ce", true}, {"resuming-ee", true}} {
		save(c.phase, c.reverse)
		out := captured(t, func() { a.round(ctx, forward, true) })
		if !strings.Contains(out, "常规同步已暂停") || strings.Contains(out, "反向") {
			t.Fatalf("阶段 %s（反向同步 %v）不应执行任何一轮：%s", c.phase, c.reverse, out)
		}
	}
}

func TestReverseFlagIsOnlyForTheReadOnlyPlan(t *testing.T) {
	for _, command := range [][]string{{"sync", "once", "--reverse"}, {"sync", "full", "--reverse", "--execute"}, {"switch", "to-ee", "--reverse"}} {
		if err := run(context.Background(), append(command, "--home", t.TempDir())); err == nil || !strings.Contains(err.Error(), "--reverse 只可用于 sync plan") {
			t.Errorf("%v：%v", command, err)
		}
	}
	if err := run(context.Background(), []string{"switch", "to-ee", "--accept-loss", "--home", t.TempDir()}); err == nil || !strings.Contains(err.Error(), "--accept-loss 只可用于 switch to-ce") {
		t.Errorf("--accept-loss 用在了别的命令上：%v", err)
	}
}

func TestVersionObservationsRequireAnExplicitReadOnlyBlock(t *testing.T) {
	for _, args := range [][]string{
		{"sync", "observe-versions", "--table", "app.t"},
		{"sync", "observe-versions", "--chunk", "1"},
		{"sync", "observe-versions", "--table", "app.t", "--chunk", "1", "--execute"},
		{"sync", "once", "--table", "app.t", "--chunk", "1"},
	} {
		if err := run(context.Background(), args); err == nil || !strings.Contains(err.Error(), "--table") {
			t.Fatalf("%v did not reject selection or writes before loading the profile: %v", args, err)
		}
	}
}

// tidyHome 建一个运行目录：files 的键是相对路径，值是文件距今多少天。
func tidyHome(t *testing.T, files map[string]int) (*app, string) {
	t.Helper()
	t.Setenv("QT_KING_RECOVERY_DIR", t.TempDir())
	home := t.TempDir()
	for rel, days := range files {
		path := filepath.Join(home, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-time.Duration(days) * 24 * time.Hour)
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
		if filepath.Base(path) == "snapshot.json" {
			if err := os.Chtimes(filepath.Dir(path), at, at); err != nil {
				t.Fatal(err)
			}
		}
	}
	return &app{home: home, cfg: &config.Config{Home: home, Tidy: true, TidyArchives: 2, TidyLogFiles: 30, TidyLogMonths: 12}}, home
}

func present(home string, rels ...string) (found []string) {
	for _, rel := range rels {
		if _, err := os.Lstat(filepath.Join(home, rel)); err == nil {
			found = append(found, rel)
		}
	}
	return found
}

func TestTidyPreviewChangesNothingAndExecutionRecordsEveryArchiveItDeletes(t *testing.T) {
	archives := []string{"backups/ce-20261201-000000-1.qtb", "backups/ce-20261202-000000-1.qtb", "backups/ce-20261203-000000-1.qtb", "backups/ce-20261204-000000-1.qtb"}
	a, home := tidyHome(t, map[string]int{archives[0]: 5, archives[1]: 4, archives[2]: 3, archives[3]: 2, "qt-king.aaaaaaa": 9, "qt-king.bbbbbbb": 8, "qt-king.ccccccc": 7})
	if err := a.tidy(); err != nil {
		t.Fatal(err)
	}
	if len(present(home, archives...)) != 4 || len(present(home, "logs/tidy.log", "logs/changes.jsonl", "state/tidy.json", "qt-king.aaaaaaa")) != 1 {
		t.Fatal("预览不应改动任何东西")
	}

	a.execute = true
	held, err := lock.Acquire(home, "switch to-ee")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.tidy(); !errors.Is(err, lock.ErrBusy) || len(present(home, archives...)) != 4 {
		t.Fatalf("切换拿着锁时不应整理：%v", err)
	}
	held()
	if err := a.tidy(); err != nil {
		t.Fatal(err)
	}
	if left := present(home, archives...); strings.Join(left, " ") != archives[2]+" "+archives[3] {
		t.Fatalf("应当只留最近两份归档：%v", left)
	}
	if left := present(home, "qt-king.aaaaaaa", "qt-king.bbbbbbb", "qt-king.ccccccc"); strings.Join(left, " ") != "qt-king.bbbbbbb qt-king.ccccccc" {
		t.Fatalf("应当只留最近两个旧程序：%v", left)
	}
	changes, err := record.ReadChanges(filepath.Join(home, "logs", "changes.jsonl"))
	if err != nil || len(changes) != 2 {
		t.Fatalf("删掉的两份归档应各有一条变更记录：%v %v", changes, err)
	}
	for _, c := range changes {
		if c.Status != "done" || !strings.HasPrefix(c.Statement, "自动整理：删除旧归档 ce-2026120") || !strings.Contains(c.Rollback, "不能恢复") || c.Where != "管理机 "+filepath.Join(home, "backups") {
			t.Fatalf("变更记录不完整：%+v", c)
		}
	}
	note, _ := os.ReadFile(filepath.Join(home, "logs", "tidy.log"))
	if strings.Count(string(note), "\n") != 3 || strings.Count(string(note), " 删除 backups/ce-") != 2 || !strings.Contains(string(note), " 删除 qt-king.aaaaaaa（") {
		t.Fatalf("每一件都应记进 logs/tidy.log：%q", note)
	}
	if len(present(home, "state/tidy.json")) != 1 {
		t.Fatal("整理之后应记下时间")
	}
}

func TestTidyLeavesWhatTheRoundInProgressAndThePreparedRoundUse(t *testing.T) {
	files := map[string]int{"backups/ce-20261001-000000-1.qtb": 60, "backups/ce-20261101-000000-1.qtb": 30,
		"backups/ce-20261204-000000-1.qtb": 4, "backups/ce-20261205-000000-1.qtb": 3, "backups/ce-20261206-000000-1.qtb": 2,
		"snapshots/bound/snapshot.json": 60}
	for i := 2; i <= 7; i++ {
		files["snapshots/ce-2026120"+string(rune('0'+i))+"/snapshot.json"] = i
	}
	a, home := tidyHome(t, files)
	a.execute = true
	// 进行中的一轮绑定 60 天前的快照和归档；最新的快照（准备好还没切的一轮）绑定 30 天前的归档。
	rec := cutover.Record{Phase: "ee", Cycle: "current", ChangeID: "change", NamespaceUID: "namespace", Snapshot: filepath.Join(home, "snapshots", "bound"),
		Recovery: &cutover.RecoveryPoint{Path: filepath.Join(home, "backups", "ce-20261001-000000-1.qtb")}}
	data, _ := json.Marshal(rec)
	prepared, _ := json.Marshal(map[string]string{"path": filepath.Join(home, "backups", "ce-20261101-000000-1.qtb")})
	for path, content := range map[string][]byte{"state/cutover.json": data, "snapshots/ce-20261202/recovery-point.json": prepared} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(home, path)), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, path), content, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.tidy(); err != nil {
		t.Fatal(err)
	}
	left := present(home, "backups/ce-20261001-000000-1.qtb", "backups/ce-20261101-000000-1.qtb", "backups/ce-20261204-000000-1.qtb",
		"backups/ce-20261205-000000-1.qtb", "backups/ce-20261206-000000-1.qtb", "snapshots/bound", "snapshots/ce-20261207", "snapshots/ce-20261206")
	want := "backups/ce-20261001-000000-1.qtb backups/ce-20261101-000000-1.qtb backups/ce-20261205-000000-1.qtb backups/ce-20261206-000000-1.qtb snapshots/bound snapshots/ce-20261206"
	if strings.Join(left, " ") != want {
		t.Fatalf("留下的：%v\n应为：%s", left, want)
	}
}

func TestTidyWaitsWhileASwitchIsMidway(t *testing.T) {
	a, home := tidyHome(t, map[string]int{"backups/ce-20261201-000000-1.qtb": 9, "backups/ce-20261202-000000-1.qtb": 8, "backups/ce-20261203-000000-1.qtb": 7})
	a.execute = true
	for _, phase := range []string{"stopping-ee", "publishing-ee", "resuming-ee", "stopping-ce", "publishing-ce", "resuming-ce"} {
		data, _ := json.Marshal(cutover.Record{Phase: phase, Cycle: "current", ChangeID: "change", Snapshot: "original", NamespaceUID: "namespace"})
		if err := os.MkdirAll(filepath.Join(home, "state"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, "state", "cutover.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := a.tidy(); err == nil || !strings.Contains(err.Error(), "切换停在中途") {
			t.Fatalf("%s：%v", phase, err)
		}
		if err := os.WriteFile(filepath.Join(home, "state", "tidy.json"), []byte(`{"next":"2020-01-01T00:00:00Z"}`), 0600); err != nil {
			t.Fatal(err)
		}
		a.tidyIfDue()
		if len(present(home, "backups/ce-20261201-000000-1.qtb")) != 1 {
			t.Fatalf("%s：切换停在中途时不应删除任何东西", phase)
		}
	}
	// 切换记录读不出来时同样不动。
	if err := os.WriteFile(filepath.Join(home, "state", "cutover.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.tidy(); err == nil || len(present(home, "backups/ce-20261201-000000-1.qtb")) != 1 {
		t.Fatalf("切换记录读不出来时不应整理：%v", err)
	}
}

func TestProjectedTidyIsReadOnly(t *testing.T) {
	files := map[string]int{"qt-king.1111111": 0, "qt-king.2222222": 0, "qt-king.3333333": 0}
	a, home := tidyHome(t, files)
	a.nextTidy = true
	if err := a.tidy(); err != nil {
		t.Fatal(err)
	}
	for name := range files {
		if _, err := os.Stat(filepath.Join(home, name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, cmd := range [][]string{{"tidy", "--next", "--execute"}, {"backup", "full", "--next"}} {
		if err := run(t.Context(), cmd); err == nil || !strings.Contains(err.Error(), "--next") {
			t.Fatalf("accepted %v: %v", cmd, err)
		}
	}
}

func TestTheServiceAnnouncesTidyingThenDoesItADayLaterAndOnlyWhenTurnedOn(t *testing.T) {
	old := "backups/ce-20261201-000000-1.qtb"
	a, home := tidyHome(t, map[string]int{old: 9, "backups/ce-20261202-000000-1.qtb": 8, "backups/ce-20261203-000000-1.qtb": 7})
	a.tidyIfDue()
	if len(present(home, old, "state/tidy.json")) != 2 {
		t.Fatal("新装上的第一天只排时间，不动手")
	}
	a.tidyIfDue()
	if len(present(home, old)) != 1 {
		t.Fatal("没到时间不应整理")
	}
	due := []byte(`{"next":"2020-01-01T00:00:00Z"}`)
	if err := os.WriteFile(filepath.Join(home, "state", "tidy.json"), due, 0600); err != nil {
		t.Fatal(err)
	}
	a.cfg.Tidy = false
	a.tidyIfDue()
	if len(present(home, old)) != 1 {
		t.Fatal("TIDY=off 时常驻服务不整理")
	}
	a.cfg.Tidy = true
	a.tidyIfDue()
	if len(present(home, old)) != 0 {
		t.Fatal("到时间应当整理")
	}
	if after, _ := os.ReadFile(filepath.Join(home, "state", "tidy.json")); bytes.Equal(after, due) || !bytes.Contains(after, []byte(`"last"`)) {
		t.Fatalf("整理之后应排下一次：%s", after)
	}
}

func TestTidyUsesExplicitPreparedSnapshotAndFailsClosedOnDamagedBinding(t *testing.T) {
	const old = "backups/ce-20261001-000000-7.qtb"
	files := map[string]int{old: 60, "backups/ce-20261205-000000-1.qtb": 3, "backups/ce-20261206-000000-1.qtb": 2, "snapshots/selected/snapshot.json": 60}
	for i := 1; i < 7; i++ {
		files[fmt.Sprintf("snapshots/new%d/snapshot.json", i)] = i
	}
	a, h := tidyHome(t, files)
	a.execute = true
	if err := os.MkdirAll(filepath.Join(h, "state"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h, "state", "qt-switch-prepared"), []byte("selected\n"), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(h, "snapshots", "selected", "recovery-point.json")
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.tidy(); err == nil {
		t.Fatal("accepted unreadable selected binding")
	}
	raw, _ := json.Marshal(map[string]string{"path": filepath.Join(h, old)})
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.tidy(); err != nil {
		t.Fatal(err)
	}
	if len(present(h, old, "snapshots/selected")) != 2 {
		t.Fatal("removed selected preparation")
	}
}

func TestSkippedTidyKeepsLastSuccessAndRetriesNextRound(t *testing.T) {
	a, h := tidyHome(t, nil)
	prev := time.Now().Add(-25 * time.Hour)
	if err := tidy.Done(h, prev); err != nil {
		t.Fatal(err)
	}
	rec := cutover.Record{Cycle: "x", Phase: "stopping-ce", ChangeID: "c", NamespaceUID: "uid", Snapshot: "selected"}
	b, _ := json.Marshal(rec)
	path := filepath.Join(h, "state", "cutover.json")
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	a.tidyIfDue()
	n, last, _ := tidy.Next(h)
	_, outcome, _ := tidy.LastAttempt(h)
	if last != prev.Format("2006-01-02 15:04:05") || n.After(time.Now()) || outcome != "跳过" {
		t.Fatal(last, n, outcome)
	}
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	a.tidyIfDue()
	_, outcome, _ = tidy.LastAttempt(h)
	if outcome != "失败" {
		t.Fatal(outcome)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	a.tidyIfDue()
	_, outcome, _ = tidy.LastAttempt(h)
	if outcome != "成功" {
		t.Fatal(outcome)
	}
}

func TestStatusRechecksCycleAfterWaitingAndLabelsAnUnfinishedRound(t *testing.T) {
	home := t.TempDir()
	a := &app{home: home, cfg: &config.Config{Home: home}}
	r := &mirror.Round{Start: time.Now().Format(time.RFC3339Nano), Mode: "增量"}
	if !strings.Contains(summary(r), "尚未结束") || strings.Contains(summary(r), "未成功") {
		t.Fatal(summary(r))
	}
	if err := mirror.SaveGlobal(home, &mirror.Global{Last: r}); err != nil {
		t.Fatal(err)
	}
	before := statusWait
	statusWait = 100 * time.Millisecond
	defer func() { statusWait = before }()
	rec := cutover.Record{Cycle: "new", Phase: "stopping-ee", ChangeID: "c", NamespaceUID: "uid", Snapshot: "selected"}
	raw, _ := json.Marshal(rec)
	written := make(chan error, 1)
	go func() {
		time.Sleep(10 * time.Millisecond)
		written <- os.WriteFile(filepath.Join(home, "state", "cutover.json"), raw, 0600)
	}()
	_, err := a.statusRecord(context.Background())
	if e := <-written; e != nil {
		t.Fatal(e)
	}
	if err == nil || !strings.Contains(err.Error(), "stopping-ee") {
		t.Fatal(err)
	}
}
