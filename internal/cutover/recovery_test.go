package cutover

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"qt-king/internal/db"
	"qt-king/internal/dbtest"
	"qt-king/internal/lock"
)

func TestCEClientIsolationAndInventory(t *testing.T) {
	e := newEnv(t)
	e.sw.Cfg.CEProbeContainers = []string{"deployment/titan-backup/titan-backup"}
	f := e.kube
	spec := Obj{"volumes": []any{Obj{"name": "secrets", "secret": Obj{"secretName": DBSecret}}}, "initContainers": []any{Obj{"name": "titan-init", "command": []any{"sh", "-c", "dockerize -secretdir /var/secrets/ -encSecret /var/secrets/mysql_passwd:" + ceClientFile}, "volumeMounts": []any{Obj{"name": "secrets", "mountPath": "/var/secrets/"}}}}}
	st := Obj{"kind": "StatefulSet", "metadata": meta("obclient"), "spec": Obj{"replicas": 1.0, "template": Obj{"spec": spec}}}
	f.objects[ref(st)] = st
	dest := filepath.Join(e.sw.Home, "snapshots", "client")
	if err := Snapshot(ctx, e.sw.Cl, dest, e.sw.Cfg.CEEndpoint); err != nil {
		t.Fatal(err)
	}
	refs, _ := os.ReadFile(filepath.Join(dest, "secret-refs.tsv"))
	if !strings.Contains(string(refs), "statefulset/obclient\t"+DBSecret) {
		t.Fatal("secret-only client omitted")
	}
	if shared, err := e.sw.checkCEClient(ctx, f.value(DBSecret)); err != nil || !shared {
		t.Fatal("a client on the shared credential must be reported, not refused", shared, err)
	}
	for _, execute := range []bool{false, true, true} {
		if err := IsolateClient(ctx, e.sw.Cl, e.sw.Cfg, execute); err != nil {
			t.Fatal(err)
		}
		if !execute && (len(f.patches) != 0 || f.objects["secret/"+ceClientSecret] != nil) {
			t.Fatal("preparation preview wrote to cluster")
		}
	}
	if len(f.patches) != 1 || len(dict(f.objects["secret/"+ceClientSecret], "data")) != 2 {
		t.Fatal("expected one rollout and a two-key secret")
	}
	if shared, err := e.sw.checkCEClient(ctx, f.value(DBSecret)); err != nil || shared {
		t.Fatal(shared, err)
	}
	script := list(podSpec(st), "initContainers")[0]["command"].([]any)[2].(string)
	if !strings.Contains(script, "umask 077") || !strings.Contains(script, "chmod 0600") {
		t.Fatal("missing permission guard")
	}
}
func TestReturnValidatesSnapshotPasswordAndEgressBeforeStop(t *testing.T) {
	e := newEnv(t)
	e.sw.Cfg.CEProbeContainers = []string{"deployment/titan-backup/titan-backup"}
	e.mustRun(true)
	n := len(e.kube.patches)
	data := dict(e.kube.objects["secret/"+DBSecret], "data")
	key := data["pbeconfig"]
	data["pbeconfig"] = "Y2hhbmdlZA=="
	if err := e.sw.Run(ctx, false); err == nil || len(e.kube.patches) != n {
		t.Fatal("accepted rotated encryption configuration", err)
	}
	data["pbeconfig"] = key
	e.kube.ceReply = "4.2.0.0\tOceanBase_CE\tqt\tanother_user\n"
	if err := e.sw.Run(ctx, false); err == nil || len(e.kube.patches) != n {
		t.Fatal("accepted the wrong application identity")
	}
	e.kube.ceReply = "4.2.0.0\tOceanBase_CE\tqt\troot\n"
	e.kube.badINI = true
	if err := e.sw.Run(ctx, false); err == nil || e.phase() != "resuming-ce" {
		t.Fatal("marked rollback complete with stale Web credentials", err)
	}
	e.kube.badINI = false
	e.kube.webDB = "other_schema"
	if err := e.sw.Run(ctx, false); err == nil || e.phase() != "resuming-ce" {
		t.Fatal("accepted a different Web database with the correct host and login", err)
	}
	e.kube.webDB = ""
	e.mustRun(false)
}
func TestBaselineRequiresMatchingScheduledBackupAndCleanup(t *testing.T) {
	e := newEnv(t)
	st := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	last := st.Add(24 * time.Hour)
	prefix := last.Format(time.RFC3339) + " "
	file := "mysql-backup-20261202000000.tar.gz"
	e.kube.scheduler = schedulerState{Started: float64(st.Unix()), Now: float64(last.Add(time.Hour).Unix()), Archive: float64(last.Unix()), ArchiveName: file, FileTime: float64(st.Add(time.Hour).Unix()), Clean: true, Backup: true, Schema: "qt"}
	e.kube.jobLog = prefix + "开始MySQL备份\n" + prefix + "running /usr/bin/mysqldump-ob -h ob-svc -P2881 -uroot@qt -pEXAMPLE\n" + prefix + "Done, mysql's backup file is created as /tmp/" + file + "\n" + prefix + "MySQL备份完成"
	if err := e.sw.BackupStatus(ctx); err != nil {
		t.Fatal(err)
	}
	e.kube.scheduler.Schema = "unexpected"
	if err := e.sw.BackupStatus(ctx); err == nil {
		t.Fatal("accepted cleanup outside scope")
	}
	e.kube.scheduler.Schema = "qt"
	e.kube.jobLog = strings.ReplaceAll(e.kube.jobLog, "-h ob-svc", "-h wrong")
	if err := e.sw.BackupStatus(ctx); err == nil || strings.Contains(err.Error(), "EXAMPLE") {
		t.Fatal("accepted wrong cached route or disclosed password", err)
	}
	e.kube.jobLog += "\n" + prefix + "mysql: 失败"
	if err := e.sw.BackupStatus(ctx); err == nil {
		t.Fatal("failed backup reported successful")
	}
}
func TestFinalWebProductSectionAndSlave(t *testing.T) {
	php, err := exec.LookPath("php")
	if err != nil {
		t.Skip("PHP CLI unavailable")
	}
	const cipher = "example-cipher"
	sum := sha256.Sum256([]byte(cipher))
	want, _ := json.Marshal([]string{"db", "2881", "root@local", hex.EncodeToString(sum[:])})
	var ini strings.Builder
	ini.WriteString("[common]\n")
	for _, g := range []string{"titan", "titan_user", "titan_monitor", "titan_back", "titan_java", "titan_connect", "agent_monitor", "titan_monitor.slave"} {
		k := "database." + g
		ini.WriteString(k + ".dsn=\"mysql:host=db;port=2881;dbname=sample\"\n")
		if !strings.HasSuffix(g, ".slave") {
			ini.WriteString(k + ".user=\"root@local\"\n" + k + ".password=\"" + cipher + "\"\n")
		}
	}
	ini.WriteString("[product:common]\n")
	p := filepath.Join(t.TempDir(), "application.ini")
	// 通过时输出 ok，没通过时输出叹号加上没通过的那一项。
	check := func(contents, result string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command(php, "-r", webINIProbe, "--", string(want), p).Output()
		if err != nil || string(out) != result {
			t.Fatalf("got %q, want %q: %v", out, result, err)
		}
	}
	check(ini.String(), "ok")
	check(ini.String()+"database.titan_monitor.slave.dsn=\"mysql:host=other;port=2881;dbname=sample\"\n", "!route")
	check(ini.String()+"database.titan.password=\"old\"\n[unused]\ndatabase.titan.password=\""+cipher+"\"\n", "!credential")
	check(ini.String()+"database.extra.dsn=\"mysql:unix_socket=/tmp/s;dbname=sample\"\n", "!dsn")
	check(strings.Replace(ini.String(), "database.titan_back.", "database.renamed.", -1), "!groups")
	check(strings.Replace(ini.String(), "[product:common]", "[other:common]", 1), "!layout")
}

func sharedClient(secrets ...string) Obj {
	var volumes []any
	for _, name := range secrets {
		volumes = append(volumes, Obj{"name": "v-" + name, "secret": Obj{"secretName": name}})
	}
	spec := Obj{"volumes": volumes, "containers": []any{Obj{"name": "obclient"}}}
	return Obj{"kind": "StatefulSet", "metadata": meta("obclient"), "spec": Obj{"replicas": 1.0, "template": Obj{"spec": spec}}}
}

// 隔离是可选的：管理客户端仍用共享凭据时，往返都能完成，工具把后果和处理办法说清楚。
func TestRoundTripWithSharedCEClientIsAllowedAndExplained(t *testing.T) {
	e := newEnv(t)
	e.sw.Cfg.CEProbeContainers = []string{"deployment/titan-backup/titan-backup"}
	st := sharedClient(DBSecret)
	e.kube.objects[ref(st)] = st
	e.mustRun(true)
	if e.phase() != "ee" || !e.logged("仍在使用共享凭据", "switch isolate-client") {
		t.Fatal("forward did not explain the shared credential", e.logs)
	}
	if e.kube.objects["secret/"+ceClientSecret] != nil {
		t.Fatal("forward created the private secret on its own")
	}
	// 企业版期间它重启过：就绪探针用企业版口令登不上 CE。
	e.kube.notReady = map[string]bool{"obclient-0": true}
	e.mustRun(false)
	if e.phase() != "" || !e.logged("kubectl -n qtsa delete pod obclient-0") {
		t.Fatal("return did not say how to recover the client", e.logs)
	}
}

func TestForwardRefusesHalfIsolatedCEClient(t *testing.T) {
	for label, st := range map[string]Obj{"both credentials": sharedClient(DBSecret, ceClientSecret), "private secret missing": sharedClient(ceClientSecret)} {
		e := newEnv(t)
		e.kube.objects[ref(st)] = st
		if err := e.sw.Run(ctx, true); err == nil || len(e.kube.patches) != 0 || e.phase() != "" {
			t.Fatal(label, err)
		}
	}
}

func TestForwardRequiresIndependentCEExitWhenSharedPasswordChanges(t *testing.T) {
	for _, exit := range []string{"statefulset/obclient/obclient=obclient", "obclient-0/obclient=obclient"} {
		for _, explicit := range []bool{false, true} {
			e := newEnv(t)
			st := sharedClient(DBSecret)
			e.kube.objects[ref(st)] = st
			exits := []string{"deployment/titan-backup/titan-backup", exit}
			if explicit {
				e.sw.Cfg.CEProbeContainers = exits
			} else {
				e.sw.Cfg.ProbeContainers = exits
			}
			for _, execute := range []bool{false, true} {
				e.sw.Execute = execute
				err := e.sw.Run(ctx, true)
				if err == nil || !strings.Contains(err.Error(), "CE_PROBE_CONTAINERS") || len(e.kube.patches) != 0 || e.phase() != "" {
					t.Fatal(exit, explicit, execute, err)
				}
			}
			e.sw.Cfg.AppPassword = e.sw.Cfg.CE.Password
			if shared, err := e.sw.checkCEClient(ctx, e.kube.value(DBSecret)); !shared || err != nil {
				t.Fatal("equal passwords do not invalidate the local CE probe", shared, err)
			}
		}
	}
}

// 探针认不出或对不上时，报错要指出是哪一项。
func TestProbeFailuresNameTheItem(t *testing.T) {
	e := newEnv(t)
	e.kube.scheduler = schedulerState{Problem: "cleanup", Now: 1}
	if err := e.sw.BackupStatus(ctx); err == nil || !strings.Contains(err.Error(), "认不出定时清理程序") {
		t.Fatal(err)
	}
	e.kube.scheduler = schedulerState{Problem: "credential", Now: 1}
	if err := e.sw.BackupStatus(ctx); err == nil || !strings.Contains(err.Error(), "与已发布的凭据不一致") {
		t.Fatal(err)
	}
	e.kube.iniProblem = "route"
	err := Snapshot(ctx, e.sw.Cl, filepath.Join(e.sw.Home, "snapshots", "again"), e.sw.Cfg.CEEndpoint)
	if err == nil || !strings.Contains(err.Error(), "地址或端口不是所选方向的值") {
		t.Fatal(err)
	}
}

// Wisteria 启动时要访问 user-srv，user-srv 没有副本时它不会就绪。
// 恢复顺序里 Wisteria 排在前面，所以不能等它就绪了才去启动 user-srv。
func TestResumeDoesNotWaitForAComponentThatNeedsALaterOne(t *testing.T) {
	e := newEnv(t)
	e.kube.needs = map[string]string{Wisteria: "deployment/titan-user-srv"}
	e.sw.Cfg.CEProbeContainers = []string{"deployment/titan-backup/titan-backup"}
	e.mustRun(true)
	if e.phase() != "ee" || e.direction() == "ob-svc:2881" {
		t.Fatal("切出没有完成", e.phase(), e.direction())
	}
	e.mustRun(false)
	if e.phase() != "" || e.direction() != "ob-svc:2881" {
		t.Fatal("切回没有完成", e.phase(), e.direction())
	}
}

func TestReverseExitRequiresTheVerifiedArchiveOfThisCycle(t *testing.T) {
	for _, fault := range []string{"missing receipt", "missing file", "damaged", "changed content with original metadata", "prior snapshot", "prior return", "other physical tenant", "wrong scope", "wrong SCN", "wrong seal"} {
		t.Run(fault, func(t *testing.T) {
			e := reverseEnv(t)
			file := recoveryFile(e.sw.Dest, false)
			var p RecoveryPoint
			if err := readJSON(file, &p); err != nil {
				t.Fatal(err)
			}
			var err error
			switch fault {
			case "missing receipt":
				err = os.Remove(file)
			case "missing file":
				err = os.Remove(p.Path)
			case "damaged":
				err = os.Truncate(p.Path, 17)
			case "changed content with original metadata":
				info, err := os.Stat(p.Path)
				if err != nil {
					t.Fatal(err)
				}
				content, err := os.ReadFile(p.Path)
				if err != nil {
					t.Fatal(err)
				}
				content[len(content)/2] ^= 0xff
				if err := os.WriteFile(p.Path, content, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(p.Path, info.ModTime(), info.ModTime()); err != nil {
					t.Fatal(err)
				}
			case "prior snapshot":
				p.ChangeID = "other"
				err = writeJSON(file, p)
			case "prior return":
				err = os.MkdirAll(filepath.Join(e.sw.Home, "state"), 0700)
				if err == nil {
					err = writeJSON(filepath.Join(e.sw.Home, "state", "last-return.json"), "intervening-cutover")
				}
			case "other physical tenant":
				p.TenantKey = "another"
				err = writeJSON(file, p)
			case "wrong scope":
				e.sw.Cfg.Schemas = []string{"qt", "qt_patrol"}
			case "wrong SCN":
				p.SCN++
				err = writeJSON(file, p)
			case "wrong seal":
				p.Seal = "changed"
				err = writeJSON(file, p)
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, execute := range []bool{false, true} {
				e.sw.Execute = execute
				if err := e.sw.Run(ctx, true); err == nil || len(e.kube.patches) != 0 || e.phase() != "" || e.replica.rounds != 0 {
					t.Fatalf("execute=%v, archive %s reached a stop: %v", execute, fault, err)
				}
			}
		})
	}
}

func TestSwitchRejectsArchiveEditedAfterVerification(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("target lacks the Unix change-time check")
	}
	for _, execute := range []bool{false, true} {
		e := reverseEnv(t)
		e.sw.Execute = execute
		var point RecoveryPoint
		if err := readJSON(recoveryFile(e.sw.Dest, false), &point); err != nil {
			t.Fatal(err)
		}
		verifyLogged := false
		e.sw.Logf = func(format string, args ...any) {
			if !strings.Contains(format, "本轮已通读核验") {
				return
			}
			verifyLogged = true
			info, err := os.Stat(point.Path)
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(point.Path)
			if err != nil {
				t.Fatal(err)
			}
			data[len(data)/2] ^= 0xff
			if err := os.WriteFile(point.Path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(point.Path, info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
		}
		err := e.sw.Run(ctx, true)
		if !verifyLogged || err == nil || !strings.Contains(err.Error(), "在校验后发生变化") ||
			len(e.kube.patches) != 0 || e.phase() != "" {
			t.Fatalf("execute=%v, changed recovery archive reached a stop: %v", execute, err)
		}
	}
}

func TestStoppedArchiveIsExplicitAndBoundAfterTheDrain(t *testing.T) {
	e := reverseEnv(t)
	e.ce.Handlers = append(e.ce.Handlers, dbtest.Handler{Match: "UNIX_TIMESTAMP(NOW(6))", Rows: dbtest.Rows(dbtest.Row(1796477999999999))})
	e.sw.PauseForBackup = true
	if err := e.sw.Run(ctx, true); err != nil {
		t.Fatal(err)
	}
	rec, err := LoadRecord(e.sw.Home)
	if err != nil || rec.Phase != "stopping-ee" || rec.DrainSCN <= 0 || !rec.RequireDrained || stoppedWriters(ctx, e.sw.Cl) != nil ||
		e.direction() != "ob-svc:2881" || e.replica.rounds != 0 {
		t.Fatalf("did not pause after draining: %+v %v", rec, err)
	}
	e.sw.PauseForBackup = false
	if err := e.sw.Run(ctx, true); err == nil {
		t.Fatal("online archive authorized resuming a stopped backup")
	}
	point, err := NewRecoveryPoint(ctx, e.sw.Cl, e.sw.Dest, e.sw.Cfg, filepath.Join(t.TempDir(), "stopped.qtb"))
	if err != nil {
		t.Fatal(err)
	}
	e.ce.sessions = 1
	if err := point.CheckDrained(ctx, e.sw.Cl, e.sw.Cfg, e.sw.OpenCE); err == nil {
		t.Fatal("accepted a still-connected CE writer")
	}
	bindTestArchive(t, e)
	var valid RecoveryPoint
	file := recoveryFile(e.sw.Dest, true)
	if err := readJSON(file, &valid); err != nil {
		t.Fatal(err)
	}
	otherCycle, beforeDrain := valid, valid
	otherCycle.Cycle = "elsewhere"
	beforeDrain.SCN = rec.DrainSCN - 1
	for _, p := range []RecoveryPoint{otherCycle, beforeDrain} {
		if err := writeJSON(file, p); err != nil {
			t.Fatal(err)
		}
		if err := e.sw.Run(ctx, true); err == nil || e.replica.rounds != 0 {
			t.Fatal("accepted another stopped point")
		}
	}
	if err := writeJSON(file, valid); err != nil {
		t.Fatal(err)
	}
	e.mustRun(true)
	rec, err = LoadRecord(e.sw.Home)
	if err != nil || rec.DrainedRecovery == nil || *rec.DrainedRecovery != valid || rec.Recovery.Path == valid.Path {
		t.Fatal("missing distinct stopped and online recovery records")
	}
	e.mustRun(false)
}

func TestArchiveReadLeavesTheSyncLockAvailableUntilSwitchPreflight(t *testing.T) {
	e := reverseEnv(t)
	e.sw.Execute = false
	openArchive, openEE := e.sw.OpenRecoveryCE, e.sw.OpenEE
	var verified, underLock bool
	e.sw.OpenRecoveryCE = func(ctx context.Context) (db.Session, error) {
		release, err := lock.Acquire(e.sw.Home, "test regular sync")
		if err != nil {
			return nil, err
		}
		release()
		verified = true
		return openArchive(ctx)
	}
	e.sw.OpenEE = func(ctx context.Context) (db.Session, error) {
		release, err := lock.Acquire(e.sw.Home, "test conflicting switch")
		if err == nil {
			release()
			t.Fatal("switch preflight lacks writer lock")
		}
		if !errors.Is(err, lock.ErrBusy) {
			return nil, err
		}
		underLock = true
		return openEE(ctx)
	}
	if err := e.sw.Run(ctx, true); err != nil || !verified || !underLock || len(e.kube.patches) != 0 {
		t.Fatalf("bad lock order: %v", err)
	}
}

func TestSealedRecoveryPointAcrossInvocations(t *testing.T) {
	parent := os.Getenv("QT_KING_VERITY_TEST_DIR")
	if parent == "" {
		t.Skip("no fs-verity test directory supplied")
	}
	if dest := os.Getenv("QT_KING_VERITY_TRIAL_SNAPSHOT"); dest != "" {
		e := newEnv(t)
		e.sw.Dest = dest
		meta, err := Open(ctx, e.sw.Cl, dest)
		if err != nil {
			t.Fatal(err)
		}
		point, err := e.sw.recoveryPoint(ctx, e.ce, meta, nil, nil)
		if err != nil || !point.reused {
			t.Fatal("child could not verify the bound filesystem digest", err)
		}
		return
	}
	dir, err := os.MkdirTemp(parent, "qt-bound-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	e := newEnv(t)
	path := filepath.Join(dir, "online.qtb")
	bindTestArchiveAt(t, e, path, true)
	meta, err := Open(ctx, e.sw.Cl, e.sw.Dest)
	if err != nil {
		t.Fatal(err)
	}
	ce, err := e.sw.OpenRecoveryCE(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ce.Close()
	first, err := e.sw.recoveryPoint(ctx, ce, meta, nil, nil)
	if err != nil || !first.reused {
		t.Fatalf("kernel proof not reused: %v", err)
	}
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSealedRecoveryPointAcrossInvocations$")
	child.Env = append(os.Environ(), "QT_KING_VERITY_TRIAL_SNAPSHOT="+e.sw.Dest)
	if out, err := child.CombinedOutput(); err != nil {
		t.Fatalf("separate process: %s %v", out, err)
	}
	next, err := e.sw.recoveryPoint(ctx, ce, meta, first, nil)
	if err != nil || !next.reused {
		t.Fatal("bound resume", err)
	}
	bytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	copied, err := e.sw.recoveryPoint(ctx, ce, meta, first, nil)
	if err != nil || copied.reused {
		t.Fatal("a mutable copy must be fully read", err)
	}
	if err = os.Truncate(path, 17); err != nil {
		t.Fatal(err)
	}
	if _, err = e.sw.recoveryPoint(ctx, ce, meta, first, nil); err == nil {
		t.Fatal("accepted a damaged replacement")
	}
}
