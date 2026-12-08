package tidy

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 8, 12, 0, 0, 0, time.Local)

const day = 24 * time.Hour

var usual = Policy{Archives: 2, LogFiles: 5, LogMonths: 12}

// put 建一个文件，修改时间是 now 之前 age。
func put(t *testing.T, home, rel string, age time.Duration, content ...string) string {
	t.Helper()
	path := filepath.Join(home, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.Join(content, "")), 0o600); err != nil {
		t.Fatal(err)
	}
	old(t, path, age)
	return path
}

func old(t *testing.T, path string, age time.Duration) {
	t.Helper()
	if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
		t.Fatal(err)
	}
}

func scan(t *testing.T, home string, p Policy) *Plan {
	t.Helper()
	plan, err := Scan(home, p, now)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func apply(t *testing.T, home string, plan *Plan) {
	t.Helper()
	for _, a := range plan.Actions {
		if err := Do(home, a); err != nil {
			t.Fatalf("%s：%v", a, err)
		}
	}
}

// paths 返回某一种做法涉及的路径，排好序。
func paths(plan *Plan, kind string) []string {
	out := []string{}
	for _, a := range plan.Actions {
		if a.Kind == kind {
			out = append(out, filepath.ToSlash(a.Path))
		}
	}
	sort.Strings(out)
	return out
}

func manual(plan *Plan) []string {
	out := []string{}
	for _, m := range plan.Manual {
		out = append(out, filepath.ToSlash(m.Path))
	}
	sort.Strings(out)
	return out
}

func same(t *testing.T, what string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("%s\n得到：%v\n应为：%v", what, got, want)
	}
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func TestLogsKeepTheNewestInPlaceAndMoveTheRestByMonth(t *testing.T) {
	home := t.TempDir()
	for _, live := range []string{"rounds.jsonl", "changes.jsonl", "tidy.log", "qt-deploy.log"} {
		put(t, home, "logs/"+live, 90*day, "一直追加的文件\n")
	}
	put(t, home, "logs/check-20261208-100000-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", time.Hour)
	put(t, home, "logs/check-20261208-100001-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", 2*time.Hour)
	for i := 2; i <= 9; i++ { // 2 到 9 天前：7 天前是 12 月 1 日，8、9 天前落在 11 月
		put(t, home, fmt.Sprintf("logs/check-20261208-1000%02d-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", i), time.Duration(i)*day)
	}
	// 最近一次切换的输出很旧也留在原处，qt_switch.sh follow 要在 logs/ 根下找到它；更早的那次照常收起。
	put(t, home, "logs/qt-switch-to-ee-20261101-220000-1.log", 37*day)
	put(t, home, "logs/qt-switch-to-ce-20261020-220000-1.log", 49*day)
	if err := os.Mkdir(filepath.Join(home, "logs", "mine"), 0o700); err != nil {
		t.Fatal(err)
	}

	plan := scan(t, home, usual)
	// 最近 5 个是 a、b、2d、3d、4d，其余超过一天的收起。
	same(t, "收起的单次日志", paths(plan, Move), []string{"logs/check-20261208-100005-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/check-20261208-100006-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/check-20261208-100007-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json",
		"logs/check-20261208-100008-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/check-20261208-100009-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/qt-switch-to-ce-20261020-220000-1.log"})
	same(t, "不认识的条目", manual(plan), []string{"logs/mine"})
	if n, _ := plan.Count(Delete); n != 0 {
		t.Fatalf("不应删除任何东西：%v", plan.Actions)
	}
	put(t, home, "logs/archive/2026-12/check-20261208-100005-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", day, "早先收起的同名文件")
	apply(t, home, plan)
	// 收进哪个月看文件自己的时间，不看整理的时间。
	for _, want := range []string{"logs/archive/2026-11/check-20261208-100009-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/archive/2026-11/check-20261208-100008-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/archive/2026-12/check-20261208-100007-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json",
		"logs/archive/2026-12/check-20261208-100005-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/archive/2026-12/check-20261208-100005-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json.2",
		"logs/archive/2026-10/qt-switch-to-ce-20261020-220000-1.log", "logs/qt-switch-to-ee-20261101-220000-1.log",
		"logs/check-20261208-100000-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/check-20261208-100004-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", "logs/rounds.jsonl", "logs/changes.jsonl", "logs/tidy.log", "logs/qt-deploy.log"} {
		if !exists(filepath.Join(home, want)) {
			t.Fatalf("应当存在：%s", want)
		}
	}
	if kept, _ := os.ReadFile(filepath.Join(home, "logs/archive/2026-12/check-20261208-100005-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json")); string(kept) != "早先收起的同名文件" {
		t.Fatal("收起时覆盖了已有的同名文件")
	}
	if again := scan(t, home, usual); len(again.Actions) != 0 {
		t.Fatalf("整理过一遍之后不应再有事可做：%v", again.Actions)
	}
}

func TestMonthsOfMovedLogsExpire(t *testing.T) {
	home := t.TempDir()
	put(t, home, "logs/archive/2025-11/check-20261208-100010-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", 380*day, "旧")
	put(t, home, "logs/archive/2025-12/check-20261208-100011-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", 350*day)
	put(t, home, "logs/archive/2026-12/check-20261208-100012-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json", 3*day)
	put(t, home, "logs/archive/notes/readme", 400*day)
	put(t, home, "logs/archive/2025-01", 400*day) // 名字像月份，但不是目录
	old(t, filepath.Join(home, "logs/archive/2025-11"), 380*day)
	plan := scan(t, home, usual)
	same(t, "过期的月份", paths(plan, Delete), []string{"logs/archive/2025-11", "logs/archive/2025-11/check-20261208-100010-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json"})
	same(t, "不认识的条目", manual(plan), []string{"logs/archive/2025-01", "logs/archive/notes"})
	apply(t, home, plan)
	if exists(filepath.Join(home, "logs/archive/2025-11")) || !exists(filepath.Join(home, "logs/archive/2025-12/check-20261208-100011-ABCDEFGHIJKLMNOPQRSTUVWXYZ.json")) {
		t.Fatal("应当只删掉 12 个月之前的那个月")
	}
}

func TestArchivesKeepTheNewestAndTheOneBoundToTheRound(t *testing.T) {
	home, elsewhere := t.TempDir(), t.TempDir()
	for name, age := range map[string]time.Duration{
		"ce-20261128-010000-1.qtb": 10 * day, "ce-20261129-010000-1.qtb": 9 * day, "ce-20261130-010000-1.qtb": 8 * day,
		"ce-20261201-010000-1.qtb": 7 * day, "ce-20261206-010000-1.qtb": 2 * day, "ce-20261208-110000-1.qtb": time.Hour,
		".qt-backup-111": 3 * day, ".qt-backup-222": time.Hour, "baseline-before-migration.qtb": 100 * day,
	} {
		put(t, home, "backups/"+name, age, "归档")
	}
	outside := put(t, elsewhere, "ce-20250101-000000.qtb", 300*day, "别处的归档")
	if err := os.Symlink(outside, filepath.Join(home, "backups", "ce-20250101-000000.qtb")); err != nil {
		t.Fatal(err)
	}
	p := usual
	p.Protect = []string{filepath.Join(home, "backups", "ce-20261201-010000-1.qtb"), filepath.Join(home, "backups", "不存在.qtb")}
	plan := scan(t, home, p)
	same(t, "删除", paths(plan, Delete), []string{"backups/.qt-backup-111", "backups/ce-20261128-010000-1.qtb",
		"backups/ce-20261129-010000-1.qtb", "backups/ce-20261130-010000-1.qtb"})
	same(t, "留给人决定", manual(plan), []string{"backups/baseline-before-migration.qtb", "backups/ce-20250101-000000.qtb"})
	for _, a := range plan.Actions {
		if strings.HasSuffix(a.Path, ".qtb") != (a.Group == Archive) {
			t.Fatalf("只有归档属于归档这一组：%+v", a)
		}
	}
	apply(t, home, plan)
	for _, kept := range []string{"ce-20261201-010000-1.qtb", "ce-20261206-010000-1.qtb", "ce-20261208-110000-1.qtb", ".qt-backup-222",
		"baseline-before-migration.qtb", "ce-20250101-000000.qtb"} {
		if !exists(filepath.Join(home, "backups", kept)) {
			t.Fatalf("不该删：%s", kept)
		}
	}
	if !exists(outside) {
		t.Fatal("链接指向的文件被动了")
	}
}

func TestNothingChangedWithinADayIsTouched(t *testing.T) {
	home := t.TempDir()
	for i := range 12 {
		age := time.Duration(i+1) * time.Hour
		put(t, home, fmt.Sprintf("backups/ce-20261208-0%02d000-1.qtb", i), age)
		put(t, home, fmt.Sprintf("qt-king.%07x", i+10), age)
		put(t, home, fmt.Sprintf("logs/check-%02d.json", i), age)
		put(t, home, fmt.Sprintf("inventory/inventory-20261208-0%02d000.md", i), age)
		dir := fmt.Sprintf("snapshots/ce-20261208-0%02d000-1", i)
		put(t, home, dir+"/snapshot.json", age)
		old(t, filepath.Join(home, dir), age)
	}
	if plan := scan(t, home, usual); len(plan.Actions) != 0 {
		t.Fatalf("24 小时内改过的不应处理：%v", plan.Actions)
	}
}

func TestSnapshotsProgramsInventoriesAndStateCopiesKeepTheLatestFew(t *testing.T) {
	home := t.TempDir()
	put(t, home, "qt-king", time.Hour, "正在运行的程序")
	put(t, home, ".env", 30*day)
	put(t, home, "qt-king.new", 5*day)
	for i, v := range []string{"aaaaaaa", "bbbbbbb", "ccccccc", "ddddddd"} {
		put(t, home, "qt-king."+v, time.Duration(i+2)*day)
	}
	for i := 2; i <= 9; i++ {
		dir := fmt.Sprintf("snapshots/ce-2026120%d", i)
		put(t, home, dir+"/original/secret.json", time.Duration(i)*day, "密文")
		put(t, home, dir+"/snapshot.json", time.Duration(i)*day)
		old(t, filepath.Join(home, dir, "original"), time.Duration(i)*day)
		old(t, filepath.Join(home, dir), time.Duration(i)*day)
		put(t, home, fmt.Sprintf("inventory/inventory-2026120%d-000000.md", i), time.Duration(i)*day)
	}
	put(t, home, "snapshots/half/original/secret.json", 30*day)
	put(t, home, "inventory/notes.txt", 30*day)
	for i, v := range []string{"aaaaaaa", "bbbbbbb", "ccccccc"} {
		dir := "diagnostics/state-before-" + v
		put(t, home, dir+"/sync.json", time.Duration(i+2)*day)
		old(t, filepath.Join(home, dir), time.Duration(i+2)*day)
	}
	put(t, home, "diagnostics/row-versions/disabled.json", 30*day)
	put(t, home, "diagnostics/capacity-trial.x/log", 30*day)
	put(t, home, "validation-x/preview.log", 30*day, "十个字节的内容")
	put(t, home, "rehearsals/scale100/state.json", 30*day)
	put(t, home, "rehearsals/scale100.lock", 30*day)
	put(t, home, "state/sync.json", 30*day)
	put(t, home, "scripts/qt_check.sh", 30*day)
	put(t, home, "reverse/logs/rounds.jsonl", 30*day)

	p := usual
	p.Protect = []string{filepath.Join(home, "snapshots", "ce-20261209")} // 进行中的一轮用的是最旧的那份
	plan := scan(t, home, p)
	same(t, "删除", paths(plan, Delete), []string{"diagnostics/state-before-ccccccc",
		"inventory/inventory-20261207-000000.md", "inventory/inventory-20261208-000000.md", "inventory/inventory-20261209-000000.md",
		"qt-king.ccccccc", "qt-king.ddddddd", "snapshots/ce-20261207", "snapshots/ce-20261208"})
	same(t, "留给人决定", manual(plan), []string{"diagnostics/capacity-trial.x", "inventory/notes.txt", "qt-king.new",
		"rehearsals/scale100", "snapshots/half", "validation-x"})
	for _, m := range plan.Manual {
		if m.Path == "validation-x" && m.Bytes != int64(len("十个字节的内容")) {
			t.Fatalf("目录的大小应是里面文件的合计：%d", m.Bytes)
		}
	}
	apply(t, home, plan)
	for _, kept := range []string{"qt-king", ".env", "qt-king.new", "qt-king.aaaaaaa", "qt-king.bbbbbbb", "snapshots/ce-20261209/original/secret.json",
		"snapshots/ce-20261202", "snapshots/ce-20261206", "snapshots/half", "diagnostics/row-versions/disabled.json", "diagnostics/state-before-bbbbbbb",
		"validation-x/preview.log", "rehearsals/scale100/state.json", "state/sync.json", "scripts/qt_check.sh"} {
		if !exists(filepath.Join(home, kept)) {
			t.Fatalf("不该动：%s", kept)
		}
	}
	if exists(filepath.Join(home, "snapshots/ce-20261207")) || exists(filepath.Join(home, "qt-king.ddddddd")) {
		t.Fatal("超出份数的旧快照和旧程序应当删掉")
	}
}

func TestPruningRechecksChildrenOfAnOldDirectory(t *testing.T) {
	home := t.TempDir()
	for i := range StateCopies + 1 {
		dir := filepath.Join("diagnostics", fmt.Sprintf("state-before-%07x", i))
		put(t, home, filepath.Join(dir, "sync.json"), time.Duration(i+2)*day)
		old(t, filepath.Join(home, dir), time.Duration(i+2)*day)
	}
	plan := scan(t, home, usual)
	if len(plan.Actions) != 1 {
		t.Fatalf("expected one old state directory, got %v", plan.Actions)
	}
	action := plan.Actions[0]
	file := filepath.Join(home, action.Path, "sync.json")
	old(t, file, time.Hour)
	if err := Do(home, action); err == nil || !exists(file) {
		t.Fatal("pruned a directory containing a recently updated file")
	}
	if plan := scan(t, home, usual); len(plan.Actions) != 0 {
		t.Fatalf("planned to prune a recent descendant: %v", plan.Actions)
	}
}

func TestCustomNamesSharingManagedPrefixesRemainForTheOperator(t *testing.T) {
	home := t.TempDir()
	for _, f := range []string{"diagnostics/state-before-756a889-swaptest/notes", "inventory/inventory-operator.md", "backups/.qt-backup-operator", "backups/ce-123.qtb"} {
		put(t, home, f, 90*day)
	}
	plan := scan(t, home, usual)
	same(t, "仅列出", manual(plan), []string{"backups/.qt-backup-operator", "backups/ce-123.qtb", "diagnostics/state-before-756a889-swaptest", "inventory/inventory-operator.md"})
	if len(plan.Actions) != 0 {
		t.Fatalf("custom files targeted: %v", plan.Actions)
	}
}

func TestLongRunningFilesAreCutOnALineBoundaryAndTheHeadIsKept(t *testing.T) {
	limit, keep := roundsLimit, roundsKeep
	roundsLimit, roundsKeep = 1000, 400
	defer func() { roundsLimit, roundsKeep = limit, keep }()
	home := t.TempDir()
	var all bytes.Buffer
	for i := range 60 {
		fmt.Fprintf(&all, `{"id":"round-%03d","ok":true}`+"\n", i)
	}
	put(t, home, "logs/rounds.jsonl", time.Minute, all.String())
	put(t, home, "reverse/logs/rounds.jsonl", time.Minute, all.String()[:900]) // 没到上限，不动
	plan := scan(t, home, usual)
	same(t, "截短", paths(plan, Cut), []string{"logs/rounds.jsonl"})
	apply(t, home, plan)

	tail, err := os.ReadFile(filepath.Join(home, "logs", "rounds.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(tail) == 0 || len(tail) > 400 || !bytes.HasPrefix(tail, []byte(`{"id":"round-`)) || !bytes.HasSuffix(tail, []byte("round-059\",\"ok\":true}\n")) {
		t.Fatalf("留下的应是末尾不超过 400 字节的整行：%q", tail)
	}
	packed := filepath.Join(home, plan.Actions[0].To)
	if filepath.ToSlash(plan.Actions[0].To) != "logs/archive/2026-12/rounds-20261208-120000.jsonl.gz" {
		t.Fatalf("压缩件的位置：%s", plan.Actions[0].To)
	}
	f, err := os.Open(packed)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	head, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	if string(head)+string(tail) != all.String() {
		t.Fatal("压缩件加上留下的部分应当正好是原来的内容")
	}
	if info, _ := os.Stat(packed); info.Mode().Perm() != 0o600 {
		t.Fatalf("压缩件的权限：%v", info.Mode())
	}
	if again := scan(t, home, usual); len(again.Actions) != 0 {
		t.Fatalf("截短之后不应再有事可做：%v", again.Actions)
	}
}

func TestLargeLogCutAllocatesBoundedMemory(t *testing.T) {
	for _, mb := range []int64{24, 64} {
		t.Run(fmt.Sprintf("%dMiB", mb), func(t *testing.T) {
			dir := t.TempDir()
			path, archive := filepath.Join(dir, "rounds"), filepath.Join(dir, "rounds.gz")
			f, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("\ntail\n"), (mb<<20)-6); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			if err := cut(path, archive, 1<<20); err != nil {
				t.Fatal(err)
			}
			runtime.ReadMemStats(&after)
			alloc := after.TotalAlloc - before.TotalAlloc
			t.Logf("裁剪 %d MiB 日志累计分配 %.2f MiB", mb, float64(alloc)/(1<<20))
			if alloc >= 4<<20 {
				t.Fatalf("累计分配 %d 字节", alloc)
			}
			if tail, err := os.ReadFile(path); err != nil || string(tail) != "tail\n" {
				t.Fatalf("长行后的日志尾部 %q，%v", tail, err)
			}
		})
	}
}

func TestCutPreservesLongUnterminatedLine(t *testing.T) {
	home := t.TempDir()
	content := strings.Repeat("x", 32<<10)
	path := put(t, home, "log", day, content)
	dst := filepath.Join(home, "log.gz")
	if err := cut(path, dst, 16<<10); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != content || exists(dst) {
		t.Fatal("未结束的长行被改动", err)
	}
}

func TestMoveReturnsDestinationLookupError(t *testing.T) {
	home := t.TempDir()
	path := put(t, home, "log", day, "keep")
	done := make(chan error, 1)
	go func() { done <- Do(home, Action{Kind: Move, Path: "log", To: strings.Repeat("x", 300)}) }()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.ENAMETOOLONG) || !exists(path) {
			t.Fatalf("目标检查失败后未保留原文件：%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("目标检查出错后仍在尝试后缀")
	}
}

func TestAutomaticScanSkipsManualDirectorySizes(t *testing.T) {
	home := t.TempDir()
	put(t, home, "diagnostics/manual/db/tree/file", day, "12345")
	p := usual
	for _, skip := range []bool{false, true} {
		p.SkipManualSizes = skip
		plan := scan(t, home, p)
		if len(plan.Manual) != 1 || plan.Manual[0].Path != "diagnostics/manual" ||
			(!skip && plan.Manual[0].Bytes != 5) || (skip && plan.Manual[0].Bytes != 0) {
			t.Fatalf("SkipManualSizes=%t：%+v", skip, plan.Manual)
		}
	}
}

func TestDoStaysInsideTheHome(t *testing.T) {
	home := t.TempDir()
	victim := put(t, t.TempDir(), "victim", day)
	for _, a := range []Action{
		{Kind: Delete, Path: "../" + filepath.Base(filepath.Dir(victim)) + "/victim"},
		{Kind: Delete, Path: victim},
		{Kind: Move, Path: "logs/x", To: "../x"},
	} {
		if err := Do(home, a); err == nil {
			t.Fatalf("应当拒绝：%+v", a)
		}
	}
	if err := Do("relative", Action{Kind: Delete, Path: "x"}); err == nil {
		t.Fatal("应当拒绝相对的运行目录")
	}
	if _, err := Scan("relative", usual, now); err == nil {
		t.Fatal("应当拒绝相对的运行目录")
	}
	if !exists(victim) {
		t.Fatal("运行目录之外的文件被动了")
	}
}

func TestTheFirstAutomaticRunWaitsADay(t *testing.T) {
	home := t.TempDir()
	if _, _, ok := Next(home); ok {
		t.Fatal("还没有排过")
	}
	due, first, next, err := Due(home, now)
	if err != nil || due || !first || !next.Equal(now.Add(Quiet)) {
		t.Fatalf("第一次见到运行目录：due=%v first=%v next=%v err=%v", due, first, next, err)
	}
	if due, first, _, _ := Due(home, now.Add(23*time.Hour)); due || first {
		t.Fatal("没到一天不该整理，也不该再预告一次")
	}
	if due, _, _, _ := Due(home, now.Add(Quiet)); !due {
		t.Fatal("满一天应当整理")
	}
	if err := Done(home, now.Add(Quiet)); err != nil {
		t.Fatal(err)
	}
	if next, last, ok := Next(home); !ok || !next.Equal(now.Add(2*Quiet)) || last != now.Add(Quiet).Format("2006-01-02 15:04:05") {
		t.Fatalf("整理之后：next=%v last=%q", next, last)
	}
	// 时钟被往回拨了很久：重新从现在排，不会一直等到原来的时间。
	back := now.Add(-30 * day)
	if due, first, next, _ := Due(home, back); due || first || !next.Equal(back.Add(Quiet)) {
		t.Fatalf("时钟回拨之后：due=%v first=%v next=%v", due, first, next)
	}
	if info, _ := os.Stat(filepath.Join(home, "state", "tidy.json")); info.Mode().Perm() != 0o600 {
		t.Fatalf("状态文件的权限：%v", info.Mode())
	}
}

func TestNoteAppendsOneLinePerAction(t *testing.T) {
	home := t.TempDir()
	for _, line := range []string{"删除 backups/a.qtb", "收起 logs/b.json"} {
		if err := Note(home, now, line); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := os.ReadFile(filepath.Join(home, "logs", "tidy.log"))
	if string(data) != "2026-12-08 12:00:00 删除 backups/a.qtb\n2026-12-08 12:00:00 收起 logs/b.json\n" {
		t.Fatalf("记录：%q", data)
	}
}

func TestExpiredMonthPreservesRecentAndUnrecognizedFiles(t *testing.T) {
	home := t.TempDir()
	const month = "logs/archive/2020-01/"
	stale := put(t, home, month+"qt-switch-to-ee-20200101-120000-1.log", 800*day)
	recent := put(t, home, month+"qt-switch-to-ce-20200102-120000-2.log", time.Hour)
	note := put(t, home, month+"incident-notes.txt", 800*day)
	rootNote := put(t, home, "logs/incident-notes.txt", 800*day)
	plan := scan(t, home, usual)
	apply(t, home, plan)
	if exists(stale) || !exists(recent) || !exists(note) || !exists(rootNote) {
		t.Fatal(plan)
	}
}
