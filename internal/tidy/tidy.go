// Package tidy 管运行目录里会越积越多的东西：单次日志、归档、快照、清单、旧程序。
//
// 它只处理程序自己认识的条目，按“留最近几份”决定去留；认不出的只列出来，交给人决定。
// 24 小时内改过的不动，所以正在写的文件碰不到；进行中的一轮用到的快照和归档由调用方传进来，无论新旧都不动。
package tidy

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"qt-king/internal/backup"
)

// Quiet 之内改过的文件和目录既不收起也不删除。常驻服务也按这个间隔整理。
const Quiet = 24 * time.Hour

// 一处改动的三种做法。
const (
	Move   = "收起"
	Delete = "删除"
	Cut    = "截短"
)

// 这几类东西很小，留几份不值得做成配置。
const (
	Snapshots   = 5
	Inventories = 5
	Binaries    = 2
	StateCopies = 2
)

// Archive 是“归档”这一组的名字。删归档要另外记进变更记录，调用方靠它识别。
const Archive = "归档"

var (
	// 一直追加的文件超过上限时，前面的部分压缩收走，留下的不超过后一个数。
	// budget.go 估算写入成本时最多读 rounds.jsonl 末尾的 8 MiB，所以留 8 MiB。
	roundsLimit, roundsKeep int64 = 16 << 20, 8 << 20
	noteLimit, noteKeep     int64 = 1 << 20, 512 << 10

	oldBinary       = regexp.MustCompile(`^qt-king\.[0-9a-f]{7,40}(\.[0-9]{8}-[0-9]{6})?$`)
	runLog          = regexp.MustCompile(`^(check-[0-9]{8}-[0-9]{6}-[A-Z2-7]{26,}\.json|qt-switch-(to-ee|to-ce|prepare-ce)-[0-9]{8}-[0-9]{6}-[0-9]+\.log)$`)
	compressedLog   = regexp.MustCompile(`^((reverse-)?rounds-[0-9]{8}-[0-9]{6}\.jsonl|tidy-[0-9]{8}-[0-9]{6}\.log)\.gz$`)
	collisionSuffix = regexp.MustCompile(`\.[0-9]+$`)
	madeArchive     = regexp.MustCompile(`^ce-[0-9]{8}-[0-9]{6}(-[0-9]+)?\.qtb$`)
	backupTemp      = regexp.MustCompile(`^\.qt-(backup|verity-check)-[0-9]+$`)
	madeInventory   = regexp.MustCompile(`^inventory-[0-9]{8}-[0-9]{6}\.md$`)
	stateCopy       = regexp.MustCompile(`^state-before-[0-9a-f]{7,40}$`)
	monthName       = regexp.MustCompile(`^[0-9]{4}-(0[1-9]|1[0-2])$`)
)

// Policy 是留多少。Protect 里是进行中的一轮绑定的快照目录和归档的绝对路径。
type Policy struct {
	Archives        int
	LogFiles        int
	LogMonths       int
	Protect         []string
	SkipManualSizes bool // 自动整理只报告人工处理项的数量
}

// Action 是将要做或已经做的一处改动。Path 和 To 相对运行目录。
type Action struct {
	Kind     string
	Group    string
	Path     string
	To       string
	Bytes    int64
	Why      string
	keep     int64
	observed os.FileInfo
	emptyDir bool
	cutoff   time.Time
}

func (a Action) String() string {
	switch a.Kind {
	case Move:
		return fmt.Sprintf("收起 %s → %s/", a.Path, filepath.Dir(a.To))
	case Cut:
		return fmt.Sprintf("截短 %s：前面的 %s 压缩存到 %s", a.Path, Size(a.Bytes), a.To)
	}
	return fmt.Sprintf("删除 %s（%s）：%s", a.Path, Size(a.Bytes), a.Why)
}

// Item 是程序不自动处理的条目。
type Item struct {
	Path  string
	Bytes int64
	Note  string
}

// Plan 是一次整理要做的事和留给人决定的条目。
type Plan struct {
	Actions []Action
	Manual  []Item
}

// Count 返回某一种做法的件数和字节数。
func (p *Plan) Count(kind string) (n int, size int64) {
	for _, a := range p.Actions {
		if a.Kind == kind {
			n, size = n+1, size+a.Bytes
		}
	}
	return n, size
}

// Size 把字节数写成人看的样子。
func Size(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.0f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d 字节", n)
}

type entry struct {
	name, path string
	info       fs.FileInfo
	at         time.Time
}

type scanner struct {
	home string
	p    Policy
	now  time.Time
	plan *Plan
	err  error
}

// Scan 只读运行目录，列出按 p 应该做的事。home 须是绝对路径。
func Scan(home string, p Policy, now time.Time) (*Plan, error) {
	if !filepath.IsAbs(home) || p.Archives < 1 || p.LogFiles < 1 || p.LogMonths < 1 {
		return nil, errors.New("整理需要绝对路径的运行目录和大于零的保留数")
	}
	s := &scanner{home: home, p: p, now: now, plan: &Plan{}}
	s.root()
	s.logs()
	s.backups()
	s.snapshots()
	s.inventory()
	s.diagnostics()
	for _, e := range s.list("rehearsals") {
		if !strings.HasSuffix(e.name, ".lock") {
			s.manual(e, "只读演练的结果，由执行演练的人决定去留")
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.plan, nil
}

// list 读一个目录。目录本身可以是链到别的盘的链接；里面的条目不跟随链接。
func (s *scanner) list(dir string) []entry {
	items, err := os.ReadDir(filepath.Join(s.home, dir))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) && s.err == nil {
			s.err = err
		}
		return nil
	}
	out := make([]entry, 0, len(items))
	for _, it := range items {
		info, err := it.Info()
		if err != nil {
			continue // 刚刚被别人删掉
		}
		out = append(out, entry{name: it.Name(), path: filepath.Join(dir, it.Name()), info: info, at: info.ModTime()})
	}
	return out
}

func (s *scanner) size(e entry) int64 {
	if !e.info.IsDir() {
		return e.info.Size()
	}
	var total int64
	filepath.WalkDir(filepath.Join(s.home, e.path), func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

func (s *scanner) manual(e entry, note string) {
	item := Item{Path: e.path, Note: note}
	if !s.p.SkipManualSizes {
		item.Bytes = s.size(e)
	}
	s.plan.Manual = append(s.plan.Manual, item)
}

func (s *scanner) protected(e entry) bool {
	full := filepath.Join(s.home, e.path)
	for _, p := range s.p.Protect {
		if p == "" {
			continue
		}
		if filepath.Clean(p) == full {
			return true
		}
		if info, err := os.Stat(p); err == nil && os.SameFile(info, e.info) {
			return true
		}
	}
	return false
}

func newestFirst(items []entry) {
	sort.Slice(items, func(i, j int) bool {
		if !items[i].at.Equal(items[j].at) {
			return items[i].at.After(items[j].at)
		}
		return items[i].name > items[j].name
	})
}

// quietTree includes directory entries themselves, so newly added or removed
// children also postpone pruning. WalkDir does not follow symlinks.
func quietTree(path string, cutoff time.Time) (bool, error) {
	quiet := true
	err := filepath.WalkDir(path, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.ModTime().After(cutoff) {
			quiet = false
			return fs.SkipAll
		}
		return nil
	})
	return quiet, err
}

// prune 留下最近的 keep 份、受保护的和 24 小时内改过的，其余列为删除。
func (s *scanner) prune(items []entry, keep int, group, why string) {
	newestFirst(items)
	cutoff := s.now.Add(-Quiet)
	for i, e := range items {
		if i < keep || s.protected(e) || s.now.Sub(e.at) < Quiet {
			continue
		}
		if e.info.IsDir() {
			quiet, err := quietTree(filepath.Join(s.home, e.path), cutoff)
			if err != nil {
				s.err = err
				return
			}
			if !quiet {
				continue
			}
		}
		s.plan.Actions = append(s.plan.Actions, Action{Kind: Delete, Group: group, Path: e.path, Bytes: s.size(e), Why: why, observed: e.info, cutoff: cutoff})
	}
}

func (s *scanner) root() {
	known := map[string]bool{"qt-king": true, ".env": true, "scripts": true, "state": true, "logs": true, "backups": true,
		"snapshots": true, "inventory": true, "diagnostics": true, "rehearsals": true, "reverse": true}
	var old []entry
	for _, e := range s.list(".") {
		switch {
		case known[e.name]:
		case oldBinary.MatchString(e.name) && e.info.Mode().IsRegular():
			old = append(old, e)
		default:
			s.manual(e, "程序不认识")
		}
	}
	s.prune(old, Binaries, "旧程序", fmt.Sprintf("换下来的旧程序只留最近 %d 个", Binaries))
}

func (s *scanner) logs() {
	live := map[string]bool{"rounds.jsonl": true, "changes.jsonl": true, "tidy.log": true, "qt-deploy.log": true}
	var runs []entry
	for _, e := range s.list("logs") {
		switch {
		case live[e.name] || e.name == "archive" && e.info.IsDir():
		case e.info.Mode().IsRegular() && runLog.MatchString(e.name):
			runs = append(runs, e)
		default:
			s.manual(e, "程序不认识")
		}
	}
	newestFirst(runs)
	// qt_switch.sh follow 在 logs/ 根下找最近一次切换的输出，这一个始终留在原处。
	lastSwitch := ""
	for _, e := range runs {
		if ok, _ := filepath.Match("qt-switch-to-*.log", e.name); ok {
			lastSwitch = e.name
			break
		}
	}
	for i, e := range runs {
		if i < s.p.LogFiles || e.name == lastSwitch || s.now.Sub(e.at) < Quiet {
			continue
		}
		s.plan.Actions = append(s.plan.Actions, Action{Kind: Move, Group: "日志", Path: e.path, Bytes: e.info.Size(), observed: e.info,
			To: filepath.Join("logs", "archive", e.at.In(s.now.Location()).Format("2006-01"), e.name)})
	}
	first := time.Date(s.now.Year(), s.now.Month(), 1, 0, 0, 0, 0, s.now.Location()).AddDate(0, -s.p.LogMonths, 0)
	for _, e := range s.list(filepath.Join("logs", "archive")) {
		if !e.info.IsDir() || !monthName.MatchString(e.name) {
			s.manual(e, "程序不认识")
			continue
		}
		if month, err := time.ParseInLocation("2006-01", e.name, s.now.Location()); err == nil && month.Before(first) {
			emptyAfter := true
			for _, file := range s.list(e.path) {
				name := collisionSuffix.ReplaceAllString(file.name, "")
				if !file.info.Mode().IsRegular() || !(runLog.MatchString(name) || compressedLog.MatchString(name)) {
					s.manual(file, "程序不认识")
					emptyAfter = false
					continue
				}
				if s.now.Sub(file.at) < Quiet {
					emptyAfter = false
					continue
				}
				s.plan.Actions = append(s.plan.Actions, Action{Kind: Delete, Group: "日志", Path: file.path, Bytes: file.info.Size(), observed: file.info, Why: fmt.Sprintf("收起的日志留 %d 个月", s.p.LogMonths)})
			}
			if emptyAfter && s.now.Sub(e.at) >= Quiet {
				s.plan.Actions = append(s.plan.Actions, Action{Kind: Delete, Group: "空日志目录", Path: e.path, emptyDir: true, Why: "已过保留期的空月份目录"})
			}
		}
	}
	stamp, dir := s.now.Format("20060102-150405"), filepath.Join("logs", "archive", s.now.Format("2006-01"))
	for _, c := range []struct {
		path, to    string
		limit, keep int64
	}{
		{filepath.Join("logs", "rounds.jsonl"), "rounds-" + stamp + ".jsonl.gz", roundsLimit, roundsKeep},
		{filepath.Join("reverse", "logs", "rounds.jsonl"), "reverse-rounds-" + stamp + ".jsonl.gz", roundsLimit, roundsKeep},
		{filepath.Join("logs", "tidy.log"), "tidy-" + stamp + ".log.gz", noteLimit, noteKeep},
	} {
		info, err := os.Lstat(filepath.Join(s.home, c.path))
		if err != nil || !info.Mode().IsRegular() || info.Size() <= c.limit {
			continue
		}
		s.plan.Actions = append(s.plan.Actions, Action{Kind: Cut, Group: "日志", Path: c.path, To: filepath.Join(dir, c.to),
			Bytes: info.Size() - c.keep, keep: c.keep})
	}
}

func (s *scanner) backups() {
	var archives []entry
	for _, e := range s.list("backups") {
		regular := e.info.Mode().IsRegular()
		switch {
		case regular && madeArchive.MatchString(e.name):
			archives = append(archives, e)
		case regular && backupTemp.MatchString(e.name):
			if s.now.Sub(e.at) >= Quiet {
				s.plan.Actions = append(s.plan.Actions, Action{Kind: Delete, Group: "临时文件", Path: e.path, Bytes: e.info.Size(), observed: e.info,
					Why: "备份中断留下的临时文件"})
			}
		default:
			s.manual(e, "不是脚本和程序起的归档名，不自动删")
		}
	}
	s.prune(archives, s.p.Archives, Archive, fmt.Sprintf("归档只留最近 %d 份", s.p.Archives))
}

func (s *scanner) snapshots() {
	var snaps []entry
	for _, e := range s.list("snapshots") {
		info, err := os.Stat(filepath.Join(s.home, e.path, "snapshot.json"))
		if !e.info.IsDir() || err != nil {
			s.manual(e, "不是完整的快照")
			continue
		}
		e.at = info.ModTime()
		snaps = append(snaps, e)
	}
	s.prune(snaps, Snapshots, "快照", fmt.Sprintf("配置快照只留最近 %d 份", Snapshots))
}

func (s *scanner) inventory() {
	var lists []entry
	for _, e := range s.list("inventory") {
		if madeInventory.MatchString(e.name) && e.info.Mode().IsRegular() {
			lists = append(lists, e)
		} else {
			s.manual(e, "程序不认识")
		}
	}
	s.prune(lists, Inventories, "清单", fmt.Sprintf("环境清单只留最近 %d 份", Inventories))
}

func (s *scanner) diagnostics() {
	var copies []entry
	for _, e := range s.list("diagnostics") {
		switch {
		case e.name == "row-versions": // 行版本检查的证据和停用标记，程序还在用
		case stateCopy.MatchString(e.name) && e.info.IsDir():
			copies = append(copies, e)
		default:
			s.manual(e, "一次性的验证材料")
		}
	}
	s.prune(copies, StateCopies, "状态留底", fmt.Sprintf("换程序前的状态留底只留最近 %d 份", StateCopies))
}

// Do 执行一处改动。调用方须持有同步锁。
func Do(home string, a Action) error {
	if !filepath.IsAbs(home) || !filepath.IsLocal(a.Path) || a.Kind != Delete && !filepath.IsLocal(a.To) {
		return errors.New("路径不在运行目录之内")
	}
	src := filepath.Join(home, a.Path)
	info, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if a.observed != nil && (!os.SameFile(info, a.observed) || info.Size() != a.observed.Size() || !info.ModTime().Equal(a.observed.ModTime())) {
		return fmt.Errorf("扫描后文件已经变化，保留 %s", src)
	}
	switch a.Kind {
	case Move:
		dst := filepath.Join(home, a.To)
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return err
		}
		for i, base := 2, dst; ; i++ {
			_, err := os.Lstat(dst)
			if errors.Is(err, os.ErrNotExist) {
				break
			}
			if err != nil {
				return err
			}
			dst = fmt.Sprintf("%s.%d", base, i)
		}
		return os.Rename(src, dst)
	case Delete:
		if a.Group == Archive {
			return backup.RemoveUnusedArchive(src)
		}
		if a.emptyDir {
			return os.Remove(src)
		}
		if info.IsDir() {
			if a.cutoff.IsZero() {
				return fmt.Errorf("目录缺少扫描记录，保留 %s", src)
			}
			quiet, err := quietTree(src, a.cutoff)
			if err != nil {
				return err
			}
			if !quiet {
				return fmt.Errorf("目录内容已变化，保留 %s", src)
			}
			return os.RemoveAll(src)
		}
		return os.Remove(src)
	case Cut:
		return cut(src, filepath.Join(home, a.To), a.keep)
	}
	return fmt.Errorf("不认识的做法 %q", a.Kind)
}

// cut 把文件前面的整行压缩存到 dst，原文件只留末尾不超过 keep 字节的整行。
// 先写好压缩件再换原文件：中途断掉时原文件完整，下次重做只会多出一份内容重复的压缩件。
func cut(src, dst string, keep int64) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	at := info.Size() - keep
	if at <= 0 {
		return nil
	}
	tail := bufio.NewReader(io.NewSectionReader(f, at, keep))
	for {
		part, err := tail.ReadSlice('\n')
		at += int64(len(part))
		if err == nil {
			break
		}
		if err == io.EOF {
			return nil
		}
		if err != bufio.ErrBufferFull {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	if err := replace(dst, func(w io.Writer) error {
		z := gzip.NewWriter(w)
		if _, err := io.CopyN(z, f, at); err != nil {
			return err
		}
		return z.Close()
	}); err != nil {
		return err
	}
	return replace(src, func(w io.Writer) error {
		if _, err := io.CopyN(w, f, info.Size()-at); err != nil {
			return err
		}
		named, err := os.Lstat(src)
		if err != nil {
			return err
		}
		if !os.SameFile(named, info) || named.Size() != info.Size() || !named.ModTime().Equal(info.ModTime()) {
			return fmt.Errorf("压缩期间日志已变化，保留 %s", src)
		}
		return nil
	})
}

func replace(path string, write func(io.Writer) error) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tidy-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = write(tmp); err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Note 往 logs/tidy.log 追加一行，记下做了什么。
func Note(home string, now time.Time, line string) error {
	dir := filepath.Join(home, "logs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "tidy.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintf(f, "%s %s\n", now.Format("2006-01-02 15:04:05"), line)
	return err
}

type schedule struct {
	Next    time.Time `json:"next"`
	Last    string    `json:"last,omitempty"`
	Attempt string    `json:"attempt,omitempty"`
	Outcome string    `json:"outcome,omitempty"`
	Detail  string    `json:"detail,omitempty"`
}

func schedulePath(home string) string { return filepath.Join(home, "state", "tidy.json") }

// Next 返回下一次自动整理不早于什么时候，以及上一次整理的时间。还没有排过时 ok 为假。
func Next(home string) (next time.Time, last string, ok bool) {
	s, ok := readSchedule(home)
	return s.Next, s.Last, ok
}

func readSchedule(home string) (schedule, bool) {
	var s schedule
	data, err := os.ReadFile(schedulePath(home))
	if err != nil || json.Unmarshal(data, &s) != nil || s.Next.IsZero() {
		return schedule{}, false
	}
	return s, true
}

func LastAttempt(home string) (at, outcome, detail string) {
	s, _ := readSchedule(home)
	return s.Attempt, s.Outcome, s.Detail
}

// A skipped or partially completed pass is due again after the next sync round.
func NotDone(home string, now time.Time, outcome, detail string) error {
	s, _ := readSchedule(home)
	s.Next, s.Attempt, s.Outcome, s.Detail = now, now.Format("2006-01-02 15:04:05"), outcome, detail
	return save(home, s)
}

// Due 报告现在是否该自动整理。
// 第一次见到这个运行目录时不整理：把第一次排到 24 小时之后，first 为真，留出预览的时间。
func Due(home string, now time.Time) (due, first bool, next time.Time, err error) {
	next, last, ok := Next(home)
	if !ok || next.Sub(now) > 2*Quiet { // 没排过，或者时钟被往回拨过
		next = now.Add(Quiet)
		return false, !ok, next, save(home, schedule{Next: next, Last: last})
	}
	return !now.Before(next), false, next, nil
}

// Done 记下刚整理过一次，下一次排到 24 小时之后。
func Done(home string, now time.Time) error {
	at := now.Format("2006-01-02 15:04:05")
	return save(home, schedule{Next: now.Add(Quiet), Last: at, Attempt: at, Outcome: "成功"})
}

func save(home string, s schedule) error {
	if err := os.MkdirAll(filepath.Dir(schedulePath(home)), 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return replace(schedulePath(home), func(w io.Writer) error {
		_, err := w.Write(append(data, '\n'))
		return err
	})
}
