package cutover

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/lock"
	"qt-king/internal/mirror"
	"qt-king/internal/record"
)

// 已核对版本的停启顺序。快照里出现的其他组件会排在中间并单独提示。
var (
	stopOrder = []string{"daemonset/titan-web", "deployment/titan-gateway", "deployment/titan-connect-agent",
		"statefulset/titan-connect-sh", "deployment/titan-connect-dh", "deployment/titan-connect-selector",
		"deployment/titan-clusterlink-srv", "deployment/titan-event-srv", "deployment/titan-detect-srv",
		"deployment/titan-scan-srv", "deployment/titan-upload-srv", "deployment/titan-anti-virus-srv",
		"deployment/titan-user-srv", "statefulset/titan-job-srv", "deployment/titan-patrol", Wisteria, Backup}
	resumeOrder = []string{Wisteria, "deployment/titan-user-srv", "statefulset/titan-job-srv",
		"deployment/titan-event-srv", "deployment/titan-detect-srv", "deployment/titan-scan-srv",
		"deployment/titan-upload-srv", "deployment/titan-anti-virus-srv", "deployment/titan-clusterlink-srv",
		"deployment/titan-connect-dh", "deployment/titan-connect-selector", "statefulset/titan-connect-sh",
		"deployment/titan-connect-agent", "deployment/titan-gateway", "deployment/titan-patrol",
		"daemonset/titan-web", Backup}
	deploy = []string{"exec", "titan-deploy-0", "-c", "titan-deploy", "--"}
	probe  = regexp.MustCompile(`^([a-z0-9][a-z0-9.-]*)/([a-z0-9][a-z0-9.-]*)(?:=(mysql|mariadb|obclient))?$`)
)

func arrange(apps map[string]bool, template, anchors []string) (order, unknown []string) {
	var known []string
	inTemplate := map[string]bool{}
	for _, r := range template {
		inTemplate[r] = true
		if apps[r] {
			known = append(known, r)
		}
	}
	for r := range apps {
		if !inTemplate[r] {
			unknown = append(unknown, r)
		}
	}
	sort.Strings(unknown)
	at := len(known)
	for _, a := range anchors {
		found := false
		for i, r := range known {
			if r == a {
				at, found = i, true
				break
			}
		}
		if found {
			break
		}
	}
	order = append(append(append([]string{}, known[:at]...), unknown...), known[at:]...)
	return order, unknown
}

// Orders 返回停止和恢复的顺序。组件取自快照里实际使用数据库配置的对象，定时任务最先暂停、最后恢复。
func Orders(dest string) (stop, resume, unknown []string, err error) {
	objects, err := savedObjects(dest)
	if err != nil {
		return nil, nil, nil, err
	}
	stop, resume, unknown = ordersOf(objects)
	return stop, resume, unknown, nil
}

// ordersOf 按一组对象排出顺序。切换用快照里的对象，环境清单用集群里此刻的对象。
func ordersOf(objects []Obj) (stop, resume, unknown []string) {
	apps := map[string]bool{}
	var crons []string
	for _, o := range objects {
		if !tracked(o) {
			continue
		}
		switch kind(o) {
		case "Deployment", "StatefulSet", "DaemonSet":
			apps[ref(o)] = true
		case "CronJob":
			crons = append(crons, ref(o))
		}
	}
	sort.Strings(crons)
	stop, unknown = arrange(apps, stopOrder, []string{"deployment/titan-patrol", Wisteria, Backup})
	resume, _ = arrange(apps, resumeOrder, []string{"deployment/titan-gateway", "deployment/titan-patrol", "daemonset/titan-web", Backup})
	return append(append([]string{}, crons...), stop...), append(resume, crons...), unknown
}

// Record 是一轮切换的断点记录，从第一次停服写到切回完成。
type Record struct {
	Snapshot        string            `json:"snapshot"`
	ChangeID        string            `json:"changeId"`
	NamespaceUID    string            `json:"namespaceUID"`
	Schemas         []string          `json:"schemas"`
	Workloads       workloadStates    `json:"workloads,omitempty"`
	RequireDrained  bool              `json:"requireDrainedArchive,omitempty"`
	DrainSCN        int64             `json:"drainSCN,omitempty"`
	DrainedRecovery *RecoveryPoint    `json:"drainedRecovery,omitempty"`
	Recovery        *RecoveryPoint    `json:"recovery,omitempty"`
	Cycle           string            `json:"cycle"`
	ProbeProof      string            `json:"probeProof,omitempty"`
	CEProof         string            `json:"ceProbeProof,omitempty"`
	Phase           string            `json:"phase"`
	Routes          map[string]string `json:"routes"`
	FinalRound      string            `json:"finalRound,omitempty"` // 停服后最终一轮同步的标识
	CounterRound    string            `json:"counterRound,omitempty"`
	CounterDDL      []string          `json:"counterDDL,omitempty"` // 该最终轮之后已执行、复查成功的自增语句
	Counters        counterBaseline   `json:"enterpriseCounters,omitempty"`
	Bounds          map[string]uint64 `json:"trustedNext,omitempty"`
	HookMark        *string           `json:"hookMark,omitempty"`       // 发布前升级日志的修改时间
	PendingObjects  []string          `json:"pendingObjects,omitempty"` // 本次发布开始时待更新的对象
	// Reverse 在切出时按 .env 的 REVERSE_SYNC 记下：企业版期间把改动写回 CE，切回前要求 CE 与企业版一致。
	ReverseStarted bool   `json:"reverseStarted,omitempty"` // 本轮企业版启用前的反向基线已就绪
	Reverse        bool   `json:"reverse,omitempty"`
	ReverseFinal   string `json:"reverseFinalRound,omitempty"` // 切回停服后那一轮反向同步的标识
	// 需要从发布断点继续但没有成功的反向最终轮次时，记录当时允许发布的原因。
	ReturnException string `json:"returnException,omitempty"`
}

// Replica 是切换对企业版副本的全部要求，由同步引擎实现。
type Replica interface {
	CheckFinalBudget(context.Context, bool) error            // 新一轮停服前按当前方向测量数据库最终核对
	Ready(ctx context.Context) error                         // 停服前：副本是否满足切换的条件
	Final(ctx context.Context, cycle string) (string, error) // 停服后核对当前数据，绑定持锁的切换轮次
	Last(ctx context.Context, reverse bool) (string, error)  // 对应方向最近一次逐块核对成功的最终轮次
	Audit(context.Context, bool) error                       // 强一致当前读，只核对，不修正和写入状态
	Invalidate(reason string) error                          // 企业版承载过业务之后作废基线

	// 下面三项只在这一轮切换打开了反向同步时使用：企业版期间 CE 是副本。
	StartReverse() error                                            // 恢复企业版组件前：按切出最终轮次建立反向基线
	ReverseReady(ctx context.Context) error                         // 切回停服前：CE 是否已经追上企业版
	ReverseFinal(ctx context.Context, cycle string) (string, error) // 切回停服后：按企业版精确核对并修正 CE
}

// Switch 是一次切换所需的全部输入。
type Switch struct {
	OpenRecoveryCE func(context.Context) (db.Session, error) // UTC archive reads with the backup statement timeout
	Cl             *Cluster
	Dest           string // 快照目录
	Home           string
	Cfg            *config.Config
	OpenCE         func(ctx context.Context) (db.Session, error)
	OpenApp        func(context.Context, config.Side) (db.Session, error)
	OpenEE         func(ctx context.Context) (db.Session, error)
	Replica        Replica
	Log            *record.Log

	Execute       bool
	AcceptUnknown bool
	SkipHookCheck bool
	// AcceptLoss 允许在 CE 没有追上企业版时切回：没有写回 CE 的改动丢弃。只对打开了反向同步的轮次有意义。
	PauseForBackup bool
	AcceptLoss     bool
	BoundsFile     string

	StopTimeout, SessionTimeout, HookWait, ReadyTimeout, VerifyTimeout time.Duration

	Logf  func(format string, args ...any)
	Sleep func(time.Duration)
	Now   func() time.Time
}

func (s *Switch) recordPath() string { return filepath.Join(s.Home, "state", "cutover.json") }

// LoadRecord 读取进行中的切换记录，没有时返回空指针。
func LoadRecord(home string) (*Record, error) {
	r := &Record{}
	err := readJSON(filepath.Join(home, "state", "cutover.json"), r)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err == nil && (r.Cycle == "" || r.Snapshot == "" || r.ChangeID == "" || r.NamespaceUID == "" || !phases[r.Phase]) {
		return nil, errors.New("切换记录不完整，无法确认当前阶段")
	}
	return r, err
}

// SyncOwner is checked under the common lock. A saved switch survives a process restart.
func SyncOwner(home, cycle string) error {
	rec, err := LoadRecord(home)
	if err != nil {
		return err
	}
	if rec == nil {
		if cycle == "" {
			return nil
		}
		return errors.New("最终核对找不到本轮切换记录")
	}
	if cycle != "" && rec.Cycle == cycle && rec.Phase == "stopping-ee" {
		return nil
	}
	return fmt.Errorf("切换轮次 %s 处于 %s，常规同步已暂停", rec.Cycle, rec.Phase)
}

// ReverseOwner 在同一把锁下判断反向同步现在能不能写 CE。
// 平时的轮次只在青藤运行于企业版、且这一轮切换打开了反向同步时执行；最终一轮只在切回停服之后、发布之前执行。
func ReverseOwner(home, cycle string) (*Record, error) {
	rec, err := LoadRecord(home)
	if err != nil {
		return nil, err
	}
	switch {
	case rec == nil:
		return nil, errors.New("青藤没有运行在企业版上，反向同步不执行")
	case !rec.Reverse:
		return nil, errors.New("这一轮切换没有打开反向同步")
	case cycle == "" && rec.Phase == "ee":
		return rec, nil
	case cycle != "" && rec.Cycle == cycle && rec.Phase == "stopping-ce":
		return rec, nil
	}
	return nil, fmt.Errorf("切换轮次 %s 处于 %s，反向同步已暂停", rec.Cycle, rec.Phase)
}

// CheckScope 使用切出时已经保存的字段，进行中的旧版轮次也能核对。
func (r *Record) CheckScope(cfg *config.Config, namespaceUID string) error {
	if namespaceUID == "" || r.NamespaceUID != namespaceUID {
		return errors.New("当前命名空间 UID 与本轮切出记录不一致")
	}
	if len(r.Schemas) == 0 || !slices.Equal(r.Schemas, cfg.Schemas) {
		return errors.New("当前 SCHEMAS 与本轮切出记录不一致")
	}
	if r.Routes["CE"] != route(cfg.CE) || r.Routes["EE"] != route(cfg.EE) {
		return errors.New("两端数据库的连接目标与本轮切出记录不一致")
	}
	return nil
}

// waitFor 每 5 秒重试一次，直到通过或超时。
func (s *Switch) waitFor(ctx context.Context, limit time.Duration, what string, check func() error) error {
	deadline := s.Now().Add(limit)
	for {
		err := check()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !s.Now().Before(deadline) {
			return fmt.Errorf("%s，等了 %s 仍未满足：%w", what, limit, err)
		}
		s.Sleep(5 * time.Second)
	}
}

// state 判断五个活动对象现在处在哪个方向：rollback 是原值，forward 是发布版本，mixed 是发布到一半。
func (s *Switch) state(ctx context.Context, rec *Record) (string, error) {
	before, err := directionConfig(s.Dest, rollback)
	if err != nil {
		return "", err
	}
	var release map[string]string
	if released(s.Dest) {
		if release, err = directionConfig(s.Dest, forward); err != nil {
			return "", err
		}
		if len(release) != len(before) {
			return "", errors.New("本次的发布记录不完整")
		}
	}
	current := map[string]string{}
	for _, object := range objectOrder {
		live, err := liveObject(ctx, s.Cl, object)
		if err != nil {
			return "", err
		}
		want, err := savedUID(s.Dest, object)
		if err != nil {
			return "", err
		}
		if uid(live) != want {
			return "", errors.New("活动的配置对象已被重建：" + object)
		}
		current[object] = str(live, "data", keyOf(object))
		if current[object] != before[object] && (release == nil || current[object] != release[object]) {
			return "", errors.New("活动配置与本次快照或发布记录不符：" + object)
		}
	}
	if rec != nil && (rec.Phase == "publishing-ee" || rec.Phase == "publishing-ce") {
		if release == nil {
			return "", errors.New("本轮断点缺少原发布记录 release.json")
		}
		desired := before
		if rec.Phase == "publishing-ee" {
			desired = release
		}
		var pending []string
		for _, object := range objectOrder {
			if current[object] != desired[object] {
				pending = append(pending, object)
			}
		}
		planned := rec.PendingObjects
		if len(pending) > len(planned) || strings.Join(pending, ",") != strings.Join(planned[len(planned)-len(pending):], ",") {
			return "", errors.New("活动配置与本轮记录的发布顺序不符")
		}
	}
	if sameValues(current, before) {
		return rollback, nil
	}
	if release != nil && sameValues(current, release) {
		return forward, nil
	}
	return "mixed", nil
}

// Probe 确认候选的应用账号真的能从业务 Pod 登录企业版：口令与待发布的密文相符，
// 再从每个指定的容器经青藤将要使用的地址登录，核对账号、版本和租户。口令经标准输入传给客户端。
// Candidate 读取并核对候选：三份配置指向 APP_HOST:APP_PORT，账号和密文已准备好，并且与已锁定的发布版本一致。
func (s *Switch) Candidate() (data, auth map[string]string, err error) {
	if data, err = validateNext(s.Dest, s.Cfg.AppHost, s.Cfg.AppPort, nil); err != nil {
		return nil, nil, err
	}
	if auth, err = stagedAuth(s.Dest); err != nil {
		return nil, nil, err
	}
	if released(s.Dest) {
		release, err := directionConfig(s.Dest, forward)
		if err != nil {
			return nil, nil, err
		}
		full := map[string]string{}
		for k, v := range data {
			full[k] = v
		}
		for k, v := range auth {
			full[k] = v
		}
		if !sameValues(full, release) {
			return nil, nil, errors.New("候选配置与原发布记录不同，请使用本轮锁定的候选")
		}
	}
	return data, auth, nil
}

func stamp(text string) (int64, error) {
	text = strings.TrimSpace(text)
	value := text[strings.LastIndex(text, "-")+1:]
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || value == "" || strings.TrimLeft(value, "0123456789") != "" {
		return 0, fmt.Errorf("无法识别版本戳：%.80s", text)
	}
	return n, nil
}

// hookIdle 确认改动 titan-env 不会触发产品的自动升级：发布源的版本戳不比现场新。
func (s *Switch) hookIdle(ctx context.Context) error {
	fail := func(err error) error {
		return fmt.Errorf("无法核对发布钩子的版本戳（%v）。人工确认后可以加 --skip-hook-check", err)
	}
	out, err := s.Cl.K(ctx, nil, append(deploy, "grep", "^common_tag:", "/data/var_file.yml")...)
	if err != nil {
		return fail(err)
	}
	source, err := stamp(out)
	if err != nil {
		return fail(err)
	}
	version, err := s.Cl.Get(ctx, "configmap/titan-app-version")
	if err != nil {
		return fail(err)
	}
	texts := []string{str(version, "data", "titan-app-version")}
	for _, resource := range []string{"daemonset/titan-web", Wisteria} {
		o, err := s.Cl.Get(ctx, resource)
		if err != nil {
			return fail(err)
		}
		containers := list(o, "spec", "template", "spec", "containers")
		if len(containers) == 0 {
			return fail(errors.New(resource + " 没有容器"))
		}
		texts = append(texts, str(containers[0], "image"))
	}
	for _, text := range texts {
		live, err := stamp(text)
		if err != nil {
			return fail(err)
		}
		if source > live {
			return errors.New("发布源的版本戳比现场新，改动 titan-env 会触发自动升级。先处理升级再切换")
		}
	}
	return nil
}

const readUpgradeMark = `import os
directory = os.open('/logs', os.O_DIRECTORY)
try:
    os.lstat('upgrade.log', dir_fd=directory)
except FileNotFoundError:
    print('absent')
else:
    s = os.stat('upgrade.log', dir_fd=directory)
    print('%d/%d/%d' % (s.st_ino, s.st_mtime_ns, s.st_size))`

var validMark = regexp.MustCompile(`^(absent|[0-9]+/[0-9]+/[0-9]+)$`)

func (s *Switch) upgradeMark(ctx context.Context) (string, error) {
	out, err := s.Cl.K(ctx, nil, append(deploy, "python3", "-B", "-c", readUpgradeMark)...)
	if err != nil {
		return "", fmt.Errorf("读取升级日志标记失败：%w", err)
	}
	mark := strings.TrimSpace(out)
	if !validMark.MatchString(mark) {
		return "", errors.New("升级日志标记无效")
	}
	return mark, nil
}

func (s *Switch) probeProof(rec *Record, candidate, auth map[string]string) string {
	// Only non-secret route metadata and the product ciphertext enter the digest.
	data, _ := json.Marshal([]any{rec.Cycle, rec.ChangeID, rec.NamespaceUID, rec.Snapshot, route(s.Cfg.EE),
		s.Cfg.AppHost, s.Cfg.AppPort, s.Cfg.AppLogin, s.Cfg.ProbeContainers, candidate, auth})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

// settled 核对本轮应保持暂停的组件以及已恢复的副本数。
func (s *Switch) settled(ctx context.Context, resource string, saved Obj, held bool) error {
	live, err := s.Cl.Get(ctx, resource)
	if err != nil {
		return err
	}
	if held {
		if !paused(live) || outstanding(live) {
			return fmt.Errorf("%s 应维持停用，仍有运行副本", resource)
		}
		return nil
	}
	status := dict(live, "status")
	want, ready := num(saved, 1, "spec", "replicas"), num(status, 0, "readyReplicas")
	if kind(saved) == "DaemonSet" {
		want, ready = num(saved, 0, "status", "desiredNumberScheduled"), -1
		if num(status, 0, "desiredNumberScheduled") == want {
			ready = num(status, 0, "numberReady")
		}
	}
	if ready != want || num(status, 0, "observedGeneration") < num(live, 0, "metadata", "generation") {
		return fmt.Errorf("%s 就绪 %d/%d", resource, max(ready, 0), want)
	}
	return nil
}

func guardSessions(ctx context.Context, d db.DB, schemas []string) error {
	quoted := make([]string, len(schemas))
	for i, n := range schemas {
		quoted[i] = db.Quote(n)
	}
	rows, err := d.Query(ctx, "SELECT `DB`, `USER`, COUNT(*) FROM oceanbase.GV$OB_PROCESSLIST WHERE `DB` IN ("+strings.Join(quoted, ", ")+") GROUP BY `DB`, `USER`")
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		var parts []string
		for _, r := range rows {
			parts = append(parts, fmt.Sprintf("%s %s %s 个", db.Str(r[0]), db.Str(r[1]), db.Str(r[2])))
		}
		return fmt.Errorf("%s 的业务库上有会话（%s）", d.Label(), strings.Join(parts, "；"))
	}
	return nil
}

func route(side config.Side) string {
	return fmt.Sprintf("%s/%s/%s/%s", side.Addr(), side.Tenant, side.Cluster, side.Version)
}

var phases = map[string]bool{"stopping-ee": true, "publishing-ee": true, "resuming-ee": true, "ee": true,
	"stopping-ce": true, "publishing-ce": true, "resuming-ce": true}

const (
	returnAcceptedLoss = "accepted-loss"
	returnCanceledExit = "canceled-cutout"
)

// Run 执行一次切换。toEE 为真是切到企业版，否则是切回 CE。
// 不带 Execute 时只做只读检查。每一步都可重入：中途失败后原样重跑会从未完成处继续，不会自动回退。
func (s *Switch) Run(ctx context.Context, toEE bool) error {
	direction, action := rollback, "切回 CE"
	if toEE {
		direction, action = forward, "切到企业版"
	}
	cfg := s.Cfg
	unlockBackup, err := LockRecovery(s.Home, action)
	if err != nil {
		return err
	}
	defer unlockBackup()
	meta, err := Open(ctx, s.Cl, s.Dest)
	if err != nil {
		return err
	}
	before, err := directionConfig(s.Dest, rollback)
	if err != nil {
		return err
	}
	if err := requireCE(before, cfg.CEEndpoint); err != nil {
		return err
	}
	rec, err := LoadRecord(s.Home)
	if err != nil {
		return err
	}
	schemas := append([]string{}, cfg.Schemas...)
	if toEE && rec == nil && released(s.Dest) {
		return errors.New("这份快照已用于之前的发布，请在 CE 上为新一轮执行 switch snapshot")
	}
	sort.Strings(schemas)
	if rec != nil && (rec.Snapshot != s.Dest || rec.ChangeID != str(meta, "changeId") || rec.NamespaceUID != str(meta, "namespaceUID") ||
		strings.Join(rec.Schemas, ",") != strings.Join(schemas, ",")) {
		return fmt.Errorf("本轮切换已经绑定了切出前的快照和业务库清单，请使用 %s", rec.Snapshot)
	}
	recovery, drained, err := s.exitArchives(ctx, toEE, rec, meta)
	if err != nil {
		return err
	}
	// Expensive archive I/O is complete. Read readiness and start the cutover only
	// after any running sync has released the common writer lock.
	release, err := lock.Acquire(s.Home, action)
	if errors.Is(err, lock.ErrBusy) && (recovery != nil || drained != nil) {
		s.Logf("归档已核验，正在等待当前操作释放同步锁")
		for errors.Is(err, lock.ErrBusy) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
				release, err = lock.Acquire(s.Home, action)
			}
		}
	}
	if err != nil {
		return err
	}
	defer release()
	lockedRec, err := LoadRecord(s.Home)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(lockedRec, rec) {
		return errors.New("校验归档期间本轮切换记录发生变化，请重新预览")
	}
	now, err := s.state(ctx, rec)
	if err != nil {
		return err
	}
	if s.BoundsFile != "" {
		if toEE || rec == nil {
			return errors.New("--id-bounds 只适用于已绑定切出快照的 to-ce")
		}
		if err := rec.loadBounds(s.BoundsFile, now == rollback); err != nil {
			return err
		}
	}
	phase := ""
	if rec != nil {
		phase = rec.Phase
		if rec.Reverse && (phase == "ee" || phase == "stopping-ce" || phase == "publishing-ce" || phase == "resuming-ce") {
			rec.ReverseStarted = true // records made before this flag existed
		}
		if !phases[phase] {
			return errors.New("切换阶段的记录不完整，请核对快照和切换日志")
		}
	}
	switch {
	case !toEE && rec == nil && now != rollback:
		return errors.New("找不到本轮切出的自增和发布记录，无法确认回切依据")
	case now == "mixed" && phase != "publishing-ee" && phase != "publishing-ce":
		return errors.New("活动配置处在发布到一半的状态，却没有本轮正在发布的断点记录")
	case ((phase == "ee" || phase == "resuming-ee") && now != forward) || (phase == "resuming-ce" && now != rollback) ||
		(phase == "stopping-ee" && now != rollback) || (phase == "stopping-ce" && now != forward):
		return errors.New("活动配置与本轮切换的阶段不符，请核对发布记录")
	case toEE && (phase == "publishing-ce" || phase == "resuming-ce" || (rec == nil && now != rollback)):
		return errors.New("缺少本轮的正向断点，或者已经开始切回。请用原快照完成切回")
	}
	// 切回只做到停服、配置还没有开始发布时，可以放弃这次切回：五个对象一直指向企业版，把组件原样拉起来就回到了企业版期间。
	// 停服后的反向同步迟迟做不到零失败时，这条路让业务先恢复，问题留到运行中排查。
	if s.PauseForBackup && (!toEE || (rec != nil && !rec.RequireDrained)) {
		return errors.New("--pause-for-backup 须在首次切出时指定")
	}
	if toEE && phase == "stopping-ce" {
		s.Logf("这一轮的切回停在发布之前。放弃这次切回，在企业版上把组件恢复起来")
	}
	s.Logf("%s，当前配置方向 %s", action, now)
	var ceApp appRoute
	if !toEE || phase == "" || phase == "stopping-ee" {
		ceApp, err = s.appRoute(ctx, false, before)
		if err != nil {
			return err
		}
		// A fresh return always tests egress while the EE workloads still run.
		// A saved proof only covers an interrupted stop in this same cycle.
		freshExit := rec == nil || phase == "ee" || rec.CEProof == ""
		if !toEE && phase == "resuming-ee" && stoppedWriters(ctx, s.Cl) != nil {
			freshExit = true
		}
		if freshExit {
			if err := s.fromEgress(ctx, ceApp); err != nil {
				return err
			}
		} else {
			if rec.CEProof != s.ceProof(rec, before) {
				return errors.New("本轮 CE 登录出口或快照凭据已变化")
			}
			app, err := s.OpenApp(ctx, ceApp.side)
			if err != nil {
				return fmt.Errorf("断点恢复前 CE 业务账号登录失败：%w", err)
			}
			_, err = db.Verified(ctx, app, ceApp.side)
			app.Close()
			if err != nil {
				return err
			}
		}
	}
	if toEE {
		shared, err := s.checkCEClient(ctx, before[DBSecret])
		if err != nil {
			return err
		}
		if shared && phase != "ee" {
			s.Logf(sharedClientNotice)
		}
	}

	if (toEE && phase == "ee") || (!toEE && rec == nil && now == rollback) {
		var states workloadStates
		if rec != nil {
			states = rec.Workloads
		} else if err := readJSON(filepath.Join(s.Dest, "restored-workloads.json"), &states); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := s.verifyRuntime(ctx, direction, !toEE && rec == nil, states, s.Logf); err != nil {
			return err
		}
		s.Logf("已经在目标方向，运行配置核对通过")
		return nil
	}

	stops, resumes, unknown, err := Orders(s.Dest)
	if err != nil {
		return err
	}
	s.Logf("停止顺序：%s", strings.Join(stops, " → "))
	s.Logf("恢复顺序：%s", strings.Join(resumes, " → "))
	if len(unknown) > 0 && !s.AcceptUnknown {
		return fmt.Errorf("快照里有本工具没有核对过的组件：%s。确认停启位置后加 --accept-unknown", strings.Join(unknown, "、"))
	}

	// 停服后的最终一轮同步只在配置还指向 CE、还没有开始发布时做。
	final := toEE && now == rollback && (phase == "" || phase == "stopping-ee")
	ce, err := s.OpenCE(ctx)
	if err != nil {
		return err
	}
	defer ce.Close()
	routes := map[string]string{"CE": route(cfg.CE)}
	var ee db.Session
	// 配置仍指向 CE 时的切回只是把停到一半的组件恢复起来，不需要企业版。
	if toEE || now != rollback || phase == "publishing-ce" {
		if ee, err = s.OpenEE(ctx); err != nil {
			return fmt.Errorf("无法确认企业版：%w。企业版不可达按故障处理，恢复连接后再执行", err)
		}
		defer ee.Close()
		routes["EE"] = route(cfg.EE)
	}
	if rec != nil {
		for label, r := range routes {
			if rec.Routes[label] != r {
				return errors.New("数据库的连接目标与本轮切出时的记录不一致")
			}
		}
	}
	var candidate, auth map[string]string
	if toEE {
		if candidate, auth, err = s.Candidate(); err != nil {
			return err
		}
	}
	if _, err := db.Verified(ctx, ce, cfg.CE); err != nil {
		return err
	}
	if ee != nil {
		if _, err := db.Verified(ctx, ee, cfg.EE); err != nil {
			return fmt.Errorf("无法确认企业版：%w。企业版不可达按故障处理，恢复连接后再执行", err)
		}
	}
	if !s.SkipHookCheck {
		if err := s.hookIdle(ctx); err != nil {
			return err
		}
		if phase == "" || phase == "ee" {
			if _, err := s.upgradeMark(ctx); err != nil {
				return err
			}
		}
	}
	sameFinalRound := func(reverse bool) error {
		expected := rec.FinalRound
		if reverse {
			expected = rec.ReverseFinal
			if rec.ReturnException != "" {
				if expected == "" && (rec.ReturnException == returnAcceptedLoss || rec.ReturnException == returnCanceledExit) {
					return nil
				}
				return errors.New("切回发布记录中的最终轮次与放行依据不一致")
			}
		}
		last, err := s.Replica.Last(ctx, reverse)
		if err != nil {
			return err
		}
		if last == "" || last != expected {
			return errors.New("停服后的最终一轮同步之后，副本又被同步过，与本轮的发布断点不符")
		}
		return nil
	}
	if toEE {
		if final && rec == nil {
			if err := s.Replica.Ready(ctx); err != nil {
				return err
			}
		} else if phase == "publishing-ee" || phase == "resuming-ee" {
			if err := sameFinalRound(false); err != nil {
				return err
			}
		}
		if rec == nil || rec.ProbeProof == "" {
			if err := s.Probe(ctx, auth); err != nil {
				return err
			}
		} else {
			if s.probeProof(rec, candidate, auth) != rec.ProbeProof {
				return errors.New("本轮已验证的候选配置、应用账号或探针出口发生变化，请恢复原配置")
			}
			if err := CipherMatches(ctx, s.Cl, cfg.AppPassword, auth[DBSecret]); err != nil {
				return err
			}
		}
	}
	if toEE && phase == "" {
		if err := s.backupRuntime(ctx, before, false, true, false); err != nil {
			return err
		}
		for _, schema := range schemas {
			if _, err := counterObjects(ctx, ee, schema); err != nil {
				return err
			}
		}
	}
	returnPublishing := !toEE && (phase == "publishing-ce" || phase == "resuming-ce")
	legacyLoss := false
	if returnPublishing && rec.Reverse {
		// 旧版只给成功的反向最终轮次留标识。缺少依据的旧断点需显式确认一次。
		if rec.ReverseFinal == "" && rec.ReturnException == "" {
			if !s.AcceptLoss {
				return errors.New("切回发布断点缺少反向最终轮次。请核实之前的变更记录，确认可接受缺失的写入时加 --accept-loss 续跑")
			}
			rec.ReturnException = returnAcceptedLoss
			legacyLoss = true
		}
		if err := sameFinalRound(true); err != nil {
			return err
		}
	}
	// 最终同步中途失败时，CE 的表清单可能只改了一半。停服断点先重做最终同步，发布前再完整核对。
	redoReturn := !toEE && rec != nil && rec.Reverse && (phase == "stopping-ce" ||
		(phase == "publishing-ce" && now == forward && rec.ReturnException == ""))
	if now != direction && !toEE && !redoReturn {
		_, gaps, err := behind(ctx, ce, ee, schemas, false, rec)
		if err != nil {
			return err
		}
		for _, gap := range gaps {
			s.Logf("发号历史不完整：%s", gap)
		}
	} else if redoReturn {
		s.Logf("切回停在最终同步之前或期间，重做最终同步后将重新核对两端自增表和安全下一值")
	}
	cancelExit := !toEE && rec != nil && rec.Reverse && (phase == "stopping-ee" || phase == "publishing-ee")
	if cancelExit && phase == "publishing-ee" {
		if err := stoppedWriters(ctx, s.Cl); err != nil {
			return fmt.Errorf("企业版发布期间已有写入方启动，无法按未承载业务撤销切出：%w", err)
		}
	}
	// 打开了反向同步的轮次：切回前 CE 必须已经追上企业版，停服后再精确核对一遍，企业版期间的改动才不会丢。
	lossless := !toEE && rec != nil && rec.Reverse && now == forward && !returnPublishing && !cancelExit
	checkBudget := final && rec == nil
	if lossless {
		s.Logf("本轮打开了反向同步：切回停服后逐块核对 CE 与企业版，一致后再发布配置")
		if phase == "ee" {
			if err := s.Replica.ReverseReady(ctx); err != nil {
				if !s.AcceptLoss {
					return fmt.Errorf("%w。现在切回会丢失还没有写回 CE 的改动：等反向同步追上后再执行，确认可以丢弃时加 --accept-loss", err)
				}
				s.Logf("注意：%v。按 --accept-loss 继续，没有写回 CE 的改动可能丢失", err)
			} else {
				checkBudget = true
			}
		}
	}
	if checkBudget {
		if err := s.Replica.CheckFinalBudget(ctx, !toEE); err != nil {
			return fmt.Errorf("停服前的最终核对预算未通过：%w", err)
		}
	}
	publishing := "publishing-ce"
	if toEE {
		publishing = "publishing-ee"
	}
	resumePublish := phase == publishing
	needsProof := toEE || (rec != nil && rec.Reverse && rec.ReturnException == "")
	redoFinal := resumePublish && needsProof && now != direction && now != "mixed"
	if resumePublish {
		checkIdle := func() error {
			if err := stoppedWriters(ctx, s.Cl); err != nil {
				return err
			}
			if err := guardSessions(ctx, ce, schemas); err != nil {
				return err
			}
			return guardSessions(ctx, ee, schemas)
		}
		if err := checkIdle(); err != nil {
			return err
		}
		if redoFinal {
			s.Logf("发布尚未改动活动配置，将重新执行停服后的最终核对")
		} else if needsProof {
			s.Logf("发布曾经中断，按两端当前值逐块只读复核后继续")
			if err := s.Replica.Audit(ctx, !toEE); err != nil {
				return fmt.Errorf("发布断点的当前数据复核失败，组件保持停止：%w", err)
			}
			if err := checkIdle(); err != nil {
				return err
			}
		}
	}
	if now != direction {
		if _, err := planPublication(ctx, s.Cl, s.Dest, toEE, candidate); err != nil {
			return err
		}
	}
	if rec != nil && rec.Workloads == nil && phase != "ee" {
		return errors.New("旧版停启断点未记录哪些组件由工具停下，请先按照该轮变更日志核实并用原发布流程完成恢复")
	}
	var workloads workloadStates
	if rec == nil || phase == "ee" {
		workloads, err = captureWorkloads(ctx, s.Cl, s.Dest, stops)
		if err != nil {
			return err
		}
		for _, r := range stops {
			if workloads[r] == workloadHeld {
				s.Logf("%s 在本次停服前已暂停，恢复时将保留原状态", r)
			}
		}
	}
	if err := checkArchiveFiles(recovery, drained); err != nil {
		return err
	}
	if !s.Execute {
		s.Logf("预览结束，只读检查通过。加 --execute 才会停服并切换")
		return nil
	}

	step := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		s.Logf("%s", msg)
		if f, err := os.OpenFile(filepath.Join(s.Dest, "switch.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600); err == nil {
			fmt.Fprintf(f, "%s %s %s\n", s.Now().Format("2006-01-02 15:04:05"), action, msg)
			f.Close()
		}
	}
	save := func(stage string) error {
		rec.Phase = stage
		if err := os.MkdirAll(filepath.Dir(s.recordPath()), 0o700); err != nil {
			return err
		}
		return writeJSON(s.recordPath(), rec)
	}
	// operate 停止或恢复一个组件，并记入变更记录。wait 不为零时反复尝试到成功或超时，整个过程只记一条。
	operateLogged := func(stop bool, resource string, wait time.Duration, what string) error {
		verb := map[bool]string{true: "停止", false: "恢复"}[stop]
		change, lerr := s.Log.Begin("集群 "+cfg.Namespace, verb+" "+resource, "", map[bool]string{true: "恢复", false: "停止"}[stop]+" "+resource)
		if lerr != nil {
			return lerr
		}
		var detail string
		attempt := func() (err error) {
			detail, err = operate(ctx, s.Cl, s.Dest, stop, resource, direction, rec.Cycle, rec.Workloads, func() error { return save(rec.Phase) })
			return err
		}
		err := attempt()
		if err != nil && wait > 0 {
			err = s.waitFor(ctx, wait, what, attempt)
		}
		return errors.Join(err, s.Log.Finish(change, detail, "按快照核对组件", err))
	}

	if rec == nil {
		cycle := make([]byte, 16)
		if _, err := rand.Read(cycle); err != nil {
			return err
		}
		rec = &Record{Snapshot: s.Dest, ChangeID: str(meta, "changeId"), NamespaceUID: str(meta, "namespaceUID"), Schemas: schemas,
			Cycle: hex.EncodeToString(cycle), Routes: routes, Recovery: recovery, RequireDrained: s.PauseForBackup, Workloads: workloads, Reverse: toEE && cfg.ReverseSync}
		rec.CEProof = s.ceProof(rec, before)
		first := "stopping-ce"
		if toEE {
			first = "stopping-ee"
			rec.ProbeProof = s.probeProof(rec, candidate, auth)
		}
		if err := save(first); err != nil {
			return err
		}
	}
	if legacyLoss {
		step("已按 --accept-loss 确认旧切回断点缺少成功的反向最终轮次，继续发布")
		if err := save(phase); err != nil {
			return err
		}
	}
	if cancelExit {
		rec.ReverseFinal, rec.ReturnException = "", returnCanceledExit
	}
	if workloads != nil {
		rec.Workloads = workloads
	}
	if !toEE && !cancelExit && now == forward && phase != "publishing-ce" && phase != "resuming-ce" {
		rec.CEProof = s.ceProof(rec, before)
		rec.ReverseFinal, rec.ReturnException = "", ""
		if err := save("stopping-ce"); err != nil {
			return err
		}
	}

	if redoFinal {
		// Persist the write owner before the new final. A crash during it resumes that final.
		rec.PendingObjects, rec.HookMark = nil, nil
		if toEE {
			rec.FinalRound, final = "", true
			if err := save("stopping-ee"); err != nil {
				return err
			}
		} else {
			rec.ReverseFinal, lossless = "", true
			if err := save("stopping-ce"); err != nil {
				return err
			}
		}
	}
	if now != direction || resumePublish {
		old, fresh := ee, db.DB(ce)
		if toEE {
			old, fresh = ce, ee
		}
		if rec.Phase == publishing {
			// 沿用最终核对时，须先发现被重新拉起的写入方，不能先把它重新停掉。
			if err := stoppedWriters(ctx, s.Cl); err != nil {
				return err
			}
			if err := guardSessions(ctx, old, schemas); err != nil {
				return err
			}
		} else {
			step("停止组件")
			for _, resource := range stops {
				if err := operateLogged(true, resource, 0, ""); err != nil {
					return err
				}
			}
			if err := s.waitFor(ctx, s.StopTimeout, "等待组件退出", func() error { return stoppedWriters(ctx, s.Cl) }); err != nil {
				return err
			}
			if err := s.waitFor(ctx, s.SessionTimeout, "等待旧连接断开", func() error { return guardSessions(ctx, old, schemas) }); err != nil {
				return err
			}
		}
		if err := guardSessions(ctx, fresh, schemas); err != nil {
			return err
		}
		if final && rec.RequireDrained {
			if rec.DrainSCN == 0 {
				at, err := (mirror.SQLStore{S: ce}).CurrentTime(ctx)
				if err != nil {
					return err
				}
				rec.DrainSCN = at
				if err := save(rec.Phase); err != nil {
					return err
				}
				step("组件已停止、CE 会话已排空，保持所有写入方暂停。另行执行 backup full --snapshot %s --archive 新文件，再重跑 switch to-ee --execute", filepath.Base(s.Dest))
				return nil
			}
			if drained == nil {
				return errors.New("缺少本轮已校验的停写归档")
			}
			rec.DrainedRecovery = drained
		}
		if final {
			step("停服后最终一轮同步：逐块核对并修正企业版")
			id, err := s.Replica.Final(ctx, rec.Cycle)
			if err != nil {
				return err
			}
			rec.FinalRound = id
			if err := save(rec.Phase); err != nil {
				return err
			}
			if err := stoppedWriters(ctx, s.Cl); err != nil {
				return err
			}
			if err := guardSessions(ctx, ce, schemas); err != nil {
				return err
			}
			if err := guardSessions(ctx, ee, schemas); err != nil {
				return err
			}
		}
		if lossless {
			step("停服后最终一轮反向同步：按企业版逐块核对并修正 CE")
			change, err := s.Log.Begin("CE 的业务库", "切回前按企业版修正 CE：反向同步的最终一轮", "CE 落后于企业版",
				"用本轮 CE 归档在隔离环境恢复到归档 SCN")
			if err != nil {
				return err
			}
			id, ferr := s.Replica.ReverseFinal(ctx, rec.Cycle)
			if err := s.Log.Finish(change, "轮次 "+id, "全部块核对一致", ferr); err != nil {
				return err
			}
			switch {
			case ferr == nil:
				rec.ReverseFinal = id
				if err := save(rec.Phase); err != nil {
					return err
				}
			case !s.AcceptLoss:
				return fmt.Errorf("停服后的反向同步没有成功，CE 与企业版还不一致：%w。组件保持停止，配置仍指向企业版。排除问题后重新执行；确认丢弃没有写回的改动时加 --accept-loss", ferr)
			default:
				rec.ReturnException = returnAcceptedLoss
				step("反向同步的最终一轮没有成功，按 --accept-loss 继续切回，没有写回 CE 的改动丢弃：%v", ferr)
			}
			if err := stoppedWriters(ctx, s.Cl); err != nil {
				return err
			}
			if err := guardSessions(ctx, ce, schemas); err != nil {
				return err
			}
			if err := guardSessions(ctx, ee, schemas); err != nil {
				return err
			}
		}
		var gaps []string
		pending := func() (statements []string, err error) {
			statements, gaps, err = behind(ctx, ce, ee, schemas, toEE, rec)
			return statements, err
		}
		raised, err := align(ctx, fresh, pending, s.Dest, direction, s.Log, s.Now())
		if err != nil {
			return err
		}
		roundID := rec.FinalRound
		if !toEE {
			roundID = rec.ReverseFinal
		}
		if roundID != rec.CounterRound {
			rec.CounterRound, rec.CounterDDL = roundID, nil
		}
		rec.CounterDDL = append(rec.CounterDDL, raised...)
		step("对齐自增，上调 %d 张表", len(raised))
		if len(gaps) > 0 {
			// 这些表按已知的最大值处理。逐张写进切换日志，并在变更记录里留一条，方便事后核对。
			for _, gap := range gaps {
				step("发号历史不完整：%s", gap)
			}
			shown := gaps[:min(len(gaps), 10)]
			change, err := s.Log.Begin("CE 的业务库", fmt.Sprintf("自增对齐时有 %d 张表在企业版上的发号历史不完整，按已知的最大下一值处理", len(gaps)),
				"企业版上的表被改名、删除或做过 DDL", "需要更高的值时，用 --id-bounds 重新执行切回")
			if err != nil {
				return err
			}
			if err := s.Log.Finish(change, strings.Join(shown, "；"), "全部清单见快照目录里的 switch.log", nil); err != nil {
				return err
			}
		}
		if toEE {
			if err := sameFinalRound(false); err != nil {
				return err
			}
			if rec.Phase == "stopping-ee" {
				var base counterBaseline
				err := s.waitFor(ctx, 10*time.Second, "确认切出时的自增对象", func() error {
					var err error
					base, err = freezeCounters(ctx, ce, ee, schemas)
					return err
				})
				if err != nil {
					return err
				}
				rec.Counters = base
			}
		} else if rec.Reverse {
			if err := sameFinalRound(true); err != nil {
				return err
			}
		}
		if err := guardSessions(ctx, old, schemas); err != nil {
			return err
		}
		if err := guardSessions(ctx, fresh, schemas); err != nil {
			return err
		}
		if rec.Phase != publishing && !s.SkipHookCheck {
			mark, err := s.upgradeMark(ctx)
			if err != nil {
				return err
			}
			rec.HookMark = &mark
		}
		var change record.Change
		journal := func(objects []string) error {
			rec.PendingObjects = objects
			for label, r := range routes {
				rec.Routes[label] = r
			}
			if err := save(publishing); err != nil {
				return err
			}
			change, err = s.Log.Begin("集群 "+cfg.Namespace, action+"：更新配置对象 "+strings.Join(objects, "、"), "方向 "+now, "用同一个快照执行相反方向的切换")
			return err
		}
		if toEE {
			// 做了隔离的，发布前再确认它没有被改回一半的状态。
			if _, err := s.checkCEClient(ctx, before[DBSecret]); err != nil {
				return err
			}
		}
		if err := checkArchiveFiles(recovery, drained); err != nil {
			return err
		}
		step("发布配置")
		err = Publish(ctx, s.Cl, s.Dest, toEE, candidate, journal, s.Logf)
		if change.ID != "" {
			if ferr := s.Log.Finish(change, "方向 "+direction, "逐个对象带版本号校验提交", err); err == nil {
				err = ferr
			}
		}
		if err != nil {
			if after, serr := s.state(ctx, rec); serr == nil && after == direction {
				return fmt.Errorf("配置已发布，但发布后有组件被拉起，请先核对：%w", err)
			}
			return err
		}
		if rec.Phase != publishing {
			return errors.New("活动配置在发布步骤之外发生了变化，请核对")
		}
	} else {
		step("配置已在目标方向，跳过停服和发布，继续恢复组件")
	}

	desired, err := directionConfig(s.Dest, direction)
	if err != nil {
		return err
	}
	if err := checkPublished(ctx, s.Cl, desired); err != nil {
		return err
	}
	if rec.Phase == publishing && !s.SkipHookCheck {
		step("等待 %s 核对发布钩子", s.HookWait)
		s.Sleep(s.HookWait)
		if err := stoppedWriters(ctx, s.Cl); err != nil {
			return err
		}
		mark, err := s.upgradeMark(ctx)
		if err != nil {
			return err
		}
		if rec.HookMark == nil || mark != *rec.HookMark {
			return errors.New("发布钩子启动了升级。先人工核对升级日志，再决定是否继续")
		}
	}
	if rec.Phase == publishing {
		if err := stoppedWriters(ctx, s.Cl); err != nil {
			return err
		}
		if err := guardSessions(ctx, ce, schemas); err != nil {
			return err
		}
		if err := guardSessions(ctx, ee, schemas); err != nil {
			return err
		}
	}
	if toEE || rec.Reverse {
		if err := sameFinalRound(!toEE); err != nil {
			return err
		}
	}
	resuming := "resuming-ce"
	if toEE {
		resuming = "resuming-ee"
		if rec.Reverse && !rec.ReverseStarted {
			// No EE workload may start until the initial reverse baseline is durable.
			if err := s.Replica.StartReverse(); err != nil {
				return err
			}
			rec.ReverseStarted = true
		}
	}
	if err := save(resuming); err != nil {
		return err
	}
	objects, err := savedObjects(s.Dest)
	if err != nil {
		return err
	}
	saved := map[string]Obj{}
	for _, o := range objects {
		saved[ref(o)] = o
	}
	// 先按顺序把本轮停下的组件拉起，再统一等就绪，和平台平时整体启动的方式一样。
	// 组件在启动时互相调用：Wisteria 初始化要访问 user-srv，它的存活探针还要等 Web 的内部接口。
	// 逐个等就绪再启动下一个会互相等死（演练时 Wisteria 曾在此死等）。
	for _, resource := range resumes {
		if rec.Workloads[resource] == workloadHeld {
			step("核对 %s 保持暂停", resource)
		} else {
			step("恢复 %s", resource)
		}
		if resource == Backup {
			err = operateLogged(false, resource, s.ReadyTimeout, "等待 Wisteria 生成共享配置")
		} else {
			err = operateLogged(false, resource, 0, "")
		}
		if err != nil {
			return err
		}
	}
	for _, resource := range resumes {
		if strings.HasPrefix(resource, "cronjob/") {
			continue
		}
		if err := s.waitFor(ctx, s.ReadyTimeout, "等待就绪", func() error {
			return s.settled(ctx, resource, saved[resource], rec.Workloads[resource] == workloadHeld)
		}); err != nil {
			return err
		}
		if rec.Workloads[resource] != workloadHeld {
			step("%s 已就绪", resource)
		}
	}
	if err := s.waitFor(ctx, s.VerifyTimeout, "运行配置核对", func() error { return s.verifyRuntime(ctx, direction, false, rec.Workloads, func(string, ...any) {}) }); err != nil {
		return err
	}
	if !toEE {
		finalApp, err := s.appRoute(ctx, false, before)
		if err != nil {
			return err
		}
		if err = s.fromEgress(ctx, finalApp); err != nil {
			return err
		}
	}

	if toEE {
		if rec.Reverse {
			rec.ReverseFinal, rec.ReturnException = "", ""
			step("本轮打开了反向同步：青藤在企业版上运行期间，常驻服务把企业版的改动写回 CE")
			s.requestFirstRound(rec.Cycle, true)
		}
		if err := save("ee"); err != nil {
			return err
		}
	} else {
		// 企业版承载过业务，副本里有 CE 没有的变更。作废基线，恢复同步时全部重新核对。
		if released(s.Dest) {
			if err := s.Replica.Invalidate("企业版承载过业务，已切回 CE"); err != nil {
				return err
			}
		}
		if err := writeJSON(filepath.Join(s.Dest, "restored-workloads.json"), rec.Workloads); err != nil {
			return err
		}
		if err := writeJSON(filepath.Join(s.Home, "state", "last-return.json"), rec.Cycle); err != nil {
			return err
		}
		s.requestFirstRound(rec.Cycle, false)
		if err := os.Remove(s.recordPath()); err != nil {
			return err
		}
		if err := syncDir(filepath.Dir(s.recordPath())); err != nil {
			return err
		}
		s.clientHint(ctx)
	}
	step("完成")
	return nil
}
