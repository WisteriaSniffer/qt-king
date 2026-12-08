// qt-king：青藤在 OceanBase 社区版和企业版之间同步与切换的工具。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"qt-king/internal/backup"
	"qt-king/internal/check"
	"qt-king/internal/config"
	"qt-king/internal/cutover"
	"qt-king/internal/db"
	"qt-king/internal/kube"
	"qt-king/internal/lock"
	"qt-king/internal/mirror"
	"qt-king/internal/record"
	"qt-king/internal/service"
	"qt-king/internal/tenant"
	"qt-king/internal/tidy"
)

var version = "dev"

const usage = `qt-king：把青藤的 OceanBase 社区版（CE）单向同步到企业版，并在两者之间切换。

用法：qt-king <命令> [选项]

  init                      建立目录和 .env 模板
  check [--full]            实施前检查，全部只读。--full 包含会全表扫描的项
  inventory                 生成本环境的地址清单：要放通的源地址、节点、每个地址上的 Pod 和端口、连库组件的停启顺序。只读集群
  tenant diff               逐项对比两端的租户变量
  tenant align [--execute]  把必须一致的变量设成 CE 的值
  sync plan [--reverse]     只读比对，看两端差多少。--reverse 把方向对调：以企业版为准看 CE 差多少，同样什么都不写
  sync rehearse --name 名字 [--chunk-rows 100] [--resume] [--reverse]  只读两端，在独立目录保存分块演练进度
  sync observe-versions --table 库.表 --chunk 块号 [--reverse] [--history]  只读对照两端的行版本预测和精确摘要，可同时验证历史快照上界
  sync full [--execute]     全量写入，建立基线
  sync once [--execute]     跑一轮增量
  sync status               副本状态，能否切换
  sync daemon --execute     常驻循环，由系统服务调用
  service print|install|remove|status
  backup plan [--archive 拟用的新文件] [--readers N]   只读预估 CE 读取时间和归档盘空间，默认查看本工作目录的 backups 目录
  backup full --archive 文件 [--snapshot 名字] [--readers N]   将全部 SCHEMAS 在线备份到新的私有文件，--snapshot 将新归档绑定到本轮切出，须在 CE 的 undo_retention 内读完；大表用 N 条连接同时读（默认 8）
  backup verify --archive 文件 [--tables]   离线逐表校验归档并显示来源、范围与行数；--tables 逐表列出行数和内容摘要
  backup recover-retention [--execute]   查看未归还的 CE 历史保留期，在确认本轮写入后恢复原值
  backup restore --archive 文件 [--execute] [--resume] [--target-replicas 数]   向隔离的空 CE 恢复并回读验证
  switch isolate-client [--execute]   给 CE 管理客户端准备专用凭据，企业版期间重建后也能登录 CE
  switch snapshot [--name 名字]   取切换用的快照并准备候选配置（只在青藤指向 CE 时）
  switch plan                    查看停止和恢复的顺序
  switch backup-status           核对备份登录、清理目标和最近 MySQL 归档结果
  switch probe                   从业务 Pod 用候选账号登录企业版
  switch to-ee [--execute] [--pause-for-backup]   切到企业版。可选在排空 CE 写入后暂停，等操作者另取停写归档
  switch to-ce [--execute] [--accept-loss]   切回 CE。打开了反向同步的轮次要求 CE 已追上企业版；--accept-loss 表示没有写回 CE 的改动可以丢弃
  log changes|rounds        输出变更记录、最近的轮次
  tidy [--next | --execute] 整理运行目录：旧的单次日志按月收起，归档、快照、清单和旧程序只留最近几份。常驻服务每天自动做一次，这里用来预览或立即执行
  version

反向同步默认打开：青藤运行在企业版上的期间，常驻服务和 sync plan|once|status 的方向自动对调（企业版为源，CE 为副本），切回时不丢这段数据。.env 里写 REVERSE_SYNC=off 关闭。
通用选项：--home 目录（默认 /data/king，也可以用环境变量 QT_KING_HOME 指定）
会改动数据库或系统的命令不加 --execute 时只说明将要做什么。
切换的其他选项：--snapshot 名字（默认用进行中的那一轮，否则用最新的快照）、--accept-unknown、--skip-hook-check。
切回时按同一张表及其可归属的归档计算下一值，停服前核对 CE 列上限。有外部编号上界或归档归属冲突时，用 --id-bounds 文件提供本轮安全下一值。
中转（relay）还没有移植到本程序，按手册里的步骤配置。
`

type app struct {
	prepared *mirror.FinalPreparation
	home     string
	execute  bool
	full     bool
	noKube   bool
	nextTidy bool
	drops    bool
	limit    int
	cfg      *config.Config

	archive                                                            string
	pauseForBackup                                                     bool
	resume                                                             bool
	readers                                                            int
	catalogRate                                                        int
	targetReplicas                                                     int
	trialRows                                                          int
	observeTable                                                       string
	observeChunk                                                       int
	observeHistory                                                     bool
	tables                                                             bool
	name, snapshot, boundsFile                                         string
	acceptUnknown, skipHookCheck, acceptLoss, reversePlan              bool
	stopTimeout, sessionTimeout, hookWait, readyTimeout, verifyTimeout time.Duration
}

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "错误：", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	var words []string
	for len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		words, args = append(words, args[0]), args[1:]
	}
	a := &app{}
	fs := flag.NewFlagSet("qt-king", flag.ContinueOnError)
	home := os.Getenv("QT_KING_HOME")
	if home == "" {
		home = config.DefaultHome
	}
	fs.StringVar(&a.home, "home", home, "程序、配置和状态所在的目录")
	fs.BoolVar(&a.pauseForBackup, "pause-for-backup", false, "切出前停在 CE 排空后的备份断点")
	fs.BoolVar(&a.execute, "execute", false, "实际执行改动")
	fs.BoolVar(&a.nextTidy, "next", false, "按下一次自动整理时点预览现有文件")
	fs.BoolVar(&a.full, "full", false, "包含会全表扫描的检查")
	fs.BoolVar(&a.noKube, "no-kube", false, "检查时跳过集群一侧")
	fs.BoolVar(&a.drops, "allow-drops", false, "允许一轮里删除大量企业版的表")
	fs.IntVar(&a.limit, "n", 20, "输出最近多少条")
	fs.StringVar(&a.name, "name", "", "新快照的名字，默认用当前时间")
	fs.StringVar(&a.snapshot, "snapshot", "", "切换使用的快照名")
	fs.StringVar(&a.archive, "archive", "", "CE 全量备份文件路径")
	fs.BoolVar(&a.resume, "resume", false, "继续同一归档和目标的恢复")
	fs.IntVar(&a.readers, "readers", 8, "backup plan/full 读一张大表时同时使用的连接数（1 到 16），CE 繁忙时调小")
	fs.IntVar(&a.targetReplicas, "target-replicas", 0, "隔离恢复的目标副本数，默认保留归档原值")
	fs.IntVar(&a.catalogRate, "catalog-mib-per-second", 0, "backup plan/full 的现场统计 MiB/s，用于首次估算或调低已测速度")
	fs.BoolVar(&a.tables, "tables", false, "backup verify 逐表列出行数和内容摘要，用来比较两份归档")
	fs.StringVar(&a.boundsFile, "id-bounds", "", "切回时使用的本轮自增安全下一值 JSON 文件")
	fs.BoolVar(&a.acceptUnknown, "accept-unknown", false, "已核对快照里未列入内置顺序的组件")
	fs.BoolVar(&a.skipHookCheck, "skip-hook-check", false, "已人工确认发布钩子受控，跳过版本戳和升级日志的核对")
	fs.BoolVar(&a.acceptLoss, "accept-loss", false, "switch to-ce：CE 没有追上企业版时仍然切回，没有写回 CE 的改动丢弃")
	fs.BoolVar(&a.reversePlan, "reverse", false, "sync plan：以企业版为准比对 CE，只读")
	fs.IntVar(&a.trialRows, "chunk-rows", 0, "sync rehearse 的每块行数，默认沿用 SYNC_CHUNK_ROWS")
	fs.StringVar(&a.observeTable, "table", "", "观察行版本的库名.表名")
	fs.IntVar(&a.observeChunk, "chunk", 0, "观察行版本的块号，从 1 开始")
	fs.BoolVar(&a.observeHistory, "history", false, "同时与上一轮本端历史时点的精确摘要比较")
	fs.DurationVar(&a.stopTimeout, "stop-timeout", 10*time.Minute, "等待组件退出的时间")
	fs.DurationVar(&a.sessionTimeout, "session-timeout", 2*time.Minute, "等待旧连接断开的时间")
	fs.DurationVar(&a.hookWait, "hook-wait", 45*time.Second, "发布后观察钩子的时间")
	// 产品自己的就绪探针给 Wisteria 留了 4 分钟的启动延迟，之后还允许多次重试。
	fs.DurationVar(&a.readyTimeout, "ready-timeout", 20*time.Minute, "组件全部拉起后，等每个组件就绪的时间")
	fs.DurationVar(&a.verifyTimeout, "verify-timeout", 2*time.Minute, "运行配置核对的重试时间")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("多余的参数：%s", strings.Join(fs.Args(), " "))
	}
	if a.boundsFile != "" && strings.Join(words, " ") != "switch to-ce" {
		return errors.New("--id-bounds 只可用于 switch to-ce")
	}
	if a.acceptLoss && strings.Join(words, " ") != "switch to-ce" {
		return errors.New("--accept-loss 只可用于 switch to-ce")
	}
	command := strings.Join(words, " ")
	if a.nextTidy && (command != "tidy" || a.execute) {
		return errors.New("--next 仅用于只读的 tidy 预览")
	}
	var rateSet bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "catalog-mib-per-second" {
			rateSet = true
		}
	})
	if rateSet && ((command != "backup full" && command != "backup plan") || a.catalogRate < 1 || a.catalogRate > 1000000) {
		return errors.New("--catalog-mib-per-second 只适用于 backup plan/full，须在 1 到 1000000 之间")
	}
	if command == "backup plan" && a.execute {
		return errors.New("backup plan 只读，不接受 --execute")
	}
	if a.reversePlan && command != "sync plan" && command != "sync rehearse" && command != "sync observe-versions" {
		return errors.New("--reverse 只可用于 sync plan、sync rehearse 或 sync observe-versions")
	}
	if command == "sync observe-versions" {
		if a.execute || a.observeTable == "" || a.observeChunk < 1 {
			return errors.New("行版本观察只读，需要 --table 库.表 和 --chunk 正整数")
		}
	} else if a.observeTable != "" || a.observeChunk != 0 || a.observeHistory {
		return errors.New("--table、--chunk 和 --history 只适用于 sync observe-versions")
	}
	if a.trialRows != 0 && (command != "sync rehearse" || a.trialRows < 100 || a.trialRows > 1000000) {
		return errors.New("--chunk-rows 只适用于 sync rehearse，范围为 100 到 1000000")
	}
	if command == "sync rehearse" && (a.execute || !validSnapshotName(a.name)) {
		return errors.New("只读演练需要独立的 --name，不接受 --execute")
	}
	if a.pauseForBackup && command != "switch to-ee" {
		return errors.New("--pause-for-backup 只适用于 switch to-ee")
	}
	if a.snapshot != "" && strings.HasPrefix(command, "backup ") && command != "backup full" {
		return errors.New("--snapshot 仅用于创建本轮新归档")
	}
	if a.archive != "" && !strings.HasPrefix(command, "backup ") {
		return errors.New("--archive 只适用于 backup plan、full、verify 或 restore")
	}
	if a.targetReplicas != 0 && (command != "backup restore" || a.targetReplicas < 1 || a.targetReplicas > 7) {
		return errors.New("--target-replicas 只用于 backup restore，范围为 1 到 7")
	}
	if a.resume && command != "backup restore" && command != "sync rehearse" {
		return errors.New("--resume 只适用于 backup restore 或 sync rehearse")
	}
	switch command {
	case "version":
		fmt.Println("qt-king", version)
		return nil
	case "help":
		fmt.Print(usage)
		return nil
	case "init":
		return a.init()
	case "service print":
		fmt.Print(service.Unit(a.home))
		return nil
	case "service status":
		fmt.Println(service.Status(ctx))
		return nil
	case "log changes":
		changes, err := record.ReadChanges(filepath.Join(a.home, "logs", "changes.jsonl"))
		if err == nil {
			fmt.Print(record.Markdown(changes))
		}
		return err
	case "log rounds":
		return a.rounds()
	case "tidy":
		return a.loaded(a.tidy)
	case "sync status":
		return a.loaded(func() error { return a.status(ctx) })
	case "check":
		return a.loaded(func() error { return a.check(ctx) })
	case "inventory":
		return a.loaded(func() error { return a.inventory(ctx) })
	case "tenant diff", "tenant align":
		return a.loaded(func() error { return a.tenant(ctx, command == "tenant align") })
	case "sync plan":
		return a.loaded(func() error { return a.sync(ctx, mirror.Plan) })
	case "sync rehearse":
		return a.loaded(func() error { return a.rehearse(ctx) })
	case "sync observe-versions":
		return a.loaded(func() error { return a.observeVersions(ctx) })
	case "sync full":
		return a.loaded(func() error { return a.sync(ctx, mirror.Full) })
	case "sync once":
		return a.loaded(func() error { return a.sync(ctx, mirror.Incremental) })
	case "sync daemon":
		return a.loaded(func() error { return a.daemon(ctx) })
	case "service install", "service remove":
		return a.loaded(func() error { return a.service(ctx, command == "service install") })
	case "backup plan", "backup full", "backup verify", "backup restore", "backup recover-retention":
		return a.backup(ctx, words[1])
	case "switch isolate-client":
		return a.loaded(func() error {
			release, err := lock.Acquire(a.home, command)
			if err != nil {
				return err
			}
			defer release()
			if err = cutover.SyncOwner(a.home, ""); err != nil {
				return err
			}
			if err = cutover.IsolateClient(ctx, a.cluster(), a.cfg, a.execute); err != nil {
				return err
			}
			if a.execute {
				fmt.Println("CE 客户端模板已核对，请等待滚动就绪后再切出")
			} else {
				fmt.Println("预览通过。--execute 将准备专用 Secret，并在需要时更新 obclient 的初始化模板")
			}
			return nil
		})
	case "switch snapshot":
		return a.loaded(func() error { return a.switchSnapshot(ctx) })
	case "switch backup-status", "switch plan", "switch probe", "switch to-ee", "switch to-ce":
		return a.loaded(func() error { return a.switchRun(ctx, words[1]) })
	default:
		if len(words) > 0 && words[0] == "relay" {
			return errors.New("中转还没有移植到 qt-king，按通用切换手册里的步骤配置")
		}
		return fmt.Errorf("不认识的命令 %q，执行 qt-king help 查看用法", command)
	}
}

func (a *app) loaded(fn func() error) error {
	cfg, err := config.Load(a.home)
	if err != nil {
		return err
	}
	a.cfg = cfg
	return fn()
}

func (a *app) init() error {
	for _, dir := range []string{a.home, filepath.Join(a.home, "state"), filepath.Join(a.home, "snapshots"), filepath.Join(a.home, "logs")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s 须为实际目录", dir)
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			return err
		}
	}
	path := filepath.Join(a.home, ".env")
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return errors.New(".env 须为普通文件")
		}
		fmt.Println("沿用已有配置，设置权限 0600：", path)
		return os.Chmod(path, 0o600)
	} else if !os.IsNotExist(err) {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(config.Template); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Close(); err != nil {
		return err
	}
	fmt.Println("已生成模板，填写后执行 qt-king check：", path)
	return nil
}

func (a *app) open(ctx context.Context, side config.Side, init []string) (db.Session, error) {
	return db.Open(ctx, side, db.Options{QueryTimeout: 30 * time.Minute, Init: init})
}

func (a *app) both(ctx context.Context, init []string) (ce, ee db.Session, err error) {
	if ce, err = a.open(ctx, a.cfg.CE, init); err != nil {
		return nil, nil, err
	}
	if ee, err = a.open(ctx, a.cfg.EE, init); err != nil {
		ce.Close()
		return nil, nil, err
	}
	return ce, ee, nil
}

func (a *app) kubectl() kube.Kubectl {
	return kube.Kubectl{Binary: a.cfg.Kubectl, Kubeconfig: a.cfg.Kubeconfig, Context: a.cfg.KubeContext, Namespace: a.cfg.Namespace}
}

func (a *app) check(ctx context.Context) error {
	if err := a.retentionNotice(ctx); err != nil {
		return err
	}
	ce, ee, err := a.both(ctx, nil)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	env := check.Env{Cfg: a.cfg, CE: ce, EE: ee, Full: a.full}
	if !a.noKube {
		env.Kube = a.kubectl()
	}
	results := check.Run(ctx, env)
	for _, r := range results {
		fmt.Printf("[%s] %s. %s\n    %s\n", r.Status, r.ID, r.Name, r.Detail)
		if r.Remedy != "" {
			fmt.Printf("    处理：%s\n", r.Remedy)
		}
	}
	path, err := record.SaveJSON(a.home, "check", time.Now(), results)
	if err != nil {
		return err
	}
	fmt.Println("结果已保存：", path)
	if check.Failed(results) {
		return errors.New("有检查项没有通过")
	}
	return nil
}

func (a *app) tenant(ctx context.Context, align bool) error {
	if align && a.execute {
		release, err := lock.Acquire(a.home, "tenant align")
		if err != nil {
			return err
		}
		defer release()
		if err := cutover.SyncOwner(a.home, ""); err != nil {
			return err
		}
		if err := a.guard(ctx); err != nil {
			return err
		}
	}
	ce, ee, err := a.both(ctx, nil)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	for _, pair := range []struct {
		d    db.DB
		side config.Side
	}{{ce, a.cfg.CE}, {ee, a.cfg.EE}} {
		if _, err := db.Verified(ctx, pair.d, pair.side); err != nil {
			return err
		}
	}
	ceVars, err := tenant.Variables(ctx, ce)
	if err != nil {
		return err
	}
	eeVars, err := tenant.Variables(ctx, ee)
	if err != nil {
		return err
	}
	diffs := tenant.Compare(ceVars, eeVars)
	pending, blocked := 0, false
	for _, d := range diffs {
		fmt.Printf("[%s] %s：CE=%s 企业版=%s\n", d.Kind, d.Name, d.CE, d.EE)
		blocked = blocked || d.Kind == tenant.Blocker
		if d.Kind == tenant.MustFix {
			pending++
			fmt.Println("    将执行：", tenant.Statement(d.Name, d.CE))
		}
	}
	if blocked {
		return errors.New("租户有缺失或无法对齐的必要变量，请先核对上面列出的项目")
	}
	if !align || pending == 0 {
		fmt.Printf("共 %d 处差异，其中 %d 处必须对齐。\n", len(diffs), pending)
		return nil
	}
	if !a.execute {
		fmt.Println("以上语句没有执行。确认后加 --execute。")
		return nil
	}
	log, err := record.OpenLog(a.home)
	if err != nil {
		return err
	}
	done, err := tenant.Align(ctx, ee, "企业版租户 "+a.cfg.EE.Tenant, diffs, log)
	for _, d := range done {
		fmt.Printf("已对齐 %s：%s → %s（%s）\n", d.Diff.Name, d.Diff.EE, d.Diff.CE, d.ModifyTime)
	}
	if err == nil {
		fmt.Println("变更已记录，执行 qt-king log changes 查看。")
	}
	return err
}

var errServing = errors.New("青藤的配置没有全部指向 CE，企业版可能正在承载业务")

// guard 是每一轮写入之前的保险：两端身份、青藤的指向、企业版上没有业务会话。
func (a *app) guard(ctx context.Context) error {
	e, err := kube.Endpoints(ctx, a.kubectl())
	if err != nil {
		return fmt.Errorf("无法确认青藤当前指向哪一端：%w", err)
	}
	if !e.PointsAt(a.cfg.CEEndpoint) {
		return fmt.Errorf("%w（当前为 %s）", errServing, strings.Join(e.All(), "、"))
	}
	ce, ee, err := a.both(ctx, nil)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	if _, err := db.Verified(ctx, ce, a.cfg.CE); err != nil {
		return err
	}
	if _, err := db.Verified(ctx, ee, a.cfg.EE); err != nil {
		return err
	}
	return a.idle(ctx, ee, "企业版")
}

// idle 要求副本的业务库上没有会话：有人连着就可能在写，这一轮不执行。
func (a *app) idle(ctx context.Context, replica db.Session, name string) error {
	quoted := make([]string, len(a.cfg.Schemas))
	for i, s := range a.cfg.Schemas {
		quoted[i] = db.Quote(s)
	}
	rows, err := replica.Query(ctx, "SELECT `DB`, `USER`, COUNT(*) FROM oceanbase.GV$OB_PROCESSLIST WHERE `DB` IN ("+strings.Join(quoted, ", ")+") GROUP BY `DB`, `USER`")
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		return fmt.Errorf("%s的业务库上有会话（%s，用户 %s），不能同步", name, db.Str(rows[0][0]), db.Str(rows[0][1]))
	}
	return nil
}

// reverseGuard 是反向同步每一轮写 CE 之前的保险：青藤确实全部指向企业版，两端身份没有变，CE 的业务库上没有会话。
func (a *app) reverseGuard(ctx context.Context) error {
	if a.cfg.AppHost == "" || a.cfg.AppPort == 0 {
		return errors.New("反向同步需要 .env 里的 APP_HOST 和 APP_PORT，用来确认青藤指向企业版")
	}
	e, err := kube.Endpoints(ctx, a.kubectl())
	if err != nil {
		return fmt.Errorf("无法确认青藤当前指向哪一端：%w", err)
	}
	if app := net.JoinHostPort(a.cfg.AppHost, strconv.Itoa(a.cfg.AppPort)); !e.PointsAt(app) {
		return fmt.Errorf("青藤的配置没有全部指向企业版 %s（当前为 %s），不能把企业版写回 CE", app, strings.Join(e.All(), "、"))
	}
	ce, ee, err := a.both(ctx, nil)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	if _, err := db.Verified(ctx, ce, a.cfg.CE); err != nil {
		return err
	}
	if _, err := db.Verified(ctx, ee, a.cfg.EE); err != nil {
		return err
	}
	return a.idle(ctx, ce, "CE ")
}

func (a *app) scope() mirror.Scope {
	cfg := a.cfg
	identity := func(s config.Side) string {
		return strings.Join([]string{s.Addr(), s.Cluster, s.Tenant, s.Version}, "/")
	}
	return mirror.Scope{CE: identity(cfg.CE), EE: identity(cfg.EE), Schemas: cfg.Schemas,
		Namespace: cfg.Namespace, KubeContext: cfg.KubeContext, Kubeconfig: cfg.Kubeconfig, CEEndpoint: cfg.CEEndpoint}
}

func (a *app) engine(logf func(string, ...any)) *mirror.Engine {
	cfg := a.cfg
	return &mirror.Engine{
		Home:           a.home,
		VersionHome:    a.home,
		EnablePrepared: cfg.FinalCheck == "auto" || cfg.FinalCheck == "prepared",
		Guard:          a.guard,
		Scope:          a.scope(),
		Open: func(ctx context.Context) (mirror.Store, mirror.Store, error) {
			ce, ee, err := a.both(ctx, mirror.SessionInit)
			if err != nil {
				return nil, nil, err
			}
			return mirror.SQLStore{S: ce}, mirror.SQLStore{S: ee}, nil
		},
		ChunkRows: cfg.ChunkRows, Workers: cfg.SyncWorkers, FinalWorkers: cfg.FinalWorkers, Interval: cfg.SyncInterval, VerifyPeriod: cfg.VerifyPeriod, MaxLag: cfg.MaxLag,
		AllowDrops: a.drops, Logf: logf,
	}
}

func (a *app) reverseHome() string { return filepath.Join(a.home, "reverse") }

// reverseEngine 是方向对调的引擎：源是企业版，副本是 CE。它的状态放在 reverse/ 下，与正向的互不相干。
func (a *app) reverseEngine(logf func(string, ...any)) *mirror.Engine {
	e := a.engine(logf)
	e.Home, e.Reverse, e.Guard, e.Portable = a.reverseHome(), true, a.reverseGuard, mirror.PortableCreate
	e.Open = func(ctx context.Context) (mirror.Store, mirror.Store, error) {
		ce, ee, err := a.both(ctx, mirror.SessionInit)
		if err != nil {
			return nil, nil, err
		}
		return mirror.SQLStore{S: ee}, mirror.SQLStore{S: ce}, nil
	}
	return e
}

// reversing 报告现在是不是反向同步的时段：青藤运行在企业版上，并且这一轮切换打开了反向同步。
func (a *app) reversing() (bool, error) {
	rec, err := cutover.LoadRecord(a.home)
	return rec != nil && rec.Reverse && rec.Phase == "ee", err
}

func (a *app) liveScope(ctx context.Context) (mirror.Scope, error) {
	scope := a.scope()
	var err error
	scope.NamespaceUID, err = a.cluster().UID(ctx)
	return scope, err
}

// runRound is called with the common lock for every writer, including the daemon and final check.
func (a *app) runRound(ctx context.Context, e *mirror.Engine, mode mirror.Mode, cycle string) (*mirror.Round, error) {
	start := time.Now()
	if mode == mirror.Plan {
		// Match the write plan's rename decisions only when we can identify the live cluster.
		if g, err := mirror.LoadGlobal(e.Home); err != nil {
			return nil, err
		} else if g.Epoch.Start != 0 {
			if scope, err := a.liveScope(ctx); err == nil {
				e.Scope = scope
			}
		}
	} else {
		if (mode == mirror.Final) != (cycle != "") {
			return nil, errors.New("同步模式与切换轮次不匹配")
		}
		var rec *cutover.Record
		var err error
		if e.Reverse {
			rec, err = cutover.ReverseOwner(a.home, cycle)
		} else {
			err = cutover.SyncOwner(a.home, cycle)
		}
		if err != nil {
			return nil, err
		}
		scope, err := a.liveScope(ctx)
		if err == nil && e.Reverse {
			err = rec.CheckScope(a.cfg, scope.NamespaceUID)
		}
		if err != nil {
			return nil, e.FailedAttempt(mode, start, time.Now(), err)
		}
		e.Scope = scope
	}
	round, err := e.Run(ctx, mode)
	if mode != mirror.Plan && round == nil && err != nil {
		return nil, e.FailedAttempt(mode, start, time.Now(), err)
	}
	return round, err
}

func logf(format string, args ...any) {
	fmt.Printf(time.Now().Format("2006-01-02 15:04:05 ")+format+"\n", args...)
}

func summary(r *mirror.Round) string {
	if r.End == "" && !r.OK {
		return fmt.Sprintf("%s一轮尚未结束（开始于 %s）", r.Mode, r.Start)
	}
	result := "成功"
	if !r.OK {
		result = "未成功"
	}
	// 正向的一轮读 CE、写企业版；反向的一轮读企业版、写 CE。
	readSide, writeSide, prefix := "CE ", "企业版", ""
	if r.Reverse {
		readSide, writeSide, prefix = "企业版", "CE ", "反向"
	}
	text := prefix + fmt.Sprintf("%s一轮%s：%d 张表 %d 块；轻量检查 %d 块，其中 %d 块没有变化；精确核对一致 %d 块，其中修正 %d 块；删 %d 行，写 %d 行（%.1f MB）；失败 %d",
		r.Mode, result, r.Tables, r.Chunks, r.Light, r.Unchanged, r.Verified-r.PreparedReused, r.Repaired, r.RowsDeleted, r.RowsWritten, float64(r.BytesWritten)/(1<<20), r.Failed)
	if r.PreparedReused > 0 {
		text += fmt.Sprintf("；复用两端历史精确结果 %d 块", r.PreparedReused)
	}
	if r.Created+r.Dropped+r.Renamed+r.Rebuilt+r.Skipped > 0 {
		text += fmt.Sprintf("；表：新建 %d，删除 %d，改名 %d，重建 %d，无法同步 %d", r.Created, r.Dropped, r.Renamed, r.Rebuilt, r.Skipped)
	}
	if r.Differ > 0 {
		text += fmt.Sprintf("；不一致 %d 块", r.Differ)
	}
	if r.VersionChecks+r.VersionFallback > 0 {
		text += fmt.Sprintf("；大字段行版本检查 %d 块，触发精确核对 %d 块，直接回退精确 %d 块", r.VersionChecks, r.VersionChanges, r.VersionFallback)
	}
	if r.VersionIssue != "" {
		text += "；首个行版本读取错误 " + r.VersionIssue
	}
	if r.Missed+r.Foreign+r.Conflicts > 0 {
		text += fmt.Sprintf("；轻量检查漏掉 %d 块，%s被改动 %d 块，唯一键冲突 %d 块", r.Missed, writeSide, r.Foreign, r.Conflicts)
	}
	read, write := r.CEReadMs, r.EEWriteMs
	if r.Reverse {
		read, write = r.EEReadMs, r.CEWriteMs
	}
	return text + fmt.Sprintf("；耗时（秒）：CE 摘要 %.1f，企业版摘要 %.1f，%s读取 %.1f，%s写入 %.1f",
		float64(r.CEDigestMs)/1000, float64(r.EEDigestMs)/1000, readSide, float64(read)/1000, writeSide, float64(write)/1000) +
		fmt.Sprintf("；语句往返（毫秒）：CE %.1f，企业版 %.1f", r.CERoundTripMs, r.EERoundTripMs)
}

func (a *app) sync(ctx context.Context, mode mirror.Mode) error {
	e := a.engine(logf)
	reverse, err := a.reversing()
	if err != nil {
		return err
	}
	if reverse = reverse || a.reversePlan; reverse {
		// 青藤运行在企业版上并且这一轮打开了反向同步，或者只读比对时指定了 --reverse：源是企业版，副本是 CE。
		e = a.reverseEngine(logf)
	}
	if mode != mirror.Plan && !a.execute {
		if reverse {
			fmt.Printf("青藤现在运行在企业版上，方向已对调。将对 CE %s 做%s同步：按企业版修正 %s 里的表和行，CE 上多出来的表和行会被删除。\n确认后加 --execute。想先看差多少，执行 qt-king sync plan。\n",
				a.cfg.CE.Login(), mode, strings.Join(a.cfg.Schemas, "、"))
			return nil
		}
		fmt.Printf("将对企业版 %s 做%s同步：按 CE 修正 %s 里的表和行，企业版上多出来的表和行会被删除。\n确认后加 --execute。想先看差多少，执行 qt-king sync plan。\n",
			a.cfg.EE.Login(), mode, strings.Join(a.cfg.Schemas, "、"))
		return nil
	}
	if mode != mirror.Plan {
		release, err := lock.Acquire(a.home, "sync "+mode.String())
		if err != nil {
			return err
		}
		defer release()
	} else {
		e.Guard = nil
		if reverse {
			fmt.Println("以企业版为准比对 CE，只读：下面的“删”“写”“新建”“删除”是 CE 要变成企业版的样子需要做的事，这里什么都不写。")
		}
	}
	round, err := a.runRound(ctx, e, mode, "")
	if err != nil {
		return err
	}
	fmt.Println(summary(round))
	if !round.OK {
		return errors.New("这一轮没有成功，问题见上")
	}
	if mode != mirror.Plan && ctx.Err() == nil {
		if pending, _ := cutover.PendingFirstRound(a.home); pending != "" {
			a.finishFirstRound()
		}
	}
	return nil
}

func (a *app) bindRehearsalTenants(ctx context.Context, scope *mirror.Scope) error {
	ce, ee, err := a.both(ctx, mirror.SessionInit)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	return a.pinTenants(ctx, scope, ce, ee)
}

func (a *app) pinTenants(ctx context.Context, scope *mirror.Scope, ce, ee db.Session) error {
	for _, endpoint := range []struct {
		session db.Session
		side    config.Side
		key     *string
	}{{ce, a.cfg.CE, &scope.CE}, {ee, a.cfg.EE, &scope.EE}} {
		if _, err := db.Verified(ctx, endpoint.session, endpoint.side); err != nil {
			return err
		}
		tenant, err := backup.TenantKey(ctx, endpoint.session)
		if err != nil {
			return fmt.Errorf("%s 演练租户身份：%w", endpoint.side.Label, err)
		}
		*endpoint.key += "/" + tenant
	}
	return nil
}

func (a *app) observeVersions(ctx context.Context) error {
	reverse, err := a.reversing()
	if err != nil {
		return err
	}
	reverse = reverse || a.reversePlan
	scope, err := a.liveScope(ctx)
	if err != nil {
		return err
	}
	stateHome := a.home
	if reverse {
		stateHome = a.reverseHome()
	}
	g, err := mirror.LoadGlobal(stateHome)
	if err != nil {
		return err
	}
	if !g.Scope.Equal(scope) {
		return errors.New("当前方向的分块基线与现场范围不符")
	}
	ce, ee, err := a.both(ctx, mirror.SessionInit)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	if err := a.pinTenants(ctx, &scope, ce, ee); err != nil {
		return err
	}
	report, err := mirror.ObserveVersions(ctx, a.home, scope, reverse, [2]mirror.SQLStore{{S: ce}, {S: ee}}, a.observeTable, a.observeChunk, a.observeHistory)
	if err != nil {
		return err
	}
	fmt.Printf("%s 第 %d 块，CE %d 行，企业版 %d 行，两端此次精确摘要相同=%t。\n", a.observeTable, a.observeChunk, report.Rows[0], report.Rows[1], report.Equal)
	fmt.Printf("独立行版本查询与同端精确查询的行数和最大版本吻合：CE=%t，企业版=%t。两次读取之间可能有提交。\n", report.FastAgrees[0], report.FastAgrees[1])
	if report.Baseline {
		fmt.Println("已为当前租户、表对象和范围建立观察记录；下次运行开始核对预测。")
	} else {
		for i, side := range []string{"CE", "企业版"} {
			fmt.Printf("%s 预测未变=%t，本端精确内容已变=%t。\n", side, report.PredictedUnchanged[i], report.ContentChanged[i])
			if a.observeHistory {
				fmt.Printf("%s 相对本端历史快照预测未变=%t，本端精确内容已变=%t。\n", side, report.HistoryUnchanged[i], report.HistoryChanged[i])
			}
		}
	}
	return nil
}

func (a *app) rehearse(ctx context.Context) error {
	start := time.Now()
	reverse, err := a.reversing()
	if err != nil {
		return err
	}
	e := a.engine(logf)
	if reverse || a.reversePlan {
		e = a.reverseEngine(logf)
	}
	if e.Scope, err = a.liveScope(ctx); err != nil {
		return err
	}
	if err := a.bindRehearsalTenants(ctx, &e.Scope); err != nil {
		return err
	}
	if a.trialRows > 0 {
		e.ChunkRows = a.trialRows
	}
	dir := filepath.Join(a.home, "rehearsals", a.name)
	r, err := e.Rehearse(ctx, dir, a.resume)
	if err != nil {
		return err
	}
	fmt.Printf("只读演练 %s。共 %d 块，一致 %d，差异 %d，其中 %d 块沿用演练断点。本次成对读取 %d 批。\n", dir, r.Chunks, r.Verified, r.Differ, r.Resumed, r.Batches)
	fmt.Printf("本次用时 %s，并发 %d，语句往返 CE %.1f 毫秒、企业版 %.1f 毫秒。\n",
		time.Since(start).Round(time.Millisecond), e.Workers, r.CERoundTripMs, r.EERoundTripMs)
	if !r.OK || r.Verified+r.Differ != r.Chunks {
		return fmt.Errorf("演练未完成：%s", strings.Join(r.Problems, "；"))
	}
	fmt.Println("本轮记录", filepath.Join(dir, "last-run.json"))
	return nil
}

// statusWait 是 sync status 等进行中的一轮同步结束的上限。
var statusWait = 5 * time.Minute

// waitRound 在判断副本状态之前等进行中的一轮同步结束，并告诉操作人正在等什么。
func waitRound(ctx context.Context, home string) {
	mirror.WaitRound(ctx, home, statusWait, 2*time.Second, func(start string) {
		fmt.Fprintf(os.Stderr, "有一轮同步正在进行（开始于 %s），等它结束再看，最多等 %s\n", start, statusWait)
	})
}

func sameStatusCycle(a, b *cutover.Record) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Cycle == b.Cycle && a.Phase == b.Phase && a.Reverse == b.Reverse
}

func (a *app) statusRecord(ctx context.Context) (*cutover.Record, error) {
	rec, err := cutover.LoadRecord(a.home)
	if err != nil {
		return nil, err
	}
	waitCtx, cancel := context.WithTimeout(ctx, statusWait)
	defer cancel()
	for range 2 {
		home := a.home
		if rec != nil {
			if rec.Phase != "ee" {
				return nil, fmt.Errorf("本轮切换处于 %s，请运行 scripts/qt_switch.sh status 查看进度", rec.Phase)
			}
			if rec.Reverse {
				home = a.reverseHome()
			}
		}
		waitRound(waitCtx, home)
		current, err := cutover.LoadRecord(a.home)
		if err != nil {
			return nil, err
		}
		if sameStatusCycle(rec, current) {
			return current, ctx.Err()
		}
		rec = current
	}
	return nil, errors.New("等待期间切换阶段连续变化，请重新查询")
}

func (a *app) status(ctx context.Context) error {
	if err := a.retentionNotice(ctx); err != nil {
		return err
	}
	rec, err := a.statusRecord(ctx)
	if err != nil {
		return err
	}
	scope, err := a.liveScope(ctx)
	if err != nil {
		return fmt.Errorf("无法确认当前命名空间：%w；历史轮次可用 qt-king log rounds 查看", err)
	}
	var r *mirror.Readiness
	reverse := rec != nil && rec.Reverse && rec.Phase == "ee"
	if reverse {
		preflightErr := rec.CheckScope(a.cfg, scope.NamespaceUID)
		if preflightErr == nil {
			preflightErr = a.checkReturnCounters(ctx, rec)
		}
		if r, err = mirror.AssessReverse(a.reverseHome(), scope, a.cfg.VerifyPeriod, a.cfg.MaxLag, time.Now()); err != nil {
			return err
		}
		if preflightErr != nil {
			r.Ready = false
			r.Reasons = append(r.Reasons, preflightErr.Error())
		}

	} else {
		if r, err = mirror.Assess(a.home, scope, a.cfg.VerifyPeriod, a.cfg.MaxLag, time.Now()); err != nil {
			return err
		}
		if err := cutover.SyncOwner(a.home, ""); err != nil {
			r.Ready = false
			r.Reasons = append(r.Reasons, err.Error())
		}
	}
	current, err := cutover.LoadRecord(a.home)
	if err != nil {
		return err
	}
	if !sameStatusCycle(rec, current) {
		return errors.New("检查期间切换阶段已变化，请重新查询")
	}
	if reverse {
		if r.Ready {
			fmt.Println("青藤运行在企业版上，反向同步记录和回切自增预检通过。请用 switch to-ce 预览核对完整切换条件，停服后逐块精确核对。")
		} else {
			fmt.Println("青藤运行在企业版上，当前回切预检有阻塞：")
		}
	} else {
		if r.Ready {
			fmt.Println("副本满足停服前的条件，可以安排切换。停服后的最终一轮仍然必须零差异。")
		} else {
			fmt.Println("副本现在不能用于切换：")
		}
	}
	if !r.Ready {
		for _, reason := range r.Reasons {
			fmt.Println("  -", reason)
		}
	}
	fmt.Printf("基线起点：%s（%s）\n表 %d 张，块 %d 个，本基线内尚未精确核对 %d 个\n", r.Epoch.At, r.Epoch.Reason, r.Tables, r.Chunks, r.Unverified)
	fmt.Printf("最久的一次精确核对：%s；最久的一次检查：%s\n", r.OldestVerified, r.OldestChecked)
	fmt.Printf("数据库最终核对预算 %s，FINAL_CHECK=%s，停服前由切换预览和执行分别实测。\n", a.cfg.MaxFinal, a.cfg.FinalCheck)
	if x := r.LastExact; x != nil {
		start, e1 := time.Parse(time.RFC3339Nano, x.Start)
		end, e2 := time.Parse(time.RFC3339Nano, x.End)
		if e1 == nil && e2 == nil && !end.Before(start) {
			fmt.Printf("本基线上次整轮精确核对 %s，%d 块，用时 %s。\n", x.End, x.Chunks, end.Sub(start).Round(time.Millisecond))
		}
	}
	if r.Last != nil {
		if r.Last.End == "" {
			fmt.Println("最近一轮：", summary(r.Last))
		} else {
			fmt.Printf("最近一轮（%s 至 %s）：%s\n", r.Last.Start, r.Last.End, summary(r.Last))
		}
		if !r.Last.OK {
			for _, problem := range r.Last.Problems {
				fmt.Println("  ", problem)
			}
		}
	}
	for i, f := range r.Failures {
		if i == 20 {
			fmt.Printf("  …… 共 %d 处\n", len(r.Failures))
			break
		}
		fmt.Println("  未解决：", f)
	}
	fmt.Println("系统服务：", service.Status(context.Background()))
	if !r.Ready && reverse {
		return errors.New("现在不能无损切回")
	}
	if !r.Ready {
		return errors.New("不可切换")
	}
	return nil
}

func (a *app) checkReturnCounters(ctx context.Context, rec *cutover.Record) error {
	ce, ee, err := a.both(ctx, nil)
	if err != nil {
		return err
	}
	defer ce.Close()
	defer ee.Close()
	if _, err := db.Verified(ctx, ce, a.cfg.CE); err != nil {
		return err
	}
	if _, err := db.Verified(ctx, ee, a.cfg.EE); err != nil {
		return err
	}
	if err := cutover.CheckReturnCounters(ctx, ce, ee, rec); err != nil {
		return err
	}
	current, err := cutover.LoadRecord(a.home)
	if err != nil {
		return err
	}
	if current == nil || current.Cycle != rec.Cycle || current.Phase != rec.Phase {
		return errors.New("检查期间切换阶段已变化，请重新查询")
	}
	return nil
}

// daemon 按间隔一轮一轮地跑。轮与轮之间不重叠；一轮超时就立刻开始下一轮。
func (a *app) daemon(ctx context.Context) error {
	if !a.execute {
		fmt.Println("常驻服务将定时写入企业版。加 --execute 启动。")
		return nil
	}
	logf("增量同步启动：间隔 %s，全部数据精确核对一遍的周期 %s，并发 %d", a.cfg.SyncInterval, a.cfg.VerifyPeriod, a.cfg.SyncWorkers)
	e := a.engine(logf)
	runSyncLoop(ctx, a.cfg.SyncInterval, time.Second, func() string {
		id, _ := cutover.PendingFirstRound(a.home)
		return id
	}, func(scheduled bool) bool {
		return a.round(ctx, e, scheduled)
	})
	logf("收到停止信号，已退出")
	return nil
}

// A completed cutover advances the next round only after acquiring the same
// lock as a scheduled run. Both triggers share the following interval.
func runSyncLoop(ctx context.Context, interval, poll time.Duration, pending func() string, dispatch func(bool) bool) {
	var next time.Time
	var handled string
	for ctx.Err() == nil {
		start := time.Now()
		scheduled := !start.Before(next)
		id := pending()
		if scheduled || id != "" && id != handled {
			ran := dispatch(scheduled)
			if ran {
				handled = id // even when the completed request file cannot be removed
			}
			if ran || scheduled {
				next = start.Add(interval)
			}
			if elapsed := time.Since(start); ran && elapsed >= interval && ctx.Err() == nil {
				logf("注意：这一轮用了 %s，超过了间隔 %s", elapsed.Round(time.Second), interval)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(min(poll, time.Until(next))):
		}
	}
}

func (a *app) round(ctx context.Context, e *mirror.Engine, scheduled bool) bool {
	release, err := lock.Acquire(a.home, "sync daemon")
	if err != nil {
		if scheduled || !errors.Is(err, lock.ErrBusy) {
			logf("本轮跳过：%v", err)
		}
		return false
	}
	defer release()
	id, err := cutover.PendingFirstRound(a.home)
	if err != nil {
		logf("首轮同步通知无法核对：%v", err)
	}
	if !scheduled && id == "" {
		return false
	}
	if id != "" {
		logf("切换已完成，已取得同步锁，开始新方向的首轮同步")
	}
	a.runDaemonRound(ctx, e)
	if id != "" && ctx.Err() == nil {
		a.finishFirstRound()
	}
	if ctx.Err() == nil {
		a.tidyIfDue()
	}
	return true
}

func (a *app) finishFirstRound() {
	if err := cutover.FinishFirstRound(a.home); err != nil {
		logf("首轮同步通知未能清除：%v", err)
	}
}

func (a *app) runDaemonRound(ctx context.Context, e *mirror.Engine) {
	if reverse, err := a.reversing(); err != nil {
		logf("本轮没有执行：%v", err)
		return
	} else if reverse {
		// 青藤运行在企业版上：这一轮把企业版的改动写回 CE。切到企业版后的第一轮是全量核对。
		round, err := a.runRound(ctx, a.reverseEngine(logf), mirror.Incremental, "")
		if err != nil {
			logf("反向同步本轮没有执行：%v", err)
			return
		}
		logf("%s", summary(round))
		return
	}
	round, err := a.runRound(ctx, e, mirror.Incremental, "")
	switch {
	case errors.Is(err, errServing):
		// 企业版在承载业务。记下来，恢复同步时全部数据重新核对。
		if g, gerr := mirror.LoadGlobal(a.home); gerr == nil && !g.ServedBusiness {
			g.ServedBusiness = true
			mirror.SaveGlobal(a.home, g)
		}
		logf("已暂停：%v", err)
	case err != nil:
		logf("本轮没有执行：%v", err)
	default:
		logf("%s", summary(round))
	}
}

// Keep the explicit wrapper selection as well as the latest standalone snapshot.
var errTidySwitch = errors.New("切换停在中途")

func (a *app) tidyPolicy() (tidy.Policy, error) {
	p := tidy.Policy{Archives: a.cfg.TidyArchives, LogFiles: a.cfg.TidyLogFiles, LogMonths: a.cfg.TidyLogMonths}
	var err error
	if p.Protect, err = backup.RestoreArchives(); err != nil {
		return p, err
	}
	rec, err := cutover.LoadRecord(a.home)
	if err != nil {
		return p, fmt.Errorf("切换记录读不出来，不整理：%w", err)
	}
	snapshots := make(map[string]bool)
	if rec != nil {
		if rec.Phase != "ee" {
			return p, fmt.Errorf("%w（%s），这一轮结束之前不整理", errTidySwitch, rec.Phase)
		}
		snapshots[rec.Snapshot] = true
		for _, point := range []*cutover.RecoveryPoint{rec.Recovery, rec.DrainedRecovery} {
			if point != nil {
				p.Protect = append(p.Protect, point.Path)
			}
		}
	}
	root := filepath.Join(a.home, "snapshots")
	data, err := os.ReadFile(filepath.Join(a.home, "state", "qt-switch-prepared"))
	if err == nil {
		name := strings.TrimSpace(string(data))
		if name == "." || !filepath.IsLocal(name) || filepath.Base(name) != name {
			return p, errors.New("本轮准备记录中的快照名无效，暂停整理")
		}
		dest := filepath.Join(root, name)
		// A consumed preparation has a release record. A new preparation may
		// have published its name just before creating the directory.
		if _, err = os.Stat(filepath.Join(dest, "release.json")); errors.Is(err, os.ErrNotExist) {
			snapshots[dest] = true
			p.Protect = append(p.Protect, filepath.Join(a.home, "backups", name+".qtb"))
		} else if err != nil {
			return p, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return p, err
	}
	entries, err := os.ReadDir(root)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return p, err
	}
	latest := ""
	var newest time.Time
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(root, e.Name())
		info, err := os.Stat(filepath.Join(dir, "snapshot.json"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return p, err
		}
		if latest == "" || info.ModTime().After(newest) {
			latest, newest = dir, info.ModTime()
		}
	}
	if latest != "" {
		snapshots[latest] = true
	}
	for dest := range snapshots {
		archives, err := cutover.BoundArchives(dest)
		if err != nil {
			return p, err
		}
		p.Protect = append(p.Protect, dest)
		p.Protect = append(p.Protect, archives...)
	}
	return p, nil
}

// tidyLines 把一次整理要做的事写成给人看的几行：收起的日志按月合成一行，其余一件一行。
func tidyLines(plan *tidy.Plan) []string {
	type month struct {
		n    int
		size int64
	}
	months, order, rest := map[string]*month{}, []string{}, []string{}
	for _, act := range plan.Actions {
		if act.Kind != tidy.Move {
			rest = append(rest, act.String())
			continue
		}
		dir := filepath.Dir(act.To)
		if months[dir] == nil {
			months[dir], order = &month{}, append(order, dir)
		}
		months[dir].n, months[dir].size = months[dir].n+1, months[dir].size+act.Bytes
	}
	sort.Strings(order)
	var lines []string
	for _, dir := range order {
		lines = append(lines, fmt.Sprintf("收起 %d 个单次日志 → %s/（共 %s）", months[dir].n, dir, tidy.Size(months[dir].size)))
	}
	return append(lines, rest...)
}

func tidySummary(plan *tidy.Plan, failed int) string {
	text := "没有需要处理的"
	if len(plan.Actions) > 0 {
		moved, _ := plan.Count(tidy.Move)
		deleted, size := plan.Count(tidy.Delete)
		cut, _ := plan.Count(tidy.Cut)
		text = fmt.Sprintf("收起 %d 个日志，删除 %d 项（%s），截短 %d 个文件", moved, deleted, tidy.Size(size), cut)
	}
	if failed > 0 {
		text += fmt.Sprintf("；其中 %d 件没有做成", failed)
	}
	if len(plan.Manual) > 0 {
		text += fmt.Sprintf("；另有 %d 个条目留给人决定，执行 qt-king tidy 查看", len(plan.Manual))
	}
	return text
}

// tidyApply 逐件执行，每一件都记进 logs/tidy.log；删归档另外先记进变更记录，记不进去就不删。调用方须持有同步锁。
func (a *app) tidyApply(plan *tidy.Plan, now time.Time) (failures []string) {
	var changes *record.Log
	for _, act := range plan.Actions {
		var change record.Change
		err := error(nil)
		bound := act.Kind == tidy.Delete && act.Group == tidy.Archive
		if bound {
			if changes == nil {
				changes, err = record.OpenLog(a.home)
			}
			if err == nil {
				change, err = changes.Begin("管理机 "+filepath.Join(a.cfg.Home, filepath.Dir(act.Path)), "自动整理：删除旧归档 "+filepath.Base(act.Path),
					tidy.Size(act.Bytes)+"，"+act.Why, "不能恢复。需要归档时重新执行 backup full")
			}
			if err != nil {
				bound = false
				err = fmt.Errorf("变更记录写不进去，没有删：%w", err)
			}
		}
		if err == nil {
			err = tidy.Do(a.cfg.Home, act)
		}
		if bound {
			if ferr := changes.Finish(change, "已删除", "文件已不存在", err); ferr != nil && err == nil {
				failures = append(failures, fmt.Sprintf("归档 %s 已删除，但结果没有记进变更记录：%v", act.Path, ferr))
			}
		}
		line := act.String()
		if err != nil {
			line = "没有做成：" + line + "：" + err.Error()
			failures = append(failures, line)
		}
		if nerr := tidy.Note(a.cfg.Home, now, line); nerr != nil && err == nil {
			failures = append(failures, "做了但没有记进 logs/tidy.log："+act.String()+"："+nerr.Error())
		}
	}
	return failures
}

// tidy 整理运行目录。不加 --execute 只列出将要做的事。
func (a *app) tidy() (result error) {
	if a.execute {
		release, err := lock.Acquire(a.home, "tidy")
		if err != nil {
			return err
		}
		defer release()
		defer func() {
			if result != nil {
				result = errors.Join(result, a.noteTidyFailure(time.Now(), result))
			}
		}()
	}
	policy, err := a.tidyPolicy()
	if err != nil {
		return err
	}
	now := time.Now()
	next, last, scheduled := tidy.Next(a.cfg.Home)
	at := now
	if a.nextTidy {
		if !a.cfg.Tidy {
			return errors.New("自动整理已关闭，没有下一次计划")
		}
		if !scheduled {
			next = now.Add(tidy.Quiet)
		}
		if next.After(at) {
			at = next
		}
		fmt.Printf("按当前目录推算到 %s，执行时重新扫描。\n", at.Format("2006-01-02 15:04:05"))
	}
	plan, err := tidy.Scan(a.cfg.Home, policy, at)
	if err != nil {
		return err
	}
	fmt.Println("运行目录", a.cfg.Home)
	switch {
	case !a.cfg.Tidy:
		fmt.Println("自动整理：关（.env 里 TIDY=off）。只在执行 qt-king tidy --execute 时整理")
	case !scheduled:
		fmt.Println("自动整理：开。常驻服务还没有排过时间，第一次在它排好之后的 24 小时")
	case last == "":
		fmt.Printf("自动整理：开，每天一次。还没有做过，第一次在 %s 之后的一轮同步结束时\n", next.Format("2006-01-02 15:04:05"))
	default:
		fmt.Printf("自动整理：开，每天一次。上次成功 %s，下一次在 %s 之后的一轮同步结束时\n", last, next.Format("2006-01-02 15:04:05"))
	}
	if attempt, outcome, reason := tidy.LastAttempt(a.cfg.Home); outcome == "跳过" || outcome == "失败" {
		fmt.Printf("最近尝试 %s，%s：%s。常驻服务在下一轮同步后重试。\n", attempt, outcome, reason)
	}
	fmt.Printf("规则：logs/ 根下留最近 %d 个单次日志，其余按月收进 logs/archive/，留 %d 个月；归档至少留最近 %d 份，快照 %d 份，清单 %d 份，旧程序 %d 个，换程序前的状态留底 %d 份。\n"+
		"      24 小时内改过的不动；进行中的一轮绑定的快照和归档不动；程序不认识的只列出来。\n",
		policy.LogFiles, policy.LogMonths, policy.Archives, tidy.Snapshots, tidy.Inventories, tidy.Binaries, tidy.StateCopies)
	if len(plan.Actions) == 0 {
		fmt.Println("\n没有需要整理的。")
	} else {
		fmt.Printf("\n这次要做 %d 件事：\n", len(plan.Actions))
		for _, line := range tidyLines(plan) {
			fmt.Println("  " + line)
		}
	}
	if len(plan.Manual) > 0 {
		fmt.Printf("\n程序不处理、留给人决定的条目 %d 个（不会动）：\n", len(plan.Manual))
		for _, item := range plan.Manual {
			fmt.Printf("  %s（%s）：%s\n", item.Path, tidy.Size(item.Bytes), item.Note)
		}
	}
	if !a.execute {
		fmt.Println("\n定时任务执行前会重新扫描。文件的增删、修改及恢复状态都可能改变清单。")
		return nil
	}
	failures := a.tidyApply(plan, now)
	if len(failures) == 0 {
		if err := tidy.Done(a.cfg.Home, now); err != nil {
			failures = append(failures, "整理的时间没有记下："+err.Error())
		}
	}
	if len(plan.Actions) > 0 {
		fmt.Printf("\n整理完成：%s。每一件都记在 logs/tidy.log 里。\n", tidySummary(plan, len(failures)))
	}
	for _, line := range failures {
		fmt.Println("  " + line)
	}
	if len(failures) > 0 {
		return fmt.Errorf("有 %d 件没有做成", len(failures))
	}
	return nil
}

func (a *app) noteTidyFailure(now time.Time, cause error) error {
	outcome := "失败"
	if errors.Is(cause, errTidySwitch) {
		outcome = "跳过"
	}
	return tidy.NotDone(a.cfg.Home, now, outcome, cause.Error())
}

// tidyIfDue 由常驻服务在一轮同步结束后、还拿着同步锁时调用，每 24 小时整理一次。
// 新装上这个版本的第一天只预告不动手，留出执行 qt-king tidy 预览的时间。
func (a *app) tidyIfDue() {
	if !a.cfg.Tidy {
		return
	}
	now := time.Now()
	due, first, next, err := tidy.Due(a.cfg.Home, now)
	switch {
	case err != nil:
		logf("自动整理没有执行：%v", err)
		return
	case first:
		logf("自动整理已打开，第一次在 %s 之后进行。执行 qt-king tidy 可以预览它会做什么", next.Format("2006-01-02 15:04:05"))
		return
	case !due:
		return
	}
	policy, err := a.tidyPolicy()
	if err == nil {
		var plan *tidy.Plan
		policy.SkipManualSizes = true
		plan, err = tidy.Scan(a.cfg.Home, policy, now)
		if err == nil {
			failures := a.tidyApply(plan, now)
			logf("自动整理：%s", tidySummary(plan, len(failures)))
			if len(failures) > 0 {
				err = errors.New(strings.Join(failures, "\n"))
			}
		}
	}
	if err != nil {
		logf("自动整理未完成：%v", err)
		if note := a.noteTidyFailure(now, err); note != nil {
			logf("整理结果未能保存：%v", note)
		}
		return
	}
	if err := tidy.Done(a.cfg.Home, now); err != nil {
		logf("整理结果未能保存：%v", err)
	}
}

// rounds 输出最近的轮次。正向和反向的轮次各记在自己的目录里，这里按开始时间合在一起，反向的带 "reverse":true。
func (a *app) rounds() error {
	type entry struct{ start, line string }
	var all []entry
	for _, home := range []string{a.home, a.reverseHome()} {
		data, err := os.ReadFile(filepath.Join(home, "logs", "rounds.jsonl"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			var r struct {
				Start string `json:"start"`
			}
			if line == "" || json.Unmarshal([]byte(line), &r) != nil {
				continue
			}
			all = append(all, entry{r.Start, line})
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].start < all[j].start })
	if len(all) > a.limit {
		all = all[len(all)-a.limit:]
	}
	for _, e := range all {
		fmt.Println(e.line)
	}
	return nil
}

func (a *app) service(ctx context.Context, install bool) error {
	action, statement := "安装并启动", "写入 "+service.UnitPath+"；systemctl enable --now "+service.Name
	if !install {
		action, statement = "停止并移除", "systemctl disable --now "+service.Name+"；删除 "+service.UnitPath
	}
	if !a.execute {
		fmt.Printf("将%s系统服务 %s。确认后加 --execute。\n", action, service.Name)
		if install {
			fmt.Print(service.Unit(a.home))
		}
		return nil
	}
	log, err := record.OpenLog(a.home)
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	before := service.Status(ctx)
	change, err := log.Begin("管理机 "+host, statement, "服务状态 "+before, "qt-king service "+map[bool]string{true: "remove", false: "install"}[install]+" --execute")
	if err != nil {
		return err
	}
	if install {
		err = service.Install(ctx, a.home)
	} else {
		err = service.Remove(ctx)
	}
	after := service.Status(ctx)
	if ferr := log.Finish(change, "服务状态 "+after, "systemctl is-active", err); err == nil {
		err = ferr
	}
	if err == nil {
		fmt.Printf("已%s %s，当前状态 %s\n", action, service.Name, after)
	}
	return err
}

func (a *app) cluster() *cutover.Cluster {
	return &cutover.Cluster{R: a.kubectl(), Namespace: a.cfg.Namespace}
}

func (a *app) site() cutover.Site {
	host, _ := os.Hostname()
	return cutover.Site{Version: version, Now: time.Now(), Host: host, Source: cutover.SourceTo(a.cfg.EE.Addr())}
}

// inventory 生成本环境的地址清单，输出到标准输出，并在 inventory/ 下留一份。只读集群。
func (a *app) inventory(ctx context.Context) error {
	site := a.site()
	text, err := cutover.Inventory(ctx, a.cluster(), a.cfg, site)
	if err != nil {
		return err
	}
	dir := filepath.Join(a.home, "inventory")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(dir, "inventory-"+site.Now.Format("20060102-150405")+".md")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		return err
	}
	fmt.Print(text)
	fmt.Fprintln(os.Stderr, "清单已保存：", path)
	return nil
}

func (a *app) needApp() error {
	c := a.cfg
	if c.AppHost == "" || c.AppPort == 0 || c.AppLogin == "" || c.AppPassword == "" || len(c.ProbeContainers) == 0 {
		return errors.New("切换需要在 .env 里填写 APP_HOST、APP_PORT、APP_LOGIN、APP_PASSWORD 和 PROBE_CONTAINERS")
	}
	return nil
}

// switchSnapshot 取快照并准备候选：三份配置指向 APP_HOST:APP_PORT，登录名换成 APP_LOGIN，口令加密成本环境的产品密文。
// 只读取集群，不改动它。
func (a *app) switchSnapshot(ctx context.Context) error {
	if err := a.needApp(); err != nil {
		return err
	}
	release, err := lock.Acquire(a.home, "switch snapshot")
	if err != nil {
		return err
	}
	defer release()
	if rec, err := cutover.LoadRecord(a.home); err != nil || rec != nil {
		if err == nil {
			err = fmt.Errorf("有一轮切换正在进行（阶段 %s），它绑定的快照是 %s", rec.Phase, rec.Snapshot)
		}
		return err
	}
	name := a.name
	if name == "" {
		name = time.Now().Format("20060102-150405")
	}
	if !validSnapshotName(name) {
		return errors.New("快照的名字不能含路径分隔符或空格")
	}
	dest := filepath.Join(a.home, "snapshots", name)
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return err
	}
	cl := a.cluster()
	if err := cutover.Snapshot(ctx, cl, dest, a.cfg.CEEndpoint); err != nil {
		return err
	}
	if err := cutover.Prepare(dest, a.cfg.AppHost, a.cfg.AppPort); err != nil {
		return err
	}
	cipher, err := cutover.MakeCipher(ctx, cl, a.cfg.AppPassword)
	if err != nil {
		return err
	}
	if err := cutover.PrepareAuth(dest, a.cfg.AppLogin, cipher); err != nil {
		return err
	}
	fmt.Printf("快照已保存：%s\n候选配置在 next/ 下，已指向 %s:%d，登录名 %s。\n", dest, a.cfg.AppHost, a.cfg.AppPort, a.cfg.AppLogin)
	// 把这一刻的地址清单和快照放在一起，事后能查到切换时每个组件在哪个节点上。清单生成不了不影响快照。
	if text, err := cutover.Inventory(ctx, cl, a.cfg, a.site()); err != nil {
		fmt.Println("这一轮的环境清单没有生成，不影响快照：", err)
	} else if err := os.WriteFile(filepath.Join(dest, "inventory.md"), []byte(text), 0o600); err != nil {
		fmt.Println("这一轮的环境清单没有写成，不影响快照：", err)
	} else {
		fmt.Println("这一轮的环境清单：", filepath.Join(dest, "inventory.md"))
	}
	fmt.Println("请核对 workloads.tsv（会被停启的组件）、other-config-refs.tsv（其他提到 CE 地址的配置）和 secret-refs.tsv，再执行 qt-king switch plan。")
	return nil
}

func validSnapshotName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\ ")
}

// snapshotDir 决定用哪个快照：指定的、进行中的那一轮绑定的、或者最新的。
func (a *app) snapshotDir() (string, error) {
	root := filepath.Join(a.home, "snapshots")
	if a.snapshot != "" {
		if !validSnapshotName(a.snapshot) {
			return "", errors.New("快照名必须是 snapshots 下的一个目录名")
		}
		return filepath.Join(root, a.snapshot), nil
	}
	if rec, err := cutover.LoadRecord(a.home); err != nil {
		return "", err
	} else if rec != nil {
		return rec.Snapshot, nil
	}
	found, _ := filepath.Glob(filepath.Join(root, "*", "snapshot.json"))
	if len(found) == 0 {
		return "", errors.New("还没有快照，先执行 qt-king switch snapshot")
	}
	latest, at := "", time.Time{}
	for _, f := range found {
		if info, err := os.Stat(f); err == nil && info.ModTime().After(at) {
			latest, at = filepath.Dir(f), info.ModTime()
		}
	}
	return latest, nil
}

// replica 让切换通过同步引擎核对和修正企业版的副本。
type replica struct{ a *app }

func (r replica) CheckFinalBudget(ctx context.Context, reverse bool) error {
	e := r.a.engine(logf)
	if reverse {
		e = r.a.reverseEngine(logf)
	}
	scope, err := r.a.liveScope(ctx)
	if err != nil {
		return err
	}
	e.Scope = scope
	r.a.prepared = nil
	if e.EnablePrepared {
		var catchUp func(context.Context) error
		if r.a.execute {
			catchUp = func(ctx context.Context) error {
				logf("业务仍在原端，先按当前同步方向在线追平差异")
				round, err := r.a.runRound(ctx, e, mirror.Full, "")
				if err != nil {
					return err
				}
				logf("%s", summary(round))
				if !round.OK || round.Foreign != 0 {
					return fmt.Errorf("在线追平未通过：%s", strings.Join(round.Problems, "；"))
				}
				return nil
			}
		}
		prepare := e.PrepareFinal
		if r.a.cfg.FinalCheck == "auto" {
			prepare = e.PrepareIfOverBudget
		}
		r.a.prepared, err = prepare(ctx, r.a.cfg.MaxFinal, catchUp)
	} else {
		err = e.CheckFinalBudget(ctx, r.a.cfg.MaxFinal)
	}
	if err != nil {
		return err
	}
	// The online measurement can take minutes under the common lock. An earlier
	// readiness check may already have aged past MAX_LAG when it finishes.
	if reverse {
		return r.ReverseReady(ctx)
	}
	return r.Ready(ctx)
}

func (r replica) Ready(ctx context.Context) error {
	scope, err := r.a.liveScope(ctx)
	if err != nil {
		return err
	}
	got, err := mirror.Assess(r.a.home, scope, r.a.cfg.VerifyPeriod, r.a.cfg.MaxLag, time.Now())
	if err != nil {
		return err
	}
	if !got.Ready {
		return errors.New("企业版的副本还不能用于切换：" + strings.Join(got.Reasons, "；") + "。执行 qt-king sync status 查看")
	}
	return nil
}

func (r replica) Final(ctx context.Context, cycle string) (string, error) {
	if cycle == "" {
		return "", errors.New("最终核对缺少切换轮次")
	}
	e := r.a.engine(logf)
	e.Prepared, r.a.prepared = r.a.prepared, nil
	round, err := r.a.runRound(ctx, e, mirror.Final, cycle)
	if err != nil {
		return "", err
	}
	logf("%s", summary(round))
	if !round.OK || round.Chunks == 0 || round.Verified != round.Chunks || round.Foreign > 0 {
		return "", errors.New("停服后的最终一轮同步没有成功：" + strings.Join(round.Problems, "；"))
	}
	return round.ID, nil
}

func (r replica) Last(ctx context.Context, reverse bool) (string, error) {
	scope, err := r.a.liveScope(ctx)
	if err != nil {
		return "", err
	}
	home := r.a.home
	if reverse {
		home = r.a.reverseHome()
	}
	g, err := mirror.LoadGlobal(home)
	if err != nil {
		return "", err
	}
	if g.Last == nil || !g.Scope.Equal(scope) || !g.Last.OK || g.Last.Reverse != reverse || g.Last.Mode != mirror.Final.String() ||
		g.Last.ID == "" || g.Last.Chunks == 0 || g.Last.Verified != g.Last.Chunks || g.Last.Failed != 0 || g.Last.Foreign != 0 || g.ServedBusiness {
		return "", errors.New("缺少当前范围内停服后逐块核对成功的最终轮次")
	}
	return g.Last.ID, nil
}

// Audit runs while Switch holds the common lock and has checked both identities and all writers.
func (r replica) Audit(ctx context.Context, reverse bool) error {
	e := r.a.engine(logf)
	if reverse {
		e = r.a.reverseEngine(logf)
	}
	scope, err := r.a.liveScope(ctx)
	if err != nil {
		return err
	}
	e.Scope = scope
	round, err := e.Run(ctx, mirror.Audit)
	if err != nil {
		return err
	}
	logf("%s", summary(round))
	if !round.OK {
		return fmt.Errorf("两端当前数据没有通过精确核对（差异 %d 块）：%s", round.Differ, strings.Join(round.Problems, "；"))
	}
	return nil
}

func (r replica) Invalidate(reason string) error {
	if err := mirror.Invalidate(r.a.home, reason, time.Now()); err != nil {
		return err
	}
	r.seedPrepared(false)
	return nil
}

func (r replica) StartReverse() error {
	if err := mirror.StartReverse(r.a.home, r.a.reverseHome()); err != nil {
		return err
	}
	r.seedPrepared(true)
	return nil
}
func (r replica) seedPrepared(reverse bool) {
	if r.a.cfg.FinalCheck != "auto" && r.a.cfg.FinalCheck != "prepared" {
		return
	}
	rec, err := cutover.LoadRecord(r.a.home)
	if err != nil || rec == nil || !rec.Reverse || rec.ReturnException != "" {
		return
	}
	from, to, id := r.a.reverseHome(), r.a.home, rec.ReverseFinal
	if reverse {
		from, to, id = to, from, rec.FinalRound
	}
	var statements []string
	if id == rec.CounterRound {
		statements = rec.CounterDDL
	}
	if err := mirror.SeedPrepared(from, to, id, statements...); err != nil {
		logf("未能交接分块依据，新方向将执行完整精确核对：%v", err)
	}
}

func (r replica) ReverseReady(ctx context.Context) error {
	scope, err := r.a.liveScope(ctx)
	if err != nil {
		return err
	}
	got, err := mirror.AssessReverse(r.a.reverseHome(), scope, r.a.cfg.VerifyPeriod, r.a.cfg.MaxLag, time.Now())
	if err != nil {
		return err
	}
	if !got.Ready {
		return errors.New("CE 还没有追上企业版：" + strings.Join(got.Reasons, "；") + "。执行 qt-king sync status 查看")
	}
	return nil
}

func (r replica) ReverseFinal(ctx context.Context, cycle string) (string, error) {
	if cycle == "" {
		return "", errors.New("最终核对缺少切换轮次")
	}
	e := r.a.reverseEngine(logf)
	e.Prepared, r.a.prepared = r.a.prepared, nil
	round, err := r.a.runRound(ctx, e, mirror.Final, cycle)
	if err != nil {
		return "", err
	}
	logf("%s", summary(round))
	if !round.OK || round.Chunks == 0 || round.Verified != round.Chunks || round.Foreign > 0 {
		return round.ID, errors.New("停服后的最终一轮反向同步没有成功：" + strings.Join(round.Problems, "；"))
	}
	return round.ID, nil
}

func (a *app) switchRun(ctx context.Context, action string) error {
	dest, err := a.snapshotDir()
	if err != nil {
		return err
	}
	if action == "plan" {
		stop, resume, unknown, err := cutover.Orders(dest)
		if err != nil {
			return err
		}
		fmt.Printf("快照：%s\n停止顺序：%s\n恢复顺序：%s\n", dest, strings.Join(stop, " → "), strings.Join(resume, " → "))
		if len(unknown) > 0 {
			fmt.Printf("本工具没有核对过的组件（排在中间）：%s\n确认它们的停启位置后，切换时加 --accept-unknown。\n", strings.Join(unknown, "、"))
		}
		return nil
	}
	if action != "backup-status" && action != "to-ce" {
		if err := a.needApp(); err != nil {
			return err
		}
	}
	log, err := record.OpenLog(a.home)
	if err != nil {
		return err
	}
	sw := &cutover.Switch{Cl: a.cluster(), Dest: dest, Home: a.home, Cfg: a.cfg, Replica: replica{a}, Log: log,
		OpenApp: func(ctx context.Context, side config.Side) (db.Session, error) { return a.open(ctx, side, nil) },
		OpenCE:  func(ctx context.Context) (db.Session, error) { return a.open(ctx, a.cfg.CE, nil) },
		OpenRecoveryCE: func(ctx context.Context) (db.Session, error) {
			return db.Open(ctx, a.cfg.CE, db.Options{Init: mirror.SessionInit, QueryTimeout: wholeTable})
		},
		OpenEE:  func(ctx context.Context) (db.Session, error) { return a.open(ctx, a.cfg.EE, nil) },
		Execute: a.execute, PauseForBackup: a.pauseForBackup, AcceptUnknown: a.acceptUnknown, SkipHookCheck: a.skipHookCheck, AcceptLoss: a.acceptLoss, BoundsFile: a.boundsFile,
		StopTimeout: a.stopTimeout, SessionTimeout: a.sessionTimeout, HookWait: a.hookWait, ReadyTimeout: a.readyTimeout, VerifyTimeout: a.verifyTimeout,
		Logf: logf, Sleep: time.Sleep, Now: time.Now}
	if action == "probe" {
		if _, err := cutover.Open(ctx, sw.Cl, dest); err != nil {
			return err
		}
		_, auth, err := sw.Candidate()
		if err != nil {
			return err
		}
		return sw.Probe(ctx, auth)
	}
	if action == "backup-status" {
		release, err := lock.Acquire(a.home, "switch "+action)
		if err != nil {
			return err
		}
		defer release()
		return sw.BackupStatus(ctx)
	}
	return sw.Run(ctx, action == "to-ee")
}

func (a *app) retentionNotice(ctx context.Context) error {
	pending, err := backup.HasRetentionMarkers()
	if err != nil || !pending {
		return err
	}
	ce, err := a.open(ctx, a.cfg.CE, mirror.SessionInit)
	if err != nil {
		return err
	}
	defer ce.Close()
	note, err := backup.RetentionStatus(ctx, ce)
	if note != "" {
		fmt.Println("注意：", note)
	}
	return err
}

func (a *app) backup(ctx context.Context, action string) error {
	if action == "recover-retention" {
		if a.archive != "" {
			return errors.New("保留期恢复按物理租户查找，无需 --archive")
		}
		cfg, err := config.LoadCE(a.home)
		if err != nil {
			return err
		}
		ce, err := a.open(ctx, cfg.CE, mirror.SessionInit)
		if err != nil {
			return err
		}
		defer ce.Close()
		if a.execute {
			if err := backup.RecoverRetention(ctx, ce, cfg.CE); err != nil {
				return err
			}
		}
		note, err := backup.RetentionStatus(ctx, ce)
		if err != nil {
			return err
		}
		if note == "" {
			fmt.Println("该 CE 租户没有待恢复的 undo_retention 操作")
		} else {
			fmt.Println(note)
		}
		return nil
	}
	if a.archive == "" && action == "plan" {
		a.archive = filepath.Join(a.home, "backups", fmt.Sprintf("ce-%d.qtb", time.Now().UnixNano()))
	}
	if a.archive == "" {
		return errors.New("请用 --archive 指定归档文件")
	}
	var result backup.Summary
	var err error
	if action == "verify" {
		var tables []backup.Digest
		result, tables, err = backup.Inspect(ctx, a.archive, nil)
		if err == nil && a.tables {
			for _, t := range tables {
				fmt.Printf("%s\t%d\t%s\n", t.Table, t.Rows, t.Digest)
			}
		}
	} else {
		bound := action == "full" && a.snapshot != ""
		load := config.LoadCE
		if bound {
			load = config.Load
		}
		cfg, errLoad := load(a.home)
		if errLoad != nil {
			return errLoad
		}
		init := append([]string{}, mirror.SessionInit...)
		if bound {
			release, err := cutover.LockRecovery(a.home, "backup full --snapshot")
			if err != nil {
				return err
			}
			defer release()
		}
		if action == "restore" {
			// 恢复还要与此工作目录的同步、切换互斥。备份包另按实际 CE 租户协调备份和恢复。
			release, errLock := lock.Acquire(a.home, "backup "+action)
			if errLock != nil {
				return errLock
			}
			defer release()
			if err := cutover.SyncOwner(a.home, ""); err != nil {
				return err
			}
			// 旧归档仍可能整表提交，保留足够的事务时限。
			init = append(init, fmt.Sprintf("SET SESSION ob_trx_timeout = %d", wholeTable.Microseconds()))
		}
		// 备份和回读都是一条语句读完一张表或其中一段，语句时限同样按最大的表留足。
		open := func(ctx context.Context) (db.Session, error) {
			return db.Open(ctx, cfg.CE, db.Options{QueryTimeout: wholeTable, Init: init})
		}
		if action == "full" || action == "plan" {
			if a.readers < 1 || a.readers > 16 {
				return errors.New("--readers 须在 1 到 16 之间")
			}
			rate := cfg.BackupCatalogRate
			if a.catalogRate > 0 {
				rate = a.catalogRate
			}
			source := backup.Source{Open: open, Side: cfg.CE, Readers: a.readers, CatalogMiBPerSecond: rate, UndoMax: cfg.BackupUndoMax, MinNodeFree: int64(cfg.BackupMinFreeMiB) << 20}
			if cfg.BackupCapacityUser != "" {
				monitor := cfg.CE
				monitor.Tenant, monitor.User, monitor.Password = "sys", cfg.BackupCapacityUser, cfg.BackupCapacityPassword
				source.OpenCapacity = func(ctx context.Context) (db.Session, error) {
					return db.Open(ctx, monitor, db.Options{Init: []string{"SET time_zone='+00:00'"}})
				}
			}
			if action == "plan" {
				plan, err := backup.Plan(ctx, source, cfg.Schemas, a.archive)
				if err != nil {
					return err
				}
				fmt.Println(plan)
				return plan.Check()
			}
			var point cutover.RecoveryPoint
			var dest string
			if bound {
				a.cfg = cfg
				dest, err = a.snapshotDir()
				if err != nil {
					return err
				}
				point, err = cutover.NewRecoveryPoint(ctx, a.cluster(), dest, cfg, a.archive)
				if err == nil {
					err = point.CheckDrained(ctx, a.cluster(), cfg, open)
				}
				if err != nil {
					return err
				}
			}
			result, err = backup.Create(ctx, source, cfg.Schemas, a.archive, backup.Options{Logf: logf, FSVerity: cfg.BackupFSVerity})
			if err == nil && bound {
				if err = point.CheckDrained(ctx, a.cluster(), cfg, open); err == nil {
					err = point.Bind(dest, result)
				}
			}
		} else {
			sess, errOpen := open(ctx)
			if errOpen != nil {
				return errOpen
			}
			defer sess.Close()
			result, err = backup.Restore(ctx, sess, cfg.CE, cfg.Schemas, a.archive, a.home, backup.RestoreOptions{Execute: a.execute, Resume: a.resume, TargetReplicas: a.targetReplicas, Logf: logf})
			if err == nil && !a.execute {
				fmt.Println("恢复预览通过。加 --execute 才会在目标 CE 建库和写入")
			}
		}
	}
	if err != nil {
		return err
	}
	fmt.Printf("归档 CE %s，版本 %s，数据恢复点 SCN %d（%s），%d 库、%d 表、%d 行，业务库 %s，校验值 %s。\n", result.Source.Tenant, result.Source.OBVersion, result.Snapshot, time.Unix(0, result.Snapshot).Format(time.RFC3339Nano), result.Schemas, result.Tables, result.Rows, result.Scope, result.Seal)
	if action == "verify" && result.LegacyCounters {
		fmt.Println(backup.LegacyCounterWarning)
	}
	if result.Elapsed > 0 {
		reading := result.ReadElapsed.Seconds()
		fmt.Printf("读取 %d MB 用时 %s，平均每秒 %.1f MB；发布前校验 %s；归档文件 %d MB；共 %s。\n", result.Bytes>>20, result.ReadElapsed.Round(time.Second),
			float64(result.Bytes)/(1<<20)/reading, (result.Elapsed - result.ReadElapsed).Round(time.Second), result.ArchiveBytes>>20, result.Elapsed.Round(time.Second))
	}
	return nil
}

// wholeTable 是备份和恢复给单张表留的时限：读一张表是一条语句，恢复一张表是一个事务。
const wholeTable = 24 * time.Hour
