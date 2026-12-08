// Package config 读取并校验一个环境的 .env。口令只在这里出现，不进入进程环境，也不写进任何报错信息。
package config

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// DefaultHome 是每个环境的管理机上存放程序、配置和状态的目录。
const DefaultHome = "/data/king"

// Side 是一端数据库的连接信息。
type Side struct {
	Label    string // "CE" 或 "EE"，只用于提示
	Host     string
	Port     int
	Tenant   string
	Cluster  string // 经 ODP 连接时的集群名，直连时为空
	User     string // 不带 @租户 的短名
	Password string
	Version  string // 期望的 OB_VERSION()
}

// Login 是完整登录名：用户@租户，经 ODP 时再加 #集群。
func (s Side) Login() string {
	login := s.User + "@" + s.Tenant
	if s.Cluster != "" {
		login += "#" + s.Cluster
	}
	return login
}

// Addr 是 主机:端口，IPv6 地址会加上方括号。
func (s Side) Addr() string { return net.JoinHostPort(s.Host, strconv.Itoa(s.Port)) }

// Config 是一个环境的全部设置。
type Config struct {
	Home       string
	CE, EE     Side
	CEEndpoint string // 青藤指向 CE 时配置里写的地址，例如 ob-svc:2881

	// 青藤连接企业版时使用的地址和账号，切换时才需要。
	AppHost           string
	AppPort           int
	AppLogin          string
	AppPassword       string
	CEAppPassword     string // 可选。CE 业务账号与运维账号不同或口令独立时填写。
	ProbeContainers   []string
	CEProbeContainers []string

	Schemas     []string
	Namespace   string
	KubeContext string
	Kubectl     string // kubectl 的路径，默认从 PATH 里找
	Kubeconfig  string

	SyncInterval                               time.Duration
	SyncWorkers                                int
	FinalWorkers                               int
	FinalCheck                                 string
	MaxFinal                                   time.Duration
	ChunkRows                                  int
	VerifyPeriod                               time.Duration
	MaxLag                                     time.Duration
	BackupUndoMax                              time.Duration
	BackupMinFreeMiB                           int
	BackupCapacityUser, BackupCapacityPassword string
	BackupFSVerity                             bool
	BackupCatalogRate                          int // optional DATA_LENGTH MiB per second for online-backup planning
	// ReverseSync 为真时，青藤运行在企业版上的期间把企业版的改动写回 CE，切回前要求 CE 与企业版一致。
	// .env 里不写这一项就是打开，只有明确写 off 才关闭。
	ReverseSync bool
	// Tidy 为真时常驻服务每天整理一次运行目录。.env 里不写这一项就是打开。
	// 后三项是留多少：backups/ 下的归档份数、logs/ 根下的单次日志个数、logs/archive/ 下的月数。
	Tidy                                      bool
	TidyArchives, TidyLogFiles, TidyLogMonths int
}

var (
	keyPattern      = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	schemaPattern   = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	AppPasswordRule = regexp.MustCompile(`^[A-Za-z0-9!@#_.-]{8,64}$`)
)

// Parse 解析 .env 的文本。规则：每行 键=值；值可用单引号包住；不做任何展开；# 只在行首表示注释。
func Parse(r io.Reader) (map[string]string, error) {
	values := map[string]string{}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for n := 1; scanner.Scan(); n++ {
		line := scanner.Text()
		if trimmed := strings.TrimSpace(line); trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		key, value, found := strings.Cut(line, "=")
		key = strings.TrimSpace(key)
		if !found || !keyPattern.MatchString(key) {
			return nil, fmt.Errorf(".env 第 %d 行不是“键=值”的形式", n)
		}
		if _, dup := values[key]; dup {
			return nil, fmt.Errorf(".env 第 %d 行重复定义了 %s", n, key)
		}
		if !strings.HasSuffix(key, "_PASSWORD") {
			value = strings.TrimSpace(value)
		}
		if strings.HasPrefix(value, "'") {
			if len(value) < 2 || !strings.HasSuffix(value, "'") || strings.Contains(value[1:len(value)-1], "'") {
				return nil, fmt.Errorf(".env 第 %d 行 %s 的单引号不成对", n, key)
			}
			value = value[1 : len(value)-1]
		}
		values[key] = value
	}
	return values, scanner.Err()
}

// Private 要求路径只有属主可以访问，并且属主是当前用户。目录和 .env 都要满足。
func Private(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s 是符号链接，请使用真实路径", path)
	}
	want := os.FileMode(0o600)
	if info.IsDir() {
		want = 0o700
	} else if !info.Mode().IsRegular() {
		return fmt.Errorf("%s 应为普通文件", path)
	}
	if info.Mode().Perm() != want {
		return fmt.Errorf("%s 的权限为 %04o，应为 %04o", path, info.Mode().Perm(), want)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && int(st.Uid) != os.Geteuid() {
		return fmt.Errorf("%s 的属主不是当前用户", path)
	}
	return nil
}

// Load 读取 home 目录下的 .env。目录或文件的权限过宽时拒绝读取。
func Load(home string) (*Config, error) {
	return load(home, false)
}

// LoadCE reads the recovery target without requiring EE or Kubernetes credentials.
func LoadCE(home string) (*Config, error) { return load(home, true) }

func load(home string, ceOnly bool) (*Config, error) {
	home, err := filepath.Abs(home)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(home, ".env")
	for _, p := range []string{home, path} {
		if err := Private(p); err != nil {
			return nil, err
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	values, err := Parse(f)
	if err != nil {
		return nil, err
	}
	return fromValues(home, values, ceOnly)
}

// FromValues 把键值变成 Config，并一次报出所有缺失或不合法的键。
func FromValues(home string, v map[string]string) (*Config, error) {
	return fromValues(home, v, false)
}

func fromValues(home string, v map[string]string, ceOnly bool) (*Config, error) {
	var problems []string
	need := func(key string) string {
		if v[key] == "" {
			problems = append(problems, key+" 未填写")
		}
		return v[key]
	}
	port := func(key string, required bool) int {
		text := v[key]
		if text == "" {
			if required {
				problems = append(problems, key+" 未填写")
			}
			return 0
		}
		n, err := strconv.Atoi(text)
		if err != nil || n < 1 || n > 65535 {
			problems = append(problems, key+" 不是有效的端口")
		}
		return n
	}
	duration := func(key string, fallback time.Duration) time.Duration {
		if v[key] == "" {
			return fallback
		}
		d, err := time.ParseDuration(v[key])
		if err != nil || d <= 0 {
			problems = append(problems, key+" 不是有效的时长，例如 10m、24h")
		}
		return d
	}
	count := func(key string, fallback, min, max int) int {
		if v[key] == "" {
			return fallback
		}
		n, err := strconv.Atoi(v[key])
		if err != nil || n < min || n > max {
			problems = append(problems, fmt.Sprintf("%s 须在 %d 到 %d 之间", key, min, max))
		}
		return n
	}
	side := func(label string) Side {
		s := Side{Label: label, Host: need(label + "_HOST"), Port: port(label+"_PORT", true), Tenant: need(label + "_TENANT"),
			Cluster: v[label+"_CLUSTER"], User: need(label + "_USER"), Password: need(label + "_PASSWORD"), Version: need(label + "_VERSION")}
		if strings.ContainsAny(s.User, "@#") {
			problems = append(problems, label+"_USER 只填账号短名，不带 @租户")
		}
		if strings.EqualFold(s.Tenant, "sys") {
			problems = append(problems, label+"_TENANT 不能是 sys")
		}
		return s
	}

	c := &Config{Home: home, CE: side("CE"),
		AppHost: v["APP_HOST"], AppPort: port("APP_PORT", false), AppLogin: v["APP_LOGIN"], AppPassword: v["APP_PASSWORD"],
		CEAppPassword: v["CE_APP_PASSWORD"], ProbeContainers: strings.Fields(v["PROBE_CONTAINERS"]), CEProbeContainers: strings.Fields(v["CE_PROBE_CONTAINERS"]),
		Namespace: v["K8S_NAMESPACE"], KubeContext: v["K8S_CONTEXT"], Kubectl: v["KUBECTL"], Kubeconfig: v["KUBECONFIG"],
		SyncInterval: duration("SYNC_INTERVAL", 10*time.Minute), SyncWorkers: count("SYNC_WORKERS", 2, 1, 32),
		FinalWorkers: count("FINAL_WORKERS", 8, 1, 32), MaxFinal: duration("MAX_FINAL", 5*time.Minute),
		BackupCatalogRate: count("BACKUP_CATALOG_MIB_PER_SEC", 0, 1, 1000000),
		ChunkRows:         count("SYNC_CHUNK_ROWS", 20000, 100, 1000000), VerifyPeriod: duration("VERIFY_PERIOD", 24*time.Hour),
		MaxLag: duration("MAX_LAG", 30*time.Minute)}
	if !ceOnly {
		c.EE = side("EE")
		c.CEEndpoint = need("CE_ENDPOINT")
	}
	switch v["BACKUP_UNDO_RETENTION"] {
	case "", "keep":
	case "auto":
		c.BackupUndoMax = duration("BACKUP_UNDO_MAX", 0)
		c.BackupMinFreeMiB = count("BACKUP_UNDO_MIN_FREE_MIB", 0, 1, 1<<30)
		if c.BackupUndoMax <= 0 || c.BackupUndoMax/time.Second > 4294967295 || c.BackupMinFreeMiB <= 0 {
			problems = append(problems, "auto 须配置 BACKUP_UNDO_MAX（不超过 4294967295 秒）和正整数 BACKUP_UNDO_MIN_FREE_MIB")
		}
		c.BackupCapacityUser, c.BackupCapacityPassword = v["BACKUP_CAPACITY_USER"], v["BACKUP_CAPACITY_PASSWORD"]
		if (c.BackupCapacityUser == "") != (c.BackupCapacityPassword == "") || strings.ContainsAny(c.BackupCapacityUser, "@#") {
			problems = append(problems, "容量查询账号须使用短名，BACKUP_CAPACITY_USER 和 BACKUP_CAPACITY_PASSWORD 须成对填写")
		}
	default:
		problems = append(problems, "BACKUP_UNDO_RETENTION 须为 keep 或 auto")
	}
	switch v["BACKUP_FS_VERITY"] {
	case "", "off":
	case "on":
		c.BackupFSVerity = true
	default:
		problems = append(problems, "BACKUP_FS_VERITY 须为 on 或 off")
	}
	switch v["REVERSE_SYNC"] {
	case "", "on":
		c.ReverseSync = true
	case "off":
	default:
		problems = append(problems, "REVERSE_SYNC 只能是 on 或 off")
	}
	switch v["TIDY"] {
	case "", "on":
		c.Tidy = true
	case "off":
	default:
		problems = append(problems, "TIDY 只能是 on 或 off")
	}
	c.TidyArchives, c.TidyLogFiles, c.TidyLogMonths = count("TIDY_ARCHIVES", 2, 1, 100), count("TIDY_LOG_FILES", 30, 5, 1000), count("TIDY_LOG_MONTHS", 12, 1, 120)
	if c.Namespace == "" {
		c.Namespace = "qtsa"
	}
	if c.Kubectl == "" {
		c.Kubectl = "kubectl"
	}
	if c.AppPassword != "" && !AppPasswordRule.MatchString(c.AppPassword) {
		problems = append(problems, "APP_PASSWORD 须为 8–64 位，仅可含字母、数字和 !@#_.-")
	}
	seen := map[string]bool{}
	switch v["FINAL_CHECK"] {
	case "", "exact":
		c.FinalCheck = "exact"
	case "auto", "prepared":
		c.FinalCheck = v["FINAL_CHECK"]
	default:
		problems = append(problems, "FINAL_CHECK 须为 exact、auto 或 prepared")
	}
	for _, name := range strings.FieldsFunc(v["SCHEMAS"], func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }) {
		key := strings.ToLower(name)
		switch key {
		case "oceanbase", "mysql", "sys", "information_schema", "performance_schema", "__public", "__recyclebin":
			problems = append(problems, "SCHEMAS 不能包含系统库 "+name)
			continue
		}
		if !schemaPattern.MatchString(name) {
			problems = append(problems, "SCHEMAS 里的库名只能含字母、数字和下划线")
			break
		}
		if seen[key] {
			problems = append(problems, "SCHEMAS 重复指定了 "+name)
			continue
		}
		seen[key] = true
		c.Schemas = append(c.Schemas, name)
	}
	if len(c.Schemas) == 0 {
		problems = append(problems, "SCHEMAS 至少需要一个业务库")
	}
	sort.Strings(c.Schemas)
	if host, p, err := net.SplitHostPort(c.CEEndpoint); c.CEEndpoint != "" && (err != nil || host == "" || p == "") {
		problems = append(problems, "CE_ENDPOINT 须为 主机:端口")
	}
	if c.CE.Host != "" && strings.EqualFold(c.CE.Host, c.EE.Host) && c.CE.Port == c.EE.Port &&
		strings.EqualFold(c.CE.Tenant, c.EE.Tenant) && strings.EqualFold(c.CE.Cluster, c.EE.Cluster) {
		problems = append(problems, "CE_* 与 EE_* 指向同一个入口")
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return nil, fmt.Errorf(".env 有 %d 处问题：%s", len(problems), strings.Join(problems, "；"))
	}
	return c, nil
}

// Template 是 init 生成的 .env 模板。
const Template = `# qt-king 的环境配置。每行 键=值，值可以用单引号包住，不做任何展开，# 只在行首表示注释。
# 本文件含口令：权限必须是 0600，所在目录必须是 0700。

# ---- 社区版（CE）：青藤平时使用的库 ----
CE_HOST=
CE_PORT=2881
CE_TENANT=
CE_USER=root
CE_PASSWORD=''
CE_VERSION=
# 青藤指向 CE 时配置里写的地址。同步只在青藤指向它时运行。
CE_ENDPOINT=ob-svc:2881

# ---- 企业版：同步的目标 ----
EE_HOST=
EE_PORT=2883
EE_TENANT=
EE_CLUSTER=
EE_USER=root
EE_PASSWORD=''
EE_VERSION=

# ---- 青藤连接企业版时使用的地址和账号（切换时才需要）----
APP_HOST=
APP_PORT=
APP_LOGIN=
APP_PASSWORD=''
# CE 业务账号和运维账号（或口令）不同时填写，登录名从原 CE 快照读取。
CE_APP_PASSWORD=''
PROBE_CONTAINERS=
# 留空沿用 PROBE_CONTAINERS。两端口令不同时，CE 探针须独立于使用共享凭据的 obclient。
CE_PROBE_CONTAINERS=

# ---- 范围 ----
# 业务库清单，逗号分隔
SCHEMAS=
K8S_NAMESPACE=qtsa
K8S_CONTEXT=
# kubectl 不在 PATH 里，或者要用指定的 kubeconfig 时填写
KUBECTL=
KUBECONFIG=

# ---- 同步 ----
SYNC_INTERVAL=10m
SYNC_WORKERS=2
# 停服后的精确核对并发读取数。MAX_FINAL 是停服前对数据库最终核对的估算上限。
FINAL_WORKERS=8
# auto 仅在全量精确核对超出预算时尝试在线准备；prepared 每次都准备
FINAL_CHECK=exact
MAX_FINAL=5m
# 可选。用本环境 DATA_LENGTH 的 MiB 数除以实际备份读取秒数，取保守整数。
# 首次缺少实测记录时暂按 8 估算。后续优先采用同环境完整备份实测的较慢速度。
BACKUP_CATALOG_MIB_PER_SEC=
# 新归档启用 Linux fs-verity 后可跨进程复用通读结果。需归档盘支持。
BACKUP_FS_VERITY=off
# 大容量备份。如选 auto，填写本环境允许的最大历史保留时长以及每个 CE 数据盘的最低可用 MiB。
BACKUP_UNDO_RETENTION=keep
BACKUP_UNDO_MAX=
BACKUP_UNDO_MIN_FREE_MIB=
# 可选，同一 CE 入口 sys 租户仅供读取节点容量。密码留在管理机私有 .env。
BACKUP_CAPACITY_USER=
BACKUP_CAPACITY_PASSWORD=''
SYNC_CHUNK_ROWS=20000
VERIFY_PERIOD=24h
MAX_LAG=30m
# 青藤运行在企业版上的期间，是否把企业版的改动写回 CE。不写这一项等于 on。
# on：每个同步间隔按企业版修正 CE，切回停服后再精确核对一遍，切回不丢数据。
#     CE 会接收企业版的变更。切出前先取配置快照，再用 backup full --snapshot 绑定本轮在线归档。
#     归档覆盖它的 SCN。需要停写后的恢复点时，首次切出加 --pause-for-backup 并在断点另取归档。
# off：不写回，切回 CE 时企业版期间的改动丢弃。
# 取值在执行 switch to-ee 时记进这一轮切换，中途修改不影响进行中的这一轮。
REVERSE_SYNC=on
# 常驻服务每天整理一次运行目录，执行 qt-king tidy 可以预览。不写这一项等于 on。
# 归档留最近几份、logs/ 根下留最近几个单次日志（其余按月收进 logs/archive/）、收起的日志留几个月。
# 24 小时内改过的不动；进行中的一轮绑定的快照和归档不论新旧都不动。
TIDY=on
TIDY_ARCHIVES=2
TIDY_LOG_FILES=30
TIDY_LOG_MONTHS=12
`
