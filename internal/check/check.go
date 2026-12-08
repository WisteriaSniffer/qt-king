// Package check 把手册里的“实施前检查”做成程序。全部只读。
package check

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/disk"
	"qt-king/internal/kube"
	"qt-king/internal/mirror"
	"qt-king/internal/tenant"
)

// Status 是一项检查的结论。
type Status string

const (
	Pass Status = "通过"
	Fail Status = "不通过"
	Warn Status = "注意"
	Skip Status = "跳过"
)

// Result 是一项检查的结果，会原样存进记录。
type Result struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status Status `json:"status"`
	Detail string `json:"detail"`
	Remedy string `json:"remedy,omitempty"`
}

// Env 是检查需要的全部外部对象。Kube 为空时跳过集群侧的检查。
type Env struct {
	Cfg  *config.Config
	CE   db.Session
	EE   db.Session
	Kube kube.Runner
	Full bool // 包含会全表扫描的检查
	Now  func() time.Time
}

type run struct {
	Env
	ctx     context.Context
	ceVars  map[string]string
	eeVars  map[string]string
	entries []mirror.Entry
}

// Run 依次执行各项检查。单项失败不影响后面的项。
func Run(ctx context.Context, env Env) []Result {
	if env.Now == nil {
		env.Now = time.Now
	}
	r := &run{Env: env, ctx: ctx}
	steps := []struct {
		id, name string
		fn       func() (Status, string, string)
	}{
		{"1", "两端的身份", r.identity},
		{"2", "租户变量逐项对比", r.variables},
		{"3", "企业版的现状", r.target},
		{"4", "中文和字符集", r.charset},
		{"5", "每张表都能按主键分块", r.tables},
		{"6", "两个版本的格式", r.formats},
		{"7", "CE 能读取历史时点", r.snapshot},
		{"8", "大对象的尺寸", r.largeObjects},
		{"9", "青藤当前指向", r.qingteng},
		{"10", "管理机", r.host},
	}
	if env.Cfg.ReverseSync {
		steps = append(steps, struct {
			id, name string
			fn       func() (Status, string, string)
		}{"11", "反向同步的前提", r.reverse})
	}
	results := make([]Result, 0, len(steps))
	for _, s := range steps {
		status, detail, remedy := s.fn()
		results = append(results, Result{ID: s.id, Name: s.name, Status: status, Detail: detail, Remedy: remedy})
	}
	return results
}

// Failed 报告是否有不通过的项。
func Failed(results []Result) bool {
	for _, r := range results {
		if r.Status == Fail {
			return true
		}
	}
	return false
}

func failed(err error, remedy string) (Status, string, string) { return Fail, err.Error(), remedy }

func (r *run) schemaList() string {
	quoted := make([]string, len(r.Cfg.Schemas))
	for i, s := range r.Cfg.Schemas {
		quoted[i] = db.Quote(s)
	}
	return strings.Join(quoted, ", ")
}

func (r *run) identity() (Status, string, string) {
	var parts []string
	for _, pair := range []struct {
		d    db.DB
		side config.Side
	}{{r.CE, r.Cfg.CE}, {r.EE, r.Cfg.EE}} {
		id, err := db.Verified(r.ctx, pair.d, pair.side)
		if err != nil {
			return failed(err, "核对 .env 里这一端的地址、版本和租户；源端必须是社区版，目标必须是企业版")
		}
		parts = append(parts, fmt.Sprintf("%s：%s，租户 %s", pair.side.Label, id.Edition, id.Tenant))
	}
	return Pass, strings.Join(parts, "；"), ""
}

func (r *run) loadVariables() error {
	if r.ceVars != nil && r.eeVars != nil {
		return nil
	}
	var err error
	if r.ceVars, err = tenant.Variables(r.ctx, r.CE); err != nil {
		return err
	}
	r.eeVars, err = tenant.Variables(r.ctx, r.EE)
	return err
}

func (r *run) variables() (Status, string, string) {
	if err := r.loadVariables(); err != nil {
		return failed(err, "")
	}
	groups := map[tenant.Kind][]string{}
	for _, d := range tenant.Compare(r.ceVars, r.eeVars) {
		text := d.Name
		if d.Kind != tenant.Inherent {
			text = fmt.Sprintf("%s（CE=%s，企业版=%s）", d.Name, d.CE, d.EE)
		}
		groups[d.Kind] = append(groups[d.Kind], text)
	}
	detail := fmt.Sprintf("两端同名变量 %d 个", common(r.ceVars, r.eeVars))
	for _, kind := range []tenant.Kind{tenant.Blocker, tenant.MustFix, tenant.Review, tenant.Inherent} {
		if len(groups[kind]) > 0 {
			detail += fmt.Sprintf("；%s：%s", kind, strings.Join(groups[kind], "、"))
		}
	}
	switch {
	case len(groups[tenant.Blocker]) > 0:
		return Fail, detail, "先核对两端是否返回全部必要变量，再核实建租户时确定的参数是否相同"
	case len(groups[tenant.MustFix]) > 0:
		return Fail, detail, "执行 qt-king tenant align --execute，把它们设成 CE 的值"
	case len(groups[tenant.Review]) > 0:
		return Warn, detail, "逐个确认这些差异是否影响业务，结论写进环境记录"
	}
	return Pass, detail, ""
}

func common(a, b map[string]string) int {
	n := 0
	for k := range a {
		if _, ok := b[k]; ok {
			n++
		}
	}
	return n
}

func (r *run) target() (Status, string, string) {
	rows, err := r.EE.Query(r.ctx, "SELECT TABLE_SCHEMA, COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA IN ("+
		r.schemaList()+") AND TABLE_TYPE = 'BASE TABLE' GROUP BY TABLE_SCHEMA")
	if err != nil {
		return failed(err, "")
	}
	tables := 0
	for _, row := range rows {
		n, _ := strconv.Atoi(db.Str(row[1]))
		tables += n
	}
	sessions, err := r.EE.Query(r.ctx, "SELECT `DB`, `USER`, COUNT(*) FROM oceanbase.GV$OB_PROCESSLIST WHERE `DB` IN ("+
		r.schemaList()+") GROUP BY `DB`, `USER`")
	if err != nil {
		return failed(err, "登录账号需要能查询 oceanbase.GV$OB_PROCESSLIST")
	}
	grants, err := r.EE.Query(r.ctx, "SHOW GRANTS")
	if err != nil {
		return failed(err, "")
	}
	all := false
	for _, g := range grants {
		if strings.Contains(db.Str(g[0]), "ALL PRIVILEGES ON *.*") {
			all = true
		}
	}
	detail := fmt.Sprintf("清单里的业务库在企业版上已有 %d 张表，业务库上有 %d 组会话", tables, len(sessions))
	if !all {
		return Fail, detail + "；登录账号没有 *.* 上的全部权限", "同步要建表、删表和读写全部业务库，换一个权限足够的账号"
	}
	if len(sessions) > 0 {
		return Fail, detail, "先核实并清空企业版业务库上的会话"
	}
	return Pass, detail, ""
}

const chinese = "中文测试"

func (r *run) charset() (Status, string, string) {
	for _, d := range []db.DB{r.CE, r.EE} {
		rows, err := d.Query(r.ctx, "SELECT @@character_set_client, @@character_set_connection, @@character_set_results, CHAR_LENGTH('"+chinese+"')")
		if err != nil {
			return failed(err, "")
		}
		got := []string{db.Str(rows[0][0]), db.Str(rows[0][1]), db.Str(rows[0][2]), db.Str(rows[0][3])}
		if got[0] != "utf8mb4" || got[1] != "utf8mb4" || got[2] != "utf8mb4" || got[3] != "4" {
			return Fail, fmt.Sprintf("%s 的会话字符集是 %s/%s/%s，四字中文串的字符数是 %s（应为 4）", d.Label(), got[0], got[1], got[2], got[3]),
				"连接必须使用 utf8mb4，否则读含中文的表定义会报 ERROR 1366"
		}
	}
	where := "TABLE_SCHEMA IN (" + r.schemaList() + ") AND (LENGTH(COLUMN_COMMENT) <> CHAR_LENGTH(COLUMN_COMMENT) " +
		"OR LENGTH(COLUMN_DEFAULT) <> CHAR_LENGTH(COLUMN_DEFAULT))"
	count, err := r.CE.Query(r.ctx, "SELECT COUNT(DISTINCT TABLE_SCHEMA, TABLE_NAME) FROM information_schema.COLUMNS WHERE "+where)
	if err != nil {
		return failed(err, "")
	}
	detail := fmt.Sprintf("两端的会话都是 utf8mb4；CE 上有 %s 张表的定义含非 ASCII 字符", db.Str(count[0][0]))
	sample, err := r.CE.Query(r.ctx, "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS WHERE "+where+
		" ORDER BY TABLE_SCHEMA, TABLE_NAME LIMIT 1")
	if err != nil {
		return failed(err, "")
	}
	if len(sample) == 0 {
		return Pass, detail, ""
	}
	name := db.Ident(db.Str(sample[0][0])) + "." + db.Ident(db.Str(sample[0][1]))
	ddl, err := r.CE.Query(r.ctx, "SHOW CREATE TABLE "+name)
	if err != nil {
		return failed(err, "读不出含中文的表定义，检查连接的字符集")
	}
	if len(ddl) != 1 || len(ddl[0]) < 2 || !hasNonASCII(db.Str(ddl[0][1])) {
		return Fail, detail + "；试读 " + name + " 的定义时中文没有原样返回", "检查连接的字符集"
	}
	return Pass, detail + "；试读 " + name + " 的定义正常", ""
}

func hasNonASCII(s string) bool {
	for _, c := range s {
		if c > unicode.MaxASCII {
			return true
		}
	}
	return false
}

func (r *run) catalog() ([]mirror.Entry, error) {
	if r.entries == nil {
		entries, err := mirror.SQLStore{S: r.CE}.Catalog(r.ctx, r.Cfg.Schemas)
		if err != nil {
			return nil, err
		}
		r.entries = entries
	}
	return r.entries, nil
}

// tables 核对同步的前提：每张表有单列主键，列的类型都在支持范围内。
func (r *run) tables() (Status, string, string) {
	source := mirror.SQLStore{S: r.CE}
	visible, err := source.Schemas(r.ctx, r.Cfg.Schemas)
	if err != nil {
		return failed(err, "核对 CE 上的业务库及查询权限")
	}
	for _, name := range r.Cfg.Schemas {
		if visible[name] == "" {
			return Fail, "CE 业务库不可见：" + name, "核对 SCHEMAS 及登录账号的查询权限"
		}
	}
	entries, err := r.catalog()
	if err != nil {
		return failed(err, "")
	}
	if len(entries) == 0 {
		return Fail, "CE 上清单里的业务库没有任何表", "核对 .env 里的 SCHEMAS 和登录账号的权限"
	}
	if err := source.VerifyInventory(r.ctx, r.Cfg.Schemas, entries); err != nil {
		return failed(err, "核对 CE 表清单及查询权限")
	}
	kinds := map[string]int{}
	var bad []string
	for _, e := range entries {
		if e.Table == nil {
			bad = append(bad, e.Schema+"."+e.Name+"（"+e.Problem+"）")
			continue
		}
		kinds[e.Table.Columns[e.Table.Key].Type]++
	}
	var parts []string
	for _, typ := range sortedKeys(kinds) {
		parts = append(parts, fmt.Sprintf("%s %d 张", typ, kinds[typ]))
	}
	detail := fmt.Sprintf("CE 上共 %d 张表；主键类型：%s", len(entries), strings.Join(parts, "、"))
	if len(bad) > 0 {
		shown := bad[:min(len(bad), 20)]
		return Fail, fmt.Sprintf("%s；%d 张表不能同步：%s", detail, len(bad), strings.Join(shown, "、")), "同步按单列主键分块比对，这些表需要另行处理"
	}
	return Pass, detail, ""
}

func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// snapshot 在 CE 上实际读一次历史时点。同步靠它让一块数据的摘要、差异和取回的行出自同一时刻。
func (r *run) snapshot() (Status, string, string) {
	entries, err := r.catalog()
	if err != nil {
		return failed(err, "")
	}
	var table *mirror.Table
	for _, e := range entries {
		if e.Table != nil {
			table = e.Table
			break
		}
	}
	if table == nil {
		return Fail, "没有可以用来测试的表", ""
	}
	store := mirror.SQLStore{S: r.CE}
	at, err := store.Snapshot(r.ctx)
	if err != nil {
		return failed(err, "")
	}
	if _, err := store.Split(r.ctx, table, mirror.Range{}, at, 1); err != nil {
		return Fail, "按历史时点读取 " + table.ID() + " 失败：" + err.Error(), "CE 不支持时，同步期间 CE 上的写入会让复核不稳定，需要调整做法"
	}
	keep, err := r.CE.Query(r.ctx, "SHOW VARIABLES LIKE 'undo_retention'")
	if err != nil || len(keep) != 1 {
		return Pass, "按历史时点读取 " + table.ID() + " 成功", ""
	}
	return Pass, fmt.Sprintf("按历史时点读取 %s 成功；CE 保留 %s 秒的历史", table.ID(), db.Str(keep[0][1])), ""
}

// reverse 核对 REVERSE_SYNC=on 时企业版作为源的两个前提：能给出完整的表清单，能按历史时点读取。
// 青藤运行在企业版上的期间，反向同步每一轮都靠这两样把企业版的改动写回 CE。
func (r *run) reverse() (Status, string, string) {
	store := mirror.SQLStore{S: r.EE}
	entries, err := store.Catalog(r.ctx, r.Cfg.Schemas)
	if err != nil {
		return failed(err, "")
	}
	var table *mirror.Table
	for _, e := range entries {
		if e.Table != nil {
			table = e.Table
			break
		}
	}
	if table == nil {
		return Warn, "企业版上还没有可以用来测试的业务表，首次全量之后再做这一项", ""
	}
	if err := store.VerifyInventory(r.ctx, r.Cfg.Schemas, entries); err != nil {
		return failed(err, "反向同步以企业版的表清单为准，清单不完整时不会修正 CE。核对企业版的账号能否读取 oceanbase.DBA_OBJECTS")
	}
	at, err := store.Snapshot(r.ctx)
	if err != nil {
		return failed(err, "")
	}
	if _, err := store.Split(r.ctx, table, mirror.Range{}, at, 1); err != nil {
		return Fail, "企业版按历史时点读取 " + table.ID() + " 失败：" + err.Error(), "企业版不支持时不能打开 REVERSE_SYNC"
	}
	return Pass, fmt.Sprintf("企业版的表清单 %d 张与租户对象清单一致；按历史时点读取 %s 成功", len(entries), table.ID()), ""
}

// probes 是不访问任何表的表达式，用来比较两个版本把数值、时间、位串转成文本的写法。
var probes = [][2]string{
	{"双精度 0.1", "HEX(CAST(0.1e0 AS BINARY))"}, {"双精度 1/3", "HEX(CAST(1e0/3 AS BINARY))"},
	{"双精度 123456.7", "HEX(CAST(123456.7e0 AS BINARY))"}, {"双精度 1.5e-7", "HEX(CAST(1.5e-7 AS BINARY))"},
	{"双精度 1e15", "HEX(CAST(1e15 AS BINARY))"}, {"双精度 1e16", "HEX(CAST(1e16 AS BINARY))"},
	{"单精度 0.1", "HEX(CAST(CAST(0.1 AS FLOAT) AS BINARY))"}, {"单精度 1/3", "HEX(CAST(CAST(1e0/3 AS FLOAT) AS BINARY))"},
	{"单精度 123456.7", "HEX(CAST(CAST(123456.7 AS FLOAT) AS BINARY))"}, {"单精度 16777217", "HEX(CAST(CAST(16777217 AS FLOAT) AS BINARY))"},
	// 同步时单精度列一律先转成双精度：单精度的文本只有 6 位有效数字，会丢精度。
	{"单精度转双精度 0.1", "HEX(CAST(CAST(CAST(0.1 AS FLOAT) AS DOUBLE) AS BINARY))"},
	{"单精度转双精度 16777217", "HEX(CAST(CAST(CAST(16777217 AS FLOAT) AS DOUBLE) AS BINARY))"},
	{"单精度转双精度 1234567.891", "HEX(CAST(CAST(CAST(1234567.891 AS FLOAT) AS DOUBLE) AS BINARY))"},
	{"定点数", "HEX(CAST(1.50 AS BINARY))"}, {"整数", "HEX(CAST(-42 AS BINARY))"}, {"位串", "HEX(CAST(b'101' AS BINARY))"},
	{"日期时间", "HEX(CAST(TIMESTAMP'2026-01-02 03:04:05.123456' AS BINARY))"}, {"日期", "HEX(CAST(DATE'2026-01-02' AS BINARY))"},
	{"时间", "HEX(CAST(TIME'03:04:05' AS BINARY))"},
}

func (r *run) formats() (Status, string, string) {
	exprs := make([]string, len(probes))
	for i, p := range probes {
		exprs[i] = p[1]
	}
	query := "SELECT " + strings.Join(exprs, ", ")
	ce, err := r.CE.Query(r.ctx, query)
	if err != nil {
		return failed(err, "")
	}
	ee, err := r.EE.Query(r.ctx, query)
	if err != nil {
		return failed(err, "")
	}
	var differ []string
	for i, p := range probes {
		if db.Str(ce[0][i]) != db.Str(ee[0][i]) {
			differ = append(differ, p[0])
		}
	}
	if len(differ) > 0 {
		return Fail, "两端写法不同的类型：" + strings.Join(differ, "、"), "这些类型不能按文本逐行比较，先处理再同步"
	}
	return Pass, fmt.Sprintf("%d 个探针在两端逐项相同", len(probes)), ""
}

func (r *run) largeObjects() (Status, string, string) {
	if !r.Full {
		return Skip, "这一项会全表扫描含大对象的表，加 --full 才执行", ""
	}
	if err := r.loadVariables(); err != nil {
		return failed(err, "")
	}
	cols, err := r.CE.Query(r.ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA IN ("+r.schemaList()+
		") AND DATA_TYPE IN ('tinyblob','blob','mediumblob','longblob','tinytext','text','mediumtext','longtext','varbinary') "+
		"ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION")
	if err != nil {
		return failed(err, "")
	}
	type size struct {
		name       string
		max, total int64
	}
	var sizes []size
	var total int64
	for _, c := range cols {
		schema, table, column := db.Str(c[0]), db.Str(c[1]), db.Str(c[2])
		rows, err := r.CE.Query(r.ctx, fmt.Sprintf("SELECT IFNULL(MAX(LENGTH(%[1]s)), 0), IFNULL(SUM(LENGTH(%[1]s)), 0) FROM %s.%s",
			db.Ident(column), db.Ident(schema), db.Ident(table)))
		if err != nil {
			return failed(err, "")
		}
		m, _ := strconv.ParseInt(db.Str(rows[0][0]), 10, 64)
		t, _ := strconv.ParseInt(db.Str(rows[0][1]), 10, 64)
		sizes = append(sizes, size{schema + "." + table + "." + column, m, t})
		total += t
	}
	sort.Slice(sizes, func(i, j int) bool { return sizes[i].max > sizes[j].max })
	limit, _ := strconv.ParseInt(r.eeVars["max_allowed_packet"], 10, 64)
	detail := fmt.Sprintf("%d 个大对象列，合计 %.1f GB；企业版的包上限 %.0f MB", len(sizes), float64(total)/(1<<30), float64(limit)/(1<<20))
	for i := 0; i < len(sizes) && i < 3; i++ {
		detail += fmt.Sprintf("；%s 最大 %.1f MB", sizes[i].name, float64(sizes[i].max)/(1<<20))
	}
	if len(sizes) > 0 && sizes[0].max > limit {
		return Fail, detail, "企业版的 max_allowed_packet 小于最大的单个值，这些行写不进去；先做变量对齐"
	}
	return Pass, detail, ""
}

func (r *run) qingteng() (Status, string, string) {
	if r.Kube == nil {
		return Skip, "没有检查集群", ""
	}
	e, err := kube.Endpoints(r.ctx, r.Kube)
	if err != nil {
		return Fail, "读不到青藤的配置：" + err.Error(), "在能执行 kubectl 的管理机上重做这一项"
	}
	seen := strings.Join(unique(e.All()), "、")
	if !e.PointsAt(r.Cfg.CEEndpoint) {
		return Fail, "青藤的三份配置指向 " + seen + "，不是 .env 里的 CE_ENDPOINT " + r.Cfg.CEEndpoint,
			"青藤没有全部指向 CE 时不能同步；核对 CE_ENDPOINT，或确认是否正处在企业版期间"
	}
	return Pass, "三份配置全部指向 " + r.Cfg.CEEndpoint, ""
}

func unique(items []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range items {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func (r *run) host() (Status, string, string) {
	var notes, problems []string
	if available, err := disk.AvailableBytes(r.Cfg.Home); err == nil {
		free := float64(available) / (1 << 30)
		notes = append(notes, fmt.Sprintf("%s 所在磁盘剩余 %.0f GB", r.Cfg.Home, free))
		if free < 5 {
			problems = append(problems, "剩余空间不足 5 GB")
		}
	}
	for _, d := range []db.DB{r.CE, r.EE} {
		rows, err := d.Query(r.ctx, "SELECT UNIX_TIMESTAMP(NOW(3))")
		if err != nil {
			return failed(err, "")
		}
		remote, _ := strconv.ParseFloat(db.Str(rows[0][0]), 64)
		skew := math.Abs(remote - float64(r.Now().UnixMilli())/1000)
		notes = append(notes, fmt.Sprintf("与 %s 的时钟相差 %.1f 秒", d.Label(), skew))
		if skew > 10 {
			problems = append(problems, "与 "+d.Label()+" 的时钟相差超过 10 秒")
		}
	}
	remedy := "同步用时间判断数据的新旧，先校准时钟并留出空间"
	// 语句往返时延。数据库在远处时，青藤切过去之后每一条 SQL 都要多等这么久。
	var medians []time.Duration
	for _, d := range []db.DB{r.CE, r.EE} {
		median, longest, err := db.RoundTrip(r.ctx, d, 20)
		if err != nil {
			return failed(err, "")
		}
		medians = append(medians, median)
		notes = append(notes, fmt.Sprintf("到 %s 的语句往返中位 %.1f 毫秒、最大 %.1f 毫秒", d.Label(), ms(median), ms(longest)))
	}
	if medians[1] >= 10*time.Millisecond && medians[1] >= 5*medians[0] {
		problems = append(problems, fmt.Sprintf("到企业版的语句往返是 CE 的 %.0f 倍", float64(medians[1])/float64(max(medians[0], time.Microsecond))))
		remedy = "青藤切到企业版之后每一条 SQL 都要多等这么久。切换前评估组件启动、批量写入和各类超时能否接受；这个数会随时间波动，以常驻服务每一轮记下的值为准"
	}
	detail := strings.Join(notes, "；")
	if len(problems) > 0 {
		return Warn, detail + "；" + strings.Join(problems, "；"), remedy
	}
	return Pass, detail, ""
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
