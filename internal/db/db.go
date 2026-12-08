// Package db 封装到 OceanBase MySQL 模式租户的连接。连接固定使用 utf8mb4，不依赖运行环境的区域设置。
package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"qt-king/internal/config"
)

// DB 是检查、设置和结构查询用到的最小接口，测试里用内存替身实现。
// Query 把整个结果集读成文本，空值为 nil，只用于结果不大的查询。
type DB interface {
	Label() string
	Query(ctx context.Context, query string, args ...any) ([][]*string, error)
	Exec(ctx context.Context, query string, args ...any) error
	Close() error
}

// Session 在 DB 之上增加逐行读取，同步大表和大对象时使用。
type Session interface {
	DB
	// Stream 逐行回调。row 里的字节只在回调期间有效，空值为 nil。
	Stream(ctx context.Context, query string, fn func(row [][]byte) error) error
}

// Options 是建立连接时的可调项。
type Options struct {
	DialTimeout  time.Duration // 默认 8 秒
	QueryTimeout time.Duration // 写入会话的 ob_query_timeout，默认 120 秒
	Init         []string      // 连接建立后依次执行的会话设置
}

type conn struct {
	label  string
	pool   *sql.DB
	c      *sql.Conn
	socket net.Conn      // 与专用 sql.Conn 对应，在结果尚未读完时可直接中断读写
	limit  time.Duration // 一条语句在客户端一侧最多等多久
}

// 下面几项让程序在对端不回话时自己停下来，而不是一直等。驱动本身只管建连的时限。
//
// 链路断了或对端主机没了：保活探测加未确认数据的时限，约一分钟内报错。不设的话，等应答的读取要
// 两分半钟，正在发送的写入要等内核放弃重传，默认十五分钟左右。
//
// 连接还在、对端却一直不给结果：数据库到了 ob_query_timeout 会自己结束语句并报错，这里在那之后
// 再留一点余量就放弃这条连接。正常的语句不会碰到这个时限。
var (
	keepAlive      = net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 5 * time.Second, Count: 9}
	peerSilence    = keepAlive.Idle + time.Duration(keepAlive.Count)*keepAlive.Interval // 60 秒
	handshakeLimit = 30 * time.Second                                                   // 建连、握手、登录和会话设置合计
	statementGrace = 30 * time.Second
)

func dial(ctx context.Context, network, addr string) (net.Conn, error) {
	d := net.Dialer{KeepAliveConfig: keepAlive, Control: socketOptions}
	return d.DialContext(ctx, network, addr)
}

// IsDuplicate 报告错误是不是唯一键冲突（1062）。
func IsDuplicate(err error) bool {
	var e *mysql.MySQLError
	return errors.As(err, &e) && e.Number == 1062
}

// ErrorNumber 取服务端的错误号，不是服务端错误时返回 0。
func ErrorNumber(err error) int {
	var e *mysql.MySQLError
	if errors.As(err, &e) {
		return int(e.Number)
	}
	return 0
}

// Open 用一条专用连接连到一端。所有语句都走这条连接，会话级设置因此一直有效。
func Open(ctx context.Context, side config.Side, opts Options) (Session, error) {
	if opts.DialTimeout == 0 {
		opts.DialTimeout = 8 * time.Second
	}
	if opts.QueryTimeout == 0 {
		opts.QueryTimeout = 120 * time.Second
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd = side.Login(), side.Password // 登录名里的 @ 和 # 不经过连接串，无需转义
	cfg.Net, cfg.Addr = "tcp", side.Addr()
	var socket net.Conn
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err == nil {
			socket = c
		}
		return c, err
	}
	cfg.Collation = "utf8mb4_general_ci"
	cfg.Timeout = opts.DialTimeout
	cfg.AllowNativePasswords = true
	cfg.InterpolateParams = true // 参数在客户端代入，不依赖服务端预编译
	cfg.MaxAllowedPacket = 0     // 取服务端的上限，现场有几十 MB 的大对象
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("%s 的连接参数无效：%w", side.Label, err)
	}
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(1)
	// 这个时限只管到会话设置做完为止，之后的语句各有各的时限。
	setup, cancel := context.WithTimeout(ctx, handshakeLimit)
	defer cancel()
	c, err := pool.Conn(setup)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("连不上 %s（%s）：%w", side.Label, side.Addr(), err)
	}
	d := &conn{label: side.Label, pool: pool, c: c, socket: socket, limit: opts.QueryTimeout + statementGrace}
	for _, stmt := range append([]string{"SET SESSION ob_read_consistency = 3", fmt.Sprintf("SET SESSION ob_query_timeout = %d", opts.QueryTimeout.Microseconds())}, opts.Init...) {
		if err := d.Exec(setup, stmt); err != nil {
			d.Close()
			return nil, err
		}
	}
	return d, nil
}

// failure 把一条语句的错误写成提示。超过客户端时限的单独说明：这时驱动已经断开了这条连接。
func (d *conn) failure(ctx context.Context, what string, err error) error {
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return fmt.Errorf("%s 在 %s 内没有给出结果，已放弃这条连接：%w", d.label, d.limit, err)
	}
	return fmt.Errorf("%s %s：%w", d.label, what, err)
}

func (d *conn) Stream(outer context.Context, query string, fn func(row [][]byte) error) error {
	ctx, cancel := context.WithCancelCause(outer)
	defer cancel(nil)
	remaining := d.limit
	start := time.Now()
	timer := time.AfterFunc(remaining, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()
	failure := func(what string, err error) error {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		return d.failure(outer, what, err)
	}
	rows, err := d.c.QueryContext(ctx, query)
	if err != nil {
		return failure("查询失败", err)
	}
	// Rows.Close 可能先停止驱动的取消监听，再排空结果。拿到本查询的结果集后，
	// 在取消时直接唤醒底层读取；尚未取得连接时由 QueryContext 处理取消。
	stopClose := context.AfterFunc(ctx, func() { d.socket.Close() })
	defer stopClose()
	drained := false
	defer func() {
		if !drained {
			d.socket.Close()
		}
		rows.Close()
	}()
	cols, err := rows.Columns()
	if err != nil {
		return failure("读取列失败", err)
	}
	raw := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	row := make([][]byte, len(cols))
	for i := range raw {
		dest[i] = &raw[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return failure("读取结果失败", err)
		}
		for i := range raw {
			row[i] = raw[i]
		}
		// 下游写入或归档可比源查询慢。只累计取结果的时间，调用者仍可随时取消。
		remaining -= time.Since(start)
		if !timer.Stop() || remaining <= 0 {
			return failure("读取结果失败", context.DeadlineExceeded)
		}
		if err := fn(row); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return failure("读取结果失败", err)
		}
		start = time.Now()
		timer.Reset(remaining)
	}
	if err := rows.Err(); err != nil {
		return failure("读取结果失败", err)
	}
	drained = true
	return nil
}

func (d *conn) Label() string { return d.label }

func (d *conn) Close() error {
	d.c.Close()
	return d.pool.Close()
}

func (d *conn) Exec(outer context.Context, query string, args ...any) error {
	ctx, cancel := context.WithTimeout(outer, d.limit)
	defer cancel()
	if _, err := d.c.ExecContext(ctx, query, args...); err != nil {
		return d.failure(outer, "执行失败", err)
	}
	return nil
}

func (d *conn) Query(outer context.Context, query string, args ...any) ([][]*string, error) {
	ctx, cancel := context.WithTimeout(outer, d.limit)
	defer cancel()
	rows, err := d.c.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, d.failure(outer, "查询失败", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	raw := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	for i := range raw {
		dest[i] = &raw[i]
	}
	var out [][]*string
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, d.failure(outer, "读取结果失败", err)
		}
		row := make([]*string, len(cols))
		for i, b := range raw {
			if b != nil {
				s := string(b)
				row[i] = &s
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, d.failure(outer, "读取结果失败", err)
	}
	return out, nil
}

// Str 取一个可能为空的字段，空值返回空串。
func Str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// Quote 把字符串写成 SQL 字面量。只用于程序自己生成的语句，例如变量的值。
func Quote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

// Ident 把库、表、列名写成反引号标识符。
func Ident(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

// Identity 是一端数据库自己报告的身份。
type Identity struct {
	OBVersion string // OB_VERSION()
	Edition   string // VERSION()，社区版含 OceanBase_CE
	Tenant    string
}

// IdentityQuery 返回版本、发行版标识和租户名。
const IdentityQuery = "SELECT OB_VERSION(), VERSION(), (SELECT TENANT_NAME FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER')"

// ReadIdentity 读取版本、发行版标识和租户名。
func ReadIdentity(ctx context.Context, d DB) (Identity, error) {
	rows, err := d.Query(ctx, IdentityQuery)
	if err != nil {
		return Identity{}, err
	}
	if len(rows) != 1 || len(rows[0]) != 3 {
		return Identity{}, fmt.Errorf("%s 的身份查询返回了意外的结果", d.Label())
	}
	return Identity{OBVersion: Str(rows[0][0]), Edition: Str(rows[0][1]), Tenant: Str(rows[0][2])}, nil
}

// Community 报告这一端是不是社区版。
func (id Identity) Community() bool {
	return strings.Contains(strings.ToLower(id.Edition), "oceanbase_ce")
}

// Verify 核对身份与配置一致。源端必须是社区版，被写入的目标必须不是社区版：
// 这条规则不依赖具体环境的版本号和租户名，用来防止把正式库当成目标。
func (id Identity) Verify(side config.Side) error {
	if id.OBVersion != side.Version || id.Tenant != side.Tenant {
		return fmt.Errorf("%s 报告的版本 %q、租户 %q 与 .env 里的 %q、%q 不符", side.Label, id.OBVersion, id.Tenant, side.Version, side.Tenant)
	}
	if !strings.Contains(strings.ToLower(id.Edition), "oceanbase") || id.Community() != (side.Label == "CE") {
		return fmt.Errorf("%s 的发行版不对（%s）：源端应为社区版，目标应为企业版", side.Label, id.Edition)
	}
	return nil
}

// Verified 读取并核对身份，任何写入之前都要先调用。
func Verified(ctx context.Context, d DB, side config.Side) (Identity, error) {
	id, err := ReadIdentity(ctx, d)
	if err != nil {
		return id, err
	}
	return id, id.Verify(side)
}

// RoundTrip 连续执行 n 次最简单的查询，返回单次往返耗时的中位数和最大值。
// 青藤的每一条 SQL 至少要花这么久，所以它决定了数据库放在远处时业务会慢多少。
func RoundTrip(ctx context.Context, d DB, n int) (median, longest time.Duration, err error) {
	if n < 1 {
		n = 1
	}
	took := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		if _, err := d.Query(ctx, "SELECT 1"); err != nil {
			return 0, 0, err
		}
		took = append(took, time.Since(start))
	}
	sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
	return took[len(took)/2], took[len(took)-1], nil
}
