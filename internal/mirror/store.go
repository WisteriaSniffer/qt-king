package mirror

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"qt-king/internal/db"
)

// ErrDuplicate 表示写入时遇到唯一键冲突。逐块修正时，冲突的另一方可能在还没处理到的块里。
var ErrDuplicate = errors.New("唯一键冲突")

// Entry 是一端的一张表。Table 为空时 Problem 说明它为什么不能同步。
type Entry struct {
	Schema      string
	Name        string
	ID          string // CE 的表编号，改名后不变，用来识别改名
	Fingerprint string // 列和索引定义的摘要，两端相同才算结构一致
	Table       *Table
	Problem     string
}

// Digest 是一段范围的行数和摘要。
type Digest struct {
	Count int64
	Light string
	Exact string
}

// Store 是引擎访问一端数据库的全部操作。CE 只用到读取的部分。
type Store interface {
	// Snapshot 返回一个可以用来读取历史时点的时间戳，企业版不需要。
	Snapshot(ctx context.Context) (int64, error)
	CurrentTime(ctx context.Context) (int64, error)
	// RoundTrip 返回一条最简单的语句往返一次的耗时（取几次的中位数）。
	RoundTrip(ctx context.Context) (time.Duration, error)
	// Schemas 返回已存在的库及其建库语句。
	Schemas(ctx context.Context, names []string) (map[string]string, error)
	Catalog(ctx context.Context, schemas []string) ([]Entry, error)
	VerifyInventory(ctx context.Context, schemas []string, entries []Entry) error
	ConfirmAbsent(ctx context.Context, schema, table string) error
	CreateSQL(ctx context.Context, schema, table string) (string, error)
	Digest(ctx context.Context, t *Table, r Range, snapshot int64, exact bool) (Digest, error)
	// 给出 keys 时仅查询这些主键，省略时查询 r。
	RowDigests(ctx context.Context, t *Table, r Range, snapshot int64, keys ...string) (map[string]string, error)
	// Split 返回范围内第 n 行的主键，不足 n 行时返回空指针。
	Split(ctx context.Context, t *Table, r Range, snapshot int64, n int) (*string, error)
	Rows(ctx context.Context, t *Table, r Range, keys []string, snapshot int64, fn func(row [][]byte) error) error

	Run(ctx context.Context, statement string) error
	Delete(ctx context.Context, t *Table, keys []string) error
	DeleteRange(ctx context.Context, t *Table, r Range) error
	// Write 在一个事务里写入一批行。replace 为真时先删掉这些主键的旧行。
	Write(ctx context.Context, t *Table, rows [][][]byte, replace bool) error
	Close() error
}

// SessionInit 是同步用的会话设置，两端必须相同：摘要里有时间和数值的文本形式。
// sql_mode 只保留 NO_AUTO_VALUE_ON_ZERO，这样 CE 里已有的任何值都能原样写入企业版。
var SessionInit = []string{
	"SET SESSION time_zone = '+00:00'",
	"SET SESSION sql_mode = 'NO_AUTO_VALUE_ON_ZERO'",
	"SET SESSION foreign_key_checks = 0",
	"SET SESSION recyclebin = OFF",
}

// SQLStore 用一条专用连接实现 Store。
type SQLStore struct{ S db.Session }

func (s SQLStore) Close() error { return s.S.Close() }

func (s SQLStore) Run(ctx context.Context, statement string) error { return s.S.Exec(ctx, statement) }

func inList(names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = db.Quote(n)
	}
	return strings.Join(quoted, ", ")
}

// Snapshot 取数据库时钟一秒之前的时点。时点超前时数据库会报错而不是返回错误数据。
func (s SQLStore) Snapshot(ctx context.Context) (int64, error) {
	now, err := s.CurrentTime(ctx)
	if err != nil {
		return 0, err
	}
	return now - 1_000_000_000, nil
}

func (s SQLStore) RoundTrip(ctx context.Context) (time.Duration, error) {
	median, _, err := db.RoundTrip(ctx, s.S, 5)
	return median, err
}

// CurrentTime is a coverage timestamp sampled on the source, not a historical read instruction.
func (s SQLStore) CurrentTime(ctx context.Context) (int64, error) {
	rows, err := s.S.Query(ctx, "SELECT CAST(UNIX_TIMESTAMP(NOW(6)) * 1000000 AS UNSIGNED)")
	if err != nil {
		return 0, err
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		return 0, fmt.Errorf("%s 未返回数据库时间", s.S.Label())
	}
	micros, err := strconv.ParseInt(db.Str(rows[0][0]), 10, 64)
	if err != nil || micros <= 0 {
		return 0, fmt.Errorf("%s 返回的时间无法识别", s.S.Label())
	}
	return micros * 1000, nil
}

// ConfirmAbsent distinguishes a missing source table from an incomplete metadata listing.
func (s SQLStore) ConfirmAbsent(ctx context.Context, schema, table string) error {
	_, err := s.CreateSQL(ctx, schema, table)
	if db.ErrorNumber(err) == 1146 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("无法确认 %s 的表 %s.%s 已删除：%w", s.S.Label(), schema, table, err)
	}
	return fmt.Errorf("%s 的表 %s.%s 存在却未列入表清单，停止修正", s.S.Label(), schema, table)
}

// VerifyInventory checks the tenant-wide table inventory independently of the
// information_schema views, which can omit tables the login cannot see.
func (s SQLStore) VerifyInventory(ctx context.Context, schemas []string, entries []Entry) error {
	rows, err := s.S.Query(ctx, "SELECT OWNER, OBJECT_NAME FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER IN ("+inList(schemas)+")")
	if err != nil {
		return fmt.Errorf("无法核实 %s 业务库的完整表清单：%w", s.S.Label(), err)
	}
	visible := index(entries)
	for _, row := range rows {
		if len(row) != 2 {
			return errors.New(s.S.Label() + " 的表对象清单格式无效")
		}
		id := db.Str(row[0]) + "." + db.Str(row[1])
		if visible[id] == nil {
			return fmt.Errorf("%s 的两份表清单对 %s 的结果不一致，请核对权限或在 DDL 结束后重试", s.S.Label(), id)
		}
		delete(visible, id)
	}
	if len(visible) != 0 {
		return fmt.Errorf("%s 的表 %s 未出现在租户对象清单中", s.S.Label(), sortedKeys(visible)[0])
	}
	return nil
}

func (s SQLStore) Schemas(ctx context.Context, names []string) (map[string]string, error) {
	rows, err := s.S.Query(ctx, "SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME IN ("+inList(names)+")")
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, r := range rows {
		out[db.Str(r[0])] = fmt.Sprintf("CREATE DATABASE %s DEFAULT CHARACTER SET %s COLLATE %s", db.Ident(db.Str(r[0])), db.Str(r[1]), db.Str(r[2]))
	}
	return out, nil
}

// Catalog 用几条批量查询读出全部表的定义。结构摘要所用的列与手册里的结构对账相同。
func (s SQLStore) Catalog(ctx context.Context, schemas []string) ([]Entry, error) {
	return s.catalog(ctx, schemas, true)
}

// BackupCatalog also includes tables with composite keys and tables without a primary key.
// A full archive streams whole tables and does not use a key to split them into ranges.
func (s SQLStore) BackupCatalog(ctx context.Context, schemas []string) ([]Entry, error) {
	return s.catalog(ctx, schemas, false)
}

func (s SQLStore) catalog(ctx context.Context, schemas []string, requireKey bool) ([]Entry, error) {
	in := inList(schemas)
	tables, err := s.S.Query(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, IFNULL(TABLE_ROWS, 0), IFNULL(DATA_LENGTH, 0) FROM information_schema.TABLES WHERE TABLE_SCHEMA IN ("+in+") AND TABLE_TYPE = 'BASE TABLE'")
	if err != nil {
		return nil, err
	}
	byName := map[string]*Entry{}
	defs := map[string][]string{}
	var order []string
	for _, r := range tables {
		id := db.Str(r[0]) + "." + db.Str(r[1])
		rows, _ := strconv.ParseInt(db.Str(r[2]), 10, 64)
		bytes, _ := strconv.ParseInt(db.Str(r[3]), 10, 64)
		byName[id] = &Entry{Schema: db.Str(r[0]), Name: db.Str(r[1]), Table: &Table{Schema: db.Str(r[0]), Name: db.Str(r[1]), Key: -1, Rows: rows, Bytes: bytes}}
		order = append(order, id)
	}
	columns, err := s.S.Query(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COALESCE(QUOTE(COLUMN_DEFAULT), '<NULL>'), EXTRA, COALESCE(COLLATION_NAME, ''), DATA_TYPE, COLUMN_KEY "+
		"FROM information_schema.COLUMNS WHERE TABLE_SCHEMA IN ("+in+") ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION")
	if err != nil {
		return nil, err
	}
	for _, r := range columns {
		id := db.Str(r[0]) + "." + db.Str(r[1])
		e := byName[id]
		if e == nil {
			continue // 视图的列
		}
		fields := make([]string, 0, 7)
		for _, f := range r[2:9] {
			fields = append(fields, db.Str(f))
		}
		defs[id] = append(defs[id], "C\x1f"+strings.Join(fields, "\x1f"))
		name, dataType, extra := db.Str(r[3]), db.Str(r[9]), strings.ToUpper(db.Str(r[7]))
		kind, ok := KindOf(dataType)
		switch {
		case !ok:
			e.Problem = fmt.Sprintf("列 %s 的类型 %s 不在支持范围内", name, dataType)
		case strings.Contains(extra, "GENERATED"):
			e.Problem = fmt.Sprintf("列 %s 是生成列", name)
		}
		if requireKey && db.Str(r[10]) == "PRI" {
			if e.Table.Key >= 0 {
				e.Problem = "主键不是单列"
			}
			e.Table.Key = len(e.Table.Columns)
			if kind != Number && kind != Text && kind != Bytes && kind != Time {
				e.Problem = fmt.Sprintf("主键 %s 的类型 %s 不能用来分块", name, dataType)
			}
		}
		e.Table.Columns = append(e.Table.Columns, Column{Name: name, Type: dataType, Kind: kind})
	}
	indexes, err := s.S.Query(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COALESCE(COLUMN_NAME, ''), COALESCE(SUB_PART, 0), COALESCE(INDEX_TYPE, '') "+
		"FROM information_schema.STATISTICS WHERE TABLE_SCHEMA IN ("+in+")")
	if err != nil {
		return nil, err
	}
	for _, r := range indexes {
		fields := make([]string, 0, 6)
		for _, f := range r[2:8] {
			fields = append(fields, db.Str(f))
		}
		id := db.Str(r[0]) + "." + db.Str(r[1])
		defs[id] = append(defs[id], "I\x1f"+strings.Join(fields, "\x1f"))
	}
	// Same-name replacements and renames use object IDs. Callers discard
	// unbound evidence or stop if a previously visible identity is missing.
	if ids, err := s.S.Query(ctx, "SELECT OWNER, OBJECT_NAME, OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE = 'TABLE' AND OWNER IN ("+in+")"); err == nil {
		for _, r := range ids {
			if len(r) != 3 {
				return nil, errors.New("表对象编号清单格式无效")
			}
			if e := byName[db.Str(r[0])+"."+db.Str(r[1])]; e != nil {
				e.ID = db.Str(r[2])
			}
		}
	}
	out := make([]Entry, 0, len(order))
	for _, id := range order {
		e := byName[id]
		lines := defs[id]
		sort.Strings(lines)
		sum := sha256.Sum256([]byte(strings.Join(lines, "\x1e")))
		e.Fingerprint = hex.EncodeToString(sum[:16])
		if len(e.Table.Columns) == 0 {
			e.Problem = "无法读取表的列清单"
		}
		if requireKey && e.Problem == "" && e.Table.Key < 0 {
			e.Problem = "没有主键"
		}
		if e.Problem != "" {
			e.Table = nil
		}
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Schema+"."+out[i].Name < out[j].Schema+"."+out[j].Name
	})
	return out, nil
}

func (s SQLStore) CreateSQL(ctx context.Context, schema, table string) (string, error) {
	rows, err := s.S.Query(ctx, "SHOW CREATE TABLE "+db.Ident(schema)+"."+db.Ident(table))
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) < 2 {
		return "", fmt.Errorf("%s 没有返回 %s.%s 的建表语句", s.S.Label(), schema, table)
	}
	return QualifyCreate(schema, table, db.Str(rows[0][1]))
}

func (s SQLStore) Digest(ctx context.Context, t *Table, r Range, snapshot int64, exact bool) (Digest, error) {
	rows, err := s.S.Query(ctx, t.DigestSQL(r, snapshot, exact))
	if err != nil {
		return Digest{}, err
	}
	if len(rows) != 1 {
		return Digest{}, fmt.Errorf("%s 的摘要查询返回了意外的结果", s.S.Label())
	}
	return parseDigest(rows[0], exact)
}

func parseDigest(row []*string, exact bool) (Digest, error) {
	width := 2
	if exact {
		width = 6
	}
	if len(row) != width {
		return Digest{}, errors.New("摘要列数不符")
	}
	for _, field := range row {
		if field == nil || *field == "" {
			return Digest{}, errors.New("摘要中有空字段")
		}
	}
	count, err := strconv.ParseInt(*row[0], 10, 64)
	if err != nil || count < 0 {
		return Digest{}, errors.New("摘要行数无效")
	}
	d := Digest{Count: count, Light: *row[0] + ":" + *row[1]}
	if exact {
		parts := []string{*row[0]}
		for _, f := range row[2:] {
			parts = append(parts, *f)
		}
		d.Exact = strings.Join(parts, ":")
	}
	return d, nil
}

// ExactBatch keeps each primary-key range and its empty-range result independent.
// UNION ALL does not guarantee row order, so verify and use the returned ordinal.
func (s SQLStore) ExactBatch(ctx context.Context, t *Table, ranges []Range, snapshot int64) ([]Digest, error) {
	queries := make([]string, len(ranges))
	for i, r := range ranges {
		body := strings.TrimPrefix(t.DigestSQL(r, snapshot, true), "SELECT ")
		queries[i] = fmt.Sprintf("SELECT %d AS qt_chunk, %s", i, body)
	}
	rows, err := s.S.Query(ctx, strings.Join(queries, " UNION ALL "))
	if err != nil {
		return nil, err
	}
	out := make([]Digest, len(ranges))
	if len(rows) != len(out) {
		return nil, errors.New("分块摘要结果不完整")
	}
	for _, row := range rows {
		if len(row) == 0 {
			return nil, errors.New("分块摘要缺少编号")
		}
		i, err := strconv.Atoi(db.Str(row[0]))
		if err != nil || i < 0 || i >= len(out) || out[i].Exact != "" {
			return nil, errors.New("分块摘要的编号无效或重复")
		}
		if out[i], err = parseDigest(row[1:], true); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s SQLStore) RowDigests(ctx context.Context, t *Table, r Range, snapshot int64, keys ...string) (map[string]string, error) {
	out := map[string]string{}
	err := s.S.Stream(ctx, t.RowDigestSQL(r, snapshot, keys...), func(row [][]byte) error {
		out[string(row[0])] = string(row[1])
		return nil
	})
	return out, err
}

func (s SQLStore) Split(ctx context.Context, t *Table, r Range, snapshot int64, n int) (*string, error) {
	rows, err := s.S.Query(ctx, t.SplitSQL(r, snapshot, n))
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return rows[0][0], nil
}

func (s SQLStore) Rows(ctx context.Context, t *Table, r Range, keys []string, snapshot int64, fn func(row [][]byte) error) error {
	return s.S.Stream(ctx, t.RowsSQL(r, keys, snapshot), fn)
}

func (s SQLStore) Delete(ctx context.Context, t *Table, keys []string) error {
	return s.S.Exec(ctx, t.DeleteSQL(keys))
}

func (s SQLStore) DeleteRange(ctx context.Context, t *Table, r Range) error {
	if r.Lo == nil && r.Hi == nil {
		return s.S.Exec(ctx, "TRUNCATE TABLE "+t.FQN())
	}
	return s.S.Exec(ctx, t.DeleteRangeSQL(r))
}

// maxStatement 是单条插入语句的目标大小。单行超过它时，那一行独占一条语句。
const maxStatement = 8 << 20

func (s SQLStore) Write(ctx context.Context, t *Table, rows [][][]byte, replace bool) (err error) {
	if len(rows) == 0 {
		return nil
	}
	if err := s.S.Exec(ctx, "BEGIN"); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			s.S.Exec(context.WithoutCancel(ctx), "ROLLBACK")
			if db.IsDuplicate(err) {
				err = fmt.Errorf("%w：%v", ErrDuplicate, err)
			}
		}
	}()
	if replace {
		keys := make([]string, len(rows))
		for i, row := range rows {
			keys[i] = string(row[t.Key])
		}
		if err = s.S.Exec(ctx, t.DeleteSQL(keys)); err != nil {
			return err
		}
	}
	prefix := t.InsertPrefix()
	var b strings.Builder
	flush := func() error {
		if b.Len() == 0 {
			return nil
		}
		stmt := b.String()
		b.Reset()
		return s.S.Exec(ctx, stmt)
	}
	for _, row := range rows {
		n := t.tupleCapacity(row)
		if b.Len() > 0 && b.Len()+2+n > maxStatement {
			if err = flush(); err != nil {
				return err
			}
		}
		if b.Len() == 0 {
			b.Grow(len(prefix) + n)
			b.WriteString(prefix)
		} else {
			b.Grow(2 + n)
			b.WriteString(", ")
		}
		t.appendTuple(&b, row)
	}
	if err = flush(); err != nil {
		return err
	}
	return s.S.Exec(ctx, "COMMIT")
}
