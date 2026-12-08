package mirror

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// memDB 是测试用的内存数据库，行为按 Store 的约定实现：主键唯一，可选一个唯一列，范围按主键排序。
type memDB struct {
	rtt     time.Duration // 模拟的语句往返耗时
	mu      sync.Mutex
	clock   *fakeClock
	schemas map[string]bool
	tables  map[string]*memTable
	nextID  int
	ran     []string                // 执行过的语句
	writes  int                     // Write 调用次数
	fail    func(op string) error   // 注入失败
	onRows  func(t *Table, r Range) // 读取行时的回调，用来模拟并发变化
	defs    map[string]*memTable    // 定义名 -> 模板，两端共用
	noIDs   bool
}

type memTable struct {
	def    string
	id     string
	cols   []Column
	key    int
	unique int // 唯一列的位置，-1 表示没有
	rows   map[string][][]byte
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Millisecond) // 每次读取都前进一点，保证时点单调
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newMem(clock *fakeClock, defs map[string]*memTable) *memDB {
	return &memDB{clock: clock, schemas: map[string]bool{}, tables: map[string]*memTable{}, defs: defs}
}

// define 登记一种表定义。cols 形如 "id:int", "name:varchar", "body:longblob"，第一列是主键。
func define(defs map[string]*memTable, def string, unique int, cols ...string) {
	t := &memTable{def: def, unique: unique}
	for _, c := range cols {
		name, typ, _ := strings.Cut(c, ":")
		kind, ok := KindOf(typ)
		if !ok {
			panic(typ)
		}
		t.cols = append(t.cols, Column{Name: name, Type: typ, Kind: kind})
	}
	defs[def] = t
}

func (m *memDB) create(schema, name, def string) *memTable {
	tpl := m.defs[def]
	m.nextID++
	t := &memTable{def: def, id: strconv.Itoa(m.nextID), cols: tpl.cols, key: tpl.key, unique: tpl.unique, rows: map[string][][]byte{}}
	m.schemas[schema] = true
	m.tables[schema+"."+name] = t
	return t
}

func (m *memDB) put(id string, values ...string) {
	row := make([][]byte, len(values))
	for i, v := range values {
		if v != "\x00NULL" {
			row[i] = []byte(v)
		}
	}
	m.tables[id].rows[values[0]] = row
}

func (m *memDB) ConfirmAbsent(_ context.Context, schema, name string) error {
	if m.tables[schema+"."+name] != nil {
		return fmt.Errorf("source table exists")
	}
	return nil
}

func (m *memDB) VerifyInventory(_ context.Context, _ []string, _ []Entry) error { return nil }

func (t *memTable) less(a, b string) bool {
	if t.cols[t.key].Kind == Number {
		x, _ := strconv.ParseInt(a, 10, 64)
		y, _ := strconv.ParseInt(b, 10, 64)
		return x < y
	}
	return a < b
}

func (t *memTable) keys(r Range) []string {
	var out []string
	for k := range t.rows {
		if (r.Lo == nil || t.less(*r.Lo, k)) && (r.Hi == nil || !t.less(*r.Hi, k)) {
			out = append(out, k)
		}
	}
	sort.Slice(out, func(i, j int) bool { return t.less(out[i], out[j]) })
	return out
}

func (t *memTable) text(row [][]byte, exact bool) string {
	parts := make([]string, len(row))
	for i, v := range row {
		switch {
		case v == nil:
			parts[i] = "N"
		case !exact && (t.cols[i].Kind == TextLOB || t.cols[i].Kind == BlobLOB):
			parts[i] = strconv.Itoa(len(v))
		default:
			parts[i] = hex.EncodeToString(v)
		}
	}
	return strings.Join(parts, ",")
}

func (m *memDB) table(t *Table) (*memTable, error) {
	mt := m.tables[t.ID()]
	if mt == nil {
		return nil, fmt.Errorf("表 %s 不存在", t.ID())
	}
	return mt, nil
}

func (m *memDB) failure(op string) error {
	if m.fail != nil {
		return m.fail(op)
	}
	return nil
}

func (m *memDB) Close() error { return nil }

func (m *memDB) Snapshot(context.Context) (int64, error)    { return m.clock.Now().UnixNano(), nil }
func (m *memDB) CurrentTime(context.Context) (int64, error) { return m.clock.Now().UnixNano(), nil }

func (m *memDB) RoundTrip(context.Context) (time.Duration, error) { return m.rtt, nil }

func (m *memDB) Schemas(_ context.Context, names []string) (map[string]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]string{}
	for _, n := range names {
		if m.schemas[n] {
			out[n] = "CREATE DATABASE `" + n + "`"
		}
	}
	return out, nil
}

func (m *memDB) Catalog(_ context.Context, schemas []string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.failure("catalog"); err != nil {
		return nil, err
	}
	var out []Entry
	for id, t := range m.tables {
		schema, name, _ := strings.Cut(id, ".")
		e := Entry{Schema: schema, Name: name, Fingerprint: t.def, Table: &Table{Schema: schema, Name: name, Columns: t.cols, Key: t.key}}
		if !m.noIDs {
			e.ID = t.id
		}
		if strings.HasPrefix(t.def, "unsupported") {
			e.Table, e.Problem = nil, "没有主键"
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return entryID(&out[i]) < entryID(&out[j]) })
	return out, nil
}

func (m *memDB) CreateSQL(_ context.Context, schema, table string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return "CREATE TABLE `" + schema + "`.`" + table + "` DEF=" + m.tables[schema+"."+table].def, nil
}

var (
	createRe = regexp.MustCompile("^CREATE TABLE `([^`]+)`.`([^`]+)` DEF=(.+)$")
	dropRe   = regexp.MustCompile("^DROP TABLE `([^`]+)`.`([^`]+)`$")
	renameRe = regexp.MustCompile("^RENAME TABLE `([^`]+)`.`([^`]+)` TO `([^`]+)`.`([^`]+)`$")
	schemaRe = regexp.MustCompile("^CREATE DATABASE `([^`]+)`")
)

func (m *memDB) Run(_ context.Context, statement string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ran = append(m.ran, statement)
	if err := m.failure("run"); err != nil {
		return err
	}
	if p := createRe.FindStringSubmatch(statement); p != nil {
		def := p[3]
		if strings.HasPrefix(def, "drift") {
			def += "-on-target" // 模拟两个版本对同一条建表语句给出不同的结构
			m.defs[def] = m.defs[p[3]]
		}
		m.create(p[1], p[2], def)
		return nil
	}
	if p := dropRe.FindStringSubmatch(statement); p != nil {
		delete(m.tables, p[1]+"."+p[2])
		return nil
	}
	if p := renameRe.FindStringSubmatch(statement); p != nil {
		m.tables[p[3]+"."+p[4]] = m.tables[p[1]+"."+p[2]]
		delete(m.tables, p[1]+"."+p[2])
		return nil
	}
	if p := schemaRe.FindStringSubmatch(statement); p != nil {
		m.schemas[p[1]] = true
		return nil
	}
	return fmt.Errorf("内存库不认识的语句：%s", statement)
}

func (m *memDB) Digest(_ context.Context, t *Table, r Range, _ int64, exact bool) (Digest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.failure("digest"); err != nil {
		return Digest{}, err
	}
	mt, err := m.table(t)
	if err != nil {
		return Digest{}, err
	}
	keys := mt.keys(r)
	var light uint64
	var sums [4]uint64
	for _, k := range keys {
		light += uint64(crc32.ChecksumIEEE([]byte(mt.text(mt.rows[k], false))))
		sum := md5.Sum([]byte(mt.text(mt.rows[k], true)))
		for i := range sums {
			sums[i] += uint64(sum[i*4])<<24 | uint64(sum[i*4+1])<<16 | uint64(sum[i*4+2])<<8 | uint64(sum[i*4+3])
		}
	}
	d := Digest{Count: int64(len(keys)), Light: fmt.Sprintf("%d:%d", len(keys), light)}
	if exact {
		d.Exact = fmt.Sprintf("%d:%d:%d:%d:%d", len(keys), sums[0], sums[1], sums[2], sums[3])
	}
	return d, nil
}

func (m *memDB) RowDigests(_ context.Context, t *Table, r Range, _ int64, keys ...string) (map[string]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mt, err := m.table(t)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	if len(keys) == 0 {
		keys = mt.keys(r)
	}
	for _, k := range keys {
		if mt.rows[k] == nil {
			continue
		}
		sum := md5.Sum([]byte(mt.text(mt.rows[k], true)))
		out[k] = hex.EncodeToString(sum[:])
	}
	return out, nil
}

func (m *memDB) Split(_ context.Context, t *Table, r Range, _ int64, n int) (*string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mt, err := m.table(t)
	if err != nil {
		return nil, err
	}
	keys := mt.keys(r)
	if len(keys) < n {
		return nil, nil
	}
	return &keys[n-1], nil
}

func (m *memDB) Rows(_ context.Context, t *Table, r Range, keys []string, _ int64, fn func(row [][]byte) error) error {
	if hook := m.onRows; hook != nil {
		hook(t, r)
	}
	m.mu.Lock()
	mt, err := m.table(t)
	if err != nil {
		m.mu.Unlock()
		return err
	}
	if keys == nil {
		keys = mt.keys(r)
	}
	var rows [][][]byte
	for _, k := range keys {
		if row, ok := mt.rows[k]; ok {
			rows = append(rows, row)
		}
	}
	m.mu.Unlock()
	for _, row := range rows {
		if err := fn(row); err != nil {
			return err
		}
	}
	return nil
}

func (m *memDB) Delete(_ context.Context, t *Table, keys []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.failure("delete"); err != nil {
		return err
	}
	mt, err := m.table(t)
	if err != nil {
		return err
	}
	for _, k := range keys {
		delete(mt.rows, k)
	}
	return nil
}

func (m *memDB) DeleteRange(_ context.Context, t *Table, r Range) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	mt, err := m.table(t)
	if err != nil {
		return err
	}
	for _, k := range mt.keys(r) {
		delete(mt.rows, k)
	}
	return nil
}

func (m *memDB) Write(_ context.Context, t *Table, rows [][][]byte, replace bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes++
	if err := m.failure("write"); err != nil {
		return err
	}
	mt, err := m.table(t)
	if err != nil {
		return err
	}
	// 事务：先在副本上做，成功才生效。
	next := make(map[string][][]byte, len(mt.rows)+len(rows))
	for k, v := range mt.rows {
		next[k] = v
	}
	if replace {
		for _, row := range rows {
			delete(next, string(row[mt.key]))
		}
	}
	for _, row := range rows {
		key := string(row[mt.key])
		if _, exists := next[key]; exists {
			return fmt.Errorf("%w：主键 %s", ErrDuplicate, key)
		}
		if mt.unique >= 0 && row[mt.unique] != nil {
			for _, other := range next {
				if other[mt.unique] != nil && string(other[mt.unique]) == string(row[mt.unique]) {
					return fmt.Errorf("%w：唯一列 %s", ErrDuplicate, row[mt.unique])
				}
			}
		}
		next[key] = row
	}
	mt.rows = next
	return nil
}

// same 比较两端的全部表和行，返回第一处不同。
func same(a, b *memDB) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(a.tables) != len(b.tables) {
		return fmt.Sprintf("表的数量不同：%d 和 %d", len(a.tables), len(b.tables))
	}
	for id, ta := range a.tables {
		tb := b.tables[id]
		if tb == nil {
			return "缺少表 " + id
		}
		if len(ta.rows) != len(tb.rows) {
			return fmt.Sprintf("%s 的行数不同：%d 和 %d", id, len(ta.rows), len(tb.rows))
		}
		for k, row := range ta.rows {
			other, ok := tb.rows[k]
			if !ok || ta.text(row, true) != tb.text(other, true) {
				return fmt.Sprintf("%s 的行 %s 不同", id, k)
			}
		}
	}
	return ""
}
