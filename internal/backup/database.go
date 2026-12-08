package backup

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

// database reads and writes one CE tenant. Everything except the parts of a large
// table goes over the first connection.
type database struct {
	store mirror.SQLStore
	// connect opens one more connection to the same tenant; nil keeps every table on the first.
	connect   func(context.Context) (db.Session, error)
	readers   int
	extra     []db.Session
	scopes    []string
	identity  db.Identity // from the verified connection holding the tenant backup lock
	tenantKey string
	// keys holds the position of the single-column primary key of each table that
	// has one; sizes the stored size by the statistics. Both are read on first use.
	keys  map[string]int
	sizes map[string]int64
}

func (d *database) close() {
	for _, s := range d.extra {
		s.Close()
	}
	d.extra = nil
}

func (d *database) snapshot(ctx context.Context) (int64, error) { return d.store.CurrentTime(ctx) }
func (d *database) rows(ctx context.Context, t *mirror.Table, scn int64, visit func([][]byte) error) error {
	return d.store.Rows(ctx, t, mirror.Range{}, nil, scn, visit)
}

func (d *database) count(ctx context.Context, t *mirror.Table, scn int64) (uint64, error) {
	rows, err := d.store.S.Query(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s AS OF SNAPSHOT %d", t.FQN(), scn))
	if err != nil {
		return 0, err
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		return 0, errors.New("未读到快照行数")
	}
	return strconv.ParseUint(db.Str(rows[0][0]), 10, 64)
}

func (d *database) catalog(ctx context.Context, names []string) (Catalog, error) {
	var c Catalog
	d.scopes = names
	s := d.store.S
	exists, err := d.store.Schemas(ctx, names)
	if err != nil {
		return c, err
	}
	for n := range exists {
		r, err := s.Query(ctx, "SHOW CREATE DATABASE "+db.Ident(n))
		if err != nil {
			return c, err
		}
		if len(r) != 1 || len(r[0]) != 2 || db.Str(r[0][0]) != n {
			return c, fmt.Errorf("未读到业务库 %s 的定义", n)
		}
		c.Schemas = append(c.Schemas, Schema{Name: n, DDL: db.Str(r[0][1])})
	}
	sortSchemas(c.Schemas)
	entries, err := d.store.BackupCatalog(ctx, names)
	if err != nil {
		return c, err
	}
	if err = d.store.VerifyInventory(ctx, names, entries); err != nil {
		return c, err
	}
	var quoted []string
	for _, n := range names {
		quoted = append(quoted, db.Quote(n))
	}
	in := strings.Join(quoted, ", ")
	// Inspect all user object types, not just BASE TABLE. Failing on an unfamiliar
	// object is necessary to avoid publishing an incomplete recovery point.
	objects, err := s.Query(ctx, "SELECT OWNER, OBJECT_NAME, OBJECT_TYPE, OBJECT_ID, LAST_DDL_TIME FROM oceanbase.DBA_OBJECTS WHERE OWNER IN ("+in+")")
	if err != nil {
		return c, err
	}
	stamps := map[string][]string{}
	dbStamps := map[string]string{}
	for _, r := range objects {
		if len(r) != 5 {
			return c, errors.New("对象目录返回了未知格式")
		}
		typ, id := db.Str(r[2]), db.Ident(db.Str(r[0]))+"."+db.Ident(db.Str(r[1]))
		switch typ {
		case "TABLE":
			if db.Str(r[3]) == "" || db.Str(r[4]) == "" {
				return c, fmt.Errorf("缺少 %s 的对象标识或 DDL 时间", id)
			}
			stamps[id] = append(stamps[id], db.Str(r[3])+"/"+db.Str(r[4]))
		case "DATABASE": // SHOW CREATE DATABASE is stored separately.
			if _, ok := exists[db.Str(r[0])]; !ok || db.Str(r[3]) == "" || db.Str(r[4]) == "" || dbStamps[db.Str(r[0])] != "" {
				return c, fmt.Errorf("业务库对象 %s 未列入库清单", id)
			}
			dbStamps[db.Str(r[0])] = db.Str(r[3]) + "/" + db.Str(r[4])
		case "INDEX": // SHOW CREATE TABLE contains the index definition.
		default:
			return c, fmt.Errorf("%s 是 %s 对象，当前归档格式不能完整恢复它", id, typ)
		}
	}
	for i, sch := range c.Schemas {
		if dbStamps[sch.Name] == "" {
			return c, fmt.Errorf("未读到业务库 %s 的对象标识", sch.Name)
		}
		c.Schemas[i].Stamp = dbStamps[sch.Name]
	}
	for _, e := range entries {
		if e.Table == nil {
			return c, fmt.Errorf("%s.%s 无法完整备份：%s", e.Schema, e.Name, e.Problem)
		}
		t := *e.Table
		t.Bytes, t.Rows = 0, 0
		st := stamps[t.FQN()]
		if len(st) != 1 {
			return c, fmt.Errorf("%s 缺少唯一的对象记录", t.FQN())
		}
		delete(stamps, t.FQN())
		ddl, err := d.store.CreateSQL(ctx, e.Schema, e.Name)
		if err != nil {
			return c, err
		}
		c.Tables = append(c.Tables, Table{t, ddl, e.Fingerprint, st[0], nextValue(ddl)})
	}
	if len(stamps) != 0 {
		return c, errors.New("两份表对象目录不一致")
	}
	sort.Slice(c.Tables, func(i, j int) bool { return c.Tables[i].Def.FQN() < c.Tables[j].Def.FQN() })
	return c, nil
}

// counters reads the next auto-increment value from the definition of every table.
// A table is listed when its definition states a value, and also when it has an
// auto-increment column but states none: that one is reported as zero so the
// caller can tell an unreadable counter from a table that has none.
func (d *database) counters(ctx context.Context, names []string) (map[string]uint64, error) {
	var quoted []string
	for _, n := range names {
		quoted = append(quoted, db.Quote(n))
	}
	in := strings.Join(quoted, ", ")
	s := d.store.S
	columns, err := s.Query(ctx, "SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME FROM information_schema.COLUMNS WHERE EXTRA LIKE '%auto_increment%' AND TABLE_SCHEMA IN ("+in+")")
	if err != nil {
		return nil, err
	}
	auto := map[string]bool{}
	for _, r := range columns {
		if len(r) != 2 {
			return nil, errors.New("自增元数据不完整")
		}
		auto[db.Ident(db.Str(r[0]))+"."+db.Ident(db.Str(r[1]))] = true
	}
	tables, err := s.Query(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA IN ("+in+")")
	if err != nil {
		return nil, err
	}
	counters := map[string]uint64{}
	for _, r := range tables {
		if len(r) != 2 {
			return nil, errors.New("自增元数据不完整")
		}
		ddl, err := d.store.CreateSQL(ctx, db.Str(r[0]), db.Str(r[1]))
		if err != nil {
			return nil, err
		}
		id := db.Ident(db.Str(r[0])) + "." + db.Ident(db.Str(r[1]))
		if n := nextValue(ddl); n > 0 || auto[id] {
			counters[id] = n
		}
		delete(auto, id)
	}
	if len(auto) != 0 {
		return nil, errors.New("自增列清单里有表清单没有的表，两份目录不一致")
	}
	return counters, nil
}

// A table below splitBytes is read in one stream. Above it, one more connection
// joins for every partBytes, up to the number of readers. The connections share a
// queue of key ranges of about rangeBytes each: rows differ in size, and with
// only one range per connection the widest would be read alone at the end.
//
// More connections help most where CE itself is the limit. On the test
// environment a table with ten text columns was read at 12 MB/s by one
// connection, 2.0 times that by three, 3.1 times by six and 5.5 times by twelve.
const (
	splitBytes = 128 << 20
	partBytes  = 64 << 20
	rangeBytes = 32 << 20
	maxRanges  = 256
)

// plan reads, once, which tables can be divided by key and how large they are.
func (d *database) plan(ctx context.Context) error {
	if d.keys != nil {
		return nil
	}
	entries, err := d.store.Catalog(ctx, d.scopes)
	if err != nil {
		return err
	}
	keys := map[string]int{}
	for _, e := range entries {
		if e.Table != nil && e.Problem == "" && e.Table.Key >= 0 {
			keys[e.Table.FQN()] = e.Table.Key
		}
	}
	var quoted []string
	for _, n := range d.scopes {
		quoted = append(quoted, db.Quote(n))
	}
	rows, err := d.store.S.Query(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, IFNULL(DATA_LENGTH, 0) FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA IN ("+strings.Join(quoted, ", ")+")")
	if err != nil {
		return err
	}
	sizes := map[string]int64{}
	for _, r := range rows {
		if len(r) != 3 {
			return errors.New("表统计信息不完整")
		}
		n, _ := strconv.ParseInt(db.Str(r[2]), 10, 64)
		sizes[db.Ident(db.Str(r[0]))+"."+db.Ident(db.Str(r[1]))] = n
	}
	d.keys, d.sizes = keys, sizes
	return nil
}

// session returns the i-th connection, opening it on first use. Each new one is
// checked to be the same tenant as the first.
func (d *database) session(ctx context.Context, i int) (db.Session, error) {
	if i == 0 {
		return d.store.S, nil
	}
	for len(d.extra) < i {
		s, err := d.connect(ctx)
		if err != nil {
			return nil, err
		}
		id, err := db.ReadIdentity(ctx, s)
		if err == nil && id != d.identity {
			err = errors.New("新建的备份连接的版本、发行版或租户名与主连接不一致")
		}
		if err == nil {
			var key string
			key, err = TenantKey(ctx, s)
			if err == nil && key != d.tenantKey {
				err = errors.New("新建的备份连接的物理租户与主连接不一致")
			}
		}
		if err != nil {
			s.Close()
			return nil, err
		}
		d.extra = append(d.extra, s)
	}
	return d.extra[i-1], nil
}

// ranges turns ascending split points into ranges that cover every key once.
func ranges(points []*string) []mirror.Range {
	out := make([]mirror.Range, 0, len(points)+1)
	var lo *string
	for _, hi := range points {
		out = append(out, mirror.Range{Lo: lo, Hi: hi})
		lo = hi
	}
	return append(out, mirror.Range{Lo: lo})
}

func (d *database) streams(ctx context.Context, t *mirror.Table, scn int64, rows uint64) ([]stream, error) {
	if d.connect == nil || d.readers < 2 {
		return nil, nil
	}
	if err := d.plan(ctx); err != nil {
		return nil, err
	}
	key, keyed := d.keys[t.FQN()]
	size := d.sizes[t.FQN()]
	parts := min(d.readers, int(size/partBytes))
	if !keyed || size < splitBytes || parts < 2 || rows < uint64(parts)*16 {
		return nil, nil
	}
	pieces := uint64(min(max(int(size/rangeBytes), parts), maxRanges))
	if rows < pieces*4 {
		pieces = rows / 4
	}
	// The archived definition carries no key. Only the range conditions use it.
	keyedTable := *t
	keyedTable.Key = key
	step := int(rows / pieces)
	var points []*string
	var lo *string
	for uint64(len(points)) < pieces-1 {
		hi, err := d.store.Split(ctx, &keyedTable, mirror.Range{Lo: lo}, scn, step)
		if err != nil {
			return nil, err
		}
		if hi == nil {
			break
		}
		points = append(points, hi)
		lo = hi
	}
	if len(points) == 0 {
		return nil, nil
	}
	all := ranges(points)
	queue := make(chan mirror.Range, len(all))
	for _, r := range all {
		queue <- r
	}
	close(queue)
	var out []stream
	for i := range min(parts, len(all)) {
		s, err := d.session(ctx, i)
		if err != nil {
			return nil, err
		}
		out = append(out, func(ctx context.Context, visit func([][]byte) error) error {
			for r := range queue {
				if err := (mirror.SQLStore{S: s}).Rows(ctx, &keyedTable, r, nil, scn, visit); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return out, nil
}

// Source says how a full backup reaches CE. Open returns a new connection each
// time it is called; Readers is the largest number used at once for one table.
type Source struct {
	UndoMax      time.Duration                             // zero keeps the current tenant parameter
	MinNodeFree  int64                                     // required free CE datafile bytes per observer for an extension
	OpenCapacity func(context.Context) (db.Session, error) // optional read-only sys-tenant connection

	Open                func(context.Context) (db.Session, error)
	Side                config.Side
	Readers             int
	CatalogMiBPerSecond int // optional site estimate measured in DATA_LENGTH MiB per wall-clock second
}

func Create(ctx context.Context, from Source, scopes []string, path string, o Options) (Summary, error) {
	session, err := from.Open(ctx)
	if err != nil {
		return Summary{}, err
	}
	defer session.Close()
	id, err := db.Verified(ctx, session, from.Side)
	if err != nil {
		return Summary{}, err
	}
	if !id.Community() {
		return Summary{}, errors.New("全量备份仅支持 CE")
	}
	guard, err := lockTarget(ctx, session, "full")
	if err != nil {
		return Summary{}, err
	}
	defer guard.release()
	if err := guard.allowBackup(); err != nil {
		return Summary{}, err
	}
	d := &database{store: mirror.SQLStore{S: session}, connect: from.Open, readers: from.Readers, identity: id, tenantKey: guard.tenantKey}
	defer d.close()
	plan, err := checkCapacity(ctx, d.store, guard.tenantKey, id, scopes, from, path)
	if err != nil {
		return Summary{}, err
	}
	if o.Logf != nil {
		o.Logf("%s", plan)
	}
	if err := plan.Check(); err != nil {
		return Summary{}, err
	}
	if o.FSVerity {
		if err := checkNewVerityArchive(path); err != nil {
			return Summary{}, err
		}
	}
	result, err := withRetention(ctx, guard, from, plan, session, func() (Summary, error) {
		return create(ctx, d, id, scopes, path, o)
	})
	result.TenantKey = guard.tenantKey
	if err == nil && plan.CatalogBytes > 0 {
		if sampleErr := plan.record(result); sampleErr != nil && o.Logf != nil {
			o.Logf("归档已发布，保存下次容量估算的实测记录失败：%v", sampleErr)
		}
	}
	effective := plan.Retention
	if plan.undo != nil {
		effective = time.Duration(plan.undo.Requested) * time.Second
	}
	return result, explainSnapshotError(err, effective)
}

func explainSnapshotError(err error, keep time.Duration) error {
	var server *mysql.MySQLError
	if keep <= 0 || !errors.As(err, &server) {
		return err
	}
	msg := strings.ToLower(server.Message)
	if strings.Contains(msg, "too old versioned data") || strings.Contains(msg, "snapshot too old") || strings.Contains(msg, "snapshot is discarded") {
		return fmt.Errorf("%w。CE 已报告历史快照不可读，配置的 undo_retention 为 %d 秒。请核对 CE 的历史保留和数据盘余量后重新备份", err, int64(keep.Seconds()))
	}
	return err
}

// VerifyStopped reads both the archive and the current CE, using the same row
// representation as Create. A short writer that disconnected since backup must
// not turn a requested stop-point archive into a silently older recovery point.
func VerifyStopped(ctx context.Context, s db.Session, path string, scopes []string) (Summary, error) {
	got, err := inspect(ctx, path, scopes, &database{store: mirror.SQLStore{S: s}})
	return got.Summary, err
}

// VerifyRecovery returns the identity of the file that supplied the summary.
// For a drained recovery point it also compares the archive to the stopped CE.
func VerifyRecovery(ctx context.Context, path string, scopes []string, stopped db.Session) (Summary, VerifiedFile, error) {
	var src source
	if stopped != nil {
		src = &database{store: mirror.SQLStore{S: stopped}}
	}
	got, err := inspect(ctx, path, scopes, src)
	return got.Summary, got.file, err
}

func verifyStopped(ctx context.Context, d source, r *reader, scopes []string) (Summary, error) {
	layout := func() error {
		got, err := d.catalog(ctx, scopes)
		if err != nil {
			return err
		}
		if !sameLayout(r.h.Catalog, got) {
			return errors.New("CE 当前库表结构与停写归档不符")
		}
		return nil
	}
	if err := layout(); err != nil {
		return Summary{}, err
	}
	var sums []signature
	for _, t := range r.h.Tables {
		want, err := r.table(ctx, t, nil)
		if err != nil {
			return Summary{}, err
		}
		have, err := rowSignature(ctx, d, &t.Def, 0)
		if err != nil {
			return Summary{}, err
		}
		if have != want {
			return Summary{}, fmt.Errorf("%s 的当前行数或内容与停写归档不符", t.Def.FQN())
		}
		sums = append(sums, want)
	}
	if err := layout(); err != nil {
		return Summary{}, err
	}
	next, err := d.counters(ctx, scopes)
	if err != nil {
		return Summary{}, err
	}
	for _, t := range r.h.Tables {
		n, ok := next[t.Def.FQN()]
		if (ok || t.Next != 0) && (!ok || n == 0 || n > t.Next) {
			return Summary{}, fmt.Errorf("%s 的 CE 发号记录与停写归档不符", t.Def.FQN())
		}
	}
	return r.finish(sums)
}

func rowSignature(ctx context.Context, d source, t *mirror.Table, scn int64) (signature, error) {
	var sum signature
	err := d.rows(ctx, t, scn, func(row [][]byte) error { sum.add(row); return nil })
	return sum, err
}

func (d *database) exec(ctx context.Context, sql string) error { return d.store.Run(ctx, sql) }

// Install all rows of a table in one transaction. If interrupted, the table is
// either empty or complete. An ambiguous COMMIT is resolved by read-back on resume.
func (d *database) load(ctx context.Context, t *mirror.Table, read func(func([][]byte) error) (signature, error)) (out signature, err error) {
	if err = d.exec(ctx, "BEGIN"); err != nil {
		return
	}
	defer func() {
		if err != nil {
			_ = d.exec(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()
	var stmt strings.Builder
	flush := func() error {
		if stmt.Len() == 0 {
			return nil
		}
		err := d.exec(ctx, stmt.String())
		stmt.Reset()
		return err
	}
	out, err = read(func(row [][]byte) error {
		val := t.ValuesTuple(row)
		if stmt.Len() > 0 && stmt.Len()+len(val) > 4<<20 {
			if err := flush(); err != nil {
				return err
			}
		}
		if stmt.Len() == 0 {
			stmt.WriteString(t.InsertPrefix())
		} else {
			stmt.WriteByte(',')
		}
		stmt.WriteString(val)
		return nil
	})
	if err != nil {
		return
	}
	if err = flush(); err != nil {
		return
	}
	err = d.exec(ctx, "COMMIT")
	return
}
