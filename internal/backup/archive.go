// Package backup stores a logical recovery point of the configured CE business databases.
package backup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

type Schema struct{ Name, DDL, Stamp string }
type Table struct {
	Def                           mirror.Table
	DDL, Fingerprint, ObjectStamp string
	Next                          uint64
}
type Catalog struct {
	Schemas []Schema
	Tables  []Table
}
type Header struct {
	Format   string
	Source   db.Identity
	Snapshot int64
	Catalog
}

const (
	legacyFormat         = "qt-king-ce-backup/1"
	format               = "qt-king-ce-backup/2"
	LegacyCounterWarning = "旧格式归档可核对库表和行内容，但无法证明每张自增表在快照后的发号下界。恢复到隔离 CE 后，开放写入前请用独立发号记录核对，或使用新版重做备份。"
)

type Summary struct {
	VerityDigest    string // kernel digest from the verified archive descriptor, if enabled
	TenantKey       string // physical CE tenant observed during Create
	Scope           string
	Source          db.Identity
	Snapshot        int64
	Schemas, Tables int
	Rows            uint64
	Seal            string
	LegacyCounters  bool
	// Measured by backup full only: column bytes read, archive size, the time
	// spent reading the source and the whole run including the check before publishing.
	Bytes        uint64
	ArchiveBytes int64
	ReadElapsed  time.Duration
	Elapsed      time.Duration
}

// Options tune a full backup. Zero values choose the defaults.
type Options struct {
	Workers  int  // goroutines that encode and compress
	FSVerity bool // enable fs-verity on this newly created archive before full verification
	Logf     func(string, ...any)
}

// Row signatures are order independent. Each null and each byte length is framed,
// so NULL, an empty string and an empty BLOB survive the round trip.
type signature struct {
	Count uint64
	Sum   [32]byte
}

func (s *signature) add(row [][]byte) {
	h := sha256.New()
	var n [8]byte
	for _, v := range row {
		if v == nil {
			h.Write([]byte{0})
			continue
		}
		h.Write([]byte{1})
		binary.BigEndian.PutUint64(n[:], uint64(len(v)))
		h.Write(n[:])
		h.Write(v)
	}
	d := h.Sum(nil)
	carry := 0
	for i := len(d) - 1; i >= 0; i-- {
		v := int(s.Sum[i]) + int(d[i]) + carry
		s.Sum[i] = byte(v)
		carry = v >> 8
	}
	s.Count++
}

// merge adds the rows another signature has seen. Sums are added modulo 2^256,
// so the result does not depend on how the rows were divided.
func (s *signature) merge(o signature) {
	carry := 0
	for i := len(s.Sum) - 1; i >= 0; i-- {
		v := int(s.Sum[i]) + int(o.Sum[i]) + carry
		s.Sum[i] = byte(v)
		carry = v >> 8
	}
	s.Count += o.Count
}

type source interface {
	catalog(context.Context, []string) (Catalog, error)
	snapshot(context.Context) (int64, error)
	// counters lists every table that has an auto-increment column with its next
	// value. Zero means the table definition does not state one.
	counters(context.Context, []string) (map[string]uint64, error)
	count(context.Context, *mirror.Table, int64) (uint64, error)
	rows(context.Context, *mirror.Table, int64, func([][]byte) error) error
	// streams divides a large table into disjoint parts that are read at the same
	// time, each on its own connection, and together return every row once. The
	// argument is the number of rows at the snapshot. Nil reads the table with rows.
	streams(context.Context, *mirror.Table, int64, uint64) ([]stream, error)
}
type frame struct {
	Row [][]byte   `json:"row,omitempty"`
	End *signature `json:"end,omitempty"`
}

var safeSchema = regexp.MustCompile("^[a-zA-Z0-9_]+$")

func checkHeader(h Header, scopes []string) error {
	if (h.Format != format && h.Format != legacyFormat) || !h.Source.Community() || h.Source.OBVersion == "" || h.Source.Tenant == "" || h.Snapshot <= 0 {
		return errors.New("归档格式或 CE 身份、快照无效")
	}
	seen := map[string]bool{}
	for _, s := range h.Schemas {
		if !safeSchema.MatchString(s.Name) || seen[s.Name] || !strings.HasPrefix(s.DDL, "CREATE DATABASE "+db.Ident(s.Name)+" ") {
			return errors.New("归档建库清单无效")
		}
		seen[s.Name] = true
	}
	if len(seen) == 0 {
		return errors.New("业务库清单为空")
	}
	if scopes != nil {
		if len(scopes) != len(seen) {
			return errors.New("归档库清单与 SCHEMAS 不一致")
		}
		for _, n := range scopes {
			if !seen[n] {
				return fmt.Errorf("归档缺少业务库 %s", n)
			}
		}
	}
	tables := map[string]bool{}
	for _, t := range h.Tables {
		d := t.Def
		if !seen[d.Schema] || d.Name == "" || tables[d.FQN()] || !strings.HasPrefix(t.DDL, "CREATE TABLE "+d.FQN()+" (") || t.Fingerprint == "" || t.ObjectStamp == "" || len(d.Columns) == 0 {
			return fmt.Errorf("归档表清单无效 %s", d.FQN())
		}
		tables[d.FQN()] = true
		if h.Format == format && t.Next == 0 {
			if column, _ := autoIncrement(t.DDL); column {
				return fmt.Errorf("%s 自增表的归档缺少快照后下一值", d.FQN())
			}
		}
		cols := map[string]bool{}
		for _, c := range d.Columns {
			k, ok := mirror.KindOf(c.Type)
			if !ok || k != c.Kind || c.Name == "" || cols[c.Name] {
				return fmt.Errorf("%s 的列定义无效", d.FQN())
			}
			cols[c.Name] = true
		}
	}
	return nil
}

// Keep the seal independent of compression and JSON whitespace.
func seal(h Header, totals []signature) string {
	b, _ := json.Marshal([]any{h, totals})
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}

// progress prints at most one line per interval, from any goroutine. A nil logf keeps it silent.
type progress struct {
	logf func(string, ...any)
	last atomic.Int64
}

func (p *progress) note(format string, args ...any) {
	if p.logf != nil {
		p.logf(format, args...)
	}
}
func (p *progress) due() bool {
	if p.logf == nil {
		return false
	}
	now, last := time.Now().UnixNano(), p.last.Load()
	return now-last >= int64(30*time.Second) && p.last.CompareAndSwap(last, now)
}

func create(ctx context.Context, src source, identity db.Identity, scopes []string, path string, o Options) (Summary, error) {
	var result Summary
	started := time.Now()
	report := &progress{logf: o.Logf}
	report.last.Store(started.UnixNano())
	c, err := src.catalog(ctx, scopes)
	if err != nil {
		return result, err
	}
	scn, err := src.snapshot(ctx)
	if err != nil {
		return result, err
	}
	// A source may issue and delete IDs during metadata collection. Preserve a
	// counter read after the archive SCN even when those IDs are absent from the rows.
	next, err := src.counters(ctx, scopes)
	if err != nil {
		return result, err
	}
	for i, t := range c.Tables {
		fresh, auto := next[t.Def.FQN()]
		if fresh == 0 {
			column, _ := autoIncrement(t.DDL)
			if auto || column || t.Next != 0 {
				return result, fmt.Errorf("%s 在快照后读不到自增下一值，无法确认已发出的编号", t.Def.FQN())
			}
		}
		c.Tables[i].Next = max(t.Next, fresh)
	}

	h := Header{Format: format, Source: identity, Snapshot: scn, Catalog: c}
	if err := checkHeader(h, scopes); err != nil {
		return result, err
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return result, fmt.Errorf("归档路径须为新的文件 %s", path)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".qt-backup-*")
	if err != nil {
		return result, err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	pack := newPacker(ctx, tmp, o.Workers)
	totals, err := write(pack, src, h, scopes, report, started)
	pack.close()
	if err != nil {
		return result, err
	}
	read := pack.read.Load()
	if err = tmp.Sync(); err != nil {
		return result, err
	}
	if err = tmp.Close(); err != nil {
		return result, err
	}
	reading := time.Since(started)
	report.note("读取完成，%d MB 用时 %s。正在通读归档做发布前校验", read>>20, reading.Round(time.Second))
	if o.FSVerity {
		f, err := os.Open(tmp.Name())
		if err != nil {
			return result, err
		}
		err = enableVerity(f)
		f.Close()
		if err != nil {
			return result, err
		}
	}
	verified, err := inspect(ctx, tmp.Name(), scopes, nil)
	result = verified.Summary
	if err != nil {
		return result, err
	}
	if result.Seal != seal(h, totals) {
		return result, errors.New("归档读回的校验值与写入时不同")
	}
	info, err := os.Stat(tmp.Name())
	if err != nil {
		return result, err
	}
	if !verified.file.Matches(info) {
		return result, errors.New("发布前的归档已发生变化")
	}
	if o.FSVerity && result.VerityDigest == "" {
		return result, errors.New("通读归档后未能从同一文件取得 fs-verity 摘要")
	}
	result.ArchiveBytes = info.Size()
	result.Bytes, result.ReadElapsed = read, reading
	// Link publishes the completed file atomically and cannot overwrite another backup.
	if err = os.Link(tmp.Name(), path); err != nil {
		return result, err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return result, err
	}
	defer dir.Close()
	result.Elapsed = time.Since(started)
	return result, dir.Sync()
}

// write sends the header, every table in catalog order and the seal through the packer.
func write(pack *packer, src source, h Header, scopes []string, report *progress, started time.Time) ([]signature, error) {
	ctx, c, scn := pack.ctx, h.Catalog, h.Snapshot
	if err := pack.write(h); err != nil {
		return nil, err
	}
	var totals []signature
	report.note("快照时点 %d，开始读取 %d 个库的 %d 张表", scn, len(c.Schemas), len(c.Tables))
	for i, t := range c.Tables {
		count, err := src.count(ctx, &t.Def, scn)
		if err != nil {
			return nil, err
		}
		parts, err := src.streams(ctx, &t.Def, scn, count)
		if err != nil {
			return nil, fmt.Errorf("%s 分段失败：%w", t.Def.FQN(), err)
		}
		divided := len(parts) > 0
		if !divided {
			parts = []stream{func(ctx context.Context, visit func([][]byte) error) error { return src.rows(ctx, &t.Def, scn, visit) }}
		}
		began, before := time.Now(), pack.read.Load()
		sum, err := pack.table(len(t.Def.Columns), parts, func() {
			if report.due() {
				report.note("正在读第 %d/%d 张表 %s，已读 %d MB，用时 %s", i+1, len(c.Tables), t.Def.FQN(), pack.read.Load()>>20, time.Since(started).Round(time.Second))
			}
		})
		if err != nil {
			return nil, fmt.Errorf("%s 快照读取失败：%w", t.Def.FQN(), err)
		}
		// The count is taken by the database in one statement, independently of how
		// the rows were divided. A gap or an overlap between parts shows up here.
		if count != sum.Count {
			return nil, fmt.Errorf("%s 历史快照为 %d 行，实际读取 %d 行", t.Def.FQN(), count, sum.Count)
		}
		if err = pack.write(frame{End: &sum}); err != nil {
			return nil, err
		}
		totals = append(totals, sum)
		if took := time.Since(began); divided {
			mb := float64(pack.read.Load()-before) / (1 << 20)
			report.note("%s 用 %d 条连接读完：%d 行、%.0f MB，用时 %s，每秒 %.0f MB", t.Def.FQN(), len(parts), count, mb, took.Round(100*time.Millisecond), mb/max(took.Seconds(), 0.001))
		}
	}
	after, err := src.catalog(ctx, scopes)
	if err != nil {
		return nil, err
	}
	if !sameLayout(c, after) {
		return nil, errors.New("备份期间业务库或表发生 DDL 变化，重新执行全量备份")
	}
	return totals, pack.write(seal(h, totals))
}

// SHOW CREATE can quote text containing parentheses or a literal AUTO_INCREMENT
// inside column and table comments. Only a top-level option after the columns
// can supply a counter. Group 1 contains its decimal value.
var ddlTokens = regexp.MustCompile(`(?is)'(?:''|\\.|[^'\\])*'|"(?:""|\\.|[^"\\])*"|` + "`(?:``|[^`])*`" + `|/\*.*?\*/|[()]|\bAUTO_INCREMENT\b(?:\s*=\s*([0-9]+)\b)?|\bREPLICA_NUM\b(?:\s*=\s*([0-9]+)\b)?`)

func autoIncrement(ddl string) (column bool, option []int) {
	depth, afterColumns := 0, false
	for _, loc := range ddlTokens.FindAllStringSubmatchIndex(ddl, -1) {
		switch ddl[loc[0]] {
		case '(':
			depth++
		case ')':
			depth--
			afterColumns = afterColumns || depth == 0
		case 'A', 'a':
			if !afterColumns && depth == 1 && loc[2] < 0 {
				column = true
			}
			if afterColumns && depth == 0 && loc[2] >= 0 {
				return column, loc
			}
		}
	}
	return column, nil
}

func stableDDL(s string) string {
	if _, loc := autoIncrement(s); loc != nil {
		return s[:loc[0]] + "AUTO_INCREMENT=<next>" + s[loc[1]:]
	}
	return s
}

// nextValue reads the next auto-increment value from a table definition. On CE 4.2
// information_schema.TABLES.AUTO_INCREMENT is NULL for every table, so the
// definition is the only place the value can be read.
func nextValue(ddl string) uint64 {
	_, loc := autoIncrement(ddl)
	if loc == nil {
		return 0
	}
	n, err := strconv.ParseUint(ddl[loc[2]:loc[3]], 10, 64)
	if err != nil {
		return 0
	}
	return n
}
func sameLayout(a, b Catalog) bool {
	if !reflect.DeepEqual(a.Schemas, b.Schemas) || len(a.Tables) != len(b.Tables) {
		return false
	}
	for i, t := range a.Tables {
		u := b.Tables[i]
		t.Next, u.Next = 0, 0
		t.DDL, u.DDL = stableDDL(t.DDL), stableDDL(u.DDL)
		if !reflect.DeepEqual(t, u) {
			return false
		}
	}
	return true
}
func sortSchemas(s []Schema) { sort.Slice(s, func(i, j int) bool { return s[i].Name < s[j].Name }) }
