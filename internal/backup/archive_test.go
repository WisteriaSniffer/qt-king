package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

var testID = db.Identity{OBVersion: "4.2", Edition: "OceanBase_CE", Tenant: "source"}
var names = []string{"a", "empty_db"}

type memory struct {
	journal *memoryLedger
	Catalog
	data                 map[string][][][]byte
	defs                 Catalog
	reverse, fail, drift bool
	readSCN              []int64
	writes, scans        int
	// unreadable reports auto-increment tables without a counter; stuck ignores ALTER.
	unreadable, stuck bool
	raised            []string
	issued            uint64 // the counter as read after the snapshot, when it is ahead of the definition
	// split divides every table into this many parts read at the same time. overlap
	// makes two parts return the same row; broken makes the last part fail.
	split           int
	overlap, broken bool
	mu              sync.Mutex
	together        int // the largest number of parts that were being read at once
	reading         int
}

func fixture() *memory {
	c := Catalog{Schemas: []Schema{{"a", "CREATE DATABASE `a` DEFAULT CHARACTER SET utf8mb4", "1"}, {"empty_db", "CREATE DATABASE `empty_db` DEFAULT CHARACTER SET utf8mb4", "2"}}}
	t := Table{Def: mirror.Table{Schema: "a", Name: "audit", Key: -1, Columns: []mirror.Column{{Name: "msg", Type: "blob", Kind: mirror.BlobLOB}}}, DDL: "CREATE TABLE `a`.`audit` (\n`msg` BLOB\n)", ObjectStamp: "11/v1", Fingerprint: "f1"}
	c.Tables = []Table{t}
	return &memory{Catalog: c, defs: c, data: map[string][][][]byte{t.Def.FQN(): {{nil}, {[]byte{}}, {[]byte{0, 255}}, {bytes.Repeat([]byte("a"), 75000)}}}}
}
func (m *memory) catalog(context.Context, []string) (Catalog, error) {
	m.scans++
	if m.drift && m.scans > 1 {
		c := m.Catalog
		c.Tables = slices.Clone(c.Tables)
		c.Tables[0].ObjectStamp = "replaced"
		return c, nil
	}
	return m.Catalog, nil
}
func (m *memory) snapshot(context.Context) (int64, error) { return 1234, nil }

// The callback gets memory that is overwritten afterwards, as the driver does.
func volatile(row [][]byte, fn func([][]byte) error) error {
	scratch := make([][]byte, len(row))
	for i, v := range row {
		if v != nil {
			scratch[i] = append(make([]byte, 0, len(v)), v...)
		}
	}
	err := fn(scratch)
	for _, v := range scratch {
		for i := range v {
			v[i] = '!'
		}
	}
	return err
}

func (m *memory) streams(_ context.Context, t *mirror.Table, scn int64, _ uint64) ([]stream, error) {
	all := m.data[t.FQN()]
	if m.split < 2 || len(all) < m.split {
		return nil, nil
	}
	var out []stream
	for i := range m.split {
		lo, hi := i*len(all)/m.split, (i+1)*len(all)/m.split
		if m.overlap && i > 0 {
			lo--
		}
		last := i == m.split-1
		out = append(out, func(ctx context.Context, fn func([][]byte) error) error {
			m.mu.Lock()
			m.readSCN = append(m.readSCN, scn)
			m.reading++
			m.together = max(m.together, m.reading)
			m.mu.Unlock()
			defer func() { m.mu.Lock(); m.reading--; m.mu.Unlock() }()
			for n, r := range all[lo:hi] {
				if err := ctx.Err(); err != nil {
					return err
				}
				if m.broken && last && n == (hi-lo)/2 {
					return errors.New("connection lost")
				}
				if err := volatile(r, fn); err != nil {
					return err
				}
				runtime.Gosched()
			}
			return nil
		})
	}
	return out, nil
}
func (m *memory) rows(_ context.Context, t *mirror.Table, scn int64, fn func([][]byte) error) error {
	m.mu.Lock()
	m.readSCN = append(m.readSCN, scn)
	m.mu.Unlock()
	rows := slices.Clone(m.data[t.FQN()])
	if m.reverse {
		slices.Reverse(rows)
	}
	for _, r := range rows {
		if err := volatile(r, fn); err != nil {
			return err
		}
	}
	return nil
}
func (m *memory) exec(_ context.Context, sql string) error {
	m.writes++
	for _, s := range m.defs.Schemas {
		if s.DDL == sql {
			m.Schemas = append(m.Schemas, s)
			return nil
		}
	}
	for _, t := range m.defs.Tables {
		if t.DDL == sql {
			t.ObjectStamp = "restored"
			// A new table starts from the counter written in its definition.
			t.Next = nextValue(t.DDL)
			m.Tables = append(m.Tables, t)
			return nil
		}
	}
	for i, t := range m.Tables {
		if prefix := "ALTER TABLE " + t.Def.FQN() + " AUTO_INCREMENT = "; strings.HasPrefix(sql, prefix) {
			m.raised = append(m.raised, sql)
			if !m.stuck {
				m.Tables[i].Next, _ = strconv.ParseUint(strings.TrimPrefix(sql, prefix), 10, 64)
			}
			return nil
		}
	}
	return errors.New("unexpected ddl")
}
func (m *memory) load(_ context.Context, t *mirror.Table, read func(func([][]byte) error) (signature, error)) (signature, error) {
	m.writes++
	var rows [][][]byte
	sum, err := read(func(r [][]byte) error { rows = append(rows, r); return nil })
	if m.fail {
		return sum, errors.New("lost transaction")
	}
	if err == nil {
		m.data[t.FQN()] = rows
	}
	return sum, err
}
func empty(c Catalog) *memory { return &memory{defs: c, data: map[string][][][]byte{}, reverse: true} }
func restore(ctx context.Context, d target, id db.Identity, route string, scopes []string, path, home string, execute, resume bool, logf func(string, ...any)) (Summary, error) {
	g := targetGuard{pending: filepath.Join(home, "state", "restore.pending")}
	return g.restore(ctx, d, id, route, scopes, path, home, RestoreOptions{Execute: execute, Resume: resume, Logf: logf})
}
func TestArchiveAndRestore(t *testing.T) {
	ctx := context.Background()
	src := fixture()
	home := t.TempDir()
	path := filepath.Join(home, "ce.qtb")
	before, err := create(ctx, src, testID, names, path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	if info.Mode().Perm() != 0600 || before.Rows != 4 || before.Schemas != 2 || !slices.Equal(src.readSCN, []int64{1234}) {
		t.Fatal(info, before, src.readSCN)
	}
	if _, err = create(ctx, src, testID, names, path, Options{}); err == nil {
		t.Fatal("overwrote existing file")
	}
	if _, err = Verify(ctx, path, []string{"a"}); err == nil {
		t.Fatal("accepted narrower scope")
	}
	dest := empty(src.Catalog)
	run := func(execute, resume bool) (Summary, error) {
		return restore(ctx, dest, testID, "dr", names, path, home, execute, resume, nil)
	}
	if _, err = run(false, false); err != nil || dest.writes != 0 {
		t.Fatal(err)
	}
	dest.fail = true
	if _, err = run(true, false); err == nil || len(dest.data) != 0 {
		t.Fatal("failed table transaction became visible")
	}
	if _, err = run(true, false); err == nil {
		t.Fatal("fresh restore adopted existing schemas")
	}
	dest.fail = false
	if before.Bytes != 75002 || before.ArchiveBytes <= 0 || before.ReadElapsed <= 0 || before.Elapsed < before.ReadElapsed {
		t.Fatal("backup did not measure what it read", before)
	}
	before.Bytes, before.ArchiveBytes, before.ReadElapsed, before.Elapsed = 0, 0, 0, 0
	after, err := run(true, true)
	if err != nil || before != after {
		t.Fatal(after, err)
	}
	writes := dest.writes
	if _, err = run(true, true); err != nil || dest.writes != writes {
		t.Fatal("idempotent retry", err)
	}
	dest.data[src.Tables[0].Def.FQN()][0] = [][]byte{[]byte{}}
	if _, err = run(true, true); err == nil || dest.writes != writes {
		t.Fatal("overwrote changed data")
	}
}
func TestArchiveRejectsIncompleteOrDamagedInput(t *testing.T) {
	ctx := context.Background()
	src := fixture()
	dir := t.TempDir()
	p := filepath.Join(dir, "a")
	if _, err := create(ctx, src, testID, []string{"a", "missing"}, p, Options{}); err == nil {
		t.Fatal("missing table scope")
	}
	src.scans = 0
	src.drift = true
	if _, err := create(ctx, src, testID, names, p, Options{}); err == nil {
		t.Fatal("DDL drift not detected")
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("incomplete backup published")
	}
	src = fixture()
	if _, err := create(ctx, src, testID, names, p, Options{}); err != nil {
		t.Fatal(err)
	}
	dest := empty(src.Catalog)
	id := testID
	id.Edition = "OceanBase"
	if _, err := restore(ctx, dest, id, "ee", names, p, dir, true, false, nil); err == nil || dest.writes != 0 {
		t.Fatal("wrote to EE")
	}
	b, _ := os.ReadFile(p)
	os.WriteFile(p, b[:len(b)-4], 0600)
	if _, err := restore(ctx, dest, testID, "dr", names, p, dir, true, false, nil); err == nil || dest.writes != 0 {
		t.Fatal("created schemas before archive verification")
	}
}
func TestBackupDetectsUnsupportedColumns(t *testing.T) {
	h := Header{format, testID, 100, fixture().Catalog}
	h.Tables[0].Def.Columns[0].Type = "point"
	if err := checkHeader(h, names); err == nil || !strings.Contains(err.Error(), "列") {
		t.Fatal(err)
	}
}

// Only tables with an auto-increment column are listed, as the database layer does.
func (m *memory) counters(context.Context, []string) (map[string]uint64, error) {
	v := map[string]uint64{}
	for _, t := range m.Tables {
		if strings.Contains(t.DDL, "AUTO_INCREMENT,") {
			v[t.Def.FQN()] = max(t.Next, m.issued)
			if m.unreadable {
				v[t.Def.FQN()] = 0
			}
		}
	}
	return v, nil
}

// sequenced is a source whose table has issued IDs up to 1600 by the time of the
// snapshot, while the definition that was read first still says 1500.
func sequenced() *memory {
	m := fixture()
	t := Table{Def: mirror.Table{Schema: "a", Name: "seq", Key: 0, Columns: []mirror.Column{{Name: "id", Type: "bigint", Kind: mirror.Number}}},
		DDL:         "CREATE TABLE `a`.`seq` (\n`id` bigint(20) NOT NULL AUTO_INCREMENT,\nPRIMARY KEY (`id`)\n) AUTO_INCREMENT = 1500 AUTO_INCREMENT_MODE = 'ORDER' DEFAULT CHARSET = utf8mb4",
		ObjectStamp: "12/v1", Fingerprint: "f2", Next: 1500}
	m.issued = 1601
	m.Tables = append(m.Tables, t)
	m.defs = m.Catalog
	m.data[t.Def.FQN()] = [][][]byte{{[]byte("7")}, {[]byte("1499")}}
	return m
}

func TestNextValueReadsTheTableOption(t *testing.T) {
	// The option list is the one CE 4.2.0.0 prints.
	const options = " AUTO_INCREMENT_MODE = 'ORDER' DEFAULT CHARSET = utf8mb4 ROW_FORMAT = DYNAMIC COMPRESSION = 'zstd_1.3.8' REPLICA_NUM = 3 BLOCK_SIZE = 16384 USE_BLOOM_FILTER = FALSE TABLET_SIZE = 134217728 PCTFREE = 0"
	columns := "CREATE TABLE `a`.`t` (\n  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT 'was AUTO_INCREMENT = 5',\n  PRIMARY KEY (`id`)\n)"
	for ddl, want := range map[string]uint64{
		columns + " AUTO_INCREMENT = 1000001" + options:                         1000001,
		columns + " AUTO_INCREMENT = 1" + options:                               1,
		columns + " AUTO_INCREMENT=42" + options:                                42,
		columns + options:                                                       0,
		columns + " COMMENT='AUTO_INCREMENT = 17'":                              0,
		columns + " COMMENT='it''s AUTO_INCREMENT = 6' AUTO_INCREMENT=73":       73,
		columns + " AUTO_INCREMENT=44 PARTITION BY HASH(id) (\nPARTITION p0\n)": 44,
		"CREATE TABLE `a`.`t` (`id` int)":                                       0,
	} {
		if got := nextValue(ddl); got != want {
			t.Fatalf("%d, want %d: %s", got, want, ddl)
		}
	}
	if stableDDL(columns+" AUTO_INCREMENT = 7"+options) != stableDDL(columns+" AUTO_INCREMENT = 9"+options) {
		t.Fatal("the counter alone changed the layout")
	}
	if stableDDL(columns+" COMMENT='AUTO_INCREMENT = 4'") == stableDDL(columns+" COMMENT='AUTO_INCREMENT = 8'") {
		t.Fatal("a table comment was treated as the allocation counter")
	}
}

type missingCounterEntry struct{ *memory }

func (missingCounterEntry) counters(context.Context, []string) (map[string]uint64, error) {
	return map[string]uint64{}, nil
}

func TestAutoColumnOmittedFromFreshCountersStopsBackup(t *testing.T) {
	src := sequenced()
	src.Tables[1].Next = 0
	src.Tables[1].DDL = strings.Replace(src.Tables[1].DDL, " AUTO_INCREMENT = 1500", "", 1)
	delete(src.data, src.Tables[1].Def.FQN())
	if _, err := create(context.Background(), missingCounterEntry{src}, testID, names, filepath.Join(t.TempDir(), "ce.qtb"), Options{}); err == nil {
		t.Fatal("missing metadata passed as a table without an auto-increment column")
	}
}

func TestLegacyArchivesKeepDataAndDiscloseUnknownCounterHistory(t *testing.T) {
	ctx, dir, src := context.Background(), t.TempDir(), sequenced()
	path := filepath.Join(dir, "legacy.qtb")
	h := Header{legacyFormat, testID, 1234, src.Catalog}
	var b bytes.Buffer
	p := newPacker(ctx, &b, 1)
	_, err := write(p, src, h, names, &progress{}, time.Now())
	p.close()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := Verify(ctx, path, names)
	if err != nil || !got.LegacyCounters || got.Rows != 6 {
		t.Fatal(got, err)
	}
	var log strings.Builder
	logf := func(format string, args ...any) { fmt.Fprintf(&log, format, args...) }
	dest := empty(src.Catalog)
	if _, err = restore(ctx, dest, testID, "dr", names, path, dir, true, false, logf); err != nil || !strings.Contains(log.String(), LegacyCounterWarning) {
		t.Fatal("legacy restore did not explain its counter guarantee", err, log.String())
	}
}

func TestBackupKeepsTheCounterReadAfterTheSnapshot(t *testing.T) {
	ctx := context.Background()
	src := sequenced()
	home := t.TempDir()
	path := filepath.Join(home, "ce.qtb")
	if _, err := create(ctx, src, testID, names, path, Options{}); err != nil {
		t.Fatal(err)
	}
	// The target creates the table from the archived definition, which says 1500.
	dest := empty(src.Catalog)
	if _, err := restore(ctx, dest, testID, "dr", names, path, home, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(dest.raised, []string{"ALTER TABLE `a`.`seq` AUTO_INCREMENT = 1601"}) {
		t.Fatal("restore did not raise the counter to the archived value", dest.raised)
	}
	if h, err := open(ctx, path, names); err != nil || h.h.Tables[1].Next != 1601 {
		t.Fatal("the archive kept the earlier counter", err)
	} else {
		h.close()
	}
	stuck := empty(src.Catalog)
	stuck.stuck = true
	if _, err := restore(ctx, stuck, testID, "dr", names, path, t.TempDir(), true, false, nil); err == nil || !strings.Contains(err.Error(), "自增下一值") {
		t.Fatal("accepted a target whose counter stayed below the archive", err)
	}
}

func TestBackupStopsWhenACounterCannotBeRead(t *testing.T) {
	for _, rows := range []string{"populated", "emptied after issuing IDs"} {
		for _, old := range []uint64{0, 1500} {
			src := sequenced()
			src.Tables[1].Next, src.unreadable = old, true
			if rows != "populated" {
				delete(src.data, src.Tables[1].Def.FQN())
			}
			path := filepath.Join(t.TempDir(), "ce.qtb")
			if _, err := create(context.Background(), src, testID, names, path, Options{}); err == nil || !strings.Contains(err.Error(), "快照后读不到自增下一值") {
				t.Fatal(rows, old, err)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatal("published an archive without a fresh counter")
			}
		}
	}
}

func (m *memory) count(_ context.Context, t *mirror.Table, _ int64) (uint64, error) {
	return uint64(len(m.data[t.FQN()])), nil
}

func TestStoppedPointRejectsLateWritesWithoutModifyingTheSource(t *testing.T) {
	ctx := context.Background()
	src := fixture()
	path := filepath.Join(t.TempDir(), "frozen.qtb")
	base, err := create(ctx, src, testID, names, path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := inspect(ctx, path, names, src)
	if err != nil || got.Seal != base.Seal || src.readSCN[len(src.readSCN)-1] != 0 {
		t.Fatalf("stopped archive read-back: %+v %v", got, err)
	}
	key := src.Tables[0].Def.FQN()
	src.data[key][2][0] = []byte{1, 254} // equal length, same row count, committed and disconnected
	if _, err := inspect(ctx, path, names, src); err == nil || !strings.Contains(err.Error(), "当前行数或内容") || src.writes != 0 {
		t.Fatalf("accepted a changed CE: %v", err)
	}
}

func TestRestoreReplicaLayoutChangesOnlyStorageOptions(t *testing.T) {
	h := Header{Catalog: Catalog{
		Schemas: []Schema{{Name: "a", DDL: "CREATE DATABASE `a` DEFAULT CHARACTER SET = utf8mb4 REPLICA_NUM = 3"}},
		Tables:  []Table{{DDL: "CREATE TABLE `a`.`replica_num` (`replica_num` int, v varchar(99) DEFAULT 'REPLICA_NUM = 7') COMMENT='REPLICA_NUM = 9' REPLICA_NUM = 3 /* REPLICA_NUM = 6 */"}},
	}}
	want, err := restoreLayout(h, 2)
	if err != nil || !strings.HasSuffix(want.Schemas[0].DDL, " = 2") || want.Tables[0].DDL != strings.Replace(h.Tables[0].DDL, "REPLICA_NUM = 3", "REPLICA_NUM = 2", 1) {
		t.Fatal(want, err)
	}
	if !strings.HasSuffix(h.Schemas[0].DDL, " = 3") || !strings.Contains(h.Tables[0].DDL, "REPLICA_NUM = 3") {
		t.Fatal("archive header changed")
	}
	for _, ddl := range []string{"CREATE TABLE `a`.`t` (`n` int COMMENT 'REPLICA_NUM = 3')", h.Tables[0].DDL + " REPLICA_NUM=1"} {
		h.Tables[0].DDL = ddl
		if _, err := restoreLayout(h, 2); err == nil {
			t.Fatal("accepted missing or ambiguous replica count", ddl)
		}
	}
}
