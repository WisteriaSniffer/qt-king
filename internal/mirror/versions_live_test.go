//go:build live

package mirror

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
)

type trialEndpoint struct {
	side    config.Side
	tenant  string
	dbID    string
	tables  map[string]bool // object IDs created by this run, including renamed tables
	indexes map[string]bool // secondary indexes created on the test's own tables
}

func trialScalar(ctx context.Context, s db.DB, q string) (string, error) {
	rows, err := s.Query(ctx, q)
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] == nil {
		return "", fmt.Errorf("%s: expected one non-null value", s.Label())
	}
	return *rows[0][0], nil
}

func trialTenant(ctx context.Context, s db.Session, side config.Side) (string, error) {
	if _, err := db.Verified(ctx, s, side); err != nil {
		return "", err
	}
	return trialScalar(ctx, s, "SELECT CONCAT(TENANT_ID, '/', CREATE_TIME) FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER'")
}

// Only drop a schema created by this invocation. Reconnect and compare the
// physical tenant, database ID and full object inventory before cleanup.
func (e *trialEndpoint) cleanup(schema string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := db.Open(ctx, e.side, db.Options{Init: SessionInit})
	if err != nil {
		return err
	}
	defer s.Close()
	id, err := trialTenant(ctx, s, e.side)
	if err != nil {
		return err
	}
	if id == "" || id != e.tenant || e.dbID == "" {
		return fmt.Errorf("cannot confirm ownership of %s", schema)
	}
	rows, err := s.Query(ctx, "SELECT OBJECT_TYPE, OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OWNER = ?", schema)
	if err != nil {
		return err
	}
	dbSeen := false
	for _, r := range rows {
		if len(r) == 2 && db.Str(r[0]) == "TABLE" && e.tables[db.Str(r[1])] {
			continue
		}
		if len(r) == 2 && db.Str(r[0]) == "INDEX" && e.indexes[db.Str(r[1])] {
			continue
		}
		if len(r) == 2 && db.Str(r[0]) == "DATABASE" && db.Str(r[1]) == e.dbID && !dbSeen {
			dbSeen = true
			continue
		}
		return fmt.Errorf("unrecognized object in %s; inspect before cleanup", schema)
	}
	if !dbSeen {
		return fmt.Errorf("database ID missing for %s", schema)
	}
	if err := s.Exec(ctx, "DROP DATABASE "+db.Ident(schema)); err != nil {
		return err
	}
	n, err := trialScalar(ctx, s, "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = "+db.Quote(schema))
	if err == nil && n != "0" {
		return fmt.Errorf("schema %s still visible after cleanup", schema)
	}
	return err
}

// This test issues DDL/DML. It requires both the live build tag and an explicit
// profile; a normal test run, even on a management host, never creates fixtures.
func TestLiveRowVersionWrites(t *testing.T) {
	home := os.Getenv("QT_KING_ROW_VERSION_TRIAL_HOME")
	if home == "" {
		t.Skip("set QT_KING_ROW_VERSION_TRIAL_HOME only for an authorized schema-write trial")
	}
	cfg, err := config.Load(home)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(home, "diagnostics", "row-versions", "disabled.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("check the existing row-version miss record before starting another trial (stat: %v)", err)
	}
	schema := "qtk_scn_" + strings.ToLower(rand.Text()[:20])
	if slices.ContainsFunc(cfg.Schemas, func(n string) bool { return strings.EqualFold(n, schema) }) {
		t.Fatal("trial name overlaps configured schemas")
	}
	dir := filepath.Join(home, "diagnostics", "row-version-trials", schema)
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Logf("trial=%s evidence=%s", schema, dir)
	ctx := t.Context()
	var ends [2]trialEndpoint
	var stores [2]SQLStore
	scope := Scope{Schemas: []string{schema}}
	for i, side := range []config.Side{cfg.CE, cfg.EE} {
		s, err := db.Open(ctx, side, db.Options{Init: SessionInit})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		tenant, err := trialTenant(ctx, s, side)
		if err != nil || tenant == "" {
			t.Fatalf("%s tenant identity: %v", side.Label, err)
		}
		stores[i] = SQLStore{S: s}
		ends[i] = trialEndpoint{side: side, tenant: tenant, tables: make(map[string]bool)}
		key := strings.Join([]string{side.Addr(), side.Cluster, side.Tenant, side.Version, tenant}, "/")
		if i == 0 {
			scope.CE = key
		} else {
			scope.EE = key
		}
	}
	table := db.Ident(schema) + "." + db.Ident("events")
	archive := db.Ident(schema) + "." + db.Ident("events_archive")
	exec := func(i int, statement string) {
		t.Helper()
		if err := stores[i].S.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", ends[i].side.Label, err)
		}
	}
	entry := func(i int, name string) *Entry {
		t.Helper()
		entries, err := stores[i].Catalog(ctx, []string{schema})
		if err != nil {
			t.Fatal(err)
		}
		e := index(entries)[schema+"."+name]
		if e == nil || e.ID == "" || e.Table == nil {
			t.Fatalf("%s missing %s or its identity", ends[i].side.Label, name)
		}
		return e
	}
	const columns = " (id BIGINT PRIMARY KEY, payload LONGBLOB, doc JSON)"
	for i := range ends {
		exec(i, "CREATE DATABASE "+db.Ident(schema)+" DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
		t.Cleanup(func() {
			if err := ends[i].cleanup(schema); err != nil {
				t.Errorf("cleanup %s %s: %v", ends[i].side.Label, schema, err)
			} else {
				t.Logf("%s removed %s", ends[i].side.Label, schema)
			}
		})
		ends[i].dbID, err = trialScalar(ctx, stores[i].S, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='DATABASE' AND OWNER="+db.Quote(schema))
		if err != nil || ends[i].dbID == "" {
			t.Fatalf("new database identity: %v", err)
		}
		exec(i, "CREATE TABLE "+table+columns)
		ends[i].tables[entry(i, "events").ID] = true
		exec(i, "INSERT INTO "+table+" VALUES (10, REPEAT('a',262144), JSON_OBJECT('mark','AA','witness',REPEAT('w',64),'padding',REPEAT('x',262144))), (20,'old',NULL)")
	}
	bind := func() {
		t.Helper()
		ce, ee := entry(0, "events"), entry(1, "events")
		if ce.Fingerprint == "" || ce.Fingerprint != ee.Fingerprint {
			t.Fatal("fixture definitions differ")
		}
		upper := "100"
		st := TableState{Schema: schema, Name: "events", SourceID: ce.ID, ReplicaID: ee.ID, Fingerprint: ce.Fingerprint, Chunks: []Chunk{{Hi: &upper}, {}}}
		if err := saveTable(dir, &st); err != nil {
			t.Fatal(err)
		}
		st.SourceID, st.ReplicaID = st.ReplicaID, st.SourceID
		if err := saveTable(filepath.Join(dir, "reverse"), &st); err != nil {
			t.Fatal(err)
		}
	}
	// Read each direction with the same entry point, real SQL and durable miss
	// latch as ordinary observations. Keep every before/after sample for audit.
	startRows, movedRows, lastRows := [2]int64{2, 0}, [2]int64{1, 1}, [2]int64{1, 0}
	wantRows := [2][2]int64{startRows, startRows}
	read := func(step string, writer int, changed [2]bool, baseline bool, equal [2]bool) {
		t.Helper()
		for _, reverse := range []bool{false, true} {
			direction := "ce-to-ee"
			if reverse {
				direction = "ee-to-ce"
			}
			for b := range changed {
				r, err := observeVersions(ctx, home, dir, scope, reverse, stores, schema+".events", b+1, true)
				if err != nil {
					t.Fatalf("%s %s block %d: %v", step, direction, b+1, err)
				}
				var want [2]bool
				if writer >= 0 {
					want[writer] = changed[b]
				}
				if r.Baseline != baseline || r.Equal != equal[b] || r.ContentChanged != want || r.Rows != [2]int64{wantRows[0][b], wantRows[1][b]} || r.FastAgrees != [2]bool{true, true} ||
					(!baseline && (r.PredictedUnchanged != [2]bool{!want[0], !want[1]} || r.HistoryChanged != want || r.HistoryUnchanged != [2]bool{!want[0], !want[1]})) {
					t.Fatalf("%s %s block %d: unexpected observation %+v, wanted changed=%v equal=%t baseline=%t", step, direction, b+1, r, want, equal[b], baseline)
				}
				name := fmt.Sprintf("%s-history-%s.events-%d.json", direction, schema, b+1)
				var record versionReading
				found, err := readJSON(filepath.Join(home, "diagnostics", "row-versions", name), &record)
				if !found || err != nil {
					t.Fatalf("%s: missing evidence: %v", name, err)
				}
				if err := writeJSON(filepath.Join(dir, step, name), record); err != nil {
					t.Fatal(err)
				}
				t.Logf("%s %s block=%d rows=%v predictedUnchanged=%v changed=%v equal=%t", step, direction, b+1, r.Rows, r.PredictedUnchanged, r.ContentChanged, r.Equal)
			}
		}
	}
	same := [2]bool{true, true}
	low := [2]bool{true, false}
	bind()
	read("initial", -1, [2]bool{}, true, same)
	read("stable", -1, [2]bool{}, false, same)
	both := func(step string, first int, changed [2]bool, rows [2]int64, apply func(int)) {
		t.Helper()
		apply(first)
		wantRows[first] = rows
		read(step+"-"+ends[first].side.Label, first, changed, false, [2]bool{!changed[0], !changed[1]})
		apply(1 - first)
		wantRows[1-first] = rows
		read(step+"-"+ends[1-first].side.Label, 1-first, changed, false, same)
	}
	both("blob-byte", 0, low, startRows, func(i int) {
		exec(i, "UPDATE "+table+" SET payload=CONCAT(SUBSTRING(payload,1,131072),'b',SUBSTRING(payload,131074)) WHERE id=10")
		got, err := trialScalar(ctx, stores[i].S, "SELECT CONCAT(OCTET_LENGTH(payload),'/',HEX(SUBSTRING(payload,131072,3))) FROM "+table+" WHERE id=10")
		if err != nil || got != "262144/616261" {
			t.Fatalf("BLOB readback=%q: %v", got, err)
		}
	})
	both("delete-insert", 1, low, startRows, func(i int) {
		exec(i, "START TRANSACTION")
		committed := false
		defer func() {
			if !committed {
				rollback, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := stores[i].S.Exec(rollback, "ROLLBACK"); err != nil {
					t.Errorf("rollback %s: %v", ends[i].side.Label, err)
				}
			}
		}()
		exec(i, "DELETE FROM "+table+" WHERE id=20")
		exec(i, "INSERT INTO "+table+" VALUES (21,'new',NULL)")
		exec(i, "COMMIT")
		committed = true
	})
	both("move-key", 0, same, movedRows, func(i int) { exec(i, "UPDATE "+table+" SET id=121 WHERE id=21") })
	both("empty-again", 1, [2]bool{false, true}, lastRows, func(i int) { exec(i, "DELETE FROM "+table+" WHERE id=121") })
	// New and old tables have the same name, definition and content across
	// the rotation. Only binding their object IDs can invalidate the old block.
	for i := range ends {
		old := entry(i, "events")
		exec(i, "RENAME TABLE "+table+" TO "+archive)
		if entry(i, "events_archive").ID != old.ID {
			t.Fatal("rename lost original identity")
		}
		exec(i, "CREATE TABLE "+table+columns)
		newTable := entry(i, "events")
		ends[i].tables[newTable.ID] = true
		if newTable.ID == old.ID || newTable.Fingerprint != old.Fingerprint {
			t.Fatal("could not distinguish the rebuilt table by object ID")
		}
		exec(i, "INSERT INTO "+table+" SELECT * FROM "+archive)
	}
	if _, err := observeVersions(ctx, home, dir, scope, false, stores, schema+".events", 1, true); err == nil || !strings.Contains(err.Error(), "表对象") {
		t.Fatalf("obsolete table state accepted: %v", err)
	}
	bind()
	read("recreated", -1, [2]bool{}, true, same)
	read("recreated-stable", -1, [2]bool{}, false, same)
	// Test the MySQL JSON partial-update path separately from the SQL BLOB
	// assignment. A shorter field must leave reusable storage first. Retaining
	// that space across the equal-length overwrite rules out a full rebuild.
	type partialEvidence struct {
		Mode             string
		FreeBefore       int
		FreeAfter        int
		EqualLengthBytes string
		StorageConfirmed bool
	}
	var partial [2]partialEvidence
	free := func(i int) int {
		t.Helper()
		v, err := trialScalar(ctx, stores[i].S, "SELECT JSON_STORAGE_FREE(doc) FROM "+table+" WHERE id=10")
		if n := db.ErrorNumber(err); n == 1305 || n == 1235 {
			return -1 // function absent or unsupported on this edition
		}
		if err != nil {
			t.Fatal(err)
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			t.Fatalf("invalid JSON_STORAGE_FREE %q", v)
		}
		return n
	}
	for i := range ends {
		for _, mode := range []string{"partial_json", "partial_lob"} {
			err := stores[i].S.Exec(ctx, "SET SESSION log_row_value_options = "+db.Quote(mode))
			switch db.ErrorNumber(err) {
			case 5855, 1231, 1235: // value rejected by this server
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := trialScalar(ctx, stores[i].S, "SELECT @@session.log_row_value_options")
			if err != nil || !strings.EqualFold(got, mode) {
				t.Fatalf("%s session option %q: %v", ends[i].side.Label, got, err)
			}
			partial[i].Mode = mode
			break
		}
		t.Logf("%s partial-update session mode=%q", ends[i].side.Label, partial[i].Mode)
		if free(i) > 0 {
			t.Fatal("could not establish fresh JSON storage")
		}
	}
	both("json-shorten", 1, low, lastRows, func(i int) {
		exec(i, "UPDATE "+table+" SET doc=JSON_REPLACE(doc,'$.witness','w') WHERE id=10")
		partial[i].FreeBefore = free(i)
	})
	both("json-equal-length", 0, low, lastRows, func(i int) {
		before, err := trialScalar(ctx, stores[i].S, "SELECT OCTET_LENGTH(CAST(doc AS CHAR)) FROM "+table+" WHERE id=10")
		if err != nil {
			t.Fatal(err)
		}
		exec(i, "UPDATE "+table+" SET doc=JSON_REPLACE(doc,'$.mark','BB') WHERE id=10")
		got, err := trialScalar(ctx, stores[i].S, "SELECT CONCAT(OCTET_LENGTH(CAST(doc AS CHAR)),'/',JSON_UNQUOTE(JSON_EXTRACT(doc,'$.mark'))) FROM "+table+" WHERE id=10")
		if err != nil || got != before+"/BB" {
			t.Fatalf("JSON readback=%q expected length=%s: %v", got, before, err)
		}
		p := &partial[i]
		p.FreeAfter, p.EqualLengthBytes = free(i), before
		p.StorageConfirmed = p.Mode != "" && p.FreeBefore > 0 && p.FreeAfter == p.FreeBefore
		t.Logf("%s JSON bytes=%s storage_free before=%d after=%d", ends[i].side.Label, before, p.FreeBefore, p.FreeAfter)
		if !p.StorageConfirmed {
			t.Errorf("%s: equal-length SQL update ran, physical partial JSON update unconfirmed", ends[i].side.Label)
		}
	})
	if err := writeJSON(filepath.Join(dir, "partial-updates.json"), partial); err != nil {
		t.Fatal(err)
	}
	t.Run("mirror_same_name_replacement", func(t *testing.T) {
		checkLiveReplacement(t, home, dir, schema, scope, ends, stores)
	})
}

// Exercise the real mirror worker against one added table in the same two
// private test schemas. Each worker connection rechecks the physical owner.
func checkLiveReplacement(t *testing.T, home, dir, schema string, scope Scope, ends [2]trialEndpoint, stores [2]SQLStore) {
	ctx := t.Context()
	name := db.Ident(schema) + "." + db.Ident("mirror_keys")
	sql := func(i int, statement string) {
		t.Helper()
		if err := stores[i].S.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	create := func(i int, replace bool) {
		t.Helper()
		if replace {
			id, err := trialScalar(ctx, stores[i].S, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER="+db.Quote(schema)+" AND OBJECT_NAME='mirror_keys'")
			if err != nil || !ends[i].tables[id] {
				t.Fatal("unrecognized object before replacement", err)
			}
			sql(i, "DROP TABLE "+name)
		}
		sql(i, "CREATE TABLE "+name+" (id INT PRIMARY KEY, v BLOB)")
		id, err := trialScalar(ctx, stores[i].S, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER="+db.Quote(schema)+" AND OBJECT_NAME='mirror_keys'")
		if err != nil || ends[i].tables[id] {
			t.Fatal("missing fresh table identity", err)
		}
		ends[i].tables[id] = true
	}
	rows := "INSERT INTO " + name + " VALUES (1,'one'),(2,'two')"
	for i := range ends {
		create(i, false)
		sql(i, rows)
	}
	open := func(ctx context.Context, i int) (Store, error) {
		s, err := db.Open(ctx, ends[i].side, db.Options{Init: SessionInit})
		if err != nil {
			return nil, err
		}
		key, err := trialTenant(ctx, s, ends[i].side)
		if err == nil && key == ends[i].tenant {
			var id string
			id, err = trialScalar(ctx, s, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='DATABASE' AND OWNER="+db.Quote(schema))
			if err == nil && id == ends[i].dbID {
				return SQLStore{S: s}, nil
			}
		}
		s.Close()
		return nil, errors.Join(errors.New("cannot prove trial database ownership"), err)
	}
	engine := func(reverse bool) *Engine {
		source := 0
		if reverse {
			source = 1
		}
		return &Engine{Home: filepath.Join(dir, fmt.Sprintf("mirror-%d", source)), VersionHome: home, Scope: scope, Reverse: reverse, Workers: 1, ChunkRows: 100, Interval: time.Minute,
			Open: func(ctx context.Context) (Store, Store, error) {
				src, err := open(ctx, source)
				if err != nil {
					return nil, nil, err
				}
				dst, err := open(ctx, 1-source)
				if err != nil {
					src.Close()
				}
				return src, dst, err
			}}
	}
	forward, reverse := engine(false), engine(true)
	mustOK(t, runOn(t, forward, Final))
	create(1, true)
	// The source side of an online round reads one second in the past.
	time.Sleep(1100 * time.Millisecond)
	r := runOn(t, forward, Incremental)
	mustOK(t, r)
	if r.RowsWritten != 2 {
		t.Fatalf("forward replacement did not reload the two source rows: %+v", r)
	}
	mustOK(t, runOn(t, reverse, Final))
	for i, step := range []struct {
		e     *Engine
		value string
	}{{forward, "ONE"}, {reverse, "uno"}} {
		if i == 1 {
			// Reestablish a common baseline after the deliberate forward repair.
			mustOK(t, runOn(t, reverse, Final))
		}
		sql(i, "UPDATE "+name+" SET v="+db.Quote(step.value)+" WHERE id=1")
		time.Sleep(1100 * time.Millisecond)
		r := runOn(t, step.e, Incremental)
		mustOK(t, r)
		got, err := trialScalar(ctx, stores[1-i].S, "SELECT v FROM "+name+" WHERE id=1")
		if err != nil || got != step.value || r.VersionChanges != 1 || r.RowsWritten != 1 {
			t.Fatalf("equal-length BLOB was not mirrored in this incremental round: %+v, value=%q, err=%v", r, got, err)
		}
		t.Logf("direction reverse=%t: same-length BLOB propagated in the due incremental round, JSON fallback blocks=%d", step.e.Reverse, r.VersionFallback)
	}
	create(0, true)
	sql(0, "INSERT INTO "+name+" VALUES (1,'uno'),(2,'two')")
	sql(1, "DELETE FROM "+name+" WHERE id=2")
	for range 2 {
		r := runOn(t, reverse, Final)
		v, err := trialScalar(ctx, stores[0].S, "SELECT v FROM "+name+" WHERE id=2")
		if r.OK || r.Foreign != 1 || r.RowsDeleted != 0 || err != nil || v != "two" {
			t.Fatalf("new CE object was not protected: %+v, row readback=%q, err=%v", r, v, err)
		}
	}
	t.Log("forward reloaded both rows; reverse and a retry preserved the replacement CE row")
}
