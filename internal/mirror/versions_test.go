package mirror

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"qt-king/internal/dbtest"
)

type sourceWithVersions struct {
	Store
	stats func() (versionStats, error)
}

func (s sourceWithVersions) currentVersionStats(context.Context, *Table, Range) (versionStats, error) {
	return s.stats()
}

func TestOnlineLOBVersionOnlyAddsExactChecks(t *testing.T) {
	for _, how := range []string{"same", "later version", "query failed", "disabled", "JSON"} {
		t.Run(how, func(t *testing.T) {
			w := newWorld(t)
			w.e.Workers, w.e.VerifyPeriod, w.e.VersionHome = 1, 0, w.e.Home
			def := "blob"
			if how == "JSON" {
				define(w.ce.defs, "jsondoc", -1, "id:int", "body:json")
				def = "jsondoc"
			}
			w.ce.create("app", "docs", def)
			w.ce.put("app.docs", "1", "aaaa")
			mustOK(t, w.run(Full))
			base, err := LoadTables(w.e.Home)
			if err != nil {
				t.Fatal(err)
			}
			cutoff := uint64(base["app.docs"].Chunks[0].Verified)
			reads := 0
			w.e.Open = func(context.Context) (Store, Store, error) {
				return sourceWithVersions{w.ce, func() (versionStats, error) {
					reads++
					if how == "query failed" {
						return versionStats{}, errors.New("unsupported")
					}
					if how == "later version" {
						return versionStats{Rows: 1, Max: cutoff + 1}, nil
					}
					return versionStats{Rows: 1, Max: cutoff}, nil
				}}, w.ee, nil
			}
			if how == "disabled" {
				if err := writeJSON(filepath.Join(w.e.Home, "diagnostics", "row-versions", "disabled.json"), true); err != nil {
					t.Fatal(err)
				}
			}
			if how != "same" {
				w.ce.put("app.docs", "1", "bbbb")
			}
			r := w.next(Incremental)
			mustOK(t, r)
			w.mustMatch()
			switch how {
			case "same":
				if reads != 1 || r.Light != 1 || r.Unchanged != 1 || r.VersionChanges != 0 {
					t.Fatal(r)
				}
			case "later version":
				if reads != 1 || r.Light != 1 || r.VersionChanges != 1 || r.RowsWritten != 1 {
					t.Fatal(r)
				}
			default:
				if r.VersionFallback != 1 || r.RowsWritten != 1 || ((how == "JSON" || how == "disabled") && reads != 0) {
					t.Fatal(r, reads)
				}
				if how == "query failed" && !strings.Contains(r.VersionIssue, "app.docs：unsupported") {
					t.Fatal("fallback hid the failed query", r)
				}
			}
			reads = 0
			r = w.next(Final)
			mustOK(t, r)
			if reads != 0 || r.Verified != r.Chunks || r.Light != 0 {
				t.Fatal("final did not verify every range independently", r)
			}
		})
	}
}

func TestVersionSampleRequiresEveryVisibleRowAndAnExactDigest(t *testing.T) {
	tb := &Table{Schema: "qt", Name: "t", Columns: []Column{{Name: "id", Kind: Number}, {Name: "v", Kind: BlobLOB}}}
	for _, tc := range []struct {
		row []*string
		ok  bool
	}{
		{dbtest.Row(0, 0, 0, 0, 0, 0, 0, nil), true},
		{dbtest.Row(2, 1, 2, 3, 4, 5, 2, "1796553910423933000"), true},
		{dbtest.Row(2, 1, 2, 3, 4, 5, 1, "2"), false},
		{dbtest.Row(2, 1, 2, 3, 4, 5, 2, nil), false},
		{dbtest.Row(0, 0, 0, 0, 0, 0, 0, 13), false},
		{dbtest.Row(2, 1, 2, 3, 4, nil, 2, 13), false},
	} {
		f := &dbtest.Fake{Handlers: []dbtest.Handler{{Match: "ORA_ROWSCN", Rows: dbtest.Rows(tc.row)}}}
		_, err := (SQLStore{S: f}).versionSample(context.Background(), tb, Range{Hi: ptr("40")})
		if (err == nil) != tc.ok || len(f.Queries) != 1 {
			t.Fatalf("valid=%t err=%v statements=%d", tc.ok, err, len(f.Queries))
		}
		q := f.Queries[0]
		if !strings.Contains(q, "MD5(`v`)") || !strings.Contains(q, " FORCE INDEX (PRIMARY) WHERE `id` <= 40") || strings.Contains(q, "AS OF") {
			t.Fatal(q)
		}
	}
}

func TestVersionObservationRebindsAndPersistsMissOnEitherEndpoint(t *testing.T) {
	home := t.TempDir()
	stores := [2]SQLStore{}
	values := [2][]*string{
		dbtest.Row(1, 1, 1, 2, 3, 4, 1, 102),
		dbtest.Row(1, 1, 1, 2, 3, 4, 1, 504),
	}
	var fastOverride [2][]*string
	for i := range stores {
		f := catalogFake(catalogColumns("varchar(32)"))
		f.Handlers = append(f.Handlers,
			dbtest.Handler{Match: "COUNT(ORA_ROWSCN)", Fn: func(string) ([][]*string, error) {
				if fastOverride[i] != nil {
					return dbtest.Rows(fastOverride[i]), nil
				}
				return dbtest.Rows([]*string{values[i][0], values[i][6], values[i][7]}), nil
			}},
			dbtest.Handler{Match: "ORA_ROWSCN", Fn: func(string) ([][]*string, error) { return dbtest.Rows(values[i]), nil }})
		stores[i] = SQLStore{S: f}
	}
	ctx := context.Background()
	entries, err := stores[0].Catalog(ctx, []string{"qt"})
	if err != nil {
		t.Fatal(err)
	}
	entry := index(entries)["qt.good"]
	st := &TableState{Schema: "qt", Name: "good", SourceID: entry.ID, ReplicaID: entry.ID, Fingerprint: entry.Fingerprint,
		Chunks: []Chunk{{Hi: ptr("10")}, {}}}
	if err := saveTable(home, st); err != nil {
		t.Fatal(err)
	}
	scope := Scope{CE: "ce/physical1", EE: "ee/physical2", Schemas: []string{"qt"}}
	observe := func() VersionComparison {
		t.Helper()
		got, err := ObserveVersions(ctx, home, scope, false, stores, "qt.good", 1, false)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if !observe().Baseline {
		t.Fatal("missing baseline")
	}
	if r := observe(); r.Baseline || !r.Equal || r.PredictedUnchanged != [2]bool{true, true} || r.FastAgrees != [2]bool{true, true} {
		t.Fatalf("%+v", r)
	}
	fastOverride[0] = dbtest.Row(2, 2, 104)
	if r := observe(); r.FastAgrees != [2]bool{false, true} || r.ContentChanged != [2]bool{} {
		t.Fatalf("independent read across a concurrent commit was treated as exact evidence: %+v", r)
	}
	fastOverride[0] = nil
	values[1] = dbtest.Row(1, 1, 9, 8, 7, 6, 1, 590)
	if r := observe(); r.Equal || r.ContentChanged != [2]bool{false, true} || r.PredictedUnchanged != [2]bool{true, false} {
		t.Fatalf("equal-length change with advancing version: %+v", r)
	}
	st.Chunks[0].Hi = ptr("15")
	if err := saveTable(home, st); err != nil {
		t.Fatal(err)
	}
	if !observe().Baseline {
		t.Fatal("old boundaries reused")
	}
	scope.EE = "ee/new-physical-tenant"
	if !observe().Baseline {
		t.Fatal("old tenant reused")
	}
	// The replica changes back to the source value but its version stays put.
	// Comparing just the two endpoints' current digests would miss this case.
	values[1] = dbtest.Row(1, 1, 1, 2, 3, 4, 1, 590)
	fastOverride[1] = dbtest.Row(1, 0, nil)
	if _, err := ObserveVersions(ctx, home, scope, false, stores, "qt.good", 1, false); err == nil || !strings.Contains(err.Error(), "EE 行版本预测未变") || !strings.Contains(err.Error(), "独立行版本查询") {
		t.Fatalf("miss was not reported: %v", err)
	}
	path := filepath.Join(home, "diagnostics", "row-versions", "disabled.json")
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("missing private evidence: %v", err)
	}
	if _, err := ObserveVersions(ctx, home, scope, true, stores, "qt.good", 1, false); err == nil || !strings.Contains(err.Error(), "已有持久化") {
		t.Fatalf("a new run in the other direction lost the latch: %v", err)
	}
}

func TestVersionProbeRejectsObjectReplacedDuringRead(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()
	f := catalogFake(catalogColumns("varchar(32)"))
	s := SQLStore{S: f}
	entries, err := s.Catalog(ctx, []string{"qt"})
	if err != nil {
		t.Fatal(err)
	}
	entry := index(entries)["qt.good"]
	st := &TableState{Schema: "qt", Name: "good", SourceID: entry.ID, ReplicaID: entry.ID,
		Fingerprint: entry.Fingerprint, Chunks: []Chunk{{}}}
	if err := saveTable(home, st); err != nil {
		t.Fatal(err)
	}
	f.Handlers = append(f.Handlers, dbtest.Handler{Match: "COUNT(ORA_ROWSCN)", Rows: dbtest.Rows(dbtest.Row(0, 0, nil))}, dbtest.Handler{Match: "ORA_ROWSCN", Fn: func(string) ([][]*string, error) {
		for i := range f.Handlers {
			if f.Handlers[i].Match == "DBA_OBJECTS" {
				f.Handlers[i].Rows = dbtest.Rows(dbtest.Row("qt", "good", 500886))
			}
		}
		return dbtest.Rows(dbtest.Row(0, 0, 0, 0, 0, 0, 0, nil)), nil
	}})
	_, err = ObserveVersions(ctx, home, Scope{Schemas: []string{"qt"}}, false, [2]SQLStore{s, s}, "qt.good", 1, false)
	if err == nil || !strings.Contains(err.Error(), "对象") {
		t.Fatalf("replaced object accepted: %v", err)
	}
	matches, err := filepath.Glob(filepath.Join(home, "diagnostics", "row-versions", "*.json"))
	if err != nil || len(matches) != 0 {
		t.Fatalf("published observation from different objects: %v %v", matches, err)
	}
}

func TestCurrentVersionObservationChecksFallingMaximum(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "range.json")
	before := versionReading{Sides: [2]versionSample{{Rows: 2, Max: 110, Exact: "old"}, {Rows: 2, Max: 50, Exact: "other"}}}
	if _, err := recordVersions(dir, path, before); err != nil {
		t.Fatal(err)
	}
	after := before
	after.Sides[0] = versionSample{Rows: 2, Max: 100, Exact: "new"}
	r, err := recordVersions(dir, path, after)
	if err != nil || r.Baseline || r.PredictedUnchanged != [2]bool{false, true} || r.ContentChanged != [2]bool{true, false} {
		t.Fatalf("regressing current maximum: %+v %v", r, err)
	}
}

func TestHistoricalPredictionUsesEachEndpointsOwnSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bounds.json")
	base := versionReading{
		Sides:   [2]versionSample{{1, 50, "old CE"}, {1, 800, "old EE"}},
		History: [2]*historicalVersion{{100, 1, "old CE"}, {1000, 1, "old EE"}},
	}
	if _, err := recordVersions(dir, path, base); err != nil {
		t.Fatal(err)
	}
	now := base
	now.Sides[0] = versionSample{1, 101, "changed CE"}
	now.History[0] = &historicalVersion{200, 1, "changed CE"}
	r, err := recordVersions(dir, path, now)
	if err != nil || r.HistoryUnchanged != [2]bool{false, true} || r.HistoryChanged != [2]bool{true, false} {
		t.Fatal(r, err)
	}
	// The ordinary current/current test notices the change. Only comparison
	// with the historic SCN predicts unchanged and must trip the shared latch.
	now.Sides[1] = versionSample{1, 900, "changed EE"}
	now.History[1] = &historicalVersion{1100, 1, "changed EE"}
	_, err = recordVersions(dir, path, now)
	if err == nil || !strings.Contains(err.Error(), "历史快照上界") {
		t.Fatal("historical miss did not disable prediction", err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "disabled.json"))
	if err != nil || !strings.Contains(string(b), "changed EE") || !strings.Contains(string(b), "1000") {
		t.Fatal("missing original SCN and exact evidence", err)
	}
}

func TestHistoricalProbeFencesDDLAndReadsExactAtRecordedSCN(t *testing.T) {
	home := t.TempDir()
	ctx := t.Context()
	f := catalogFake(catalogColumns("varchar(32)"))
	during := false
	stamp := "2026-12-01"
	f.Handlers = append([]dbtest.Handler{
		{Match: "SELECT OBJECT_ID, LAST_DDL_TIME", Fn: func(string) ([][]*string, error) {
			return dbtest.Rows(dbtest.Row(500885, stamp)), nil
		}},
		{Match: "UNIX_TIMESTAMP(NOW(6))", Rows: dbtest.Rows(dbtest.Row(12345000))},
		{Match: "AS OF SNAPSHOT 12345000000", Fn: func(q string) ([][]*string, error) {
			if strings.Contains(q, "ORA_ROWSCN") {
				t.Fatalf("requested historic versions instead of historical row data: %s", q)
			}
			if during {
				stamp = "2026-12-03"
			}
			return dbtest.Rows(dbtest.Row(0, 0, 0, 0, 0, 0)), nil
		}},
		{Match: "COUNT(ORA_ROWSCN)", Rows: dbtest.Rows(dbtest.Row(0, 0, nil))},
		{Match: "ORA_ROWSCN", Rows: dbtest.Rows(dbtest.Row(0, 0, 0, 0, 0, 0, 0, nil))},
	}, f.Handlers...)
	s := SQLStore{S: f}
	entries, err := s.Catalog(ctx, []string{"qt"})
	if err != nil {
		t.Fatal(err)
	}
	e := index(entries)["qt.good"]
	if err := saveTable(home, &TableState{Schema: e.Schema, Name: e.Name, SourceID: e.ID, ReplicaID: e.ID, Fingerprint: e.Fingerprint, Chunks: []Chunk{{}}}); err != nil {
		t.Fatal(err)
	}
	observe := func() (VersionComparison, error) {
		return ObserveVersions(ctx, home, Scope{Schemas: []string{"qt"}}, false, [2]SQLStore{s, s}, "qt.good", 1, true)
	}
	if r, err := observe(); err != nil || !r.Baseline {
		t.Fatal(r, err)
	}
	if r, err := observe(); err != nil || r.Baseline || r.HistoryUnchanged != [2]bool{true, true} {
		t.Fatal(r, err)
	}
	stamp = "2026-12-02"
	if r, err := observe(); err != nil || !r.Baseline {
		t.Fatal("unchanged ID and definition obscured an intervening DDL", r, err)
	}
	during = true
	if _, err := observe(); err == nil || !strings.Contains(err.Error(), "DDL") {
		t.Fatal("accepted DDL during historical observation", err)
	}
}

func TestFinalAfterRowVersionMissAndProcessRestart(t *testing.T) {
	const restartHome = "QT_KING_TEST_RESTARTED_ROW_VERSION_HOME"
	home := os.Getenv(restartHome)
	if home == "" {
		home = t.TempDir()
		dir := filepath.Join(home, "diagnostics", "row-versions")
		path := filepath.Join(dir, "range.json")
		reading := versionReading{Sides: [2]versionSample{{Rows: 1, Max: 50, Exact: "first"}, {Rows: 1, Max: 70, Exact: "first"}}}
		if _, err := recordVersions(dir, path, reading); err != nil {
			t.Fatal(err)
		}
		reading.Sides[1].Exact = "changed"
		if _, err := recordVersions(dir, path, reading); err == nil {
			t.Fatal("miss went unrecorded")
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestFinalAfterRowVersionMissAndProcessRestart$")
		cmd.Env = append(os.Environ(), restartHome+"="+home)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("restarted process: %v\n%s", err, out)
		}
		return
	}
	w := newWorld(t)
	// Only read the parent process's evidence. All engine state, including
	// the simulated writes below, belongs to this child's own temp directory.
	proof, err := os.ReadFile(filepath.Join(home, "diagnostics", "row-versions", "disabled.json"))
	if err != nil {
		t.Fatal(err)
	}
	home = w.e.Home
	dir := filepath.Join(home, "diagnostics", "row-versions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "disabled.json"), proof, 0600); err != nil {
		t.Fatal(err)
	}
	w.fill(w.ce, "app.docs", "blob", 1, 250)
	mustOK(t, w.run(Full))
	var logs []string
	rev := reverseOf(w, &logs)
	rev.Home = filepath.Join(home, "reverse")
	for _, e := range []*Engine{w.e, rev} {
		_, err := ObserveVersions(t.Context(), home, w.e.Scope, e.Reverse, [2]SQLStore{}, "app.docs", 1, false)
		if err == nil || !strings.Contains(err.Error(), "已有持久化") {
			t.Fatalf("restart ignored miss in reverse=%t: %v", e.Reverse, err)
		}
		if e.Reverse {
			mustOK(t, runOn(t, e, Full))
			w.ee.put("app.docs", "1", "y1")
		} else {
			w.ce.put("app.docs", "1", "x1")
		}
		w.clock.Advance(e.Interval)
		r := runOn(t, e, Final)
		mustOK(t, r)
		if r.Chunks < 2 || r.Verified != r.Chunks || r.Light != 0 || r.Repaired != 1 {
			t.Fatalf("final failed to verify every block and repair the equal-length edit: %+v", r)
		}
		w.mustMatch()
	}
}
