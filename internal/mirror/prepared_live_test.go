//go:build live

package mirror

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
)

// Give each end its own real schema and connection on a single isolated CE.
// Only test-generated schema identifiers are translated. SQL and data go through
// the ordinary MySQL driver, catalog, digest, repair and verification paths.
type trialSchemaSession struct {
	db.Session
	logical, physical string
}

func (s trialSchemaSession) sql(q string) string { return strings.ReplaceAll(q, s.logical, s.physical) }
func (s trialSchemaSession) Exec(ctx context.Context, q string, args ...any) error {
	return s.Session.Exec(ctx, s.sql(q), args...)
}
func (s trialSchemaSession) Stream(ctx context.Context, q string, fn func([][]byte) error) error {
	return s.Session.Stream(ctx, s.sql(q), fn)
}
func (s trialSchemaSession) Query(ctx context.Context, q string, args ...any) ([][]*string, error) {
	rows, err := s.Session.Query(ctx, s.sql(q), args...)
	for _, row := range rows {
		for j, v := range row {
			if v != nil && *v == s.physical {
				value := s.logical
				row[j] = &value
			}
		}
	}
	return rows, err
}

func TestLivePreparedFinalOnIsolatedCE(t *testing.T) {
	home := os.Getenv("QT_KING_PREPARED_TRIAL_HOME")
	if home == "" {
		t.Skip("requires an isolated CE profile for synthetic writes")
	}
	cfg, err := config.LoadCE(home)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	open := func(ctx context.Context) (db.Session, error) {
		return db.Open(ctx, cfg.CE, db.Options{Init: SessionInit})
	}
	admin, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	if _, err := db.Verified(ctx, admin, cfg.CE); err != nil {
		t.Fatal(err)
	}
	logical := "qtk_final_trial_" + strings.ToLower(rand.Text())
	names := [2]string{logical + "_a", logical + "_b"}
	run := func(q string) {
		t.Helper()
		if err := admin.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range names {
		s := db.Ident(name)
		run("CREATE DATABASE " + s)
		t.Cleanup(func() {
			if err := admin.Exec(context.Background(), "DROP DATABASE "+s); err != nil {
				t.Error(err)
			}
		})
		run("CREATE TABLE " + s + ".rows_test (id INT PRIMARY KEY,v VARCHAR(64))")
		run("CREATE TABLE " + s + ".counter_test (id INT PRIMARY KEY AUTO_INCREMENT,v INT)")
		run("INSERT INTO " + s + ".counter_test VALUES (1,7)")
		run("CREATE TABLE " + s + ".lob_test (id INT PRIMARY KEY,v LONGBLOB)")
		run("INSERT INTO " + s + ".lob_test VALUES(1,'aaa')")
		for start := 1; start <= 4200; start += 500 {
			var values []string
			for i := start; i < start+500 && i <= 4200; i++ {
				values = append(values, fmt.Sprintf("(%d,'v%d')", i, i))
			}
			run("INSERT INTO " + s + ".rows_test VALUES " + strings.Join(values, ","))
		}
	}
	store := SQLStore{admin}
	ready, err := store.CurrentTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for {
		at, err := store.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if at > ready {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	work := t.TempDir()
	pair := func(ctx context.Context) (Store, Store, error) {
		a, err := open(ctx)
		if err != nil {
			return nil, nil, err
		}
		b, err := open(ctx)
		if err != nil {
			a.Close()
			return nil, nil, err
		}
		return SQLStore{trialSchemaSession{a, logical, names[0]}}, SQLStore{trialSchemaSession{b, logical, names[1]}}, nil
	}
	e := Engine{Home: work, VersionHome: work, Open: pair, Scope: Scope{CE: names[0], EE: names[1], Schemas: []string{logical}}, Workers: 2, FinalWorkers: 4, ChunkRows: 100, EnablePrepared: true, Interval: time.Minute, VerifyPeriod: 24 * time.Hour, Logf: t.Logf}
	mustRun := func(engine *Engine, mode Mode) *Round {
		t.Helper()
		r, err := engine.Run(ctx, mode)
		if err != nil || r == nil || !r.OK {
			t.Fatalf("mode=%v, result=%+v, err=%v", mode, r, err)
		}
		return r
	}
	mustRun(&e, Full)
	if auto, err := e.PrepareIfOverBudget(ctx, time.Minute, nil); err != nil || auto != nil {
		t.Fatalf("small exact preflight should fit the budget: %v", err)
	}
	p, err := e.PrepareFinal(ctx, time.Minute, nil)
	if err != nil || p == nil {
		t.Fatalf("online capture: %v", err)
	}
	if p.Tables[logical+".lob_test"] != nil {
		t.Fatal("LOB accepted")
	}
	run("UPDATE " + db.Ident(names[0]) + ".rows_test SET v='after' WHERE id=17")
	run("UPDATE " + db.Ident(names[0]) + ".lob_test SET v='bbb' WHERE id=1")
	e.Prepared = p
	r := mustRun(&e, Final)
	if r.Repaired != 2 || r.PreparedReused == 0 || r.PreparedReused >= r.Chunks || r.Verified != r.Chunks {
		t.Fatal(r)
	}
	t.Logf("stopped simulation: chunks=%d reused=%d exact=%d repaired=%d", r.Chunks, r.PreparedReused, r.Verified-r.PreparedReused, r.Repaired)
	e.Prepared = nil
	mustRun(&e, Audit)
	// The newly active end raises a real counter after the stopped final.
	// The two test schemas share a physical tenant and its schema journal.
	counter := "ALTER TABLE " + db.Ident(names[1]) + "." + db.Ident("counter_test") + " AUTO_INCREMENT = 90000"
	run(counter)
	run("UPDATE " + db.Ident(names[1]) + ".rows_test SET v='new_direction' WHERE id=818")
	reverse := t.TempDir()
	if err := StartReverse(work, reverse); err != nil {
		t.Fatal(err)
	}
	if err := SeedPrepared(work, reverse, r.ID, counter); err != nil {
		t.Fatal(err)
	}
	e.Reverse, e.Home = true, reverse
	e.Open = func(ctx context.Context) (Store, Store, error) { a, b, err := pair(ctx); return b, a, err }
	back := mustRun(&e, Incremental)
	if back.PreparedReused == 0 || back.PreparedReused >= back.Chunks || back.Verified != back.Chunks || back.Repaired != 1 {
		t.Fatal("first reverse round did not revalidate the seed and copy the new write", back)
	}
	t.Logf("reverse first full: chunks=%d reused=%d exact=%d", back.Chunks, back.PreparedReused, back.Verified-back.PreparedReused)
	mustRun(&e, Audit)
	run("ALTER TABLE " + db.Ident(names[1]) + "." + db.Ident("counter_test") + " AUTO_INCREMENT = 180000")
	e.Home = t.TempDir()
	if err := StartReverse(work, e.Home); err != nil {
		t.Fatal(err)
	}
	if err := SeedPrepared(work, e.Home, r.ID, counter); err != nil {
		t.Fatal(err)
	}
	foreign := mustRun(&e, Incremental)
	if foreign.PreparedReused != 0 || foreign.Verified != foreign.Chunks {
		t.Fatal("accepted an extra, unrecorded counter change", foreign)
	}
	t.Logf("unrecorded DDL: exact=%d reused=%d", foreign.Verified, foreign.PreparedReused)

	// Return to the original end, with a different final round and a
	// different counter statement on that end.
	p, err = e.PrepareFinal(ctx, time.Minute, nil)
	if err != nil || p == nil {
		t.Fatal("return preparation", err)
	}
	e.Prepared = p
	finalBack := mustRun(&e, Final)
	e.Prepared = nil
	returnCounter := "ALTER TABLE " + db.Ident(names[0]) + "." + db.Ident("counter_test") + " AUTO_INCREMENT = 250000"
	run(returnCounter)
	run("UPDATE " + db.Ident(names[0]) + ".rows_test SET v='returned' WHERE id=1818")
	if err := Invalidate(work, "CE active again", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := SeedPrepared(e.Home, work, finalBack.ID, returnCounter); err != nil {
		t.Fatal(err)
	}
	e.Home, e.Reverse, e.Open = work, false, pair
	forward := mustRun(&e, Incremental)
	if forward.PreparedReused == 0 || forward.PreparedReused >= forward.Chunks || forward.Verified != forward.Chunks || forward.Repaired != 1 {
		t.Fatal("first forward round did not certify the new CE baseline", forward)
	}
	mustRun(&e, Audit)
	t.Logf("forward first full: chunks=%d reused=%d exact=%d", forward.Chunks, forward.PreparedReused, forward.Verified-forward.PreparedReused)
}
