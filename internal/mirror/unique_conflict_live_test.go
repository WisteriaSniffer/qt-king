//go:build live

package mirror

import (
	"context"
	"crypto/rand"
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

// Exercise the real duplicate-key response and transaction rollback on each
// edition. Both databases and all mirror state belong to this invocation.
func TestLiveUniqueConflictAcrossChunks(t *testing.T) {
	home := os.Getenv("QT_KING_CONFLICT_TRIAL_HOME")
	if home == "" {
		t.Skip("requires an authorized CE/EE profile for a disposable schema on both tenants")
	}
	cfg, err := config.Load(home)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	schema := "qtk_uniq_" + strings.ToLower(rand.Text()[:20])
	if slices.ContainsFunc(cfg.Schemas, func(s string) bool { return strings.EqualFold(schema, s) }) {
		t.Fatal("trial schema overlaps the business scope")
	}
	t.Logf("trial schema %s", schema)
	var ends [2]trialEndpoint
	var sessions [2]db.Session
	for i, side := range []config.Side{cfg.CE, cfg.EE} {
		s, err := db.Open(ctx, side, db.Options{Init: SessionInit})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		sessions[i] = s
		tenant, err := trialTenant(ctx, s, side)
		if err != nil || tenant == "" {
			t.Fatalf("%s tenant identity: %v", side.Label, err)
		}
		ends[i] = trialEndpoint{side: side, tenant: tenant, tables: map[string]bool{}, indexes: map[string]bool{}}
	}
	if ends[0].tenant == ends[1].tenant {
		t.Fatal("both endpoints identify the same physical tenant")
	}
	table := db.Ident(schema) + ".entries"
	exec := func(s db.Session, q string) {
		t.Helper()
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i, s := range sessions {
		exec(s, "CREATE DATABASE "+db.Ident(schema)+" DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
		t.Cleanup(func() {
			if err := ends[i].cleanup(schema); err != nil {
				t.Errorf("%s cleanup %s: %v", ends[i].side.Label, schema, err)
			} else {
				t.Logf("%s removed %s", ends[i].side.Label, schema)
			}
		})
		ends[i].dbID, err = trialScalar(ctx, s, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OWNER="+db.Quote(schema)+" AND OBJECT_TYPE='DATABASE'")
		if err != nil || ends[i].dbID == "" {
			t.Fatalf("trial database identity: %v", err)
		}
		exec(s, "CREATE TABLE "+table+" (id INT PRIMARY KEY, code INT NOT NULL, UNIQUE KEY qtk_code (code))")
		tableID, err := trialScalar(ctx, s, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OWNER="+db.Quote(schema)+" AND OBJECT_TYPE='TABLE' AND OBJECT_NAME='entries'")
		if err != nil || tableID == "" {
			t.Fatalf("trial table identity: %v", err)
		}
		ends[i].tables[tableID] = true
		indexes, err := s.Query(ctx, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OWNER=? AND OBJECT_TYPE='INDEX' AND OBJECT_NAME IN (?,?)", schema, "qtk_code", "__idx_"+tableID+"_qtk_code")
		if err != nil {
			t.Fatal(err)
		}
		for _, idx := range indexes {
			ends[i].indexes[db.Str(idx[0])] = true
		}
	}
	var values []string
	for i := 1; i <= 250; i++ {
		values = append(values, fmt.Sprintf("(%d,%d)", i, i))
	}
	exec(sessions[0], "INSERT INTO "+table+" VALUES "+strings.Join(values, ","))

	work := t.TempDir()
	e := Engine{Home: work, Scope: Scope{CE: ends[0].tenant, EE: ends[1].tenant, Schemas: []string{schema}}, Workers: 1, FinalWorkers: 1,
		ChunkRows: 100, Interval: time.Second, MaxLag: time.Second, VerifyPeriod: time.Hour, Logf: t.Logf}
	run := func(mode Mode) *Round {
		t.Helper()
		r, err := e.Run(ctx, mode)
		if err != nil || r == nil || !r.OK || r.Failed != 0 || r.Tables != 1 || r.Chunks < 2 {
			t.Fatalf("reverse=%t mode=%v result=%+v err=%v", e.Reverse, mode, r, err)
		}
		return r
	}
	for src := range 2 {
		dst := 1 - src
		e.Open = func(ctx context.Context) (Store, Store, error) {
			a, err := db.Open(ctx, ends[src].side, db.Options{Init: SessionInit})
			if err != nil {
				return nil, nil, err
			}
			b, err := db.Open(ctx, ends[dst].side, db.Options{Init: SessionInit})
			if err != nil {
				a.Close()
				return nil, nil, err
			}
			return SQLStore{a}, SQLStore{b}, nil
		}
		if src == 1 {
			e.Home, e.Reverse, e.Portable = filepath.Join(work, "reverse"), true, PortableCreate
			if err := StartReverse(work, e.Home); err != nil {
				t.Fatal(err)
			}
		}
		store := SQLStore{sessions[src]}
		waitSnapshot := func() {
			t.Helper()
			floor, err := store.CurrentTime(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for {
				at, err := store.Snapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if at >= floor {
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		waitSnapshot()
		run(Full)
		// Swap two keys in different chunks without ever violating the
		// source constraint. The destination must defer its first repair.
		first, second := 210, 10
		if src == 1 {
			first, second = 10, 210
		}
		s := sessions[src]
		exec(s, "BEGIN")
		for _, statement := range []string{
			"UPDATE " + table + " SET code=0 WHERE id=10",
			fmt.Sprintf("UPDATE %s SET code=%d WHERE id=210", table, second),
			fmt.Sprintf("UPDATE %s SET code=%d WHERE id=10", table, first),
			"COMMIT",
		} {
			if err := s.Exec(ctx, statement); err != nil {
				s.Exec(context.WithoutCancel(ctx), "ROLLBACK")
				t.Fatal(err)
			}
		}
		waitSnapshot()
		r := run(Incremental)
		if r.Conflicts == 0 || r.Foreign != 0 {
			t.Fatalf("expected a recovered cross-chunk conflict: %+v", r)
		}
		for i, side := range sessions {
			rows, err := side.Query(ctx, "SELECT id,code FROM "+table+" ORDER BY id")
			if err != nil || len(rows) != 250 {
				t.Fatalf("%s row count %d: %v", ends[i].side.Label, len(rows), err)
			}
			for n, row := range rows {
				id, want := n+1, n+1
				switch id {
				case 10:
					want = first
				case 210:
					want = second
				}
				if len(row) != 2 || db.Str(row[0]) != strconv.Itoa(id) || db.Str(row[1]) != strconv.Itoa(want) {
					t.Fatalf("%s row %d does not match the committed swap", ends[i].side.Label, id)
				}
			}
		}
		t.Logf("%s -> %s round=%s chunks=%d conflicts=%d repaired=%d failed=%d; all 250 rows match", ends[src].side.Label, ends[dst].side.Label, r.ID, r.Chunks, r.Conflicts, r.Repaired, r.Failed)
		if src == 0 {
			run(Final)
		}
	}
}
