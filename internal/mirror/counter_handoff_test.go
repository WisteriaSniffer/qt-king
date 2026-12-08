package mirror

import (
	"context"
	"errors"
	"strings"
	"testing"

	"qt-king/internal/db"
	"qt-king/internal/dbtest"
)

func TestCounterHandoffRequiresTheWholeRecordedDDLInterval(t *testing.T) {
	one, two := strings.Repeat("a", 64), strings.Repeat("b", 64)
	journal := func() [][]*string {
		return dbtest.Rows(
			dbtest.Row(10, 1503, 0, nil),
			dbtest.Row(12, 3, 51, nil), dbtest.Row(15, 3, 51, one), dbtest.Row(19, 1503, 0, nil),
			dbtest.Row(20, 3, 52, nil), dbtest.Row(27, 3, 52, two), dbtest.Row(30, 1503, 0, nil))
	}
	for _, tc := range []struct {
		name   string
		change func([][]*string) [][]*string
	}{
		{"missing start", func(r [][]*string) [][]*string { return r[1:] }},
		{"different start", func(r [][]*string) [][]*string { r[0][0] = ptr("9"); return r }},
		{"unknown operation", func(r [][]*string) [][]*string { r[1][1] = ptr("2"); return r }},
		{"wrong table", func(r [][]*string) [][]*string { r[1][2] = ptr("52"); return r }},
		{"unbound statement", func(r [][]*string) [][]*string { r[5][3] = ptr(one); return r }},
		{"missing interior boundary", func(r [][]*string) [][]*string { r[3][1] = ptr("3"); return r }},
		{"missing end", func(r [][]*string) [][]*string { return r[:len(r)-1] }},
		{"reordered revision", func(r [][]*string) [][]*string { r[2][0] = r[1][0]; return r }},
		{"another transaction", func(r [][]*string) [][]*string { return append(r, dbtest.Row(31, 1503, 0, nil)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := counterJournal(tc.change(journal()), 10, 30, []string{one, two}); err == nil {
				t.Fatal("accepted incomplete or unrelated schema history")
			}
		})
	}
	store := SQLStore{&dbtest.Fake{Handlers: []dbtest.Handler{
		{Match: "__all_ddl_operation", Rows: journal()},
		{Match: "t.schema_version BETWEEN 1 AND 10", Rows: dbtest.Rows(dbtest.Row(51), dbtest.Row(57))},
	}}}
	original := [2]string{"new-source/10", "old-source/50"}
	prep := func() *FinalPreparation {
		return &FinalPreparation{Stamp: original, CounterHashes: []string{one, two}, Scope: Scope{Schemas: []string{"app"}}, Tables: map[string]*preparedTable{
			"app.edited": {Source: "51", Replica: "71"}, "app.stable": {Source: "57", Replica: "72"}, "app.missing": {Source: "58", Replica: "73"},
		}}
	}
	ends := [2]Store{store, nil}
	valid := [2]string{"new-source/30", "old-source/50"}
	p := prep()
	if err := p.afterCounters(t.Context(), ends, valid); err != nil || p.Stamp != valid || len(p.Tables) != 1 || p.Tables["app.stable"] == nil {
		t.Fatalf("wrong retained tables %v %v", p, err)
	}
	for _, changed := range [][2]string{
		{"other-tenant/30", "old-source/50"}, {"new-source/30", "old-source/60"}, {"new-source/9", "old-source/50"}, original,
	} {
		p = prep()
		if err := p.afterCounters(t.Context(), ends, changed); err == nil || p.Stamp != original {
			t.Fatalf("accepted unrelated tenant/revision: %v", changed)
		}
	}
}

func TestTenantStampSeparatesRevisionFromPhysicalIdentity(t *testing.T) {
	node := func(ip, rev string) []*string {
		return dbtest.Row("1002", "app", "creation", "epoch", "PRIMARY", "NORMAL", ip, "2882", rev, rev, "4.2", "build")
	}
	get := func(rows ...[]*string) (string, error) {
		return (SQLStore{&dbtest.Fake{Handlers: []dbtest.Handler{{Match: "DBA_OB_TENANTS", Rows: rows}}}}).finalStamp(t.Context())
	}
	orig, err := get(node("a", "100"), node("b", "100"))
	if err != nil {
		t.Fatal(err)
	}
	bump, err := get(node("a", "110"), node("b", "110"))
	if err != nil {
		t.Fatal(err)
	}
	id, v, ok := stampParts(orig)
	id2, v2, ok2 := stampParts(bump)
	if !ok || !ok2 || id != id2 || v != 100 || v2 != 110 {
		t.Fatal(orig, bump)
	}
	for _, field := range []int{0, 1, 2, 3, 6, 7, 10, 11} {
		other := node("a", "100")
		other[field] = ptr("changed")
		stamp, err := get(other, node("b", "100"))
		if err != nil || stamp == orig {
			t.Fatalf("unbound identity field %d: %v", field, err)
		}
	}
	for _, rows := range [][][]*string{{node("a", "100"), node("b", "110")}, {node("a", "0")}} {
		if _, err := get(rows...); err == nil {
			t.Fatal("accepted inconsistent schema revision")
		}
	}
}

type handoffSnapshotStore struct {
	Store
	times []int64
	reads int
}

func (s *handoffSnapshotStore) Snapshot(context.Context) (int64, error) {
	at := s.times[min(s.reads, len(s.times)-1)]
	s.reads++
	return at, nil
}

func TestFirstSnapshotMustCoverTheNewSourceClock(t *testing.T) {
	rs := runState{mode: Full, sourceFloor: 100}
	store := &handoffSnapshotStore{times: []int64{90, 105}}
	at, err := rs.coverageTime(t.Context(), store)
	if err != nil || at != 105 || store.reads != 2 {
		t.Fatalf("handoff read %d after %d attempts: %v", at, store.reads, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	store = &handoffSnapshotStore{times: []int64{90}}
	if _, err := rs.coverageTime(ctx, store); !errors.Is(err, context.Canceled) {
		t.Fatal("used a snapshot preceding publication", err)
	}
}

func TestOnlyGeneratedCounterStatementsCanBeHandedOff(t *testing.T) {
	stmt := "ALTER TABLE " + db.Ident("quoted`schema") + "." + db.Ident("quoted`name") + " AUTO_INCREMENT = 500"
	if !counterStatement.MatchString(stmt) {
		t.Fatal("escaped identifiers did not match")
	}
	for _, other := range []string{stmt + ";", stmt + ", ADD c INT", strings.Replace(stmt, "500", "0", 1), strings.Replace(stmt, "AUTO_INCREMENT = 500", "DROP PRIMARY KEY", 1)} {
		if counterStatement.MatchString(other) {
			t.Fatalf("accepted unrelated DDL: %s", other)
		}
	}
}
