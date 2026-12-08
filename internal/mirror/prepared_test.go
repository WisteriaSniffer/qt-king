package mirror

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qt-king/internal/dbtest"
)

type versionMemory struct {
	*memDB
	stamp    string
	versions map[string]uint64
	bad      bool
}

func (s *versionMemory) finalStamp(context.Context) (string, error) { return s.stamp, nil }

type changingControl struct {
	*versionMemory
	reads int
}

func (s *changingControl) finalStamp(context.Context) (string, error) {
	s.reads++
	if s.reads >= 3 {
		return "schema changed after the workers finished", nil
	}
	return s.stamp, nil
}
func (s *versionMemory) rangeVersions(_ context.Context, t *Table, ranges []Range) ([]versionStats, error) {
	if s.bad {
		return nil, errors.New("version read failed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]versionStats, len(ranges))
	for i, r := range ranges {
		for _, k := range s.tables[t.ID()].keys(r) {
			out[i].Rows++
			out[i].Max = max(out[i].Max, 1, s.versions[t.ID()+"/"+k])
		}
	}
	return out, nil
}
func prepareWorld(t *testing.T, n int) (*world, *versionMemory, *versionMemory, *FinalPreparation) {
	t.Helper()
	w := newWorld(t)
	w.fill(w.ce, "app.data", "plain", 1, n)
	w.fill(w.ce, "app.lob", "blob", 1, 2)
	if r := w.run(Full); !r.OK {
		t.Fatal(r.Problems)
	}
	a := &versionMemory{w.ce, "CE/original", map[string]uint64{}, false}
	b := &versionMemory{w.ee, "EE/original", map[string]uint64{}, false}
	w.e.VersionHome = w.e.Home
	w.e.EnablePrepared = true
	w.e.Open = func(context.Context) (Store, Store, error) { return a, b, nil }
	p, err := w.e.PrepareFinal(t.Context(), time.Minute, nil)
	if err != nil || p == nil || len(p.Tables["app.data"].Points) == 0 || p.Tables["app.lob"] != nil {
		t.Fatalf("no eligible proof: %+v %v", p, err)
	}
	w.e.Prepared = p
	return w, a, b, p
}
func TestPreparedFinalUsesBothEndpointsAndKeepsLOBExact(t *testing.T) {
	w, a, b, _ := prepareWorld(t, 400)
	w.ce.put("app.data", "1", "a")
	a.versions["app.data/1"] = uint64(w.clock.Now().UnixNano())
	w.ce.put("app.lob", "1", "d1")
	b.versions["app.data/201"] = uint64(w.clock.Now().UnixNano())
	r := w.run(Final)
	if !r.OK || r.Repaired != 2 || r.PreparedReused == 0 || r.PreparedReused > r.Chunks-3 {
		t.Fatal(r)
	}
	g, err := LoadGlobal(w.e.Home)
	if err != nil || g.PreparedFinal == "" {
		t.Fatal(g, err)
	}
	reverse := t.TempDir()
	if err = StartReverse(w.e.Home, reverse); err != nil {
		t.Fatal(err)
	}
	if err = SeedPrepared(w.e.Home, reverse, r.ID); err != nil {
		t.Fatal(err)
	}
	e := *w.e
	e.Prepared = nil
	e.Home = reverse
	e.Reverse = true
	e.Open = func(context.Context) (Store, Store, error) { return b, a, nil }
	first, err := e.Run(t.Context(), Incremental)
	if err != nil || !first.OK || first.PreparedReused == 0 || first.Verified != first.Chunks {
		t.Fatal(first, err)
	}
	next, err := e.Run(t.Context(), Full)
	if err != nil || next.PreparedReused != 0 {
		t.Fatal("seed consumed more than once", next, err)
	}
	p, err := e.PrepareFinal(t.Context(), time.Minute, nil)
	if err != nil || p == nil {
		t.Fatal(err)
	}
	e.Prepared = p
	back, err := e.Run(t.Context(), Final)
	if err != nil || !back.OK || back.PreparedReused == 0 {
		t.Fatal(back, err)
	}
	if err = Invalidate(w.e.Home, "returned to CE", w.clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err = SeedPrepared(reverse, w.e.Home, back.ID); err != nil {
		t.Fatal(err)
	}
	w.e.Prepared = nil
	f := w.run(Incremental)
	if !f.OK || f.PreparedReused == 0 {
		t.Fatal(f)
	}
}
func TestPreparedFinalFallsBackWithoutMatchingEvidence(t *testing.T) {
	for _, kind := range []string{"format", "opt-out", "scope", "tenant", "reverse", "bounds", "reader", "expired", "disabled", "future SCN"} {
		t.Run(kind, func(t *testing.T) {
			w, _, b, p := prepareWorld(t, 80)
			switch kind {
			case "format":
				p.Format++
			case "opt-out":
				w.e.EnablePrepared = false
			case "scope":
				p.Scope.CE = "other"
			case "tenant":
				b.stamp = "EE/recreated"
			case "reverse":
				p.Reverse = true
			case "bounds":
				x := p.Tables["app.data"].Points[0]
				x.Bounds.Hi = ptr("8")
				p.Tables["app.data"].Points[0] = x
			case "reader":
				b.bad = true
			case "expired":
				w.clock.Advance(2 * w.e.VerifyPeriod)
			case "future SCN":
				x := p.Tables["app.data"].Points[0]
				x.SCN[1] = 1 << 62
				p.Tables["app.data"].Points[0] = x
			case "disabled":
				if err := writeJSON(filepath.Join(w.e.Home, "diagnostics", "row-versions", "disabled.json"), true); err != nil {
					t.Fatal(err)
				}
			}
			w.ce.put("app.data", "1", "new")
			r := w.run(Final)
			if !r.OK || r.PreparedReused != 0 || r.Repaired != 1 {
				t.Fatal(r)
			}
		})
	}
}

func TestPrepareFinalCatchesUpEvenWhenAllEligibleRangesChanged(t *testing.T) {
	w, _, _, _ := prepareWorld(t, 80)
	w.ce.put("app.data", "1", "changed")
	g, err := LoadGlobal(w.e.Home)
	if err != nil {
		t.Fatal(err)
	}
	g.WriteCost = WriteCost{NSPerRow: 1000, NSPerByte: 10}
	if err := SaveGlobal(w.e.Home, g); err != nil {
		t.Fatal(err)
	}
	_, err = w.e.PrepareFinal(t.Context(), time.Minute, nil)
	if err != nil || same(w.ce, w.ee) == "" {
		t.Fatal("preview altered the replica or failed", err)
	}
	calls := 0
	p, err := w.e.PrepareFinal(t.Context(), time.Minute, func(ctx context.Context) error {
		calls++
		e := *w.e
		e.Prepared = nil
		r, err := e.Run(ctx, Full)
		if err != nil || !r.OK {
			t.Fatalf("online repair: %+v %v", r, err)
		}
		return nil
	})
	if err != nil || calls != 1 || p == nil || len(p.Tables["app.data"].Points) == 0 || same(w.ce, w.ee) != "" {
		t.Fatal("did not rebuild equal historical evidence after repair", p, calls, err)
	}
}

func TestPrepareFinalRejectsDifferentWorkerTenantBeforeStop(t *testing.T) {
	w, a, b, _ := prepareWorld(t, 80)
	var opens atomic.Int32
	w.e.Open = func(context.Context) (Store, Store, error) {
		if opens.Add(1) == 1 {
			return a, b, nil
		}
		return a, &versionMemory{b.memDB, "different tenant", b.versions, false}, nil
	}
	if _, err := w.e.PrepareFinal(t.Context(), time.Minute, nil); !errors.Is(err, errPreparedWorker) {
		t.Fatal("ignored a conflicting worker identity", err)
	}
}

func TestAutoPreparationOnlyOnMeasuredTimeOverrun(t *testing.T) {
	w, _, _, _ := prepareWorld(t, 400)
	e := *w.e
	e.Prepared = nil
	calls := 0
	catchUp := func(ctx context.Context) error {
		calls++
		r, err := e.Run(ctx, Full)
		if err != nil || !r.OK {
			t.Fatal(r, err)
		}
		return nil
	}
	const limit = time.Second
	if p, err := e.PrepareIfOverBudget(t.Context(), limit, catchUp); err != nil || p != nil || calls != 0 {
		t.Fatal("small clean mirror should keep full exact reads", p, calls, err)
	}
	w.ce.put("app.data", "1", "changed")
	g, err := LoadGlobal(e.Home)
	if err != nil {
		t.Fatal(err)
	}
	// The initial in-memory full may have measured a write. Remove both
	// possible sources of rates to exercise the unknown-cost guard.
	g.WriteCost = WriteCost{}
	g.Last.EEWriteMs = 0
	if err := SaveGlobal(e.Home, g); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(e.Home, "logs", "rounds.jsonl")); err != nil {
		t.Fatal(err)
	}
	if p, err := e.PrepareIfOverBudget(t.Context(), limit, catchUp); err == nil || p != nil || calls != 0 {
		t.Fatal("unmeasurable repair incorrectly started preparation", p, calls, err)
	}
	g.WriteCost = WriteCost{NSPerRow: 2 * float64(limit), NSPerByte: 1}
	if err := SaveGlobal(e.Home, g); err != nil {
		t.Fatal(err)
	}
	if p, err := e.PrepareIfOverBudget(t.Context(), limit, catchUp); err != nil || p == nil || calls != 1 {
		t.Fatal("budget overrun did not trigger online preparation", calls, err)
	}
}

func TestBudgetIncludesStoppedSamplesAndPreservesExactAge(t *testing.T) {
	w, _, _, p := prepareWorld(t, 3900)
	w.clock.Advance(time.Hour)
	budget := *w.e
	budget.measureRepairs = true
	preview, err := budget.Run(t.Context(), Plan)
	if err != nil || !preview.OK {
		t.Fatal(preview, err)
	}
	r := w.run(Final)
	if !r.OK || r.PreparedReused == 0 || r.PreparedReused != preview.PreparedReused {
		t.Fatal("different sampling cost at preview and final", preview, r)
	}
	tables, err := LoadTables(w.e.Home)
	if err != nil {
		t.Fatal(err)
	}
	c := tables["app.data"].Chunks[0]
	if c.lastExactRead() != p.Tables["app.data"].Points[0].SCN[0] || c.Verified <= c.lastExactRead() {
		t.Fatal("reuse advanced the periodic full-content read time", c)
	}
}

func TestPreparedAuditsCoverSmallTables(t *testing.T) {
	w := newWorld(t)
	for i := range 40 {
		w.fill(w.ce, "app.t"+strconv.Itoa(i), "plain", 1, 2)
	}
	mustOK(t, w.run(Full))
	a := &versionMemory{w.ce, "ce", nil, false}
	b := &versionMemory{w.ee, "ee", nil, false}
	w.e.VersionHome, w.e.EnablePrepared = w.e.Home, true
	w.e.Open = func(context.Context) (Store, Store, error) { return a, b, nil }
	p, err := w.e.PrepareFinal(t.Context(), time.Minute, nil)
	if err != nil || p == nil {
		t.Fatal(err)
	}
	w.e.Prepared = p
	r := w.run(Final)
	if !r.OK || r.Chunks != 40 || r.PreparedReused != 39 {
		t.Fatal(r)
	}
}

func TestCorruptReverseSeedUsesFullContent(t *testing.T) {
	w, a, b, _ := prepareWorld(t, 400)
	r := w.run(Final)
	mustOK(t, r)
	reverse := t.TempDir()
	if err := StartReverse(w.e.Home, reverse); err != nil {
		t.Fatal(err)
	}
	if err := SeedPrepared(w.e.Home, reverse, r.ID); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(stateDir(reverse), "prepared-seed.json"), FinalPreparation{Format: preparationFormat}); err != nil {
		t.Fatal(err)
	}
	e := *w.e
	e.Reverse, e.Home, e.Prepared = true, reverse, nil
	e.Open = func(context.Context) (Store, Store, error) { return b, a, nil }
	back, err := e.Run(t.Context(), Incremental)
	if err != nil || !back.OK || back.Verified != back.Chunks || back.PreparedReused != 0 {
		t.Fatal("accepted a seed with mismatched content", back, err)
	}
}

func TestReverseBaselineCannotCompleteAfterSchemaChanges(t *testing.T) {
	w, a, b, _ := prepareWorld(t, 400)
	r := w.run(Final)
	mustOK(t, r)
	reverse := t.TempDir()
	if err := StartReverse(w.e.Home, reverse); err != nil {
		t.Fatal(err)
	}
	if err := SeedPrepared(w.e.Home, reverse, r.ID); err != nil {
		t.Fatal(err)
	}
	e := *w.e
	e.Reverse, e.Home, e.Prepared = true, reverse, nil
	var opened atomic.Int32
	e.Open = func(context.Context) (Store, Store, error) {
		if opened.Add(1) == 1 {
			return &changingControl{versionMemory: b}, a, nil
		}
		return b, a, nil
	}
	back, err := e.Run(t.Context(), Incremental)
	if err != nil || back.OK || back.PreparedReused == 0 {
		t.Fatal("published a reverse baseline after its schema changed", back, err)
	}
	next, err := e.Run(t.Context(), Incremental)
	if err != nil || !next.OK || next.PreparedReused != 0 || next.Mode != Full.String() {
		t.Fatal("did not retry the entire baseline using full contents", next, err)
	}
}
func TestStoppedAuditDisablesAllShortcutsOnAMissedWrite(t *testing.T) {
	w, _, _, p := prepareWorld(t, 3900)
	sample := p.Tables["app.data"].Points[31]
	if sample.Bounds.Hi == nil {
		t.Fatal("test needs 32 prepared ranges")
	}
	// Both modifications deliberately retain an old emulated ORA_ROWSCN.
	w.ce.put("app.data", "1", "changed")
	w.ce.put("app.data", *sample.Bounds.Hi, "changed")
	r := w.run(Final)
	if !r.OK || r.PreparedReused != 0 || r.Repaired != 2 {
		t.Fatal(r)
	}
	if _, err := os.Stat(filepath.Join(w.e.Home, "diagnostics", "row-versions", "disabled.json")); err != nil {
		t.Fatal(err)
	}
}
func TestVersionRangeSQLChecksOrderAndCompleteness(t *testing.T) {
	table := Table{Schema: "a", Name: "t", Key: 0, Columns: []Column{{"id", "int", Number}}}
	rows := dbtest.Rows(dbtest.Row("1", "2", "2", "42"), dbtest.Row("0", "1", "1", "37"))
	f := &dbtest.Fake{Handlers: []dbtest.Handler{{Match: "FORCE INDEX (PRIMARY)", Rows: rows}}}
	run := func() ([]versionStats, error) {
		return (SQLStore{f}).rangeVersions(t.Context(), &table, []Range{{Hi: ptr("10")}, {Lo: ptr("10")}})
	}
	got, err := run()
	if err != nil || got[0].Max != 37 || got[1].Rows != 2 || !strings.Contains(f.Queries[0], "UNION ALL") {
		t.Fatal(got, err)
	}
	for _, bad := range [][][]*string{rows[:1], {rows[1], rows[1]}, dbtest.Rows(dbtest.Row("1", "2", "1", "42"), rows[1])} {
		f.Handlers[0].Rows = bad
		if _, err := run(); err == nil {
			t.Fatal("invalid range result accepted")
		}
	}
}
