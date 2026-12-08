package mirror

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"qt-king/internal/dbtest"
)

func TestPreparedHistoryRetriesOnlyTheSameUnavailableSnapshot(t *testing.T) {
	invalid := fmt.Errorf("historical query: %w", &mysql.MySQLError{Number: 4344})
	other := &mysql.MySQLError{Number: 1235}
	for _, tc := range []struct {
		name      string
		scn       int64
		responses []error
		cancel    bool
		want      error
	}{
		{"becomes visible", 123, []error{invalid, invalid, nil}, false, nil},
		{"different error", 123, []error{invalid, other}, false, other},
		{"remains unreadable", 123, []error{invalid, invalid, invalid, invalid, invalid}, false, invalid},
		{"current read", 0, []error{invalid}, false, invalid},
		{"cancelled", 123, []error{invalid}, true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			s := &dbtest.Fake{Handlers: []dbtest.Handler{{Match: " UNION ALL ", Fn: func(string) ([][]*string, error) {
				if calls >= len(tc.responses) {
					t.Fatal("unexpected extra read")
				}
				err := tc.responses[calls]
				calls++
				if tc.cancel {
					cancel()
				}
				return dbtest.Rows(dbtest.Row(0, 0, 0, 0, 0, 0, 0), dbtest.Row(1, 3, 99, 1, 2, 3, 4)), err
			}}}}
			w := worker{runState: &runState{e: &Engine{Logf: t.Logf}}}
			rows, err := w.readPreparedBatch(ctx, SQLStore{S: s}, sample(), []Range{{Hi: ptr("7")}, {Lo: ptr("7")}}, tc.scn)
			if !errors.Is(err, tc.want) || calls != len(tc.responses) || (err == nil && (len(rows) != 2 || rows[1].Count != 3)) {
				t.Fatalf("calls=%d rows=%v err=%v", calls, rows, err)
			}
			for _, q := range s.Queries {
				if q != s.Queries[0] || (tc.scn > 0 && strings.Count(q, "AS OF SNAPSHOT 123") != 2) {
					t.Fatal("snapshot or ranges changed on retry")
				}
			}
		})
	}
}

func TestBatchedDigestRequiresEveryOrdinalAndExactField(t *testing.T) {
	empty := dbtest.Row(0, 0, 0, 0, 0, 0, 0)
	full := dbtest.Row(1, 3, 99, 1, 2, 3, 4)
	for _, tc := range []struct {
		name string
		rows [][]*string
		ok   bool
	}{
		{"reordered", dbtest.Rows(full, empty), true},
		{"missing range", dbtest.Rows(full), false},
		{"duplicate", dbtest.Rows(empty, empty), false},
		{"invalid ordinal", dbtest.Rows(empty, dbtest.Row(2, 3, 0, 1, 2, 3, 4)), false},
		{"missing sum", dbtest.Rows(empty, dbtest.Row(1, 3, 0, 1, 2, 3)), false},
		{"null sum", dbtest.Rows(empty, dbtest.Row(1, 3, 0, 1, 2, 3, nil)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &dbtest.Fake{Handlers: []dbtest.Handler{{Match: " UNION ALL ", Rows: tc.rows}}}
			got, err := (SQLStore{S: s}).ExactBatch(context.Background(), sample(), []Range{{Hi: ptr("7")}, {Lo: ptr("7")}}, 123)
			if (err == nil) != tc.ok || len(s.Queries) != 1 || strings.Count(s.Queries[0], "AS OF SNAPSHOT 123") != 2 {
				t.Fatalf("batch %v, %v, queries %v", got, err, s.Queries)
			}
			if tc.ok && (got[0].Count != 0 || got[1].Exact != "3:1:2:3:4") {
				t.Fatalf("bad range association %+v", got)
			}
		})
	}
}

// This fixture models 6,999,999 rows arithmetically. The scheduler, checkpoint
// files, JSON, fsync and resume path used by the 70,000 ranges are real.
type numberedStore struct {
	Store
	total     int
	calls     atomic.Int64
	failAt    int64
	different bool
}

func (s *numberedStore) Split(ctx context.Context, t *Table, r Range, snap int64, n int) (*string, error) {
	lo := 0
	if r.Lo != nil {
		lo, _ = strconv.Atoi(*r.Lo)
	}
	if lo+n > s.total {
		return nil, nil
	}
	return ptr(strconv.Itoa(lo + n)), nil
}

func (s *numberedStore) ExactBatch(ctx context.Context, t *Table, ranges []Range, snap int64) ([]Digest, error) {
	if s.calls.Add(1) == s.failAt {
		return nil, errors.New("interrupted reader")
	}
	out := make([]Digest, len(ranges))
	for i, r := range ranges {
		lo, hi := 0, s.total
		if r.Lo != nil {
			lo, _ = strconv.Atoi(*r.Lo)
		}
		if r.Hi != nil {
			hi, _ = strconv.Atoi(*r.Hi)
		}
		sum := fmt.Sprintf("%d/%d", lo, hi)
		if s.different && hi == 100 {
			sum += "/changed"
		}
		out[i] = Digest{Count: int64(hi - lo), Exact: sum}
	}
	return out, nil
}

func TestRehearsalResumesSeventyThousandRangesOutsideLiveState(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t", "plain", 1, 1)
	w.fill(w.ee, "app.t", "plain", 1, 1)
	src := &numberedStore{Store: w.ce, total: 6999999}
	dst := &numberedStore{Store: w.ee, total: 6999999, failAt: 50, different: true}
	w.e.Open = func(context.Context) (Store, Store, error) { return src, dst, nil }
	w.e.Workers = 1
	dir := filepath.Join(w.e.Home, "rehearsals", "many")
	first, err := w.e.Rehearse(context.Background(), dir, false)
	if err != nil || first.OK || first.Verified+first.Differ == 0 || first.Chunks != 70000 {
		t.Fatalf("interruption: %+v %v", first, err)
	}
	w.e.Workers = 4
	r, err := w.e.Rehearse(context.Background(), dir, true)
	if err != nil || !r.OK || r.Differ != 1 || r.Verified != 69999 || r.Resumed != first.Verified+first.Differ || r.Batches >= r.Chunks {
		t.Fatalf("resume: %+v %v", r, err)
	}
	w.e.ChunkRows++
	changed, err := w.e.Rehearse(context.Background(), dir, true)
	if err != nil || changed.OK {
		t.Fatal("accepted changed chunk size", err)
	}
	w.e.ChunkRows--
	w.ee.create("app", "t", "plain")
	changed, err = w.e.Rehearse(context.Background(), dir, true)
	if err != nil || changed.OK {
		t.Fatal("accepted recreated target", err)
	}
	if _, err = os.Stat(stateDir(w.e.Home)); !os.IsNotExist(err) || w.ee.writes+w.ce.writes+len(w.ee.ran)+len(w.ce.ran) != 0 {
		t.Fatalf("live state or database was written: %v", err)
	}
}

func TestFinalBudgetUsesPendingPayloadWithoutRepairingOrSaving(t *testing.T) {
	w := newWorld(t)
	w.fill(w.ce, "app.t", "blob", 1, 320)
	if r := w.run(Full); !r.OK {
		t.Fatal(r.Problems)
	}
	g, err := LoadGlobal(w.e.Home)
	if err != nil {
		t.Fatal(err)
	}
	g.WriteCost = WriteCost{NSPerRow: 100, NSPerByte: float64(time.Millisecond)}
	if err = SaveGlobal(w.e.Home, g); err != nil {
		t.Fatal(err)
	}
	original, _ := os.ReadFile(filepath.Join(stateDir(w.e.Home), "sync.json"))
	w.ce.put("app.t", "12", strings.Repeat("z", 8192))
	writes := w.ee.writes
	if err = w.e.CheckFinalBudget(context.Background(), 2*time.Second); err == nil || !strings.Contains(err.Error(), "超过 MAX_FINAL") {
		t.Fatal("pending write cost did not block:", err)
	}
	if err = w.e.CheckFinalBudget(context.Background(), time.Minute); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(filepath.Join(stateDir(w.e.Home), "sync.json"))
	if string(original) != string(after) || w.ee.writes != writes {
		t.Fatal("budget changed the db or live state")
	}
	w.e.FinalWorkers = 4
	r := w.run(Final)
	if !r.OK || r.Verified != r.Chunks || r.Batches == 0 || r.Repaired != 1 {
		t.Fatal(r)
	}
	w.mustMatch()
	if _, err = (WriteCost{}).estimate(time.Second, &Round{Differ: 1, PendingRows: 1, PendingBytes: 10}); err == nil {
		t.Fatal("expected unknown write cost")
	}
}

func TestLegacyWriteCostsRequireTheCurrentEpochDirectionAndRound(t *testing.T) {
	home := t.TempDir()
	base := time.Now().UTC().Truncate(time.Second)
	round := func(id string, offset time.Duration) Round {
		return Round{ID: id, OK: true, End: base.Add(offset).Format(time.RFC3339Nano)}
	}
	old, valid, other, latest := round("old", -time.Minute), round("valid", time.Second), round("other", 2*time.Second), round("latest", 3*time.Second)
	old.RowsWritten, old.BytesWritten, old.EEWriteMs = 1, 1, 10000
	valid.RowsWritten, valid.BytesWritten, valid.EEWriteMs = 2, 100, 10
	other.Reverse, other.RowsWritten, other.BytesWritten, other.CEWriteMs = true, 1, 1, 999
	for _, v := range []*Round{&old, &valid, &other, &latest} {
		if err := appendRound(home, v); err != nil {
			t.Fatal(err)
		}
	}
	g := &Global{Epoch: Epoch{At: base.Format(time.RFC3339)}, Last: &latest}
	c := legacyWriteCost(home, g, false)
	if c.NSPerRow != float64(5*time.Millisecond) || c.NSPerByte != float64(100*time.Microsecond) {
		t.Fatal(c)
	}
	g.Last.ID = "unrelated"
	if v := legacyWriteCost(home, g, false); v != (WriteCost{}) {
		t.Fatalf("used unbound history: %+v", v)
	}
}

type exitingReader struct {
	Store
	checkpoint string
}

func (s exitingReader) ExactBatch(ctx context.Context, table *Table, ranges []Range, snap int64) ([]Digest, error) {
	if table.Name == "b" {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var chunks []trialChunk
			ok, err := readJSON(s.checkpoint, &chunks)
			if err != nil {
				return nil, err
			}
			if ok && len(chunks) == 5 && chunks[4].Result == "equal" {
				os.Exit(73) // test subprocess: bypass deferred flushes and unlocks
			}
			time.Sleep(time.Millisecond)
		}
		return nil, errors.New("completed table was not checkpointed")
	}
	return readBatch(ctx, s.Store, table, ranges, snap)
}

func TestRehearsalSurvivesAbruptProcessExit(t *testing.T) {
	w := newWorld(t)
	const env = "QT_KING_TEST_REHEARSAL_PROCESS_DIR"
	root := os.Getenv(env)
	child := root != ""
	if !child {
		root = t.TempDir()
	}
	w.e.Home, w.e.Workers = root, 1
	for _, id := range []string{"app.a", "app.b"} {
		w.fill(w.ce, id, "plain", 1, 450)
		w.fill(w.ee, id, "plain", 1, 450)
	}
	dir := filepath.Join(root, "rehearsals", "crash")
	if child {
		src := exitingReader{w.ce, filepath.Join(dir, "chunks", "app.a.json")}
		w.e.Open = func(context.Context) (Store, Store, error) { return src, w.ee, nil }
		r, err := w.e.Rehearse(context.Background(), dir, false)
		t.Fatalf("child returned instead of exiting: %+v, %v", r, err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRehearsalSurvivesAbruptProcessExit$")
	cmd.Env = append(os.Environ(), env+"="+root)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 73 {
		t.Fatalf("subprocess: %v %s", err, out)
	}
	r, err := w.e.Rehearse(context.Background(), dir, true)
	if err != nil || !r.OK || r.Resumed != 5 || r.Chunks != 10 || r.Verified != 10 {
		t.Fatalf("fresh process resumed: %+v, %v", r, err)
	}
}
