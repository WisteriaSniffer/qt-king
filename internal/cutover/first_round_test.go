package cutover

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFirstRoundNotificationBelongsToTheCompletedCutover(t *testing.T) {
	e := reverseEnv(t)
	ready := func(want bool) {
		t.Helper()
		if id, err := PendingFirstRound(e.sw.Home); err != nil || (id != "") != want {
			t.Fatalf("pending id=%q want ready=%t err=%v", id, want, err)
		}
	}
	e.sw.Execute = false
	e.mustRun(true)
	ready(false)
	e.sw.Execute = true
	e.mustRun(true)
	ready(true)
	rec, err := LoadRecord(e.sw.Home)
	if err != nil {
		t.Fatal(err)
	}
	if rec.CounterRound != rec.FinalRound || len(rec.CounterDDL) != 1 || !strings.HasSuffix(rec.CounterDDL[0], "AUTO_INCREMENT = 500") {
		t.Fatalf("counters not bound to stopped round: %+v", rec)
	}
	original := *rec
	for _, phase := range []string{"stopping-ee", "publishing-ee", "resuming-ee", "stopping-ce"} {
		rec.Phase = phase
		if err := writeJSON(e.sw.recordPath(), rec); err != nil {
			t.Fatal(err)
		}
		ready(false)
	}
	rec.Phase = "ee"
	rec.Cycle = "another-cycle"
	if err := writeJSON(e.sw.recordPath(), rec); err != nil {
		t.Fatal(err)
	}
	ready(false)
	rec.Cycle, rec.ReverseStarted = original.Cycle, false
	if err := writeJSON(e.sw.recordPath(), rec); err != nil {
		t.Fatal(err)
	}
	ready(false)
	if err := writeJSON(e.sw.recordPath(), &original); err != nil {
		t.Fatal(err)
	}
	ready(true)
	if err := FinishFirstRound(e.sw.Home); err != nil {
		t.Fatal(err)
	}
	ready(false)
	e.mustRun(false)
	ready(true)
	if err := writeJSON(e.sw.recordPath(), &original); err != nil {
		t.Fatal(err)
	}
	ready(false)
	if err := os.Remove(e.sw.recordPath()); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(e.sw.Home, "state", "last-return.json"), "old-cycle"); err != nil {
		t.Fatal(err)
	}
	ready(false)
}

func TestCutoutWithReverseDisabledDoesNotRequestAFirstRound(t *testing.T) {
	e := newEnv(t)
	e.mustRun(true)
	if _, err := os.Stat(firstRoundPath(e.sw.Home)); !os.IsNotExist(err) {
		t.Fatal("unexpected reverse wakeup", err)
	}
}
