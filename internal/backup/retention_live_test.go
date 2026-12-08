//go:build live

package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

type loseUndoReply struct{ db.Session }

func (s loseUndoReply) Exec(ctx context.Context, q string, args ...any) error {
	err := s.Session.Exec(ctx, q, args...)
	if err == nil && strings.HasPrefix(q, "ALTER SYSTEM SET undo_retention") {
		s.Session.Close()
		return errors.New("simulated lost reply to committed parameter change")
	}
	return err
}

// The operator explicitly selects an isolated tenant. An estimated read time
// exercises the same planning, disk checks and updates as a much larger backup.
func TestLiveRetentionRecovery(t *testing.T) {
	home := os.Getenv("QT_KING_RETENTION_TRIAL_HOME")
	if home == "" {
		t.Skip("requires an isolated CE selected for temporary parameter changes")
	}
	cfg, err := config.LoadCE(home)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BackupUndoMax == 0 || cfg.BackupCapacityUser == "" {
		t.Fatal("provide the private test profile with an explicit ceiling and capacity account")
	}
	ctx := t.Context()
	open := func(ctx context.Context) (db.Session, error) {
		return db.Open(ctx, cfg.CE, db.Options{Init: mirror.SessionInit})
	}
	ce, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ce.Close()
	if _, err = db.Verified(ctx, ce, cfg.CE); err != nil {
		t.Fatal(err)
	}
	base, err := revision(ctx, ce)
	if err != nil {
		t.Fatal(err)
	}
	capacity := cfg.CE
	capacity.Tenant, capacity.User, capacity.Password = "sys", cfg.BackupCapacityUser, cfg.BackupCapacityPassword
	from := Source{Open: open, Side: cfg.CE, UndoMax: cfg.BackupUndoMax, MinNodeFree: int64(cfg.BackupMinFreeMiB) << 20,
		OpenCapacity: func(ctx context.Context) (db.Session, error) {
			return db.Open(ctx, capacity, db.Options{Init: []string{"SET time_zone='+00:00'"}})
		},
	}
	exercise := func(crash bool) error {
		g, e := lockTarget(ctx, ce, "retention trial")
		if e != nil {
			return e
		}
		defer g.release()
		if e = g.allowBackup(); e != nil {
			return e
		}
		nodes, ok, e := nodeValue(ctx, ce, base.seconds)
		if e != nil || !ok {
			return fmt.Errorf("inconsistent starting values: %v", e)
		}
		p := Capacity{Nodes: len(nodes), Retention: time.Duration(base.seconds) * time.Second, ReadTime: time.Duration(base.seconds*2/3+2) * time.Second}
		p.undo, e = planRetention(ctx, ce, from, g.tenantKey, p, filepath.Join(home, "test.qtb"))
		if e != nil {
			return e
		}
		write := ce
		if !crash {
			drop, e := open(ctx)
			if e != nil {
				return e
			}
			defer drop.Close()
			write = loseUndoReply{drop}
		}
		_, e = withRetention(ctx, g, from, p, write, func() (Summary, error) {
			if crash {
				os.Exit(45)
			}
			return Summary{}, errors.New("lost acknowledgement unexpectedly reached backup")
		})
		return e
	}
	if os.Getenv("QT_KING_RETENTION_CRASH_CHILD") == "1" {
		t.Fatal(exercise(true))
	}
	if err = exercise(false); err == nil || !strings.Contains(err.Error(), "simulated lost reply") {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		got, err := revision(ctx, ce)
		if err != nil || got.seconds != base.seconds || got.comment != base.comment {
			t.Fatal("original parameter not restored", err)
		}
		note, err := RetentionStatus(ctx, ce)
		if err != nil || note != "" {
			t.Fatal("outstanding recovery record", note, err)
		}
	}
	check()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLiveRetentionRecovery$")
	child.Env = append(os.Environ(), "QT_KING_RETENTION_CRASH_CHILD=1")
	log, err := child.CombinedOutput()
	var status *exec.ExitError
	if !errors.As(err, &status) || status.ExitCode() != 45 {
		t.Fatalf("child did not exit during backup: %s %v", log, err)
	}
	note, err := RetentionStatus(ctx, ce)
	if err != nil || note == "" {
		t.Fatal("missing durable intent", err)
	}
	if err = RecoverRetention(ctx, ce, cfg.CE); err != nil {
		t.Fatal(err)
	}
	check()
	t.Log("Recovered the original tenant parameter and comment after a lost DDL reply and after a separate backup process exited")
}
