package backup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"qt-king/internal/db"
	"qt-king/internal/dbtest"
	"qt-king/internal/lock"
)

func undoFixture(t *testing.T) (Source, *dbtest.Fake, *undoRevision, targetGuard, Capacity) {
	t.Helper()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("QT_KING_RECOVERY_DIR", root)
	src, f := capacitySource()
	state := &undoRevision{60, 5, "site policy"}
	f.Handlers[2].Match = effectiveUndo
	f.Handlers[2].Fn = func(string) ([][]*string, error) {
		return dbtest.Rows(dbtest.Row("a", 2882, state.seconds), dbtest.Row("b", 2882, state.seconds)), nil
	}
	f.Handlers = append(f.Handlers, dbtest.Handler{Match: persistedUndo, Fn: func(string) ([][]*string, error) {
		return dbtest.Rows(dbtest.Row("", "ANY", 0, state.seconds, state.version, state.comment)), nil
	}},
		dbtest.Handler{Match: "ALTER SYSTEM SET undo_retention = ", Fn: func(q string) ([][]*string, error) {
			number, comment, ok := strings.Cut(strings.TrimPrefix(q, "ALTER SYSTEM SET undo_retention = "), " COMMENT ")
			if !ok {
				return nil, errors.New("missing ownership comment")
			}
			n, err := strconv.ParseInt(number, 10, 64)
			if err == nil {
				state.seconds = n
				state.comment = strings.Trim(comment, "'")
				state.version++
			}
			return nil, err
		}},
		dbtest.Handler{Match: "DATA_DISK_CAPACITY", Rows: dbtest.Rows(dbtest.Row("a", 2882, 200*mib, 20*mib), dbtest.Row("b", 2882, 180*mib, 30*mib))})
	src.MinNodeFree = 128 * mib
	src.UndoMax = time.Hour
	ctx := t.Context()
	key, err := TenantKey(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	g := targetGuard{tenantKey: key, pending: filepath.Join(root, key+".pending")}
	p := Capacity{Nodes: 2, Retention: time.Minute, ReadTime: 2 * time.Minute}
	p.undo, err = planRetention(ctx, f, src, key, p, filepath.Join(root, "archive.qtb"))
	if err != nil || len(f.Execs) != 0 || p.undo.Requested != 180 {
		t.Fatal(p, err, f.Execs)
	}
	return src, f, state, g, p
}

func TestTemporaryRetentionRestoresAfterCancelledBackup(t *testing.T) {
	src, f, state, g, p := undoFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := withRetention(ctx, g, src, p, f, func() (Summary, error) {
		msg, e := RetentionStatus(ctx, f)
		if state.seconds != 180 || e != nil || msg == "" || g.checkRetention() == nil {
			t.Fatal(state, msg, e)
		}
		cancel()
		return Summary{}, context.Canceled
	})
	if !errors.Is(err, context.Canceled) || state.seconds != 60 || g.checkRetention() != nil {
		t.Fatal(state, err)
	}
}

func TestRetentionRecoveryFencesOtherOperations(t *testing.T) {
	for _, which := range []string{"prior-to-set", "applied", "admin-new-value", "admin-same-value", "lost-confirmation"} {
		t.Run(which, func(t *testing.T) {
			src, f, state, g, p := undoFixture(t)
			ctx := t.Context()
			if err := saveReceipt(g.retentionPath(), p.undo); err != nil {
				t.Fatal(err)
			}
			if which != "prior-to-set" {
				state.seconds, state.version, state.comment = 180, 6, p.undo.Owner
				if which != "lost-confirmation" {
					if err := saveReceipt(g.retentionPath()+".applied", state.version); err != nil {
						t.Fatal(err)
					}
				}
			}
			if strings.HasPrefix(which, "admin") {
				state.version++
				if which == "admin-new-value" {
					state.seconds = 181
				}
			}
			held, err := lockTarget(ctx, f, "full")
			if err != nil {
				t.Fatal(err)
			}
			if err = RecoverRetention(ctx, f, src.Side); !errors.Is(err, lock.ErrBusy) {
				t.Fatal(err)
			}
			held.release()
			if g.allowBackup() == nil {
				t.Fatal("pending change did not fence another backup")
			}
			err = RecoverRetention(ctx, f, src.Side)
			if which == "prior-to-set" || which == "applied" || which == "lost-confirmation" {
				if err != nil || state.seconds != 60 || g.checkRetention() != nil {
					t.Fatal(state, err)
				}
			} else if err == nil || len(f.Execs) != 0 || g.checkRetention() == nil {
				t.Fatal("unattributed config reset", state, err, f.Execs)
			}
		})
	}
}

func TestAutoRetentionRejectsInadequateEvidenceBeforeChangingCE(t *testing.T) {
	for _, which := range []string{"upper limit", "insufficient space", "missing node", "inherited", "node override", "foreign sys connection"} {
		t.Run(which, func(t *testing.T) {
			src, f, _, g, p := undoFixture(t)
			switch which {
			case "upper limit":
				src.UndoMax = time.Minute
			case "insufficient space":
				src.MinNodeFree = 151 * mib
			case "missing node":
				f.Handlers[len(f.Handlers)-1].Rows = f.Handlers[len(f.Handlers)-1].Rows[:1]
			case "inherited":
				f.Handlers[7].Fn = nil
			case "node override":
				f.Handlers[7].Fn = nil
				f.Handlers[7].Rows = dbtest.Rows(dbtest.Row("zone1", "a", 2882, 60, 5))
			case "foreign sys connection":
				src.OpenCapacity = func(context.Context) (db.Session, error) {
					return &dbtest.Fake{Handlers: []dbtest.Handler{{Match: "CREATE_TIME", Rows: dbtest.Rows(dbtest.Row("other", "time"))}}}, nil
				}
			}
			if _, err := planRetention(t.Context(), f, src, g.tenantKey, p, filepath.Join(t.TempDir(), "a.qtb")); err == nil || len(f.Execs) != 0 {
				t.Fatal(err)
			}
			if _, err := os.Stat(g.retentionPath()); !os.IsNotExist(err) {
				t.Fatal("unexpected intent", err)
			}
		})
	}
}
