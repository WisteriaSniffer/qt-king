//go:build live

package backup

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

var errTrialDisconnect = errors.New("batch trial disconnected the pinned session")

type disconnectAtCommit struct {
	db.Session
	after, pending, fired bool
}

func (s *disconnectAtCommit) Exec(ctx context.Context, q string, args ...any) error {
	if strings.HasPrefix(q, "INSERT INTO ") && strings.Contains(q, " (table_no,batch_no,object_id,row_count,digest) VALUES ") {
		s.pending = true
	}
	if q != "COMMIT" || !s.pending || s.fired {
		return s.Session.Exec(ctx, q, args...)
	}
	s.fired = true
	if s.after {
		if err := s.Session.Exec(ctx, q, args...); err != nil {
			return err
		}
	}
	_ = s.Session.Close()
	return errTrialDisconnect
}

// Explicit opt-in for an isolated CE. All DDL and rows belong to one freshly
// created random schema. The test never reads or restores an external archive.
func TestLiveBatchedRestoreDisconnect(t *testing.T) {
	profile := os.Getenv("QT_KING_BATCH_TRIAL_HOME")
	if profile == "" {
		t.Skip("requires an isolated CE profile explicitly selected for synthetic writes")
	}
	cfg, err := config.LoadCE(profile)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	conn := func() db.Session {
		s, err := db.Open(ctx, cfg.CE, db.Options{Init: mirror.SessionInit})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	s := conn()
	id, err := db.Verified(ctx, s, cfg.CE)
	if err != nil {
		t.Fatal(err)
	}
	schema := "qtk_batch_trial_" + strings.ToLower(rand.Text())
	qt := db.Ident(schema)
	run := func(q string) {
		t.Helper()
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE DATABASE " + qt + " DEFAULT CHARACTER SET utf8mb4")
	t.Cleanup(func() {
		if err := s.Exec(context.Background(), "DROP DATABASE IF EXISTS "+qt); err != nil {
			t.Error(err)
		}
	})
	run("CREATE TABLE " + qt + ".rows_test (id bigint NOT NULL AUTO_INCREMENT, payload varbinary(32) NOT NULL, PRIMARY KEY(id))")
	for start := 1; start <= 12345; start += 500 {
		var rows []string
		for i := start; i < start+500 && i <= 12345; i++ {
			rows = append(rows, fmt.Sprintf("(%d,X'00ff%04x')", i, i))
		}
		run("INSERT INTO " + qt + ".rows_test VALUES " + strings.Join(rows, ","))
	}
	run("ALTER TABLE " + qt + ".rows_test AUTO_INCREMENT=42000")
	dir := t.TempDir()
	scopes := []string{schema}
	archive := filepath.Join(dir, "synthetic.qtb")
	src := &database{store: mirror.SQLStore{S: s}}
	back, err := create(ctx, src, id, scopes, archive, Options{Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	run("DROP DATABASE " + qt)
	count := func() string {
		rows, err := s.Query(ctx, "SELECT COUNT(*) FROM "+qt+".rows_test")
		if err != nil {
			t.Fatal(err)
		}
		return db.Str(rows[0][0])
	}
	for i, after := range []bool{false, true} {
		lost := &disconnectAtCommit{Session: conn(), after: after}
		_, err := Restore(ctx, lost, cfg.CE, scopes, archive, dir, RestoreOptions{Execute: true, Resume: i > 0})
		if !lost.fired || !errors.Is(err, errTrialDisconnect) {
			t.Fatalf("disconnect %v: %v", after, err)
		}
		want := "0"
		if after {
			want = "4096"
		}
		if got := count(); got != want {
			t.Fatalf("disconnect after=%v: target has %s instead of %s", after, got, want)
		}
		t.Logf("disconnect after commit=%v, target rows=%s", after, want)
	}
	for range 2 {
		got, err := Restore(ctx, conn(), cfg.CE, scopes, archive, dir, RestoreOptions{Execute: true, Resume: true})
		if err != nil || got.Rows != 12345 || got.Seal != back.Seal {
			t.Fatal(err, got)
		}
	}
	tables, err := s.Query(ctx, "SHOW TABLES FROM "+qt)
	if err != nil || len(tables) != 1 || db.Str(tables[0][0]) != "rows_test" {
		t.Fatalf("ledger cleanup: %v %v", tables, err)
	}
	t.Log("12,345 rows verified twice, auto-increment floor checked, batch ledger removed")
}
