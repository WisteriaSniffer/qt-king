package backup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/dbtest"
	"qt-king/internal/lock"
	"qt-king/internal/mirror"
)

type pausedTableLoad struct {
	*memory
	started, resume chan struct{}
}

func (p pausedTableLoad) load(ctx context.Context, t *mirror.Table, read func(func([][]byte) error) (signature, error)) (signature, error) {
	close(p.started)
	<-p.resume
	return p.memory.load(ctx, t, read)
}

func TestBackupAndRestoreShareTenantLockAcrossProfiles(t *testing.T) {
	ctx := context.Background()
	base, profile := t.TempDir(), t.TempDir()
	t.Setenv("QT_KING_RECOVERY_DIR", filepath.Join(base, "state", "ce-recovery"))
	t.Setenv("QT_KING_HOME", base)
	side := config.Side{Label: "CE", Tenant: testID.Tenant, Version: testID.OBVersion}
	session := func(created string) *dbtest.Fake {
		return &dbtest.Fake{Handlers: []dbtest.Handler{
			{Match: db.IdentityQuery, Rows: dbtest.Rows(dbtest.Row(testID.OBVersion, testID.Edition, testID.Tenant))},
			{Match: "SELECT TENANT_ID, CREATE_TIME", Rows: dbtest.Rows(dbtest.Row("1002", created))},
		}}
	}
	ce := session("2025-01-01 01:02:03.123456")
	source := Source{Open: func(context.Context) (db.Session, error) { return ce, nil }, Side: side}
	archive := filepath.Join(t.TempDir(), "synthetic.qtb")
	if _, err := create(ctx, fixture(), testID, names, archive, Options{}); err != nil {
		t.Fatal(err)
	}
	syncLock, err := lock.Acquire(base, "sync daemon")
	if err != nil {
		t.Fatal(err)
	}
	defer syncLock()
	held, err := lockTarget(ctx, ce, "full")
	if err != nil {
		t.Fatal("regular sync should coexist with backup", err)
	}
	t.Setenv("QT_KING_HOME", profile)
	if _, err = Restore(ctx, ce, side, names, archive, profile, RestoreOptions{Execute: true}); !errors.Is(err, lock.ErrBusy) {
		t.Fatal("restore entered during backup", err)
	}
	held.release()

	held, err = lockTarget(ctx, ce, "restore")
	if err != nil {
		t.Fatal(err)
	}
	full := func() error {
		_, err := Create(ctx, source, names, archive+".new", Options{})
		return err
	}
	other, err := lockTarget(ctx, session("2025-02-02 01:02:03.123456"), "full")
	if err != nil {
		t.Fatal("a different tenant was blocked", err)
	}
	other.release()

	dest := empty(fixture().Catalog)
	dest.fail = true
	paused := pausedTableLoad{dest, make(chan struct{}), make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := held.restore(ctx, paused, testID, "dr", names, archive, profile, RestoreOptions{Execute: true})
		done <- err
	}()
	select {
	case <-paused.started:
	case err := <-done:
		t.Fatal("restore exited before loading a table", err)
	case <-time.After(5 * time.Second):
		t.Fatal("restore did not reach the table load")
	}
	overlapErr := full()
	close(paused.resume)
	if err := <-done; err == nil || len(dest.Tables) == 0 {
		t.Fatal("expected a failed transaction after table creation", err)
	}
	held.release()
	if !errors.Is(overlapErr, lock.ErrBusy) {
		t.Fatal("backup entered between CREATE TABLE and data commit", overlapErr)
	}
	if err := full(); err == nil || !strings.Contains(err.Error(), "恢复尚未验收") {
		t.Fatal("published a backup of an interrupted restore", err)
	}
	retry, err := lockTarget(ctx, ce, "restore")
	if err != nil {
		t.Fatal(err)
	}
	defer retry.release()
	if _, err := retry.hasRestore(receipt{Seal: "another archive"}); err == nil {
		t.Fatal("unrelated archive replaced an unfinished restore")
	}
	dest.fail = false
	if _, err = retry.restore(ctx, dest, testID, "dr", names, archive, profile, RestoreOptions{Execute: true, Resume: true}); err != nil {
		t.Fatal(err)
	}
	if err := retry.allowBackup(); err != nil {
		t.Fatal("verified recovery still fenced", err)
	}
}

func TestArchiveDeletionRechecksLiveAndLegacyRestores(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("QT_KING_RECOVERY_DIR", dir)
	path := filepath.Join(t.TempDir(), "ce-archive.qtb")
	if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = lockArchive(file, path, syscall.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	if err = RemoveUnusedArchive(path); err == nil {
		t.Fatal("deleted open restore input")
	}
	file.Close()
	marker := filepath.Join(dir, "legacy.pending")
	if err := saveReceipt(marker, receipt{Seal: "known"}); err != nil {
		t.Fatal(err)
	}
	if err = RemoveUnusedArchive(path); err == nil || !strings.Contains(err.Error(), "未绑定归档") {
		t.Fatal(err)
	}
	if err := removeMarker(marker); err != nil {
		t.Fatal(err)
	}
	if err = RemoveUnusedArchive(path); err != nil {
		t.Fatal(err)
	}
}
