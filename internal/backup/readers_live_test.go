//go:build live

package backup

import (
	"context"
	"os"
	"testing"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

// Exercise the connection establishment used by parallel backups without
// opening an archive or reading business rows.
func TestLiveBackupReaderIdentity(t *testing.T) {
	home := os.Getenv("QT_KING_BACKUP_READER_CHECK_HOME")
	if home == "" {
		t.Skip("set QT_KING_BACKUP_READER_CHECK_HOME for the read-only CE check")
	}
	cfg, err := config.LoadCE(home)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	open := func(ctx context.Context) (db.Session, error) {
		return db.Open(ctx, cfg.CE, db.Options{Init: []string{"SET SESSION time_zone = '+00:00'"}})
	}
	s, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id, err := db.Verified(ctx, s, cfg.CE)
	if err != nil {
		t.Fatal(err)
	}
	key, err := TenantKey(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	d := &database{store: mirror.SQLStore{S: s}, connect: open, identity: id, tenantKey: key}
	defer d.close()
	for i := range 8 {
		if _, err := d.session(ctx, i); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("8 dedicated connections matched the same physical CE tenant, version %s", id.OBVersion)
}
