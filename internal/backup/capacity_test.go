package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/dbtest"
)

func capacitySource() (Source, *dbtest.Fake) {
	f := &dbtest.Fake{Name: "CE", Handlers: []dbtest.Handler{
		{Match: db.IdentityQuery, Rows: dbtest.Rows(dbtest.Row(testID.OBVersion, testID.Edition, testID.Tenant))},
		{Match: "SELECT TENANT_ID, CREATE_TIME", Rows: dbtest.Rows(dbtest.Row("1002", "2026-01-01"))},
		{Match: "SVR_IP, SVR_PORT, VALUE", Rows: dbtest.Rows(dbtest.Row("a", 2882, 1800), dbtest.Row("b", 2882, 3000))},
		{Match: "FROM information_schema.SCHEMATA", Rows: dbtest.Rows(dbtest.Row("app", "utf8mb4", "utf8mb4_bin"))},
		{Match: "TABLE_NAME, DATA_LENGTH", Rows: dbtest.Rows(dbtest.Row("app", "t", 9600*mib), dbtest.Row("app", "z", nil))},
		{Match: "SELECT OWNER, OBJECT_NAME FROM", Rows: dbtest.Rows(dbtest.Row("app", "t"), dbtest.Row("app", "z"))},
		{Match: "SELECT 1 FROM " + db.Ident("app") + "." + db.Ident("z") + " LIMIT 1"},
	}}
	return Source{Side: config.Side{Label: "CE", Tenant: testID.Tenant, Version: testID.OBVersion}, Readers: 8, Open: func(context.Context) (db.Session, error) { return f, nil }}, f
}

func TestCapacityPlanAndFullUseTheSameLimits(t *testing.T) {
	scopes := []string{"app"}
	root := t.TempDir()
	archive := filepath.Join(root, "new.qtb")
	state := filepath.Join(root, "recovery")
	t.Setenv("QT_KING_RECOVERY_DIR", state)
	source, f := capacitySource()
	p, err := Plan(t.Context(), source, scopes, archive)
	if err != nil || p.ReadTime != 20*time.Minute || p.readBudget() != p.ReadTime || p.Nodes != 2 || p.EmptyProbed != 1 || p.Tables != 2 {
		t.Fatal(p, err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 || len(f.Execs) != 0 {
		t.Fatalf("preview wrote files or database statements: %v %v %v", entries, err, f.Execs)
	}
	p.AvailableBytes = p.RequiredBytes
	if err := p.Check(); err != nil {
		t.Fatal("equal capacity and time limits should pass", err)
	}
	p.AvailableBytes--
	p.ReadTime += time.Second
	if err := p.Check(); err == nil || !strings.Contains(err.Error(), "空间不足") || !strings.Contains(err.Error(), "历史保留预算") {
		t.Fatal(err)
	}
	source.CatalogMiBPerSecond = 4
	if _, err := Create(t.Context(), source, scopes, archive, Options{}); err == nil || !strings.Contains(err.Error(), "历史保留预算") {
		t.Fatal("backup full entered the snapshot stream", err)
	}
	if _, err := os.Stat(archive); !os.IsNotExist(err) || len(f.Execs) != 0 || strings.Contains(strings.Join(f.Queries, "\n"), "SNAPSHOT") {
		t.Fatal("failed preflight created an archive or touched the database", err, f.Queries)
	}
}

func TestMeasuredCapacityIsBoundToTenantScopeReadersAndDisk(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	state := filepath.Join(dir, "recovery")
	t.Setenv("QT_KING_RECOVERY_DIR", state)
	source, f := capacitySource()
	path := filepath.Join(dir, "next.qtb")
	p, err := Plan(ctx, source, []string{"app"}, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	if err := p.record(Summary{ReadElapsed: 2400 * time.Second, ArchiveBytes: 100 * mib}); err != nil {
		t.Fatal(err)
	}
	source.CatalogMiBPerSecond = 512 // an optimistic input cannot override the slower run
	p, err = Plan(ctx, source, []string{"app"}, path)
	if err != nil || p.ReadTime != 2400*time.Second || p.RequiredBytes != 120*mib || p.rate != 4 {
		t.Fatal(p, err)
	}
	f.Handlers[4].Rows[0] = dbtest.Row("app", "t", 10000*mib)
	p, err = Plan(ctx, source, []string{"app"}, path)
	if err != nil || p.ReadTime != 2500*time.Second || p.RequiredBytes != 600*mib {
		t.Fatal("compression of newly added data was presumed", p, err)
	}
	source.Readers = 4
	source.CatalogMiBPerSecond = 0
	q, err := Plan(ctx, source, []string{"app"}, path)
	if err != nil || q.rate != 8 || p.samplePath == q.samplePath {
		t.Fatal("unrelated reader count reused history", q, err)
	}
	source.Readers = 8
	f.Handlers[1].Rows = dbtest.Rows(dbtest.Row("1002", "a different creation time"))
	q, err = Plan(ctx, source, []string{"app"}, path)
	if err != nil || q.samplePath == p.samplePath || q.rate != 8 {
		t.Fatal("recreated tenant reused history", q, err)
	}
	key := func(names []string, dev uint64) string { return capacityKey("tenant", testID, names, source, dev) }
	if key([]string{"a", "b"}, 1) != key([]string{"b", "a"}, 1) || key([]string{"a"}, 1) == key([]string{"b"}, 1) || key([]string{"a"}, 1) == key([]string{"a"}, 2) {
		t.Fatal("scope or filesystem binding incorrect")
	}
}

func TestUncertainCapacityCannotLookLikeAnEmptyBackup(t *testing.T) {
	for _, what := range []string{"nonempty zero statistic", "missing inventory", "missing node value", "no parameters", "invalid size", "existing archive"} {
		t.Run(what, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("QT_KING_RECOVERY_DIR", filepath.Join(dir, "state"))
			path := filepath.Join(dir, "next.qtb")
			source, f := capacitySource()
			switch what {
			case "nonempty zero statistic":
				f.Handlers[6].Rows = dbtest.Rows(dbtest.Row(1))
			case "missing inventory":
				f.Handlers[5].Rows = nil
			case "missing node value":
				f.Handlers[2].Rows[0][2] = nil
			case "no parameters":
				f.Handlers[2].Rows = nil
			case "invalid size":
				f.Handlers[4].Rows[0] = dbtest.Row("app", "t", "-1")
			case "existing archive":
				if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := Plan(t.Context(), source, []string{"app"}, path); err == nil {
				t.Fatal("invalid estimate accepted")
			}
		})
	}
}
