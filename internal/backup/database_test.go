package backup

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"qt-king/internal/dbtest"
	"qt-king/internal/mirror"
)

func TestRetentionAdviceRequiresASnapshotErrorFromCE(t *testing.T) {
	media := errors.New("archive disk full")
	if got := explainSnapshotError(media, time.Minute); got != media {
		t.Fatal("misdiagnosed local archive error", got)
	}
	server := &mysql.MySQLError{Message: "Request to read too old versioned data"}
	if got := explainSnapshotError(server, time.Minute); !errors.Is(got, server) || !strings.Contains(got.Error(), "60 秒") {
		t.Fatal(got)
	}
}

func TestArchiveReadsEveryDeclaredObject(t *testing.T) {
	ctx := context.Background()
	f := &dbtest.Fake{Handlers: []dbtest.Handler{
		{Match: "FROM information_schema.SCHEMATA", Rows: dbtest.Rows(dbtest.Row("a", "utf8mb4", "utf8mb4_bin"))},
		{Match: "SHOW CREATE DATABASE", Rows: dbtest.Rows(dbtest.Row("a", "CREATE DATABASE `a` DEFAULT CHARACTER SET = utf8mb4 REPLICA_NUM = 3"))},
		{Match: "OBJECT_TYPE, OBJECT_ID, LAST_DDL_TIME", Rows: dbtest.Rows(dbtest.Row("a", "a", "DATABASE", "101", "2026-12-03"))},
		{Match: "", Rows: nil},
	}}
	d := &database{store: mirror.SQLStore{S: f}}
	got, err := d.catalog(ctx, []string{"a"})
	if err != nil || len(got.Schemas) != 1 {
		t.Fatal(got, err)
	}
	f.Handlers[2].Rows = append(f.Handlers[2].Rows, dbtest.Row("a", "v", "VIEW", "2", "2026-12-03"))
	if _, err = d.catalog(ctx, []string{"a"}); err == nil {
		t.Fatal("silently omitted a view")
	}
}
func TestRestoreTableWritesAtomically(t *testing.T) {
	ctx := context.Background()
	table := fixture().Tables[0].Def
	for _, fail := range []bool{false, true} {
		f := &dbtest.Fake{Handlers: []dbtest.Handler{{Match: "INSERT"}, {Match: ""}}}
		if fail {
			f.Handlers[0].Err = errors.New("write failed")
		}
		d := &database{store: mirror.SQLStore{S: f}}
		_, err := d.load(ctx, &table, func(visit func([][]byte) error) (signature, error) { return signature{}, visit([][]byte{nil}) })
		if (err != nil) != fail || len(f.Execs) != 3 || f.Execs[0] != "BEGIN" || !strings.Contains(f.Execs[1], "(NULL)") {
			t.Fatal(f.Execs, err)
		}
		if fail && f.Execs[2] != "ROLLBACK" || !fail && f.Execs[2] != "COMMIT" {
			t.Fatal(f.Execs)
		}
	}
}

type shortSource struct{ *memory }

func (s shortSource) count(context.Context, *mirror.Table, int64) (uint64, error) { return 5, nil }
func TestSourceCountMustMatchSnapshotStream(t *testing.T) {
	src := shortSource{fixture()}
	_, err := create(context.Background(), src, testID, names, t.TempDir()+"/b", Options{})
	if err == nil || !slices.Equal(src.readSCN, []int64{1234}) {
		t.Fatal("accepted truncated source rows", err)
	}
}

// On CE 4.2.0.0 information_schema.TABLES.AUTO_INCREMENT is NULL for every table.
// The counters must come from the definitions, and that column must not be consulted.
func TestCountersComeFromTableDefinitions(t *testing.T) {
	const tail = " AUTO_INCREMENT_MODE = 'ORDER' DEFAULT CHARSET = utf8mb4"
	show := func(name, body string) dbtest.Handler {
		return dbtest.Handler{Match: "SHOW CREATE TABLE `a`.`" + name + "`", Rows: dbtest.Rows(dbtest.Row(name, "CREATE TABLE `"+name+"` (\n  `id` bigint(20) NOT NULL"+body+tail))}
	}
	f := &dbtest.Fake{Handlers: []dbtest.Handler{
		{Match: "information_schema.COLUMNS", Rows: dbtest.Rows(dbtest.Row("a", "seq"), dbtest.Row("a", "fresh"))},
		{Match: "information_schema.TABLES", Rows: dbtest.Rows(dbtest.Row("a", "seq"), dbtest.Row("a", "fresh"), dbtest.Row("a", "plain"))},
		show("seq", " AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) AUTO_INCREMENT = 1601"),
		show("fresh", " AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n)"),
		show("plain", "\n)"),
	}}
	got, err := (&database{store: mirror.SQLStore{S: f}}).counters(context.Background(), []string{"a"})
	if err != nil || len(got) != 2 || got["`a`.`seq`"] != 1601 {
		t.Fatal(got, err)
	}
	if n, listed := got["`a`.`fresh`"]; !listed || n != 0 {
		t.Fatal("an auto-increment table without a stated counter must be listed as zero", got)
	}
	for _, q := range f.Queries {
		if strings.Contains(q, "information_schema") && strings.Contains(q, "AUTO_INCREMENT") {
			t.Fatal("read the column that is NULL on CE: " + q)
		}
	}
	// 自增列清单里的表不在表清单里：两份目录不一致，不能当作没有计数器。
	f.Handlers[1].Rows = dbtest.Rows(dbtest.Row("a", "seq"))
	if _, err := (&database{store: mirror.SQLStore{S: f}}).counters(context.Background(), []string{"a"}); err == nil {
		t.Fatal("accepted inconsistent catalogs")
	}
}
