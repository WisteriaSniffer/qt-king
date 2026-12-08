package tenant

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"qt-king/internal/dbtest"
	"qt-king/internal/record"
)

func TestCompareClassifies(t *testing.T) {
	ce := map[string]string{"version": "5.7.25-OceanBase_CE-v4.2.0.0", "max_allowed_packet": "268435456", "ob_query_timeout": "120000000",
		"sql_mode": "STRICT_ALL_TABLES", "lower_case_table_names": "1", "ob_sql_work_area_percentage": "5", "same": "1", "only_ce": "x"}
	ee := map[string]string{"version": "5.7.25-OceanBase-v4.2.5.7", "max_allowed_packet": "16777216", "ob_query_timeout": "999000000",
		"sql_mode": "STRICT_ALL_TABLES,NO_AUTO_CREATE_USER", "lower_case_table_names": "0", "ob_sql_work_area_percentage": "10", "same": "1"}
	got := map[string]Kind{}
	for name := range equal {
		if _, exists := ce[name]; !exists {
			ce[name], ee[name] = "1", "1"
		}
	}
	for _, d := range Compare(ce, ee) {
		got[d.Name] = d.Kind
	}
	want := map[string]Kind{"version": Inherent, "max_allowed_packet": MustFix, "sql_mode": MustFix,
		"lower_case_table_names": Blocker, "ob_sql_work_area_percentage": Review}
	if len(got) != len(want) {
		t.Fatalf("差异项不对（企业版更大的超时、相同的值、只在一端有的变量都不应列出）：%v", got)
	}
	for name, kind := range want {
		if got[name] != kind {
			t.Errorf("%s 应归为 %s，实际 %s", name, kind, got[name])
		}
	}
}

func TestMissingRequiredVariablesAreBlockers(t *testing.T) {
	ce, ee := map[string]string{}, map[string]string{}
	for _, required := range []map[string]bool{fixed, equal, atLeast} {
		for k := range required {
			ce[k], ee[k] = "1", "1"
		}
	}
	delete(ce, "sql_mode")
	delete(ee, "lower_case_table_names")
	delete(ce, "ob_query_timeout")
	delete(ee, "ob_query_timeout")
	diffs := Compare(ce, ee)
	if len(diffs) != 3 {
		t.Fatalf("missing checks: %+v", diffs)
	}
	for _, d := range diffs {
		if d.Kind != Blocker {
			t.Fatalf("silently accepted %+v", d)
		}
	}
	target := &dbtest.Fake{}
	diffs = append([]Diff{{Name: "other", Kind: MustFix}}, diffs...)
	if _, err := Align(context.Background(), target, "EE", diffs, nil); err == nil || len(target.Execs) != 0 {
		t.Fatal("alignment must stop before the first write")
	}
}

func TestStatementQuoting(t *testing.T) {
	if got := Statement("max_allowed_packet", "268435456"); got != "SET GLOBAL max_allowed_packet = 268435456" {
		t.Fatal(got)
	}
	if got := Statement("sql_mode", "A,B"); got != "SET GLOBAL sql_mode = 'A,B'" {
		t.Fatal(got)
	}
}

func TestAlignRecordsBeforeAndAfter(t *testing.T) {
	value := "16777216"
	ee := &dbtest.Fake{Name: "EE"}
	ee.Handlers = []dbtest.Handler{
		{Match: "SET GLOBAL max_allowed_packet", Fn: func(string) ([][]*string, error) { value = "268435456"; return nil, nil }},
		{Match: "SHOW GLOBAL VARIABLES WHERE", Fn: func(string) ([][]*string, error) {
			return dbtest.Rows(dbtest.Row("max_allowed_packet", value)), nil
		}},
		{Match: "DBA_OB_SYS_VARIABLES", Rows: dbtest.Rows(dbtest.Row("2026-12-04 11:53:12.000000"))},
	}
	home := t.TempDir()
	log, _ := record.OpenLog(home)
	log.Now = func() time.Time { return time.Date(2026, 12, 4, 11, 53, 12, 0, time.Local) }
	diffs := []Diff{{Name: "max_allowed_packet", CE: "268435456", EE: "16777216", Kind: MustFix}, {Name: "version", CE: "a", EE: "b", Kind: Inherent}}
	done, err := Align(context.Background(), ee, "企业版租户 biz", diffs, log)
	if err != nil || len(done) != 1 || len(ee.Execs) != 1 {
		t.Fatalf("只应执行必须对齐的那一项：%v %v %q", err, done, ee.Execs)
	}
	changes, _ := record.ReadChanges(filepath.Join(home, "logs", "changes.jsonl"))
	c := changes[0]
	if len(changes) != 1 || c.Status != "done" || c.Before != "16777216" || c.After != "268435456" ||
		c.Rollback != "SET GLOBAL max_allowed_packet = 16777216" || !strings.Contains(c.Verified, "2026-12-04 11:53:12") {
		t.Fatalf("变更记录不完整：%+v", changes)
	}
}

func TestAlignDoesNothingWithoutARecord(t *testing.T) {
	ee := &dbtest.Fake{Name: "EE", Handlers: []dbtest.Handler{{Match: ""}}}
	log := &record.Log{Path: filepath.Join(t.TempDir(), "missing", "changes.jsonl"), Now: time.Now}
	_, err := Align(context.Background(), ee, "x", []Diff{{Name: "sql_mode", CE: "A", EE: "B", Kind: MustFix}}, log)
	if err == nil || len(ee.Execs) != 0 {
		t.Fatalf("记录写不进去时不应执行任何语句：%v %q", err, ee.Execs)
	}
}

func TestAlignReportsValueThatDidNotStick(t *testing.T) {
	ee := &dbtest.Fake{Name: "EE", Handlers: []dbtest.Handler{
		{Match: "SET GLOBAL"},
		{Match: "SHOW GLOBAL VARIABLES WHERE", Rows: dbtest.Rows(dbtest.Row("sql_mode", "B"))},
		{Match: "DBA_OB_SYS_VARIABLES", Err: errors.New("no privilege")},
	}}
	home := t.TempDir()
	log, _ := record.OpenLog(home)
	_, err := Align(context.Background(), ee, "x", []Diff{{Name: "sql_mode", CE: "A", EE: "B", Kind: MustFix}}, log)
	changes, _ := record.ReadChanges(filepath.Join(home, "logs", "changes.jsonl"))
	if err == nil || changes[0].Status != "failed" || !strings.Contains(record.Markdown(changes), "失败") {
		t.Fatalf("设置后值没变应当记为失败：%v %+v", err, changes)
	}
}
