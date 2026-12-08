package check

import (
	"context"
	"errors"
	"strings"
	"testing"

	"qt-king/internal/config"
	"qt-king/internal/dbtest"
)

type unavailableKube struct{}

func (unavailableKube) Run(context.Context, []byte, ...string) ([]byte, error) {
	return nil, errors.New("unavailable")
}

func TestCheckRequiresReadableDirectionAndIdleTarget(t *testing.T) {
	target := &dbtest.Fake{Handlers: []dbtest.Handler{
		{Match: "information_schema.TABLES"},
		{Match: "GV$OB_PROCESSLIST", Rows: dbtest.Rows(dbtest.Row("app", "writer", 1))},
		{Match: "SHOW GRANTS", Rows: dbtest.Rows(dbtest.Row("GRANT ALL PRIVILEGES ON *.*"))},
	}}
	r := run{ctx: context.Background(), Env: Env{Cfg: &config.Config{Schemas: []string{"app"}}, Kube: unavailableKube{}, EE: target}}
	if s, _, _ := r.qingteng(); s != Fail {
		t.Fatal("unreadable Kubernetes configuration passed")
	}
	if s, _, _ := r.target(); s != Fail {
		t.Fatal("active target passed")
	}
}

func side(name, edition, version, tenant string, vars map[string]string, extra ...dbtest.Handler) *dbtest.Fake {
	var rows [][]*string
	for k, v := range vars {
		rows = append(rows, dbtest.Row(k, v))
	}
	for i := 0; i < 25; i++ {
		rows = append(rows, dbtest.Row("filler_"+string(rune('a'+i)), "1"))
	}
	base := []dbtest.Handler{
		{Match: "OB_VERSION()", Rows: dbtest.Rows(dbtest.Row(version, edition, tenant))},
		{Match: "SHOW GLOBAL VARIABLES", Rows: rows},
		{Match: "character_set_client", Rows: dbtest.Rows(dbtest.Row("utf8mb4", "utf8mb4", "utf8mb4", 4))},
		{Match: "HEX(CAST(0.1e0", Rows: dbtest.Rows(make([]*string, len(probes)))},
		{Match: "UNIX_TIMESTAMP(NOW(3))", Rows: dbtest.Rows(dbtest.Row("1796364276.5"))},
		{Match: "SELECT 1", Rows: dbtest.Rows(dbtest.Row(1))},
	}
	return &dbtest.Fake{Name: name, Handlers: append(extra, base...)}
}

func byID(results []Result) map[string]Result {
	out := map[string]Result{}
	for _, r := range results {
		out[r.ID] = r
	}
	return out
}

func TestRunReportsEachItem(t *testing.T) {
	cfg := &config.Config{Home: t.TempDir(), Schemas: []string{"qt"}, CEEndpoint: "ob-svc:2881",
		CE: config.Side{Label: "CE", Version: "4.2.0.0", Tenant: "qt"}, EE: config.Side{Label: "EE", Version: "4.2.5.7", Tenant: "biz"}}
	vars := func(packet, dir string) map[string]string {
		out := map[string]string{"max_allowed_packet": packet, "datadir": dir}
		for _, k := range strings.Fields("auto_increment_increment auto_increment_offset character_set_database character_set_server collation_database collation_server explicit_defaults_for_timestamp lower_case_table_names ob_query_timeout ob_trx_idle_timeout ob_trx_timeout sql_mode time_zone tx_isolation") {
			out[k] = "1"
		}
		return out
	}
	ce := side("CE", "5.7.25-OceanBase_CE-v4.2.0.0", "4.2.0.0", "qt", vars("268435456", "/a"),
		dbtest.Handler{Match: "COUNT(DISTINCT TABLE_SCHEMA, TABLE_NAME)", Rows: dbtest.Rows(dbtest.Row(0))},
		dbtest.Handler{Match: "LENGTH(COLUMN_COMMENT)", Rows: nil})
	ee := side("EE", "5.7.25-OceanBase-v4.2.5.7", "4.2.5.7", "biz", vars("16777216", "/b"))
	got := byID(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: ee}))

	if got["1"].Status != Pass {
		t.Errorf("身份应当通过：%+v", got["1"])
	}
	if r := got["2"]; r.Status != Fail || !strings.Contains(r.Detail, "max_allowed_packet（CE=268435456，企业版=16777216）") ||
		!strings.Contains(r.Remedy, "tenant align") || strings.Contains(r.Detail, "datadir（") {
		t.Errorf("变量差异应当列出必须对齐的项，并给出处理办法：%+v", r)
	}
	if got["4"].Status != Pass || got["6"].Status != Pass {
		t.Errorf("字符集和格式应当通过：%+v %+v", got["4"], got["6"])
	}
	if r := got["10"]; r.Status == Fail || !strings.Contains(r.Detail, "到 CE 的语句往返中位") || !strings.Contains(r.Detail, "到 EE 的语句往返中位") {
		t.Errorf("管理机一项应当给出到两端的语句往返耗时：%+v", r)
	}
	if got["8"].Status != Skip || got["9"].Status != Skip {
		t.Errorf("没有加 --full、没有集群时应当跳过：%+v %+v", got["8"], got["9"])
	}
	// 测试没有准备表清单的回答：单项失败不影响其他项，也不会中断。
	if got["5"].Status != Fail || len(got) != 10 || !Failed(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: ee})) {
		t.Errorf("查询失败的项应当记为不通过：%+v", got["5"])
	}
}

func TestIdentityMismatchFails(t *testing.T) {
	cfg := &config.Config{Home: t.TempDir(), Schemas: []string{"qt"},
		CE: config.Side{Label: "CE", Version: "4.2.0.0", Tenant: "qt"}, EE: config.Side{Label: "EE", Version: "4.2.5.7", Tenant: "biz"}}
	ce := side("CE", "5.7.25-OceanBase_CE-v4.2.0.0", "4.2.0.0", "qt", nil)
	wrong := side("EE", "5.7.25-OceanBase_CE-v4.2.0.0", "4.2.5.7", "biz", nil) // 目标其实是社区版
	got := byID(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: wrong}))
	if got["1"].Status != Fail || !strings.Contains(got["1"].Detail, "发行版") {
		t.Fatalf("目标是社区版时身份检查应当不通过：%+v", got["1"])
	}
}

func TestReversePrerequisitesAreCheckedOnlyWhenReverseSyncIsOn(t *testing.T) {
	cfg := &config.Config{Home: t.TempDir(), Schemas: []string{"qt"}, CEEndpoint: "ob-svc:2881",
		CE: config.Side{Label: "CE", Version: "4.2.0.0", Tenant: "qt"}, EE: config.Side{Label: "EE", Version: "4.2.5.7", Tenant: "biz"}}
	ce := side("CE", "5.7.25-OceanBase_CE-v4.2.0.0", "4.2.0.0", "qt", nil)
	var asked []string
	catalog := []dbtest.Handler{
		{Match: "FROM information_schema.TABLES WHERE TABLE_SCHEMA IN", Rows: dbtest.Rows(dbtest.Row("qt", "t_agent", 10, 1024))},
		{Match: "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA IN", Rows: dbtest.Rows(
			dbtest.Row("qt", "t_agent", 1, "id", "int(11)", "NO", "<NULL>", "auto_increment", "", "int", "PRI"),
			dbtest.Row("qt", "t_agent", 2, "name", "varchar(64)", "YES", "<NULL>", "", "utf8mb4_general_ci", "varchar", ""))},
		{Match: "FROM information_schema.STATISTICS", Rows: dbtest.Rows(dbtest.Row("qt", "t_agent", "PRIMARY", 0, 1, "id", 0, "BTREE"))},
		{Match: "SELECT OWNER, OBJECT_NAME, OBJECT_ID FROM oceanbase.DBA_OBJECTS", Rows: dbtest.Rows(dbtest.Row("qt", "t_agent", 500001))},
		{Match: "UNIX_TIMESTAMP(NOW(6))", Rows: dbtest.Rows(dbtest.Row("1796452732163963"))},
	}
	inventory := dbtest.Handler{Match: "SELECT OWNER, OBJECT_NAME FROM oceanbase.DBA_OBJECTS", Rows: dbtest.Rows(dbtest.Row("qt", "t_agent"))}
	historical := dbtest.Handler{Match: "AS OF SNAPSHOT", Fn: func(q string) ([][]*string, error) {
		asked = append(asked, q)
		return dbtest.Rows(dbtest.Row(1)), nil
	}}
	ee := side("EE", "5.7.25-OceanBase-v4.2.5.7", "4.2.5.7", "biz", nil, append([]dbtest.Handler{inventory, historical}, catalog...)...)

	// 没有打开时不多出这一项。
	if got := byID(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: ee})); len(got) != 10 {
		t.Fatalf("REVERSE_SYNC 关着时不应检查反向同步的前提：%d 项", len(got))
	}
	cfg.ReverseSync = true
	got := byID(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: ee}))
	if r := got["11"]; r.Status != Pass || !strings.Contains(r.Detail, "按历史时点读取 qt.t_agent 成功") || len(asked) != 1 ||
		!strings.Contains(asked[0], "FROM `qt`.`t_agent` AS OF SNAPSHOT 1796452731163963000") {
		t.Fatalf("反向同步的前提应当通过，并且是用引擎的写法在企业版上按历史时点读：%+v %v", r, asked)
	}
	// 企业版的两份表清单对不上：不能拿它当源。
	missing := side("EE", "5.7.25-OceanBase-v4.2.5.7", "4.2.5.7", "biz", nil,
		append([]dbtest.Handler{{Match: "SELECT OWNER, OBJECT_NAME FROM oceanbase.DBA_OBJECTS", Rows: dbtest.Rows(dbtest.Row("qt", "t_agent"), dbtest.Row("qt", "hidden"))}, historical}, catalog...)...)
	if r := byID(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: missing}))["11"]; r.Status != Fail || !strings.Contains(r.Detail, "qt.hidden") {
		t.Fatalf("企业版表清单不完整时应当不通过：%+v", r)
	}
	// 企业版读不了历史时点。
	refuse := side("EE", "5.7.25-OceanBase-v4.2.5.7", "4.2.5.7", "biz", nil,
		append([]dbtest.Handler{inventory, {Match: "AS OF SNAPSHOT", Err: errors.New("ERROR 4344 invalid timestamp")}}, catalog...)...)
	if r := byID(Run(context.Background(), Env{Cfg: cfg, CE: ce, EE: refuse}))["11"]; r.Status != Fail || !strings.Contains(r.Remedy, "不能打开 REVERSE_SYNC") {
		t.Fatalf("企业版读不了历史时点时应当不通过：%+v", r)
	}
}
