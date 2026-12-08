//go:build live

// 对真实的企业版做只读验证：驱动能否经 ODP 登录、会话设置是否被接受、各条元数据查询是否可用。
// 用法：QT_KING_LIVE_ENV=/path/to/.env go test -tags live ./internal/livetest/ -v
// 只读取 .env 里的 EE_* 项，不执行任何写入。
package livetest

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/mirror"
	"qt-king/internal/tenant"
)

func TestEnterpriseReadOnly(t *testing.T) {
	f, err := os.Open(os.Getenv("QT_KING_LIVE_ENV"))
	if err != nil {
		t.Skip("没有设置 QT_KING_LIVE_ENV")
	}
	defer f.Close()
	v, err := config.Parse(f)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(v["EE_PORT"])
	side := config.Side{Label: "EE", Host: v["EE_HOST"], Port: port, Tenant: v["EE_TENANT"], Cluster: v["EE_CLUSTER"],
		User: v["EE_USER"], Password: v["EE_PASSWORD"], Version: v["EE_VERSION"]}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var s db.Session
	for attempt := 1; ; attempt++ { // 从开发机到企业版的连接偶尔在握手时被重置
		if s, err = db.Open(ctx, side, db.Options{Init: mirror.SessionInit}); err == nil || attempt == 5 {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	id, err := db.Verified(ctx, s, side)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("身份：%+v", id)

	settings, err := s.Query(ctx, "SELECT @@session.time_zone, @@session.sql_mode, @@session.foreign_key_checks, @@session.recyclebin, @@character_set_client, @@collation_connection, CHAR_LENGTH('中文测试')")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(settings[0]))
	for i, f := range settings[0] {
		got[i] = db.Str(f)
	}
	t.Logf("会话设置：%v", got)
	if got[0] != "+00:00" || got[1] != "NO_AUTO_VALUE_ON_ZERO" || got[2] != "0" || got[3] != "0" || got[4] != "utf8mb4" || got[6] != "4" {
		t.Fatalf("会话设置没有生效：%v", got)
	}

	vars, err := tenant.Variables(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("全局变量 %d 个，max_allowed_packet=%s，ob_query_timeout=%s", len(vars), vars["max_allowed_packet"], vars["ob_query_timeout"])

	store := mirror.SQLStore{S: s}
	snap, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if age := time.Since(time.Unix(0, snap)); age < 0 || age > time.Minute {
		t.Fatalf("时点与本机时钟相差 %s", age)
	}
	schemas, err := store.Schemas(ctx, []string{"test", "no_such_schema"})
	if err != nil || len(schemas) != 1 {
		t.Fatalf("库清单：%v %v", schemas, err)
	}
	t.Logf("建库语句：%s", schemas["test"])
	entries, err := store.Catalog(ctx, []string{"test", "oceanbase"})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("表清单：%d 张", len(entries))
	sessions, err := s.Query(ctx, "SELECT `DB`, `USER`, COUNT(*) FROM oceanbase.GV$OB_PROCESSLIST WHERE `DB` IN ('test') GROUP BY `DB`, `USER`")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("test 库上的会话：%d 组", len(sessions))

	// 逐行读取：一个 4 MB 的值经驱动原样取回。
	size := 0
	if err := s.Stream(ctx, "SELECT REPEAT('ab', 2097152), NULL", func(row [][]byte) error {
		size = len(row[0])
		if row[1] != nil {
			t.Error("空值应当是 nil")
		}
		return nil
	}); err != nil || size != 4194304 {
		t.Fatalf("逐行读取：%d %v", size, err)
	}
}
