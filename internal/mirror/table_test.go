package mirror

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"qt-king/internal/dbtest"
)

func sample() *Table {
	return &Table{Schema: "qt", Name: "t", Key: 0, Columns: []Column{
		{Name: "id", Type: "bigint", Kind: Number}, {Name: "name", Type: "varchar", Kind: Text},
		{Name: "score", Type: "float", Kind: Float}, {Name: "body", Type: "longblob", Kind: BlobLOB},
		{Name: "at", Type: "datetime", Kind: Time}, {Name: "flag", Type: "bit", Kind: Bytes}}}
}

func ptr(s string) *string { return &s }

func TestLiteral(t *testing.T) {
	cases := []struct {
		kind Kind
		raw  []byte
		want string
	}{
		{Number, nil, "NULL"},
		{Number, []byte("-42"), "-42"},
		{Number, []byte("1.50"), "1.50"},
		{Number, []byte("1; DROP TABLE x"), `'1; DROP TABLE x'`}, // 不像数字的一律加引号
		{Double, []byte("1.5e-07"), "1.5e-07"},
		{Float, []byte("0.10000000149011612"), "0.10000000149011612"},
		{Text, []byte(`it's a "test"\`), `'it\'s a "test"\\'`},
		{Text, []byte("中文\n第二行"), `'中文\n第二行'`},
		{Text, []byte(""), "''"},
		{Time, []byte("2026-12-04 10:00:00"), "'2026-12-04 10:00:00'"},
		{Bytes, []byte{0x01}, "x'01'"},
		{BlobLOB, []byte{0x00, '\'', 0x1a, 0xff}, "_binary'\\0\\'\\Z\xff'"},
		{TextLOB, []byte("a'b"), `'a\'b'`},
	}
	for _, c := range cases {
		if got := Literal(c.kind, c.raw); got != c.want {
			t.Errorf("Literal(%v, %q) = %s，应为 %s", c.kind, c.raw, got, c.want)
		}
	}
}

func TestStatements(t *testing.T) {
	tb := sample()
	r := Range{Lo: ptr("100"), Hi: ptr("200")}
	if got := tb.Where(r); got != " WHERE `id` > 100 AND `id` <= 200" {
		t.Fatal(got)
	}
	if got := tb.Where(Range{}); got != "" {
		t.Fatal(got)
	}
	light := tb.DigestSQL(r, 0, false)
	// 单精度先转双精度；大对象在轻量比对里只取长度；字符和二进制取十六进制。
	for _, want := range []string{"SELECT COUNT(*), IFNULL(SUM(CRC32(CONCAT_WS(',', IFNULL(`id`, 'N'), IFNULL(HEX(`name`), 'N'), IFNULL(CAST(`score` AS DOUBLE), 'N'), IFNULL(LENGTH(`body`), 'N'), IFNULL(`at`, 'N'), IFNULL(HEX(`flag`), 'N')))), 0) FROM `qt`.`t` WHERE"} {
		if !strings.Contains(light, want) {
			t.Fatalf("轻量摘要语句不对：%s", light)
		}
	}
	exact := tb.DigestSQL(r, 1796364276588471000, true)
	for _, want := range []string{"CONCAT(LENGTH(`body`), ':', MD5(`body`))", "FROM `qt`.`t` AS OF SNAPSHOT 1796364276588471000 WHERE `id` > 100", "SUBSTRING(d, 25, 8)"} {
		if !strings.Contains(exact, want) {
			t.Fatalf("精确摘要语句里没有 %s：%s", want, exact)
		}
	}
	if got := tb.RowDigestSQL(r, 5, "105", "106"); !strings.HasSuffix(got, " AS OF SNAPSHOT 5 WHERE `id` IN (105, 106)") {
		t.Fatal(got)
	}
	if got := tb.RowsSQL(Range{}, []string{"1", "2"}, 5); got != "SELECT `id`, `name`, CAST(`score` AS DOUBLE), `body`, `at`, `flag` FROM `qt`.`t` AS OF SNAPSHOT 5 WHERE `id` IN (1, 2)" {
		t.Fatal(got)
	}
	if got := tb.SplitSQL(Range{Lo: ptr("7")}, 0, 500); got != "SELECT `id` FROM `qt`.`t` WHERE `id` > 7 ORDER BY `id` LIMIT 1 OFFSET 499" {
		t.Fatal(got)
	}
	row := [][]byte{[]byte("1"), []byte("o'k"), []byte("0.5"), nil, []byte("2026-01-02 03:04:05"), {1}}
	if got := tb.InsertPrefix() + tb.ValuesTuple(row); got != "INSERT INTO `qt`.`t` (`id`, `name`, `score`, `body`, `at`, `flag`) VALUES (1, 'o\\'k', 0.5, NULL, '2026-01-02 03:04:05', x'01')" {
		t.Fatal(got)
	}
	named := &Table{Schema: "qt", Name: "n", Columns: []Column{{Name: "code", Type: "char", Kind: Text}}}
	if got := named.DeleteSQL([]string{"a'b"}); got != "DELETE FROM `qt`.`n` WHERE `code` IN ('a\\'b')" {
		t.Fatal(got)
	}
}

func TestQualifyCreate(t *testing.T) {
	got, err := QualifyCreate("qt", "t", "CREATE TABLE `t` (\n  `id` int NOT NULL\n) AUTO_INCREMENT = 5")
	if err != nil || got != "CREATE TABLE `qt`.`t` (\n  `id` int NOT NULL\n) AUTO_INCREMENT = 5" {
		t.Fatal(got, err)
	}
	if _, err := QualifyCreate("qt", "t", "CREATE VIEW `t` AS SELECT 1"); err == nil {
		t.Fatal("不是建表语句时应当报错")
	}
}

func TestAbsenceRequiresAnAuthoritativeSourceAnswer(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		number uint16
		ok     bool
	}{{1146, true}, {1142, false}, {1049, false}} {
		s := SQLStore{S: &dbtest.Fake{Handlers: []dbtest.Handler{{Match: "SHOW CREATE TABLE", Err: &mysql.MySQLError{Number: tc.number}}}}}
		if err := s.ConfirmAbsent(ctx, "app", "t"); (err == nil) != tc.ok {
			t.Fatalf("server code %d: %v", tc.number, err)
		}
	}
	s := SQLStore{S: &dbtest.Fake{Handlers: []dbtest.Handler{{Match: "DBA_OBJECTS", Rows: dbtest.Rows(dbtest.Row("app", "only_visible_in_objects"))}}}}
	if err := s.VerifyInventory(ctx, []string{"app"}, nil); err == nil {
		t.Fatal("partial source inventory accepted")
	}
	if err := s.VerifyInventory(ctx, []string{"app"}, []Entry{{Schema: "app", Name: "only_visible_in_objects"}}); err != nil {
		t.Fatal(err)
	}
}

func catalogFake(columns [][]*string) *dbtest.Fake {
	return &dbtest.Fake{Name: "CE", Handlers: []dbtest.Handler{
		{Match: "information_schema.TABLES", Rows: dbtest.Rows(dbtest.Row("qt", "good", 10, 1000), dbtest.Row("qt", "pair", 0, 0), dbtest.Row("qt", "shape", 0, 0), dbtest.Row("qt", "bare", 0, 0))},
		{Match: "information_schema.COLUMNS", Rows: columns},
		{Match: "information_schema.STATISTICS", Rows: dbtest.Rows(dbtest.Row("qt", "good", "PRIMARY", 0, 1, "id", 0, "BTREE"))},
		{Match: "DBA_OBJECTS", Rows: dbtest.Rows(dbtest.Row("qt", "good", 500885))},
	}}
}

func catalogColumns(goodType string) [][]*string {
	return dbtest.Rows(
		dbtest.Row("qt", "good", 1, "id", "int(11)", "NO", nil, "auto_increment", "", "int", "PRI"),
		dbtest.Row("qt", "good", 2, "v", goodType, "YES", "'x'", "", "utf8mb4_general_ci", "varchar", ""),
		dbtest.Row("qt", "pair", 1, "a", "int(11)", "NO", nil, "", "", "int", "PRI"),
		dbtest.Row("qt", "pair", 2, "b", "int(11)", "NO", nil, "", "", "int", "PRI"),
		dbtest.Row("qt", "shape", 1, "id", "int(11)", "NO", nil, "", "", "int", "PRI"),
		dbtest.Row("qt", "shape", 2, "g", "geometry", "YES", nil, "", "", "geometry", ""),
		dbtest.Row("qt", "bare", 1, "v", "int(11)", "YES", nil, "", "", "int", ""),
	)
}

func TestCatalog(t *testing.T) {
	entries, err := SQLStore{S: catalogFake(catalogColumns("varchar(32)"))}.Catalog(context.Background(), []string{"qt"})
	if err != nil {
		t.Fatal(err)
	}
	by := index(entries)
	good := by["qt.good"]
	if good.Table == nil || good.ID != "500885" || good.Table.Key != 0 || good.Table.Columns[1].Kind != Text || good.Table.Rows != 10 {
		t.Fatalf("正常的表解析不对：%+v", good)
	}
	for id, want := range map[string]string{"qt.pair": "主键不是单列", "qt.shape": "不在支持范围内", "qt.bare": "没有主键"} {
		if by[id].Table != nil || !strings.Contains(by[id].Problem, want) {
			t.Errorf("%s 应当因为“%s”不能同步：%+v", id, want, by[id])
		}
	}
	// 结构摘要：定义相同则相同，列类型变了就不同。
	same, _ := SQLStore{S: catalogFake(catalogColumns("varchar(32)"))}.Catalog(context.Background(), []string{"qt"})
	other, _ := SQLStore{S: catalogFake(catalogColumns("varchar(64)"))}.Catalog(context.Background(), []string{"qt"})
	if index(same)["qt.good"].Fingerprint != good.Fingerprint || index(other)["qt.good"].Fingerprint == good.Fingerprint {
		t.Fatal("结构摘要没有反映定义的异同")
	}
}

func TestWriteIsOneTransaction(t *testing.T) {
	fake := &dbtest.Fake{Name: "EE", Handlers: []dbtest.Handler{{Match: ""}}}
	tb := sample()
	rows := [][][]byte{{[]byte("1"), []byte("a"), nil, nil, nil, nil}, {[]byte("2"), []byte("b"), nil, nil, nil, nil}}
	if err := (SQLStore{S: fake}).Write(context.Background(), tb, rows, true); err != nil {
		t.Fatal(err)
	}
	if len(fake.Execs) != 4 || fake.Execs[0] != "BEGIN" || fake.Execs[1] != "DELETE FROM `qt`.`t` WHERE `id` IN (1, 2)" ||
		!strings.HasPrefix(fake.Execs[2], "INSERT INTO `qt`.`t` ") || !strings.Contains(fake.Execs[2], "), (2, 'b'") || fake.Execs[3] != "COMMIT" {
		t.Fatalf("语句顺序不对：%q", fake.Execs)
	}

	dup := &dbtest.Fake{Name: "EE", Handlers: []dbtest.Handler{{Match: "INSERT", Err: &mysql.MySQLError{Number: 1062, Message: "Duplicate entry"}}, {Match: ""}}}
	err := (SQLStore{S: dup}).Write(context.Background(), tb, rows, false)
	if !errors.Is(err, ErrDuplicate) || dup.Execs[len(dup.Execs)-1] != "ROLLBACK" {
		t.Fatalf("唯一键冲突应当回滚并返回 ErrDuplicate：%v %q", err, dup.Execs)
	}
}

func TestDigestParsing(t *testing.T) {
	fake := &dbtest.Fake{Name: "CE", Handlers: []dbtest.Handler{
		{Match: "SUBSTRING(d", Rows: dbtest.Rows(dbtest.Row(3, 99, 1, 2, 3, 4))},
		{Match: "CRC32", Rows: dbtest.Rows(dbtest.Row(3, 99))},
	}}
	exact, err := SQLStore{S: fake}.Digest(context.Background(), sample(), Range{}, 0, true)
	light, _ := SQLStore{S: fake}.Digest(context.Background(), sample(), Range{}, 0, false)
	if err != nil || exact.Count != 3 || exact.Exact != "3:1:2:3:4" || exact.Light != "3:99" || light.Light != exact.Light || light.Exact != "" {
		t.Fatalf("摘要解析不对：%+v %+v %v", exact, light, err)
	}
}

func TestPortableCreateKeepsStructureAndDropsStorageOptions(t *testing.T) {
	// 测试环境 CE 4.2.0.0 输出的原样，企业版 4.2.5.7 上由它建出来的表输出相同的形式。
	body := "CREATE TABLE `qt_patrol`.`abnormal_notifs` (\n  `id` bigint(20) NOT NULL AUTO_INCREMENT,\n  `detail` longtext DEFAULT NULL COMMENT '说明 = 文字',\n" +
		"  `created_at` datetime(3) DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `agent_id` (`detail`(20)) BLOCK_SIZE 16384 LOCAL\n)"
	got, err := PortableCreate(body + " AUTO_INCREMENT = 23 AUTO_INCREMENT_MODE = 'ORDER' DEFAULT CHARSET = utf8mb4 ROW_FORMAT = DYNAMIC COMPRESSION = 'zstd_1.3.8'" +
		" REPLICA_NUM = 3 BLOCK_SIZE = 16384 USE_BLOOM_FILTER = FALSE TABLET_SIZE = 134217728 PCTFREE = 0 COMMENT = '巡检的异常通知，it''s = \\'quoted\\' REPLICA_NUM = 9'")
	want := body + " AUTO_INCREMENT = 23 AUTO_INCREMENT_MODE = 'ORDER' DEFAULT CHARSET = utf8mb4 COMMENT = '巡检的异常通知，it''s = \\'quoted\\' REPLICA_NUM = 9'"
	if err != nil || got != want {
		t.Fatalf("改写结果不对：%v\n%s", err, got)
	}
	// 新版本多出来的存储选项同样去掉，排序规则留下。
	got, err = PortableCreate(body + " DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin ROW_FORMAT = DYNAMIC LOB_INROW_THRESHOLD = 4096 ENABLE_MACRO_BLOCK_BLOOM_FILTER = FALSE TABLEGROUP = 'g1'")
	if err != nil || got != body+" DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin" {
		t.Fatalf("改写结果不对：%v\n%s", err, got)
	}
	if got, err = PortableCreate(body); err != nil || got != body {
		t.Fatalf("没有表选项时应原样返回：%v\n%s", err, got)
	}
	for _, bad := range []string{
		body + " DEFAULT CHARSET = utf8mb4\n partition by hash(`id`) partitions 4", // 分区子句：不猜
		body + " COMMENT = '没有结束",
		body + " REPLICA_NUM =",
		"SELECT 1",
	} {
		if got, err := PortableCreate(bad); err == nil {
			t.Errorf("认不出来的写法应当报错，却得到：%s", got)
		}
	}
}
