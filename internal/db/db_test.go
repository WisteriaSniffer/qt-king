package db

import (
	"context"
	"strings"
	"testing"

	"qt-king/internal/config"
	"qt-king/internal/dbtest"
)

func TestIdentityVerify(t *testing.T) {
	ce := config.Side{Label: "CE", Version: "4.2.0.0", Tenant: "qt"}
	ee := config.Side{Label: "EE", Version: "4.2.5.7", Tenant: "biz"}
	community := Identity{OBVersion: "4.2.0.0", Edition: "5.7.25-OceanBase_CE-v4.2.0.0", Tenant: "qt"}
	enterprise := Identity{OBVersion: "4.2.5.7", Edition: "5.7.25-OceanBase-v4.2.5.7", Tenant: "biz"}
	if err := community.Verify(ce); err != nil {
		t.Fatal(err)
	}
	if err := enterprise.Verify(ee); err != nil {
		t.Fatal(err)
	}
	// 把社区版填成目标：版本和租户都对得上，也必须拒绝。这是防止写错库的最后一道保险。
	asTarget := config.Side{Label: "EE", Version: "4.2.0.0", Tenant: "qt"}
	if err := community.Verify(asTarget); err == nil || !strings.Contains(err.Error(), "发行版") {
		t.Fatalf("社区版不能作为写入目标：%v", err)
	}
	asSource := config.Side{Label: "CE", Version: "4.2.5.7", Tenant: "biz"}
	if err := enterprise.Verify(asSource); err == nil {
		t.Fatal("企业版不能作为源端")
	}
	if err := enterprise.Verify(config.Side{Label: "EE", Version: "4.2.5.7", Tenant: "other"}); err == nil {
		t.Fatal("租户不符应当拒绝")
	}
	if err := (Identity{OBVersion: "4.2.5.7", Edition: "8.0.36", Tenant: "biz"}).Verify(ee); err == nil {
		t.Fatal("不是 OceanBase 应当拒绝")
	}
}

func TestQuoting(t *testing.T) {
	if Quote(`a'b\c`) != `'a''b\\c'` || Ident("a`b") != "`a``b`" {
		t.Fatal(Quote(`a'b\c`), Ident("a`b"))
	}
}

func TestRoundTrip(t *testing.T) {
	fake := &dbtest.Fake{Name: "EE", Handlers: []dbtest.Handler{{Match: "SELECT 1", Rows: dbtest.Rows(dbtest.Row(1))}}}
	median, longest, err := RoundTrip(context.Background(), fake, 7)
	if err != nil || len(fake.Queries) != 7 || median < 0 || longest < median {
		t.Fatalf("应当执行 7 次并给出中位数和最大值：%v %v %v %d", median, longest, err, len(fake.Queries))
	}
	broken := &dbtest.Fake{Name: "EE"}
	if _, _, err := RoundTrip(context.Background(), broken, 3); err == nil {
		t.Fatal("查询失败时应当返回错误")
	}
}
