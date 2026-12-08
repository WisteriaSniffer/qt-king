package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const good = `# 注释
CE_HOST=192.0.2.1
CE_PORT=2881
CE_TENANT=qt
CE_USER=root
CE_PASSWORD='p@ss#1!'
CE_VERSION=4.2.0.0
CE_ENDPOINT=ob-svc:2881
EE_HOST=192.0.2.2
EE_PORT=2883
EE_TENANT=biz
EE_CLUSTER=main
EE_USER=root
EE_PASSWORD=plain#value
EE_VERSION=4.2.5.7
SCHEMAS=qt_titan, qt_patrol
SYNC_INTERVAL=5m
`

func TestParseKeepsSpecialCharacters(t *testing.T) {
	v, err := Parse(strings.NewReader(good))
	if err != nil {
		t.Fatal(err)
	}
	// 口令里的 # ! @ 原样保留，不当作注释，也不展开。
	if v["CE_PASSWORD"] != "p@ss#1!" || v["EE_PASSWORD"] != "plain#value" {
		t.Fatalf("口令被改动了：%q %q", v["CE_PASSWORD"], v["EE_PASSWORD"])
	}
	for _, bad := range []string{"NOEQUALS", "lower=1", "A='unclosed", "A=1\nA=2", "A='it's'"} {
		if _, err := Parse(strings.NewReader(bad)); err == nil {
			t.Errorf("应当拒绝：%q", bad)
		}
	}
}

func TestFromValues(t *testing.T) {
	v, _ := Parse(strings.NewReader(good))
	c, err := FromValues("/data/king", v)
	if err != nil {
		t.Fatal(err)
	}
	if c.EE.Login() != "root@biz#main" || c.CE.Login() != "root@qt" || c.EE.Addr() != "192.0.2.2:2883" {
		t.Fatalf("登录名或地址不对：%s %s %s", c.EE.Login(), c.CE.Login(), c.EE.Addr())
	}
	if len(c.Schemas) != 2 || c.SyncInterval != 5*time.Minute || c.VerifyPeriod != 24*time.Hour || c.Namespace != "qtsa" || c.Kubectl != "kubectl" {
		t.Fatalf("默认值或清单不对：%+v", c)
	}
	if c.MaxFinal != 5*time.Minute || c.FinalWorkers != 8 || c.FinalCheck != "exact" {
		t.Fatalf("unexpected final-check defaults %s/%d", c.MaxFinal, c.FinalWorkers)
	}

	v["CE_PASSWORD"], v["EE_PORT"], v["SCHEMAS"], v["EE_USER"], v["MAX_LAG"] = "", "99999", "a;b", "root@biz", "soon"
	_, err = FromValues("/data/king", v)
	if err == nil {
		t.Fatal("应当报错")
	}
	for _, want := range []string{"CE_PASSWORD 未填写", "EE_PORT 不是有效的端口", "SCHEMAS 里的库名", "EE_USER 只填账号短名", "MAX_LAG 不是有效的时长"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("报错里应当一次列出“%s”：%v", want, err)
		}
	}
	if strings.Contains(err.Error(), "plain#value") {
		t.Fatal("报错里出现了口令")
	}
}

func TestFinalCheckMode(t *testing.T) {
	v, _ := Parse(strings.NewReader(good))
	for _, mode := range []string{"exact", "auto", "prepared", "typo"} {
		v["FINAL_CHECK"] = mode
		c, err := FromValues("/data/king", v)
		if mode == "typo" {
			if err == nil || !strings.Contains(err.Error(), "FINAL_CHECK") {
				t.Fatal("invalid final check mode accepted", err)
			}
		} else if err != nil || c.FinalCheck != mode {
			t.Fatal(mode, err)
		}
	}
}

func TestSameEntranceIsRejected(t *testing.T) {
	v, _ := Parse(strings.NewReader(good))
	v["EE_HOST"], v["EE_PORT"], v["EE_TENANT"], v["EE_CLUSTER"] = v["CE_HOST"], v["CE_PORT"], v["CE_TENANT"], ""
	if _, err := FromValues("/x", v); err == nil || !strings.Contains(err.Error(), "同一个入口") {
		t.Fatalf("两端指向同一个入口时应当拒绝：%v", err)
	}
}

func TestPasswordWhitespaceAndSchemaScope(t *testing.T) {
	v, err := Parse(strings.NewReader(strings.Replace(good, "EE_PASSWORD=plain#value", "EE_PASSWORD= edge#value \t", 1) + "APP_PASSWORD=Valid123 \t\r\n"))
	if err != nil || v["EE_PASSWORD"] != " edge#value \t" || v["APP_PASSWORD"] != "Valid123 \t" {
		t.Fatalf("raw password not preserved: %v", err)
	}
	if _, err := FromValues("/test", v); err == nil || strings.Contains(err.Error(), "Valid123") {
		t.Fatal("invalid application password must fail without disclosure")
	}
	delete(v, "APP_PASSWORD")
	for _, scope := range []string{", ,", "app, APP", "app,MySQL", "__recyclebin", "information_schema"} {
		v["SCHEMAS"] = scope
		if _, err := FromValues("/test", v); err == nil {
			t.Errorf("accepted unsafe scope %q", scope)
		}
	}
	v["SCHEMAS"] = "b,a"
	cfg, err := FromValues("/test", v)
	if err != nil || strings.Join(cfg.Schemas, ",") != "a,b" {
		t.Fatal("scope ordering", err)
	}
}

func TestLoadRefusesLoosePermissions(t *testing.T) {
	home := filepath.Join(t.TempDir(), "king")
	os.Mkdir(home, 0o700)
	path := filepath.Join(home, ".env")
	os.WriteFile(path, []byte(good), 0o644)
	if _, err := Load(home); err == nil || !strings.Contains(err.Error(), "0600") {
		t.Fatalf(".env 可被他人读取时应当拒绝：%v", err)
	}
	os.Chmod(path, 0o600)
	os.Chmod(home, 0o755)
	if _, err := Load(home); err == nil || !strings.Contains(err.Error(), "0700") {
		t.Fatalf("目录可被他人进入时应当拒绝：%v", err)
	}
	os.Chmod(home, 0o700)
	if _, err := Load(home); err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(strings.NewReader(Template)); err != nil {
		t.Fatalf("模板本身应当能解析：%v", err)
	}
}

func TestReverseSyncIsOnUnlessTurnedOff(t *testing.T) {
	for value, want := range map[string]bool{"": true, "on": true, "off": false} {
		v, _ := Parse(strings.NewReader(good))
		if value != "" {
			v["REVERSE_SYNC"] = value
		}
		c, err := FromValues("/data/king", v)
		if err != nil || c.ReverseSync != want {
			t.Errorf("REVERSE_SYNC=%q：%v，%v", value, c != nil && c.ReverseSync, err)
		}
	}
	v, _ := Parse(strings.NewReader(good))
	v["REVERSE_SYNC"] = "yes"
	if _, err := FromValues("/data/king", v); err == nil || !strings.Contains(err.Error(), "REVERSE_SYNC 只能是 on 或 off") {
		t.Errorf("写错的值应当报出来，不能悄悄当成开或关：%v", err)
	}
	// 模板生成出来就是打开的。
	if v, err := Parse(strings.NewReader(Template)); err != nil || v["REVERSE_SYNC"] != "on" {
		t.Errorf("模板里应当写明 REVERSE_SYNC=on：%v", err)
	}
}

func TestBackupRetentionAndFilesystemOptions(t *testing.T) {
	v, _ := Parse(strings.NewReader(good))
	c, err := FromValues("/profile", v)
	if err != nil || c.BackupFSVerity || c.BackupUndoMax != 0 {
		t.Fatal("unexpected default", err)
	}
	v["BACKUP_UNDO_RETENTION"] = "auto"
	if _, err := FromValues("/profile", v); err == nil {
		t.Fatal("missing maximum and CE space threshold")
	}
	v["BACKUP_UNDO_MAX"] = "2h"
	v["BACKUP_UNDO_MIN_FREE_MIB"] = "2048"
	v["BACKUP_FS_VERITY"] = "on"
	v["BACKUP_CAPACITY_USER"] = "observer"
	if _, err := FromValues("/profile", v); err == nil {
		t.Fatal("incomplete capacity account")
	}
	v["BACKUP_CAPACITY_PASSWORD"] = "test-value"
	c, err = FromValues("/profile", v)
	if err != nil || c.BackupUndoMax != 2*time.Hour || c.BackupMinFreeMiB != 2048 || !c.BackupFSVerity {
		t.Fatal("unexpected settings", err)
	}
}
