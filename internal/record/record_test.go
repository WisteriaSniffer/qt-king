package record

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func TestChangeLifecycle(t *testing.T) {
	home := t.TempDir()
	log, err := OpenLog(home)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := log.Begin("企业版租户 biz", "SET GLOBAL x = 1", "0", "SET GLOBAL x = 0")
	// 执行之前记录已经落盘：即使进程此刻中断，也查得到打算做什么。
	planned, _ := ReadChanges(log.Path)
	if len(planned) != 1 || planned[0].Status != "planned" {
		t.Fatalf("执行前应当已有记录：%+v", planned)
	}
	log.Finish(a, "1", "读回", nil)
	b, _ := log.Begin("管理机", "systemctl enable | x", "inactive", "")
	log.Finish(b, "", "", errors.New("boom"))
	changes, _ := ReadChanges(log.Path)
	if len(changes) != 2 || changes[0].Status != "done" || changes[0].After != "1" || changes[1].Status != "failed" {
		t.Fatalf("同一处改动只保留最后的状态：%+v", changes)
	}
	md := Markdown(changes)
	if !strings.Contains(md, "`SET GLOBAL x = 1`") || !strings.Contains(md, `systemctl enable \| x`) || !strings.Contains(md, "失败：boom") {
		t.Fatalf("表格不对：\n%s", md)
	}
	if info, _ := os.Stat(log.Path); info.Mode().Perm() != 0o600 {
		t.Fatalf("变更记录的权限应为 0600：%v", info.Mode())
	}
}

func TestConcurrentProcessesDoNotShareChangeIDs(t *testing.T) {
	home := t.TempDir()
	var path string
	for i := 0; i < 2; i++ {
		log, err := OpenLog(home)
		if err != nil {
			t.Fatal(err)
		}
		log.Now = func() time.Time { return time.Unix(100, 0) }
		c, err := log.Begin("test", "change", "", "")
		if err != nil {
			t.Fatal(err)
		}
		if err = log.Finish(c, "", "checked", nil); err != nil {
			t.Fatal(err)
		}
		path = log.Path
	}
	changes, err := ReadChanges(path)
	if err != nil || len(changes) != 2 || changes[0].ID == changes[1].ID {
		t.Fatalf("lost a change: %+v %v", changes, err)
	}
}
