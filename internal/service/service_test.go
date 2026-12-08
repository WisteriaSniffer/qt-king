package service

import (
	"strings"
	"testing"
)

func TestUnitLimitsTheMemoryOfTheSyncService(t *testing.T) {
	unit := Unit("/data/king")
	service := unit[strings.Index(unit, "[Service]"):strings.Index(unit, "[Install]")]
	for _, line := range []string{
		"ExecStart=/data/king/qt-king sync daemon --execute --home /data/king",
		"Restart=always",
		"MemoryMax=4G",
		"Environment=GOMEMLIMIT=3GiB",
	} {
		if !strings.Contains(service, "\n"+line+"\n") {
			t.Errorf("[Service] 里缺少 %s", line)
		}
	}
	// 超过 MemoryHigh 时系统只是让进程变慢，看上去像卡住。这里只设硬上限。
	if strings.Contains(unit, "MemoryHigh") {
		t.Error("不应设置 MemoryHigh")
	}
}
