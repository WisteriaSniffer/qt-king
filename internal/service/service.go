// Package service 生成并安装增量同步的 systemd 服务。
package service

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Name 是服务单元的名字。
const Name = "qt-king-sync.service"

// UnitPath 是单元文件的位置。
const UnitPath = "/etc/systemd/system/" + Name

// 同步服务的内存上限。管理机往往同时是集群的控制节点，同步服务出了意外不能把整台机器的内存占满。
// 平时一轮只用几十 MB；已知最费内存的是几十 MB 一行的大对象，每个并发任务几百 MB。
// 超过 MemoryMax 时系统只结束这一个服务，30 秒后重新拉起，下一轮自动全量核对。
// GOMEMLIMIT 让程序在接近上限之前先回收内存，避免只是回收得不及时就被结束。
// 某个环境确实需要更多时，用 systemctl edit 加一份覆盖配置，不用换程序。
const (
	MemoryMax   = "4G"
	GoMemoryCap = "3GiB"
)

// Unit 返回单元文件的内容。服务停止时等当前这一块处理完，所以给了较长的停止时限。
func Unit(home string) string {
	binary := filepath.Join(home, "qt-king")
	return strings.Join([]string{
		"[Unit]",
		"Description=qt-king incremental sync (OceanBase CE -> EE)",
		"After=network-online.target",
		"Wants=network-online.target",
		"",
		"[Service]",
		"Type=simple",
		"User=root",
		"UMask=0077",
		"WorkingDirectory=" + home,
		"ExecStart=" + binary + " sync daemon --execute --home " + home,
		"Restart=always",
		"RestartSec=30",
		"KillSignal=SIGTERM",
		"TimeoutStopSec=600",
		"MemoryMax=" + MemoryMax,
		"Environment=GOMEMLIMIT=" + GoMemoryCap,
		"",
		"[Install]",
		"WantedBy=multi-user.target",
		"",
	}, "\n")
}

func systemctl(ctx context.Context, args ...string) error {
	out, err := exec.CommandContext(ctx, "systemctl", args...).CombinedOutput()
	if err != nil {
		first, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
		return fmt.Errorf("systemctl %s 失败：%s", strings.Join(args, " "), first)
	}
	return nil
}

// Install 写入单元文件并启用、启动服务。
func Install(ctx context.Context, home string) error {
	if err := os.WriteFile(UnitPath, []byte(Unit(home)), 0o644); err != nil {
		return err
	}
	if err := systemctl(ctx, "daemon-reload"); err != nil {
		return err
	}
	return systemctl(ctx, "enable", "--now", Name)
}

// Remove 停止并移除服务。
func Remove(ctx context.Context) error {
	if err := systemctl(ctx, "disable", "--now", Name); err != nil {
		return err
	}
	if err := os.Remove(UnitPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return systemctl(ctx, "daemon-reload")
}

// Status 返回 systemctl is-active 的结果，例如 active、inactive。
func Status(ctx context.Context) string {
	out, _ := exec.CommandContext(ctx, "systemctl", "is-active", Name).Output()
	return strings.TrimSpace(string(out))
}
