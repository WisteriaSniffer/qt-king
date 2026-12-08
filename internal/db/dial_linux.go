package db

import (
	"syscall"
	"time"
)

// tcpUserTimeout 是 Linux 的 TCP_USER_TIMEOUT。标准库没有为每种架构都给出这个常量，数值在各架构上相同。
const tcpUserTimeout = 0x12

// socketOptions 让内核在已发送的数据超过 peerSilence 没有得到确认时断开连接。
// 保活只在连接空闲时起作用；一条语句发到一半对端没了，不设这一项就要等内核放弃重传。
// 设不上时照常连接，保活仍然有效。
func socketOptions(_, _ string, c syscall.RawConn) error {
	_ = c.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(peerSilence/time.Millisecond))
	})
	return nil
}
