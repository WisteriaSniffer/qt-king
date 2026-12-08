//go:build !linux

package db

import "syscall"

// 管理机都是 Linux。其他系统上只有保活探测，开发时够用。
func socketOptions(_, _ string, _ syscall.RawConn) error { return nil }
