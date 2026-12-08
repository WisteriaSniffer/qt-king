//go:build !linux

package disk

import "syscall"

func allocationUnit(fs *syscall.Statfs_t) int64 { return int64(fs.Bsize) }
