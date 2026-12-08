// Package disk measures space available to a process on the target filesystem.
package disk

import (
	"errors"
	"math"
	"syscall"
)

func AvailableBytes(path string) (int64, error) {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(path, &fs); err != nil {
		return 0, err
	}
	return availableBytes(&fs)
}

func availableBytes(fs *syscall.Statfs_t) (int64, error) {
	unit := allocationUnit(fs)
	if unit <= 0 || uint64(fs.Bavail) > math.MaxInt64/uint64(unit) {
		return 0, errors.New("文件系统的可用容量无效")
	}
	return int64(fs.Bavail) * unit, nil
}
