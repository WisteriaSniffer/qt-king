//go:build linux

package disk

import "syscall"

func allocationUnit(fs *syscall.Statfs_t) int64 {
	// Linux reports block counts in f_frsize units. f_bsize can instead be
	// the preferred I/O transfer size, e.g. 1 MiB on a 4 KiB Docker bind mount.
	if fs.Frsize != 0 {
		return int64(fs.Frsize)
	}
	return int64(fs.Bsize)
}
