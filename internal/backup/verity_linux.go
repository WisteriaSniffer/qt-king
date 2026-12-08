//go:build linux && (amd64 || arm64)

package backup

import (
	"encoding/hex"
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

// Linux UAPI linux/fsverity.h. These ioctl numbers use the generic ioctl
// layout on the supported amd64 and arm64 management hosts.
func enableVerity(f *os.File) error {
	arg := struct {
		Version, Algorithm, BlockSize, SaltSize uint32
		SaltPointer                             uint64
		SigSize, Reserved                       uint32
		SigPointer                              uint64
		Padding                                 [11]uint64
	}{Version: 1, Algorithm: 1, BlockSize: 4096}
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), 0x40806685, uintptr(unsafe.Pointer(&arg)))
	if errno != 0 {
		return fmt.Errorf("文件系统无法为新归档启用 fs-verity：%w", errno)
	}
	return nil
}

func verityDigest(f *os.File) (string, error) {
	arg := struct {
		Algorithm, Size uint16
		Digest          [64]byte
	}{Size: 64}
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), 0xc0046686, uintptr(unsafe.Pointer(&arg)))
	if errno != 0 {
		return "", errno
	}
	if arg.Algorithm != 1 || arg.Size != 32 {
		return "", fmt.Errorf("fs-verity 摘要算法或长度不支持")
	}
	return hex.EncodeToString(arg.Digest[:32]), nil
}
