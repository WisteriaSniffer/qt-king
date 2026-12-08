// Package lock 保证同一个环境里同一时间只有一个会改动数据的 qt-king 在运行。同步和切换共用这把锁。
package lock

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// ErrBusy 表示锁被另一个进程持有。
var ErrBusy = errors.New("另一个 qt-king 正在运行")

// Acquire 取得 home/state/lock 上的排他锁，立即返回。进程退出时锁自动释放。
func Acquire(home, purpose string) (release func(), err error) {
	return AcquireFile(filepath.Join(home, "state", "lock"), purpose)
}

// AcquireFile 使用调用方选定的锁文件；释放锁时保留文件以免锁住不同的 inode。
func AcquireFile(path, purpose string) (release func(), err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		holder := make([]byte, 200)
		n, _ := f.Read(holder)
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w（%s）", ErrBusy, string(holder[:n]))
		}
		return nil, err
	}
	f.Truncate(0)
	f.WriteAt([]byte(fmt.Sprintf("进程 %d，%s", os.Getpid(), purpose)), 0)
	return func() {
		syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, nil
}
