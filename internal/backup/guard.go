package backup

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/lock"
)

// All profiles on the management host use the same lock for a CE tenant, even
// if they use different login names or endpoints. Both sessions use UTC.
type targetGuard struct {
	tenantKey string
	pending   string
	release   func()
}

// TenantKey identifies a physical CE tenant across endpoints. The session must use UTC.
func TenantKey(ctx context.Context, s db.DB) (string, error) {
	rows, err := s.Query(ctx, "SELECT TENANT_ID, CREATE_TIME FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER'")
	if err != nil {
		return "", fmt.Errorf("读取租户编号和创建时间：%w", err)
	}
	return physicalKey(rows)
}

func physicalKey(rows [][]*string) (string, error) {
	if len(rows) != 1 || len(rows[0]) != 2 || db.Str(rows[0][0]) == "" || db.Str(rows[0][1]) == "" {
		return "", errors.New("无法唯一确认租户的编号和创建时间")
	}
	key := sha256.Sum256([]byte(db.Str(rows[0][0]) + "/" + db.Str(rows[0][1])))
	return fmt.Sprintf("%x", key), nil
}

func recoveryDir() (string, error) {
	// --home and QT_KING_HOME select a connection profile, not the lock namespace.
	dir := os.Getenv("QT_KING_RECOVERY_DIR")
	if dir == "" {
		dir = filepath.Join(config.DefaultHome, "state", "ce-recovery")
	}
	if !filepath.IsAbs(dir) {
		return "", errors.New("QT_KING_RECOVERY_DIR 须为管理机上共用的绝对路径")
	}
	return dir, nil
}

func lockTarget(ctx context.Context, s db.DB, action string) (targetGuard, error) {
	key, err := TenantKey(ctx, s)
	if err != nil {
		return targetGuard{}, err
	}
	dir, err := recoveryDir()
	if err != nil {
		return targetGuard{}, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return targetGuard{}, err
	}
	if err := config.Private(dir); err != nil {
		return targetGuard{}, err
	}
	path := filepath.Join(dir, key)
	release, err := lock.AcquireFile(path+".lock", "backup "+action)
	return targetGuard{tenantKey: key, pending: path + ".pending", release: release}, err
}

func (g targetGuard) retentionPath() string { return g.pending + ".retention" }

func (g targetGuard) checkRetention() error {
	_, err := os.Lstat(g.retentionPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("本 CE 租户有未完成的 undo_retention 操作，请核对 backup recover-retention：%s", g.retentionPath())
}

func (g targetGuard) allowBackup() error {
	if err := g.checkRetention(); err != nil {
		return err
	}

	_, err := os.Lstat(g.pending)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("该 CE 租户的恢复尚未验收，请先在原恢复目录完成恢复：%s", g.pending)
}

// A kernel lock is released if the process exits. Keep a durable marker from
// before the first DDL through read-back so an interrupted restore stays fenced.
func (g targetGuard) hasRestore(r receipt) (bool, error) {
	b, err := os.ReadFile(g.pending)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var old receipt
	if json.Unmarshal(b, &old) != nil || old != r {
		return false, fmt.Errorf("该 CE 租户已有另一份或无法核对的恢复记录：%s", g.pending)
	}
	return true, nil
}

func (g targetGuard) finish() error { return removeMarker(g.pending) }

func removeMarker(path string) error {
	if err := os.Remove(path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// restoreClaim extends the shared marker without changing the per-profile
// receipt identity or the format recognized by older recovery binaries.
type restoreClaim struct {
	receipt
	Archive string
}

// RestoreArchives lists the durable claims shared by all recovery profiles.
func RestoreArchives() ([]string, error) {
	dir, err := recoveryDir()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".pending") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		} // recovery finished during this scan
		if err != nil {
			return nil, err
		}
		var claim restoreClaim
		if json.Unmarshal(data, &claim) != nil || !filepath.IsAbs(claim.Archive) || claim.Seal == "" {
			return nil, fmt.Errorf("尚有未绑定归档路径的恢复记录 %s，请在原恢复目录续跑；本次暂停整理", path)
		}
		paths = append(paths, claim.Archive)
	}
	return paths, nil
}

// The live inode lock covers the interval before the durable claim is saved.
// An interrupted restore is protected by its claim until read-back succeeds.
func lockArchive(f *os.File, path string, mode int) error {
	if err := syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("归档正在使用或无法加锁 %s：%w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	named, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(info, named) {
		return fmt.Errorf("归档路径已变化：%s", path)
	}
	return nil
}

// RemoveUnusedArchive rechecks other profiles after locking this particular
// inode. A restore can start between the tidy preview and actual deletion.
func RemoveUnusedArchive(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := lockArchive(f, path, syscall.LOCK_EX); err != nil {
		return err
	}
	pins, err := RestoreArchives()
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	for _, pin := range pins {
		if filepath.Clean(pin) == filepath.Clean(path) {
			return fmt.Errorf("恢复仍引用归档 %s", path)
		}
		other, err := os.Stat(pin)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil && os.SameFile(info, other) {
			return fmt.Errorf("恢复仍引用归档 %s", path)
		}
	}
	return os.Remove(path)
}
