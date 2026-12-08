package backup

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
)

// revision is the persisted, tenant-wide setting. Node-specific overrides and
// inherited values cannot be faithfully restored by SET on every CE release.
type undoRevision struct {
	seconds, version int64
	comment          string
}

type retentionChange struct {
	TenantKey, Route, Archive       string
	Owner, PreviousComment          string
	Nodes                           []string
	Old, Requested, OriginalVersion int64
}

const persistedUndo = "SELECT ZONE, SVR_IP, SVR_PORT, VALUE, CONFIG_VERSION, INFO FROM oceanbase.__all_virtual_tenant_parameter WHERE NAME = 'undo_retention'"
const effectiveUndo = "SELECT SVR_IP, SVR_PORT, VALUE FROM oceanbase.GV$OB_PARAMETERS WHERE NAME = 'undo_retention'"

func revision(ctx context.Context, s db.DB) (undoRevision, error) {
	rows, err := s.Query(ctx, persistedUndo)
	if err != nil {
		return undoRevision{}, err
	}
	if len(rows) != 1 || len(rows[0]) != 6 || db.Str(rows[0][0]) != "" || db.Str(rows[0][1]) != "ANY" || db.Str(rows[0][2]) != "0" {
		return undoRevision{}, errors.New("自动调节需要已有且唯一的租户级 undo_retention 显式设置；继承值或节点单独配置无法保证原样恢复")
	}
	n, e1 := strconv.ParseUint(db.Str(rows[0][3]), 10, 32)
	v, e2 := strconv.ParseInt(db.Str(rows[0][4]), 10, 64)
	if e1 != nil || n == 0 || e2 != nil || v <= 0 {
		return undoRevision{}, errors.New("undo_retention 持久化记录无效")
	}
	return undoRevision{int64(n), v, db.Str(rows[0][5])}, nil
}

func nodeValue(ctx context.Context, s db.DB, want int64) ([]string, bool, error) {
	rows, err := s.Query(ctx, effectiveUndo)
	if err != nil {
		return nil, false, err
	}
	nodes := make(map[string]bool)
	var list []string
	matches := true
	for _, row := range rows {
		if len(row) != 3 || db.Str(row[0]) == "" || db.Str(row[1]) == "" {
			return nil, false, errors.New("undo_retention 节点记录不完整")
		}
		key := net.JoinHostPort(db.Str(row[0]), db.Str(row[1]))
		val, err := strconv.ParseUint(db.Str(row[2]), 10, 32)
		if err != nil || nodes[key] {
			return nil, false, errors.New("undo_retention 节点记录无效或重复")
		}
		nodes[key] = true
		list = append(list, key)
		matches = matches && int64(val) == want
	}
	if len(list) == 0 {
		return nil, false, errors.New("undo_retention 节点清单为空")
	}
	sort.Strings(list)
	return list, matches, nil
}

func planRetention(ctx context.Context, ce db.Session, from Source, key string, p Capacity, path string) (*retentionChange, error) {
	sec := math.Ceil(p.ReadTime.Seconds() * 1.5)
	if sec > 4294967295 || sec > from.UndoMax.Seconds() {
		return nil, fmt.Errorf("预计所需 undo_retention %.0f 秒超过允许上限 %s", sec, from.UndoMax)
	}
	if from.MinNodeFree <= 0 {
		return nil, errors.New("自动调整需要指定 CE 各数据盘的最小空闲量")
	}
	rev, err := revision(ctx, ce)
	if err != nil {
		return nil, err
	}
	nodes, match, err := nodeValue(ctx, ce, rev.seconds)
	if err != nil {
		return nil, err
	}
	if !match || len(nodes) != p.Nodes || time.Duration(rev.seconds)*time.Second != p.Retention {
		return nil, errors.New("各节点当前 undo_retention 与原租户设置不一致")
	}
	disk := ce
	if from.OpenCapacity != nil {
		disk, err = from.OpenCapacity(ctx)
		if err != nil {
			return nil, err
		}
		defer disk.Close()
		rows, err := disk.Query(ctx, "SELECT TENANT_ID, CREATE_TIME FROM oceanbase.DBA_OB_TENANTS WHERE TENANT_TYPE = 'USER' AND TENANT_NAME = ?", from.Side.Tenant)
		if err != nil {
			return nil, err
		}
		diskKey, err := physicalKey(rows)
		if err != nil || diskKey != key {
			return nil, errors.New("容量查询连接没有确认同一物理 CE 租户")
		}
	}
	if err = checkDataDisks(ctx, disk, nodes, from.MinNodeFree); err != nil {
		return nil, err
	}
	archive, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	return &retentionChange{
		TenantKey: key, Route: from.Side.Addr() + "#" + from.Side.Cluster, Archive: archive,
		Nodes: nodes, Old: rev.seconds, Requested: int64(sec),
		OriginalVersion: rev.version, PreviousComment: rev.comment, Owner: "qt-king/backup/" + rand.Text(),
	}, nil
}

func checkDataDisks(ctx context.Context, s db.DB, nodes []string, minFree int64) error {
	rows, err := s.Query(ctx, "SELECT SVR_IP, SVR_PORT, DATA_DISK_CAPACITY, DATA_DISK_IN_USE FROM oceanbase.GV$OB_SERVERS")
	if err != nil {
		return fmt.Errorf("读取 CE 节点数据盘容量（可配置同入口的容量查询账号）：%w", err)
	}
	seen := map[string]bool{}
	for _, row := range rows {
		if len(row) != 4 {
			return errors.New("CE 节点容量记录不完整")
		}
		node := net.JoinHostPort(db.Str(row[0]), db.Str(row[1]))
		if !slices.Contains(nodes, node) {
			continue
		}
		c, e1 := strconv.ParseInt(db.Str(row[2]), 10, 64)
		u, e2 := strconv.ParseInt(db.Str(row[3]), 10, 64)
		if seen[node] || e1 != nil || e2 != nil || u < 0 || c < u || c-u < minFree {
			return fmt.Errorf("CE 节点 %s 数据盘记录无效或余量低于 %d MiB", node, minFree/mib)
		}
		seen[node] = true
	}
	if len(seen) != len(nodes) {
		return errors.New("读到的数据盘未覆盖全部 CE 节点")
	}
	return nil
}

func (c *retentionChange) wait(ctx context.Context, s db.DB, want int64) (undoRevision, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		nodes, ok, err := nodeValue(ctx, s, want)
		if err != nil {
			return undoRevision{}, err
		}
		if !slices.Equal(nodes, c.Nodes) {
			return undoRevision{}, errors.New("undo_retention 操作期间 CE 节点发生变化")
		}
		rev, err := revision(ctx, s)
		if err != nil {
			return undoRevision{}, err
		}
		if ok && rev.seconds == want {
			return rev, nil
		}
		if rev.seconds != c.Requested && rev.seconds != c.Old {
			return undoRevision{}, errors.New("undo_retention 已由其他操作修改")
		}
		select {
		case <-ctx.Done():
			return undoRevision{}, ctx.Err()
		case <-tick.C:
		}
	}
}

func readChange(g targetGuard) (*retentionChange, error) {
	if err := config.Private(g.retentionPath()); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(g.retentionPath())
	if err != nil {
		return nil, err
	}
	var c retentionChange
	if err = strict(data, &c); err != nil {
		return nil, fmt.Errorf("解析待恢复的 undo_retention 记录：%w", err)
	}
	validOwner := strings.HasPrefix(c.Owner, "qt-king/backup/") && len(c.Owner) >= 35
	validChange := c.Old > 0 && c.Requested > c.Old && c.Requested <= 4294967295 && c.OriginalVersion > 0
	validTarget := c.TenantKey == g.tenantKey && len(c.Nodes) > 0 && sort.StringsAreSorted(c.Nodes) && filepath.IsAbs(c.Archive)
	if !validOwner || !validChange || !validTarget {
		return nil, errors.New("undo_retention 待恢复记录无效，需人工核对")
	}
	return &c, nil
}

func (c *retentionChange) recover(ctx context.Context, g targetGuard, ce db.Session) error {
	current, err := revision(ctx, ce)
	if err != nil {
		return err
	}
	applied := g.retentionPath() + ".applied"
	if current.seconds != c.Old {
		var ver int64
		b, err := os.ReadFile(applied)
		// The server stores COMMENT and the new parameter in the same change.
		// This also identifies a committed SET whose acknowledgement was lost.
		badRevision := !errors.Is(err, os.ErrNotExist) && (err != nil || strict(b, &ver) != nil || current.version != ver)
		if badRevision || current.version <= c.OriginalVersion || current.comment != c.Owner || current.seconds != c.Requested {
			return fmt.Errorf("当前设置与本次写入的版本无法对应；保留记录 %s，请核对租户、原值 %d 和当前值 %d", g.retentionPath(), c.Old, current.seconds)
		}
		if _, err = c.wait(ctx, ce, c.Requested); err != nil {
			return err
		}
		// Check the persisted generation again after waiting for propagation.
		if again, err := revision(ctx, ce); err != nil || again != current {
			return errors.New("恢复前 undo_retention 设置版本发生变化")
		}
		if err = ce.Exec(ctx, fmt.Sprintf("ALTER SYSTEM SET undo_retention = %d COMMENT %s", c.Old, db.Quote(c.PreviousComment))); err != nil {
			return err
		}
	}
	restored, err := c.wait(ctx, ce, c.Old)
	if err != nil {
		return err
	}
	if restored.comment != c.PreviousComment {
		return errors.New("undo_retention 值已恢复，但参数备注已被其他操作更改；保留记录供核对")
	}
	// The original value is effective throughout the tenant before either
	// durable record is removed. Both removals are safe to repeat.
	if err = removeMarker(applied); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return removeMarker(g.retentionPath())
}

func withRetention(ctx context.Context, g targetGuard, from Source, p Capacity, ce db.Session, run func() (Summary, error)) (out Summary, err error) {
	c := p.undo
	if c == nil {
		return run()
	}
	if _, err = os.Lstat(g.retentionPath() + ".applied"); !errors.Is(err, os.ErrNotExist) {
		return out, errors.New("已存在无法匹配的 undo_retention 写入记录")
	}
	actual, err := revision(ctx, ce)
	if err != nil {
		return out, err
	}
	if actual.seconds != c.Old || actual.version != c.OriginalVersion || actual.comment != c.PreviousComment {
		return out, errors.New("备份前 undo_retention 已由其他操作修改")
	}
	if err = saveReceipt(g.retentionPath(), c); err != nil {
		return out, err
	}
	defer func() {
		recoverCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 50*time.Second)
		defer cancel()
		fresh, e := from.Open(recoverCtx)
		if e == nil {
			defer fresh.Close()
			e = verifyRetentionTarget(recoverCtx, fresh, from.Side, g.tenantKey)
		}
		if e == nil {
			e = c.recover(recoverCtx, g, fresh)
		}
		if e != nil {
			err = errors.Join(err, fmt.Errorf("归还 undo_retention 未完成，运行 backup recover-retention 检查：%w", e))
		}
	}()
	if err = ce.Exec(ctx, fmt.Sprintf("ALTER SYSTEM SET undo_retention = %d COMMENT %s", c.Requested, db.Quote(c.Owner))); err != nil {
		return out, err
	}
	// Persist the exact revision after the statement, before waiting for every
	// observer. A lost DDL acknowledgement never authorizes an unchecked reset.
	applied, err := revision(ctx, ce)
	if err != nil {
		return out, err
	}
	if applied.seconds != c.Requested || applied.version <= c.OriginalVersion || applied.comment != c.Owner {
		return out, errors.New("未确认本次 undo_retention 修改的版本")
	}
	if err = saveReceipt(g.retentionPath()+".applied", applied.version); err != nil {
		return out, err
	}
	confirmed, err := c.wait(ctx, ce, c.Requested)
	if err != nil {
		return out, err
	}
	if confirmed != applied {
		return out, errors.New("undo_retention 生效期间被其他操作修改")
	}
	return run()
}

func verifyRetentionTarget(ctx context.Context, s db.Session, side config.Side, key string) error {
	id, err := db.Verified(ctx, s, side)
	if err != nil {
		return err
	}
	actual, err := TenantKey(ctx, s)
	if err != nil {
		return err
	}
	if !id.Community() || actual != key {
		return errors.New("待恢复保留期的 CE 租户身份不符")
	}
	return nil
}

// HasRetentionMarkers avoids an additional CE login for the usual status check.
func HasRetentionMarkers() (bool, error) {
	dir, err := recoveryDir()
	if err != nil {
		return false, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".retention" {
			return true, nil
		}
	}
	return false, nil
}

// RetentionStatus does not take the operation lock. It can report the pending
// marker while the backup is running.
func RetentionStatus(ctx context.Context, ce db.Session) (string, error) {
	key, err := TenantKey(ctx, ce)
	if err != nil {
		return "", err
	}
	dir, err := recoveryDir()
	if err != nil {
		return "", err
	}
	c, err := readChange(targetGuard{tenantKey: key, pending: filepath.Join(dir, key+".pending")})
	if err != nil || c == nil {
		return "", err
	}
	return fmt.Sprintf("CE 的 undo_retention 操作仍有记录：%d → %d 秒，归档 %s。备份结束后可用 backup recover-retention 检查。", c.Old, c.Requested, c.Archive), nil
}

func RecoverRetention(ctx context.Context, ce db.Session, side config.Side) error {
	id, err := db.Verified(ctx, ce, side)
	if err != nil {
		return err
	}
	if !id.Community() {
		return errors.New("保留期恢复只支持 CE")
	}
	g, err := lockTarget(ctx, ce, "recover-retention")
	if err != nil {
		return err
	}
	defer g.release()
	c, err := readChange(g)
	if err != nil || c == nil {
		return err
	}
	return c.recover(ctx, g, ce)
}
