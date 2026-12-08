package cutover

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"qt-king/internal/backup"
	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/lock"
)

// RecoveryPoint binds a newly created, verified CE archive to an unused configuration snapshot.
type RecoveryPoint struct {
	reused         bool
	Verification   string              `json:"verification,omitempty"`
	VerityDigest   string              `json:"verityDigest,omitempty"`
	VerifiedSource db.Identity         `json:"verifiedSource,omitzero"`
	checked        backup.VerifiedFile // file identity during this invocation only
	Cycle          string              `json:"drainedCycle,omitempty"`
	DrainSCN       int64               `json:"drainedAfter,omitempty"`
	PreviousCycle  string              `json:"previousCycle,omitempty"`
	ChangeID       string              `json:"changeId"`
	NamespaceUID   string              `json:"namespaceUID"`
	Route          string              `json:"ceRoute"`
	TenantKey      string              `json:"tenantKey"`
	Path           string              `json:"path"`
	Scope          string              `json:"schemas"`
	SCN            int64               `json:"scn"`
	Seal           string              `json:"seal"`
}

// LockRecovery serializes bound backups with switches without pausing ordinary CE-to-EE sync.
func LockRecovery(home, purpose string) (func(), error) {
	return lock.AcquireFile(filepath.Join(home, "state", "cutover-backup.lock"), purpose)
}

func lastReturn(home string) (string, error) {
	var cycle string
	err := readJSON(filepath.Join(home, "state", "last-return.json"), &cycle)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err == nil && cycle == "" {
		err = errors.New("上轮切回标记不完整")
	}
	return cycle, err
}

// NewRecoveryPoint runs under LockRecovery before backup full reads any rows.
func NewRecoveryPoint(ctx context.Context, cl *Cluster, dest string, cfg *config.Config, path string) (RecoveryPoint, error) {
	var p RecoveryPoint
	meta, err := Open(ctx, cl, dest)
	if err != nil {
		return p, err
	}
	if released(dest) || str(meta, "changeId") == "" {
		return p, errors.New("需要本轮尚未发布的 CE 快照")
	}
	sw := Switch{Cl: cl, Dest: dest}
	direction, err := sw.state(ctx, nil)
	if err != nil {
		return p, err
	}
	before, err := directionConfig(dest, rollback)
	if err != nil {
		return p, err
	}
	if err := requireCE(before, cfg.CEEndpoint); err != nil {
		return p, err
	}
	if direction != rollback {
		return p, errors.New("活动配置没有全部指向快照中的 CE")
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return p, err
	}
	p = RecoveryPoint{ChangeID: str(meta, "changeId"), NamespaceUID: str(meta, "namespaceUID"), Route: route(cfg.CE), Path: path}
	p.PreviousCycle, err = lastReturn(cfg.Home)
	if err != nil {
		return p, err
	}
	rec, err := LoadRecord(cfg.Home)
	if err != nil {
		return p, err
	}
	if rec != nil {
		if rec.Snapshot != dest || rec.ChangeID != p.ChangeID || rec.Phase != "stopping-ee" || !rec.RequireDrained || rec.DrainSCN <= 0 {
			return p, errors.New("切换正在进行，当前未停在本轮指定的备份断点")
		}
		if err := rec.CheckScope(cfg, p.NamespaceUID); err != nil {
			return p, err
		}
		p.Cycle, p.DrainSCN = rec.Cycle, rec.DrainSCN
	}
	return p, nil
}

// CheckDrained is repeated before and after reading an explicitly requested stopped backup.
func (p RecoveryPoint) CheckDrained(ctx context.Context, cl *Cluster, cfg *config.Config, open func(context.Context) (db.Session, error)) error {
	if p.Cycle == "" {
		return nil
	}
	if err := stoppedWriters(ctx, cl); err != nil {
		return err
	}
	ce, err := open(ctx)
	if err != nil {
		return err
	}
	defer ce.Close()
	if _, err = db.Verified(ctx, ce, cfg.CE); err != nil {
		return err
	}
	return guardSessions(ctx, ce, cfg.Schemas)
}

func recoveryFile(dest string, drained bool) string {
	if drained {
		return filepath.Join(dest, "drained-recovery-point.json")
	}
	return filepath.Join(dest, "recovery-point.json")
}

// BoundArchives resolves both recovery points. Missing optional bindings are
// normal, but an unreadable binding cannot authorize archive deletion.
func BoundArchives(dest string) ([]string, error) {
	var paths []string
	for _, drained := range []bool{false, true} {
		file := recoveryFile(dest, drained)
		var p RecoveryPoint
		err := readJSON(file, &p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("无法读取归档绑定 %s：%w", file, err)
		}
		if !filepath.IsAbs(p.Path) {
			return nil, fmt.Errorf("归档绑定缺少绝对路径：%s", file)
		}
		paths = append(paths, p.Path)
	}
	return paths, nil
}

// Bind is called only after Create has published a new archive and verified its entire contents.
const immutableArchiveV1 = "qt-king/archive-check/1/fs-verity-sha256"

func (p RecoveryPoint) Bind(dest string, b backup.Summary) error {
	if b.TenantKey == "" || b.Snapshot <= 0 || b.Snapshot < p.DrainSCN || b.Seal == "" || b.Scope == "" || b.LegacyCounters {
		return errors.New("新归档缺少本次备份的来源、范围或校验值")
	}
	p.TenantKey, p.Scope, p.SCN, p.Seal = b.TenantKey, b.Scope, b.Snapshot, b.Seal
	if b.VerityDigest != "" {
		p.Verification, p.VerityDigest, p.VerifiedSource = immutableArchiveV1, b.VerityDigest, b.Source
	}
	return writeJSON(recoveryFile(dest, p.Cycle != ""), p)
}

func (p RecoveryPoint) String() string {
	label := "CE 在线归档"
	if p.Cycle != "" {
		label = "CE 停写归档"
	}
	return fmt.Sprintf("%s %s，SCN %d（%s），库 %s，校验值 %s", label, p.Path, p.SCN,
		time.Unix(0, p.SCN).Format(time.RFC3339Nano), p.Scope, p.Seal)
}

func (s *Switch) recoveryPoint(ctx context.Context, ce db.Session, meta Obj, previous *RecoveryPoint, drained *Record) (*RecoveryPoint, error) {
	var p RecoveryPoint
	if err := readJSON(recoveryFile(s.Dest, drained != nil), &p); err != nil {
		return nil, fmt.Errorf("需要本轮 CE 全量归档。先执行 backup full --snapshot %s --archive 文件：%w", filepath.Base(s.Dest), err)
	}
	if drained != nil {
		if p.Cycle != drained.Cycle || p.DrainSCN <= 0 || p.DrainSCN != drained.DrainSCN || p.SCN < drained.DrainSCN {
			return nil, errors.New("归档与本轮停写时点不符")
		}
	} else if p.Cycle != "" || p.DrainSCN != 0 {
		return nil, errors.New("在线归档记录中含其他阶段的恢复点")
	}
	last, err := lastReturn(s.Home)
	if err != nil {
		return nil, err
	}
	if p.PreviousCycle != last {
		return nil, errors.New("该归档之后已完成过另一轮切回，请重新在 CE 上备份")
	}
	if previous != nil {
		bound := *previous
		bound.checked = backup.VerifiedFile{}
		bound.reused = false
		if bound != p {
			return nil, errors.New("恢复点与本轮切换记录不同")
		}
	}
	key, err := backup.TenantKey(ctx, ce)
	if err != nil {
		return nil, err
	}
	if p.ChangeID == "" || p.ChangeID != str(meta, "changeId") || p.NamespaceUID != str(meta, "namespaceUID") ||
		p.Route != route(s.Cfg.CE) || p.TenantKey != key || !filepath.IsAbs(p.Path) || p.SCN <= 0 || p.Seal == "" {
		return nil, errors.New("归档来源或绑定的切换快照与本轮 CE 不符")
	}
	var stopped db.Session
	if drained != nil {
		if err := stoppedWriters(ctx, s.Cl); err != nil {
			return nil, err
		}
		if err := guardSessions(ctx, ce, s.Cfg.Schemas); err != nil {
			return nil, err
		}
		stopped = ce
	}
	if stopped == nil && p.Verification == immutableArchiveV1 {
		for _, path := range []string{s.Dest, recoveryFile(s.Dest, false)} {
			if err := config.Private(path); err != nil {
				return nil, fmt.Errorf("已核验归档的绑定记录必须私有：%w", err)
			}
		}
		scopes := slices.Clone(s.Cfg.Schemas)
		slices.Sort(scopes)
		if err := p.VerifiedSource.Verify(s.Cfg.CE); err != nil {
			return nil, err
		}
		if strings.Join(scopes, ",") != p.Scope {
			return nil, errors.New("不可变归档的库范围与当前配置不符")
		}
		if file, err := backup.VerifyImmutable(p.Path, p.VerityDigest); err == nil {
			p.checked, p.reused = file, true
			return &p, p.checkFile()
		}
	}
	b, file, err := backup.VerifyRecovery(ctx, p.Path, s.Cfg.Schemas, stopped)
	if err != nil {
		return nil, fmt.Errorf("逐表校验本轮 CE 归档 %s：%w", p.Path, err)
	}
	if err := b.Source.Verify(s.Cfg.CE); err != nil {
		return nil, err
	}
	if b.Scope != p.Scope || b.Snapshot != p.SCN || b.Seal != p.Seal || b.LegacyCounters {
		return nil, errors.New("归档的业务库、SCN 或校验值与本轮备份记录不符")
	}
	p.checked = file
	return &p, p.checkFile()
}

func checkArchiveFiles(points ...*RecoveryPoint) error {
	for _, p := range points {
		if p != nil {
			if err := p.checkFile(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p RecoveryPoint) checkFile() error {
	info, err := os.Stat(p.Path)
	if err != nil {
		return err
	}
	if !p.checked.Matches(info) {
		return fmt.Errorf("本轮归档在校验后发生变化：%s", p.Path)
	}
	return nil
}

func (s *Switch) exitArchives(ctx context.Context, toEE bool, rec *Record, meta Obj) (online, drained *RecoveryPoint, err error) {
	if !toEE {
		return nil, nil, nil
	}
	reverse := s.Cfg.ReverseSync
	if rec != nil {
		if rec.Phase != "stopping-ee" && rec.Phase != "publishing-ee" {
			return nil, nil, nil
		}
		reverse = rec.Reverse
	}
	if s.PauseForBackup && rec == nil {
		s.Logf("本轮将停在 CE 排空后的备份断点，需另行执行 backup full 后再继续")
	}
	needDrained := rec != nil && rec.RequireDrained && rec.DrainSCN > 0
	if !reverse && !needDrained {
		s.Logf("这一轮没有打开反向同步（REVERSE_SYNC=off）：切回 CE 时企业版期间的改动丢弃")
		return nil, nil, nil
	}
	open := s.OpenRecoveryCE
	if open == nil {
		open = s.OpenCE
	}
	ce, err := open(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer ce.Close()
	if reverse {
		if rec != nil {
			online = rec.Recovery
		}
		online, err = s.recoveryPoint(ctx, ce, meta, online, nil)
		if err != nil {
			return nil, nil, err
		}
		if online.reused {
			s.Logf("反向同步已启用。文件系统确认 fs-verity 摘要，本轮复用此前完整通读的 %s", online)
		} else {
			s.Logf("反向同步已启用。本轮已通读核验 %s。归档只覆盖该时点的业务行", online)
		}
	}
	if needDrained {
		drained, err = s.recoveryPoint(ctx, ce, meta, rec.DrainedRecovery, rec)
		if err != nil {
			return nil, nil, fmt.Errorf("等待本轮停写归档：%w", err)
		}
		s.Logf("本轮已通读核验 %s", drained)
	}
	return online, drained, nil
}
