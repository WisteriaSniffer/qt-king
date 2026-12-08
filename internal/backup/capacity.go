package backup

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/disk"
	"qt-king/internal/mirror"
)

const mib = 1 << 20

type Capacity struct {
	undo *retentionChange

	CatalogBytes, RequiredBytes, AvailableBytes int64
	ReadTime, Retention                         time.Duration
	Tables, EmptyProbed, Nodes                  int
	rate                                        float64
	basis, dir, samplePath                      string
}

func (p Capacity) String() string {
	extension := ""
	if p.undo != nil {
		extension = fmt.Sprintf(" 本轮拟临时设为 %d 秒，备份结束后恢复 %d 秒。", p.undo.Requested, p.undo.Old)
	}
	return fmt.Sprintf("CE 共 %d 表，统计量 %.1f MiB，其中 %d 张零统计表已确认空。按 %s（%.1f 统计 MiB/s），预计读取 %s；%d 个节点的最短 undo_retention 为 %s，可用读取预算 %s。归档目录 %s 预计需 %.1f MiB（含 20%% 余量），当前可用 %.1f MiB。",
		p.Tables, float64(p.CatalogBytes)/mib, p.EmptyProbed, p.basis, p.rate, p.ReadTime, p.Nodes, p.Retention, p.readBudget(),
		p.dir, float64(p.RequiredBytes)/mib, float64(p.AvailableBytes)/mib) + extension
}

func (p Capacity) readBudget() time.Duration {
	return p.Retention/3*2 + p.Retention%3*2/3
}

func (p Capacity) Check() error {
	var reasons []string
	if p.ReadTime > p.readBudget() && p.undo == nil {
		reasons = append(reasons, fmt.Sprintf("预计读 %s 超过历史保留预算 %s，按本次估算 undo_retention 至少需 %.0f 秒",
			p.ReadTime, p.readBudget(), math.Ceil(1.5*p.ReadTime.Seconds())))
	}
	if p.AvailableBytes < p.RequiredBytes {
		reasons = append(reasons, fmt.Sprintf("归档盘空间不足，需 %d 字节、可用 %d 字节", p.RequiredBytes, p.AvailableBytes))
	}
	if len(reasons) > 0 {
		return errors.New(strings.Join(reasons, "；"))
	}
	return nil
}

// Plan reads CE and the intended archive filesystem without creating files,
// acquiring a lock, or opening a source snapshot.
func Plan(ctx context.Context, from Source, scopes []string, path string) (Capacity, error) {
	s, err := from.Open(ctx)
	if err != nil {
		return Capacity{}, err
	}
	defer s.Close()
	id, err := db.Verified(ctx, s, from.Side)
	if err != nil {
		return Capacity{}, err
	}
	if !id.Community() {
		return Capacity{}, errors.New("在线备份容量检查仅支持 CE")
	}
	key, err := TenantKey(ctx, s)
	if err != nil {
		return Capacity{}, err
	}
	return checkCapacity(ctx, mirror.SQLStore{S: s}, key, id, scopes, from, path)
}

// Include the physical tenant, access path, scope, reader count and archive
// filesystem. Bytes here are DATA_LENGTH throughout, never payload or gzip bytes.
func capacityKey(key string, id db.Identity, scopes []string, from Source, dev uint64) string {
	names := slices.Clone(scopes)
	slices.Sort(names)
	b, _ := json.Marshal([]any{key, id, names, from.Side.Addr(), from.Side.Cluster, max(from.Readers, 1), dev})
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func checkCapacity(ctx context.Context, s mirror.SQLStore, key string, id db.Identity, scopes []string, from Source, path string) (p Capacity, err error) {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return p, fmt.Errorf("归档路径须为新的文件 %s", path)
		}
		return p, err
	}
	p.dir, err = filepath.Abs(filepath.Dir(path))
	if err != nil {
		return p, err
	}
	dir, err := os.Stat(p.dir)
	if err != nil {
		return p, err
	}
	if !dir.IsDir() {
		return p, fmt.Errorf("%s 应为归档目录", p.dir)
	}
	p.AvailableBytes, err = disk.AvailableBytes(p.dir)
	if err != nil {
		return p, err
	}
	stateDir, err := recoveryDir()
	if err != nil {
		return p, err
	}
	if err := config.Private(stateDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return p, err
	}
	if err := (targetGuard{pending: filepath.Join(stateDir, key+".pending")}).allowBackup(); err != nil {
		return p, err
	}
	p.samplePath = filepath.Join(stateDir, "capacity-"+capacityKey(key, id, scopes, from, uint64(dir.Sys().(*syscall.Stat_t).Dev))+".json")
	if err := p.readSource(ctx, s, scopes); err != nil {
		return p, err
	}
	var last capacitySample
	if err := config.Private(p.samplePath); err == nil {
		data, err := os.ReadFile(p.samplePath)
		if err != nil {
			return p, err
		}
		if err := strict(data, &last); err != nil || last.Key != filepath.Base(p.samplePath) ||
			last.CatalogBytes <= 0 || last.ArchiveBytes <= 0 || last.ReadElapsed <= 0 || last.At.IsZero() {
			return p, fmt.Errorf("备份速度记录无效，请核对 %s", p.samplePath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return p, err
	}
	if err = p.estimate(last, from.CatalogMiBPerSecond); err != nil {
		return p, err
	}
	if from.UndoMax > 0 && p.ReadTime > p.readBudget() && p.RequiredBytes <= p.AvailableBytes {
		p.undo, err = planRetention(ctx, s.S, from, key, p, path)
	}
	return p, err
}

func (p *Capacity) readSource(ctx context.Context, s mirror.SQLStore, names []string) error {
	rows, err := s.S.Query(ctx, effectiveUndo)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errors.New("未读到 CE 的 undo_retention")
	}
	nodes := map[[2]string]bool{}
	for _, r := range rows {
		if len(r) != 3 || db.Str(r[0]) == "" || db.Str(r[1]) == "" {
			return errors.New("CE 的 undo_retention 节点清单无效")
		}
		node := [2]string{db.Str(r[0]), db.Str(r[1])}
		n, err := strconv.ParseInt(db.Str(r[2]), 10, 64)
		if err != nil || n <= 0 || n > math.MaxInt64/int64(time.Second) || nodes[node] {
			return fmt.Errorf("CE 节点 %v 的 undo_retention 缺失、无效或重复", node)
		}
		nodes[node] = true
		if t := time.Duration(n) * time.Second; p.Nodes == 0 || t < p.Retention {
			p.Retention = t
		}
		p.Nodes++
	}
	schemas, err := s.Schemas(ctx, names)
	if err != nil {
		return err
	}
	var quoted []string
	for _, name := range names {
		if _, ok := schemas[name]; !ok {
			return fmt.Errorf("CE 业务库 %s 不可见", name)
		}
		quoted = append(quoted, db.Quote(name))
	}
	rows, err = s.S.Query(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, DATA_LENGTH FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA IN ("+strings.Join(quoted, ", ")+")")
	if err != nil {
		return err
	}
	var entries []mirror.Entry
	var empty []string
	for _, r := range rows {
		if len(r) != 3 || db.Str(r[0]) == "" || db.Str(r[1]) == "" {
			return errors.New("CE 表大小统计清单无效")
		}
		name := db.Ident(db.Str(r[0])) + "." + db.Ident(db.Str(r[1]))
		var n int64
		if r[2] != nil {
			n, err = strconv.ParseInt(*r[2], 10, 64)
			if err != nil || n < 0 || n > math.MaxInt64-p.CatalogBytes {
				return fmt.Errorf("%s 的 DATA_LENGTH 无效", name)
			}
		}
		if n == 0 {
			empty = append(empty, name)
		}
		entries = append(entries, mirror.Entry{Schema: db.Str(r[0]), Name: db.Str(r[1])})
		p.CatalogBytes += n
	}
	if err := s.VerifyInventory(ctx, names, entries); err != nil {
		return err
	}
	p.Tables = len(entries)
	for _, name := range empty {
		rows, err := s.S.Query(ctx, "SELECT 1 FROM "+name+" LIMIT 1")
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			return fmt.Errorf("%s 有数据但 DATA_LENGTH 为零或缺失，无法估算，请核实表大小统计后重试", name)
		}
		p.EmptyProbed++
	}
	return nil
}

type capacitySample struct {
	Key                        string
	At                         time.Time
	CatalogBytes, ArchiveBytes int64
	ReadElapsed                time.Duration
}

func (p *Capacity) estimate(last capacitySample, siteRate int) error {
	p.rate, p.basis = 8, "首次估算假设"
	archive := float64(p.CatalogBytes)
	if last.CatalogBytes > 0 {
		p.rate = float64(last.CatalogBytes) / mib / last.ReadElapsed.Seconds()
		p.basis = "本环境 " + last.At.Format(time.RFC3339) + " 完整备份"
		ratio := float64(last.ArchiveBytes) / float64(last.CatalogBytes)
		archive *= ratio
		// For growth since the sample, reserve at least one archive byte per
		// new catalog byte regardless of the old data's compression ratio.
		if p.CatalogBytes > last.CatalogBytes && ratio < 1 {
			archive = float64(last.ArchiveBytes) + float64(p.CatalogBytes-last.CatalogBytes)
		}
	}
	if siteRate < 0 {
		return errors.New("备份统计吞吐须为正数")
	}
	if siteRate > 0 && (last.CatalogBytes == 0 || float64(siteRate) < p.rate) {
		p.rate, p.basis = float64(siteRate), "现场指定吞吐"
	}
	seconds := math.Ceil(float64(p.CatalogBytes) / mib / p.rate)
	space := math.Ceil(max(float64(mib), archive) * 1.2)
	if seconds > float64(math.MaxInt64/int64(time.Second)) || space >= float64(math.MaxInt64) {
		return errors.New("备份用时或空间估算超过可表示的范围")
	}
	p.ReadTime, p.RequiredBytes = time.Duration(max(1, seconds))*time.Second, int64(space)
	return nil
}

func (p Capacity) record(done Summary) error {
	if done.ArchiveBytes <= 0 || done.ReadElapsed <= 0 {
		return errors.New("归档大小或读取用时无效")
	}
	sample := capacitySample{Key: filepath.Base(p.samplePath), At: time.Now().UTC(), CatalogBytes: p.CatalogBytes, ArchiveBytes: done.ArchiveBytes, ReadElapsed: done.ReadElapsed}
	f, err := os.CreateTemp(filepath.Dir(p.samplePath), ".capacity-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(sample)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), p.samplePath)
}
