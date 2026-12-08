package mirror

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"time"
)

// Chunk 是一张表在主键上的一段，以及它最近一次核对的结果。第 i 块的下界是第 i-1 块的上界。
type Chunk struct {
	ExactRead int64   `json:"exactRead,omitempty"` // 复用历史结果时保留完整内容的实际读取时点
	Hi        *string `json:"hi"`                  // 上界，最后一块为空
	Rows      int64   `json:"rows"`                // CE 上的行数
	Light     string  `json:"light,omitempty"`     // 核对一致时 CE 的轻量摘要，用来发现 CE 之后的变化
	Exact     string  `json:"exact,omitempty"`     // 核对一致时 CE 的精确摘要
	AsOf      int64   `json:"asOf,omitempty"`      // 最近一次检查所依据的 CE 时点，纳秒
	Verified  int64   `json:"verified,omitempty"`  // 最近一次两端精确一致所依据的 CE 时点，纳秒
	Changed   int64   `json:"changed,omitempty"`   // 最近一次发现差异的时间，秒
	Streak    int     `json:"streak,omitempty"`    // 连续多少次检查没有变化
	NextLight int64   `json:"nextLight,omitempty"` // 下一次轻量检查的时间，秒
	Seeded    bool    `json:"seeded,omitempty"`    // 切出最终轮次中两端共同确认的摘要
	Foreign   bool    `json:"foreign,omitempty"`   // CE 上待人工核对的写入，保留原精确基线
	Failed    string  `json:"failed,omitempty"`    // 没有解决的问题

	need   int          // 本轮要做什么，不保存
	retry  bool         // 本轮遇到唯一键冲突，表处理完后重做
	sized  bool         // 本轮已经按行数切过
	sample *rangeSample // 本轮刚读到的精确摘要，只在内存中传给逐表处理
}

func (c Chunk) lastExactRead() int64 {
	if c.ExactRead > 0 {
		return c.ExactRead
	}
	return c.Verified
}

// TableState 是一张表的同步状态，每张表一个文件。
type TableState struct {
	UnknownCE   bool    `json:"unknownCE,omitempty"` // 尚无共同基线的现有 CE 表
	Schema      string  `json:"schema"`
	Name        string  `json:"name"`
	ReplicaID   string  `json:"replicaId,omitempty"`
	SourceID    string  `json:"sourceId,omitempty"`
	Fingerprint string  `json:"fingerprint,omitempty"`
	Error       string  `json:"error,omitempty"`
	Chunks      []Chunk `json:"chunks"`
}

// ID 是 库.表。
func (t *TableState) ID() string { return t.Schema + "." + t.Name }

func (t *TableState) hasForeignWrite() bool {
	if t != nil {
		for _, c := range t.Chunks {
			if c.Foreign {
				return true
			}
		}
	}
	return false
}

// Epoch 是基线的起点。在它之前的核对记录一律不算数。
type Epoch struct {
	Start  int64  `json:"start"` // 纳秒
	Reason string `json:"reason"`
	At     string `json:"at"`
}

// Scope 是状态所对应的范围。两端身份或库清单变了，原来的记录就不能再用。
type Scope struct {
	CE           string   `json:"ce"`
	EE           string   `json:"ee"`
	Schemas      []string `json:"schemas"`
	Namespace    string   `json:"namespace,omitempty"`
	NamespaceUID string   `json:"namespaceUID,omitempty"`
	KubeContext  string   `json:"kubeContext,omitempty"`
	Kubeconfig   string   `json:"kubeconfig,omitempty"`
	CEEndpoint   string   `json:"ceEndpoint,omitempty"`
}

func (s Scope) Equal(o Scope) bool {
	return s.CE == o.CE && s.EE == o.EE && s.Namespace == o.Namespace && s.NamespaceUID == o.NamespaceUID && s.KubeContext == o.KubeContext &&
		s.Kubeconfig == o.Kubeconfig && s.CEEndpoint == o.CEEndpoint && slices.Equal(s.Schemas, o.Schemas)
}

// Global 是整个副本的状态。
type Global struct {
	PreparedFinal string    `json:"preparedFinal,omitempty"`
	PreparedSeed  string    `json:"preparedSeed,omitempty"`
	Epoch         Epoch     `json:"epoch"`
	Scope         Scope     `json:"scope"`
	Last          *Round    `json:"last,omitempty"`   // 最近一轮
	LastOK        string    `json:"lastOk,omitempty"` // 最近一次成功的轮次结束的时间
	WriteCost     WriteCost `json:"writeCost,omitempty"`
	LastExact     *Round    `json:"lastExact,omitempty"` // 当前基线上一次完整精确轮次，仅作耗时参考
	// 企业版承载过业务。恢复同步时据此作废基线。
	ServedBusiness bool `json:"servedBusiness,omitempty"`
}

// Round 是一轮同步的计量。
type Round struct {
	ID      string `json:"id"`
	Mode    string `json:"mode"`
	Start   string `json:"start"`
	End     string `json:"end"`
	OK      bool   `json:"ok"`
	Tables  int    `json:"tables"`
	Created int    `json:"created,omitempty"`
	Dropped int    `json:"dropped,omitempty"`
	Renamed int    `json:"renamed,omitempty"`
	Rebuilt int    `json:"rebuilt,omitempty"`
	Skipped int    `json:"skipped,omitempty"` // 无法同步的表

	Chunks          int    `json:"chunks"`                     // 本轮结束时的总块数
	Light           int    `json:"light"`                      // 做了轻量检查的块
	Unchanged       int    `json:"unchanged"`                  // 轻量检查没有变化的块
	Verified        int    `json:"verified"`                   // 两端精确一致的块
	PreparedReused  int    `json:"preparedReused,omitempty"`   // 此次以两端版本重新确认的历史精确结果
	Repaired        int    `json:"repaired"`                   // 其中经过修正的块
	Differ          int    `json:"differ,omitempty"`           // 只读模式下发现不一致的块
	Failed          int    `json:"failed"`                     // 没有核对成功的块或表
	Split           int    `json:"split,omitempty"`            // 新切出来的块
	Missed          int    `json:"missed,omitempty"`           // 轻量检查没有发现、精确核对才发现的 CE 变化
	VersionChecks   int    `json:"versionChecks,omitempty"`    // 大字段轻量摘要一致后取得的有效源端行版本读数
	VersionChanges  int    `json:"versionChanges,omitempty"`   // 行版本提示需要再读历史快照的完整内容
	VersionFallback int    `json:"versionFallback,omitempty"`  // 版本不可用，直接精确核对
	VersionIssue    string `json:"versionIssue,omitempty"`     // 回退时遇到的第一条版本读取错误
	Foreign         int    `json:"foreign,omitempty"`          // CE 没变而企业版变了的块
	Conflicts       int    `json:"conflicts,omitempty"`        // 因唯一键冲突推迟处理的块
	Batches         int    `json:"exactBatches,omitempty"`     // 成对读取的分块摘要批数
	Resumed         int    `json:"rehearsalResumed,omitempty"` // 隔离演练从断点读取的块数
	PendingRows     int64  `json:"pendingRows,omitempty"`
	PendingBytes    int64  `json:"pendingBytes,omitempty"`

	RowsDeleted  int64 `json:"rowsDeleted"`
	RowsWritten  int64 `json:"rowsWritten"`
	BytesWritten int64 `json:"bytesWritten"`

	// 各阶段累计耗时，毫秒。多个并发任务的耗时相加，可能大于本轮的总时长。
	CEDigestMs int64 `json:"ceDigestMs"`
	EEDigestMs int64 `json:"eeDigestMs"`
	CEReadMs   int64 `json:"ceReadMs"`
	EEWriteMs  int64 `json:"eeWriteMs"`

	// 反向同步的一轮：源是企业版，副本是 CE。上面四项仍按“哪一端”记，读取和写入的一端对调后记在下面两项。
	Reverse   bool  `json:"reverse,omitempty"`
	EEReadMs  int64 `json:"eeReadMs,omitempty"`
	CEWriteMs int64 `json:"ceWriteMs,omitempty"`

	// 本轮开始时到两端的语句往返耗时，毫秒。数据库在远处时它随时间波动，每轮记一次就有了一条变化的记录。
	CERoundTripMs float64 `json:"ceRoundTripMs"`
	EERoundTripMs float64 `json:"eeRoundTripMs"`

	Problems []string `json:"problems,omitempty"`
}

// reversed 把按“源和副本”累计的耗时换成按“CE 和企业版”记。引擎内部始终把源记在 CE 的字段里。
func (r *Round) reversed() {
	r.Reverse = true
	r.CEDigestMs, r.EEDigestMs = r.EEDigestMs, r.CEDigestMs
	r.CERoundTripMs, r.EERoundTripMs = r.EERoundTripMs, r.CERoundTripMs
	r.EEReadMs, r.CEReadMs = r.CEReadMs, 0
	r.CEWriteMs, r.EEWriteMs = r.EEWriteMs, 0
}

func stateDir(home string) string  { return filepath.Join(home, "state") }
func tablesDir(home string) string { return filepath.Join(home, "state", "tables") }

func tableFile(home, id string) string {
	return filepath.Join(tablesDir(home), url.PathEscape(id)+".json")
}

func writeJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(data, '\n')); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func readJSON(path string, value any) (bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return false, fmt.Errorf("状态文件 %s 无法解析：%w", path, err)
	}
	return true, nil
}

// LoadGlobal 读取副本状态，没有时返回零值。
func LoadGlobal(home string) (*Global, error) {
	g := &Global{}
	_, err := readJSON(filepath.Join(stateDir(home), "sync.json"), g)
	return g, err
}

// SaveGlobal 原子地写入副本状态。
func SaveGlobal(home string, g *Global) error {
	return writeJSON(filepath.Join(stateDir(home), "sync.json"), g)
}

// WaitRound 等进行中的一轮同步结束，最多等 limit，返回等过之后是否仍然没有结束。
// 一轮开始时就把自己记成最近一轮，结束之前既没有结束时间也没有成功标记；只读的状态查询先等它，
// 免得把进行中的一轮说成失败。切换自己的判断不经过这里：它持有同步锁，那时没结束的一轮只能是中断的。
func WaitRound(ctx context.Context, home string, limit, poll time.Duration, notice func(start string)) bool {
	deadline := time.Now().Add(limit)
	told := false
	for {
		g, err := LoadGlobal(home)
		if err != nil || g.Last == nil || g.Last.OK || g.Last.End != "" {
			return false
		}
		if !time.Now().Before(deadline) {
			return true
		}
		if !told && notice != nil {
			notice(g.Last.Start)
			told = true
		}
		select {
		case <-ctx.Done():
			return true
		case <-time.After(poll):
		}
	}
}

// LoadTables 读取全部表的状态，按 库.表 索引。
func LoadTables(home string) (map[string]*TableState, error) {
	out := map[string]*TableState{}
	files, err := filepath.Glob(filepath.Join(tablesDir(home), "*.json"))
	if err != nil {
		return nil, err
	}
	for _, path := range files {
		st := &TableState{}
		if _, err := readJSON(path, st); err != nil {
			return nil, err
		}
		out[st.ID()] = st
	}
	return out, nil
}

func saveTable(home string, st *TableState) error { return writeJSON(tableFile(home, st.ID()), st) }

func removeTable(home, id string) error {
	err := os.Remove(tableFile(home, id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func appendRound(home string, r *Round) error {
	dir := filepath.Join(home, "logs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "rounds.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	line, err := json.Marshal(r)
	if err != nil {
		return err
	}
	_, err = f.Write(append(line, '\n'))
	return err
}

// FailedAttempt invalidates readiness when an authorized refresh fails before it can scan.
// An empty installation has no earlier success to invalidate.
func (e *Engine) FailedAttempt(mode Mode, start, end time.Time, cause error) error {
	g, err := LoadGlobal(e.Home)
	if err != nil || g.Epoch.Start == 0 {
		return errors.Join(cause, err)
	}
	r := &Round{ID: rand.Text(), Mode: mode.String(), Start: start.Format(time.RFC3339Nano),
		End: end.Format(time.RFC3339Nano), Reverse: e.Reverse, Failed: 1, Problems: []string{cause.Error()}}
	g.Last = r
	return errors.Join(cause, SaveGlobal(e.Home, g), appendRound(e.Home, r))
}

// Reset 清掉一个目录下的全部副本状态，下一轮从头核对。轮次记录保留。
// 反向同步的状态只在一段企业版期间内有效：每次切到企业版完成时清掉，从头建。
func Reset(home string) error {
	if err := os.RemoveAll(tablesDir(home)); err != nil {
		return err
	}
	err := os.Remove(filepath.Join(stateDir(home), "sync.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// StartReverse preserves the common row baseline proven by the outgoing final, before
// the first reverse full. The forward replica's table IDs become the reverse source IDs.
func StartReverse(forward, reverse string) error {
	g, err := LoadGlobal(forward)
	if err != nil {
		return err
	}
	if g.Last == nil || !g.Last.OK || g.Last.Reverse || g.Last.Mode != Final.String() ||
		g.Last.Chunks == 0 || g.Last.Chunks != g.Last.Verified || g.Last.Foreign != 0 {
		return errors.New("缺少切出时两端一致的最终核对")
	}
	tables, err := LoadTables(forward)
	if err != nil {
		return err
	}
	if err := Reset(reverse); err != nil {
		return err
	}
	chunks := 0
	for _, st := range tables {
		st.SourceID, st.ReplicaID = st.ReplicaID, st.SourceID
		for i := range st.Chunks {
			c := &st.Chunks[i]
			if c.Exact == "" || c.Failed != "" || c.Verified < g.Epoch.Start {
				return fmt.Errorf("%s 缺少切出时的精确基线", st.ID())
			}
			c.Seeded = true
			chunks++
		}
		if err := saveTable(reverse, st); err != nil {
			return err
		}
	}
	if len(tables) != g.Last.Tables || chunks != g.Last.Chunks {
		return errors.New("正向分块记录与切出最终轮次不符")
	}
	return nil
}

// Invalidate 作废基线：此后每一块都要重新精确核对。切回 CE 之后调用。
func Invalidate(home, reason string, now time.Time) error {
	g, err := LoadGlobal(home)
	if err != nil {
		return err
	}
	g.Epoch = Epoch{Start: now.UnixNano(), Reason: reason, At: now.Format(time.RFC3339)}
	g.ServedBusiness = true
	g.PreparedFinal, g.PreparedSeed = "", ""
	g.WriteCost, g.LastExact = WriteCost{}, nil
	return SaveGlobal(home, g)
}

// Readiness 是“企业版现在能不能切换”的结论和依据。
type Readiness struct {
	Ready          bool     `json:"ready"`
	Reasons        []string `json:"reasons,omitempty"` // 不能切换的原因
	Epoch          Epoch    `json:"epoch"`
	Tables         int      `json:"tables"`
	Chunks         int      `json:"chunks"`
	Unverified     int      `json:"unverified"`     // 基线起点之后还没有精确核对过的块
	OldestVerified string   `json:"oldestVerified"` // 最久的一次精确核对所依据的 CE 时点
	OldestChecked  string   `json:"oldestChecked"`  // 最久的一次检查所依据的 CE 时点
	Failures       []string `json:"failures,omitempty"`
	Last           *Round   `json:"last,omitempty"`
	LastOK         string   `json:"lastOk,omitempty"`
	LastExact      *Round   `json:"lastExact,omitempty"`
}

// Assess 按规则判断副本是否可以切换：基线完整且没有过期，没有未解决的失败，最近一轮成功并且足够新。
// 这只是停服前的条件，停服后的最终一轮仍然必须做。
func Assess(home string, want Scope, verifyPeriod, maxLag time.Duration, now time.Time) (*Readiness, error) {
	return assess(home, want, verifyPeriod, maxLag, now, nameCE, nameEE)
}

// AssessReverse 用同样的规则判断反向同步的副本：青藤运行在企业版上时，CE 是否已经追上企业版、可以安排切回。
func AssessReverse(home string, want Scope, verifyPeriod, maxLag time.Duration, now time.Time) (*Readiness, error) {
	return assess(home, want, verifyPeriod, maxLag, now, nameEE, nameCE)
}

func assess(home string, want Scope, verifyPeriod, maxLag time.Duration, now time.Time, source, replica string) (*Readiness, error) {
	g, err := LoadGlobal(home)
	if err != nil {
		return nil, err
	}
	tables, err := LoadTables(home)
	if err != nil {
		return nil, err
	}
	r := &Readiness{Epoch: g.Epoch, Tables: len(tables), Last: g.Last, LastOK: g.LastOK}
	if !g.Scope.Equal(want) {
		r.Reasons = append(r.Reasons, "副本记录与当前两端入口、集群配置或业务库范围不符，需要重新全量核对")
	} else if !g.ServedBusiness {
		r.LastExact = g.LastExact
	}
	oldestVerified, oldestChecked := int64(0), int64(0)
	ids := make([]string, 0, len(tables))
	for id := range tables {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		st := tables[id]
		if st.Error != "" {
			r.Failures = append(r.Failures, id+"："+st.Error)
		} else if len(st.Chunks) == 0 {
			r.Failures = append(r.Failures, id+" 没有分块核对记录")
		}
		for i, c := range st.Chunks {
			r.Chunks++
			if c.Failed != "" {
				r.Failures = append(r.Failures, fmt.Sprintf("%s 第 %d 块：%s", id, i+1, c.Failed))
			}
			if g.ServedBusiness || c.Exact == "" || c.Verified <= 0 || c.Verified < g.Epoch.Start || c.AsOf < c.Verified || c.AsOf > now.UnixNano() {
				r.Unverified++
				continue
			}
			if at := c.lastExactRead(); oldestVerified == 0 || at < oldestVerified {
				oldestVerified = at
			}
			if oldestChecked == 0 || c.AsOf < oldestChecked {
				oldestChecked = c.AsOf
			}
		}
	}
	stamp := func(ns int64) string {
		if ns == 0 {
			return ""
		}
		return time.Unix(0, ns).Format(time.RFC3339)
	}
	r.OldestVerified, r.OldestChecked = stamp(oldestVerified), stamp(oldestChecked)
	switch {
	case g.Epoch.Start == 0 && source == nameEE:
		r.Reasons = append(r.Reasons, "切到企业版之后还没有完成第一轮核对")
	case g.Epoch.Start == 0:
		r.Reasons = append(r.Reasons, "还没有做过全量写入")
	case g.ServedBusiness:
		r.Reasons = append(r.Reasons, tidy(replica+"承载过业务，基线尚未重建"))
	case r.Chunks == 0:
		r.Reasons = append(r.Reasons, "还没有任何表的核对记录")
	case r.Unverified > 0:
		r.Reasons = append(r.Reasons, fmt.Sprintf("基线尚未完成：%d 块里还有 %d 块没有精确核对（基线起点 %s，原因：%s）", r.Chunks, r.Unverified, g.Epoch.At, g.Epoch.Reason))
	case now.Sub(time.Unix(0, oldestVerified)) > verifyPeriod+verifyPeriod/4:
		r.Reasons = append(r.Reasons, fmt.Sprintf("最久的一块上次精确核对在 %s，超过了约定的周期 %s", r.OldestVerified, verifyPeriod))
	}
	if len(r.Failures) > 0 {
		r.Reasons = append(r.Reasons, fmt.Sprintf("有 %d 处失败没有解决", len(r.Failures)))
	}
	if oldestChecked > 0 && now.Sub(time.Unix(0, oldestChecked)) > maxLag {
		r.Reasons = append(r.Reasons, tidy(fmt.Sprintf("最久一块覆盖的%s时点 %s 超过允许的落后 %s", source, r.OldestChecked, maxLag)))
	}
	switch {
	case g.Last == nil:
		r.Reasons = append(r.Reasons, "缺少最近一轮的记录")
	case !g.Last.OK && g.Last.End == "":
		// 一轮开始时就把自己记成最近一轮，结束之前没有结束时间。这不等于失败。
		r.Reasons = append(r.Reasons, "最近一轮还没有结束（开始于 "+g.Last.Start+"）。同步服务在运行时等它结束再看；服务没有运行的话，这一轮是中途断掉的，下一轮会重新核对")
	case !g.Last.OK:
		r.Reasons = append(r.Reasons, "最近一轮没有成功（"+g.Last.End+"）")
	default:
		if g.Last.Tables != r.Tables || g.Last.Chunks != r.Chunks || g.Last.ID == "" {
			r.Reasons = append(r.Reasons, "最近一轮的表、块或轮次记录不完整")
		}
		if end, err := time.Parse(time.RFC3339, g.Last.End); err != nil || end.After(now) || now.Sub(end) > maxLag {
			r.Reasons = append(r.Reasons, fmt.Sprintf("最近一次成功的轮次结束于 %s，超过了允许的落后 %s", g.Last.End, maxLag))
		}
	}
	r.Ready = len(r.Reasons) == 0
	return r, nil
}
