package mirror

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"qt-king/internal/config"
	"qt-king/internal/db"
	"qt-king/internal/lock"
)

// These records live outside the sync state. A prediction never certifies a block.
type versionSample struct {
	Rows  int64
	Max   uint64
	Exact string
}

type versionStats struct {
	Rows int64
	Max  uint64
}

func parseVersionStats(row []*string) (versionStats, error) {
	if len(row) != 3 {
		return versionStats{}, errors.New("缺少行数或行版本")
	}
	n, err := strconv.ParseInt(db.Str(row[0]), 10, 64)
	if err != nil || n < 0 {
		return versionStats{}, errors.New("行版本查询返回了无效行数")
	}
	valid, err := strconv.ParseInt(db.Str(row[1]), 10, 64)
	if err != nil || valid != n {
		return versionStats{}, errors.New("并非每一行都读到了 ORA_ROWSCN")
	}
	if n == 0 && row[2] == nil {
		return versionStats{}, nil
	}
	maxVersion, err := strconv.ParseUint(db.Str(row[2]), 10, 64)
	if n == 0 || maxVersion == 0 || err != nil {
		return versionStats{}, errors.New("范围内的最大行版本无效")
	}
	return versionStats{Rows: n, Max: maxVersion}, nil
}

func (s SQLStore) versionSample(ctx context.Context, t *Table, r Range) (versionSample, error) {
	for _, column := range t.Columns {
		if strings.EqualFold(column.Name, "ORA_ROWSCN") {
			return versionSample{}, errors.New("表中有同名业务列，无法唯一识别 ORA_ROWSCN 伪列")
		}
	}
	rows, err := s.S.Query(ctx, t.exactDigestSQL(r, 0, true))
	if err != nil {
		return versionSample{}, err
	}
	if len(rows) != 1 || len(rows[0]) != 8 {
		return versionSample{}, errors.New("行版本观察缺少行数、版本或精确摘要")
	}
	row := rows[0]
	d, err := parseDigest(row[:6], true)
	if err != nil {
		return versionSample{}, err
	}
	stats, err := parseVersionStats([]*string{row[0], row[6], row[7]})
	if err != nil {
		return versionSample{}, err
	}
	return versionSample{Rows: stats.Rows, Max: stats.Max, Exact: d.Exact}, nil
}

func (s SQLStore) currentVersionStats(ctx context.Context, t *Table, r Range) (versionStats, error) {
	rows, err := s.S.Query(ctx, "SELECT COUNT(*), COUNT(ORA_ROWSCN), MAX(ORA_ROWSCN)"+t.versionFrom()+t.Where(r))
	if err != nil {
		return versionStats{}, err
	}
	if len(rows) != 1 {
		return versionStats{}, errors.New("独立行版本查询没有返回唯一读数")
	}
	return parseVersionStats(rows[0])
}

// Even when a LOB's length-only digest matches, a later commit can identify
// an equal-length overwrite. The version query can only add an exact check.
// The exact read still uses the source snapshot chosen by this round.
func (w *worker) lobRequiresExact(ctx context.Context, t *Table, r Range, c *Chunk) bool {
	if w.e.VersionHome == "" || !t.hasLOB() {
		return false
	}
	uncertain := w.versionHintsOff
	for _, col := range t.Columns {
		uncertain = uncertain || strings.EqualFold(col.Type, "json") || strings.EqualFold(col.Name, "ORA_ROWSCN")
	}
	reader, ok := w.ce.(interface {
		currentVersionStats(context.Context, *Table, Range) (versionStats, error)
	})
	if ok && !uncertain && c.Verified > 0 && !c.Seeded {
		var v versionStats
		err := w.timed(ceDigestMs, func() (err error) { v, err = reader.currentVersionStats(ctx, t, r); return })
		if err == nil {
			recheck := v.Rows != c.Rows || v.Max > uint64(c.Verified)
			w.count(func(r *Round) {
				r.VersionChecks++
				if recheck {
					r.VersionChanges++
				}
			})
			return recheck
		}
		w.count(func(round *Round) {
			if round.VersionIssue == "" {
				round.VersionIssue = fmt.Sprintf("%s：%v", t.ID(), err)
			}
		})
	}
	w.count(func(r *Round) { r.VersionFallback++ })
	return true
}

type versionRange struct {
	Scope                                 Scope
	Reverse                               bool
	Table, CEObject, EEObject, Definition string
	Bounds                                Range
	DDL                                   [2]string // history observations also bind the last DDL on each side
}

type historicalVersion struct {
	SCN, Rows int64
	Exact     string
}

type versionReading struct {
	At      string
	Binding versionRange
	Sides   [2]versionSample      // CE, EE, independently of the sync direction
	Fast    [2]*versionStats      // Independent version-only reads taken just after Sides.
	History [2]*historicalVersion // Exact reads at separately recorded, database-local snapshots.
}

type VersionComparison struct {
	Baseline, Equal                    bool
	PredictedUnchanged, ContentChanged [2]bool
	Rows                               [2]int64
	FastAgrees                         [2]bool
	HistoryUnchanged, HistoryChanged   [2]bool // prediction and exact result relative to the previous historical sample
}

func recordVersions(dir, path string, current versionReading) (result VersionComparison, err error) {
	var previous versionReading
	found, err := readJSON(path, &previous)
	if err != nil {
		return result, err
	}
	result.Baseline = !found || !reflect.DeepEqual(current.Binding, previous.Binding)
	result.Equal = current.Sides[0].Exact == current.Sides[1].Exact
	miss := func(i int, basis string) error {
		side := [2]string{"CE", "EE"}[i]
		proof := struct {
			Side, Basis       string
			Previous, Current versionReading
		}{side, basis, previous, current}
		if err := writeJSON(filepath.Join(dir, "disabled.json"), proof); err != nil {
			return err
		}
		return fmt.Errorf("%s 行版本预测未变但精确摘要已变（%s），已记录漏判并停用行版本预测", side, basis)
	}
	for i, now := range current.Sides {
		result.Rows[i] = now.Rows
		if fast := current.Fast[i]; fast != nil {
			result.FastAgrees[i] = fast.Rows == now.Rows && fast.Max == now.Max
		}
		if result.Baseline {
			continue
		}
		old := previous.Sides[i]
		if old.Exact == "" || old.Rows < 0 || (old.Max == 0) != (old.Rows == 0) {
			return result, errors.New("之前的行版本观察记录不完整")
		}
		// Both samples are current reads of the same range. A falling maximum
		// also changes the observation (for example, the newest row disappeared).
		result.PredictedUnchanged[i] = now.Rows == old.Rows && now.Max == old.Max
		result.ContentChanged[i] = now.Exact != old.Exact
		if result.PredictedUnchanged[i] && result.ContentChanged[i] {
			return result, miss(i, "两次当前读")
		}
		if current.History[i] != nil {
			h := previous.History[i]
			if h == nil || h.SCN <= 0 || h.Rows < 0 || h.Exact == "" || current.History[i].SCN < h.SCN {
				return result, errors.New("历史摘要记录不完整或本端数据库时钟回退")
			}
			result.HistoryUnchanged[i] = now.Rows == h.Rows && now.Max <= uint64(h.SCN)
			result.HistoryChanged[i] = now.Exact != h.Exact
			if result.HistoryUnchanged[i] && result.HistoryChanged[i] {
				return result, miss(i, "历史快照上界")
			}
		}
	}
	return result, writeJSON(path, current)
}

// ObserveVersions reuses the boundaries for a single existing block. Reading the
// catalogue on both sides of the query prevents a concurrent rename or rebuild
// from associating the observation with a different table object.
func ObserveVersions(ctx context.Context, home string, scope Scope, reverse bool, stores [2]SQLStore, name string, chunk int, history bool) (VersionComparison, error) {
	return observeVersions(ctx, home, home, scope, reverse, stores, name, chunk, history)
}

// An isolated trial supplies its own table states but shares the diagnostic
// lock and durable miss record with observations made against the active state.
func observeVersions(ctx context.Context, home, stateHome string, scope Scope, reverse bool, stores [2]SQLStore, name string, chunk int, history bool) (VersionComparison, error) {
	var result VersionComparison
	schema, _, ok := strings.Cut(name, ".")
	if !ok || !slices.Contains(scope.Schemas, schema) || chunk < 1 {
		return result, errors.New("请指定同步范围内的 库.表 和从 1 开始的块号")
	}
	dir := filepath.Join(home, "diagnostics", "row-versions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return result, err
	}
	if err := config.Private(dir); err != nil {
		return result, err
	}
	release, err := lock.AcquireFile(filepath.Join(dir, "lock"), "只读行版本观察")
	if err != nil {
		return result, err
	}
	defer release()
	if _, err := os.Lstat(filepath.Join(dir, "disabled.json")); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return result, err
		}
		return result, errors.New("已有持久化的行版本漏判记录，见 diagnostics/row-versions/disabled.json")
	}
	direction := "ce-to-ee"
	if reverse {
		stateHome = filepath.Join(stateHome, "reverse")
		direction = "ee-to-ce"
	}
	if history {
		direction += "-history"
	}
	var st TableState
	found, err := readJSON(tableFile(stateHome, name), &st)
	if err != nil {
		return result, err
	}
	if !found || st.ID() != name || st.SourceID == "" || st.ReplicaID == "" || st.Fingerprint == "" || chunk > len(st.Chunks) {
		return result, errors.New("当前方向没有该表和块的完整分块记录")
	}
	r := Range{Hi: st.Chunks[chunk-1].Hi}
	if chunk > 1 {
		r.Lo = st.Chunks[chunk-2].Hi
	}
	if (r.Lo == nil) != (chunk == 1) || (r.Hi == nil) != (chunk == len(st.Chunks)) {
		return result, errors.New("当前块缺少主键边界")
	}
	ceID, eeID := st.SourceID, st.ReplicaID
	if reverse {
		ceID, eeID = eeID, ceID
	}
	current := versionReading{At: time.Now().Format(time.RFC3339Nano), Binding: versionRange{
		Scope: scope, Reverse: reverse, Table: name, CEObject: ceID, EEObject: eeID, Definition: st.Fingerprint, Bounds: r}}
	var fastErr error
	for i, store := range stores {
		expected := [2]string{ceID, eeID}[i]
		get := func() (*Table, error) {
			entries, err := store.Catalog(ctx, []string{schema})
			if err != nil {
				return nil, err
			}
			entry := index(entries)[name]
			if entry == nil || entry.Table == nil || entry.ID != expected || entry.Fingerprint != st.Fingerprint {
				return nil, fmt.Errorf("%s 的表对象或结构与分块记录不符", name)
			}
			return entry.Table, nil
		}
		t, err := get()
		if err != nil {
			return result, err
		}
		if history {
			current.Binding.DDL[i], err = store.versionDDL(ctx, t, expected)
			if err != nil {
				return result, err
			}
			// Choose the SCN after checking the physical object. Subtracting a
			// fixed lookback could read an earlier incarnation of this table.
			scn, err := store.CurrentTime(ctx)
			if err != nil {
				return result, err
			}
			d, err := store.Digest(ctx, t, r, scn, true)
			if err != nil {
				return result, err
			}
			current.History[i] = &historicalVersion{SCN: scn, Rows: d.Count, Exact: d.Exact}
		}
		current.Sides[i], err = store.versionSample(ctx, t, r)
		if err != nil {
			return result, err
		}
		fast, err := store.currentVersionStats(ctx, t, r)
		if err != nil {
			fastErr = errors.Join(fastErr, fmt.Errorf("%s 独立行版本查询：%w", store.S.Label(), err))
		} else {
			current.Fast[i] = &fast
		}
		if _, err = get(); err != nil {
			return result, err
		}
		if history {
			after, err := store.versionDDL(ctx, t, expected)
			if err != nil {
				return result, err
			}
			if after != current.Binding.DDL[i] {
				return result, fmt.Errorf("%s 在观察期间发生过 DDL，请重新取样", name)
			}
		}
	}
	path := filepath.Join(dir, fmt.Sprintf("%s-%s-%d.json", direction, url.PathEscape(name), chunk))
	// A failing independent read must not hide a miss demonstrated by the
	// single-statement exact observations.
	result, err = recordVersions(dir, path, current)
	return result, errors.Join(err, fastErr)
}

func (s SQLStore) versionDDL(ctx context.Context, t *Table, expected string) (string, error) {
	rows, err := s.S.Query(ctx, "SELECT OBJECT_ID, LAST_DDL_TIME FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER=? AND OBJECT_NAME=?", t.Schema, t.Name)
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) != 2 || db.Str(rows[0][0]) != expected || db.Str(rows[0][1]) == "" {
		return "", fmt.Errorf("%s 无法确认历史观察的表对象及最后 DDL 时间", t.FQN())
	}
	return db.Str(rows[0][1]), nil
}
