package mirror

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"qt-king/internal/db"
)

// Only the statement emitted by cutover.behind may authorize this exception.
const counterIdent = "`([^`]|``)+`"

var counterStatement = regexp.MustCompile("^ALTER TABLE " + counterIdent + `\.` + counterIdent + " AUTO_INCREMENT = [1-9][0-9]{0,19}$")

// Only the first round in the opposite direction can use this evidence. A
// stopped Final always needs its original, unchanged pair of tenant stamps.
type counterHistoryStore interface {
	unchangedSinceCounters(context.Context, []string, uint64, uint64, []string) (map[string]bool, error)
}

func stampParts(stamp string) (string, uint64, bool) {
	id, rev, ok := strings.Cut(stamp, "/")
	v, err := strconv.ParseUint(rev, 10, 64)
	return id, v, ok && id != "" && v > 0 && err == nil
}

// A schema journal on the new source may have advanced solely because this
// cutover raised counters. Both logical ends can share a physical tenant in
// an isolated rehearsal; in that case each must prove its own table inventory.
func (p *FinalPreparation) afterCounters(ctx context.Context, ends [2]Store, current [2]string) error {
	if len(p.CounterHashes) == 0 {
		return errors.New("最终核对后没有本轮已复查的自增语句")
	}
	shared := p.Stamp[0] == p.Stamp[1] && current[0] == current[1]
	if p.Stamp[0] == current[0] || !shared && p.Stamp[1] != current[1] {
		return errors.New("结构版本变化的端点与本轮自增对齐不符")
	}
	var unchanged [2]map[string]bool
	for i, end := range ends {
		if p.Stamp[i] == current[i] {
			continue
		}
		beforeID, before, ok := stampParts(p.Stamp[i])
		afterID, after, valid := stampParts(current[i])
		reader, supported := end.(counterHistoryStore)
		if !ok || !valid || !supported || beforeID != afterID || after <= before {
			return errors.New("物理租户、节点、版本或角色发生变化，或缺少结构变更历史")
		}
		ids, err := reader.unchangedSinceCounters(ctx, p.Scope.Schemas, before, after, p.CounterHashes)
		if err != nil {
			return err
		}
		if ids == nil {
			return errors.New("缺少可复核的表对象版本")
		}
		unchanged[i] = ids
	}
	for key, t := range p.Tables {
		if unchanged[0] != nil && !unchanged[0][t.Source] || unchanged[1] != nil && !unchanged[1][t.Replica] {
			delete(p.Tables, key)
		}
	}
	if len(p.Tables) == 0 {
		return errors.New("没有可沿用的原表对象")
	}
	p.Stamp = current
	return nil
}

// The converged schema revision is the end marker of an OceanBase 4.2 DDL
// transaction. Accept only the exact journal shape verified on CE and EE:
// two ALTER records for one object, then its transaction end. Unknown versions,
// missing history and other DDL all take the ordinary full-read path.
func counterJournal(rows [][]*string, before, after uint64, hashes []string) (map[string]bool, error) {
	invalid := errors.New("结构变更历史与本轮自增语句不完全吻合")
	if len(hashes) == 0 || len(rows) != 1+3*len(hashes) {
		return nil, invalid
	}
	changed := make(map[string]bool)
	var last uint64
	for i, row := range rows {
		if len(row) != 4 {
			return nil, invalid
		}
		ver, err := strconv.ParseUint(db.Str(row[0]), 10, 64)
		if err != nil || ver <= last || (i == 0 && ver != before) || (i == len(rows)-1 && ver != after) {
			return nil, invalid
		}
		last = ver
		op, id, hash := db.Str(row[1]), db.Str(row[2]), db.Str(row[3])
		switch i % 3 {
		case 0:
			if op != "1503" || id != "0" || hash != "" {
				return nil, invalid
			}
		case 1:
			n, err := strconv.ParseUint(id, 10, 64)
			if op != "3" || err != nil || n == 0 || hash != "" {
				return nil, invalid
			}
			changed[id] = true
		case 2:
			if op != "3" || id != db.Str(rows[i-1][2]) || len(hash) != 64 || hash != hashes[i/3] {
				return nil, invalid
			}
		}
	}
	return changed, nil
}

func (s SQLStore) unchangedSinceCounters(ctx context.Context, schemas []string, before, after uint64, hashes []string) (map[string]bool, error) {
	// Include both transaction boundaries and one overflow row. Never retrieve
	// DDL text: it can contain unrelated administrative statements.
	q := fmt.Sprintf("SELECT schema_version, operation_type, table_id, SHA2(NULLIF(ddl_stmt_str,''),256) FROM oceanbase.__all_ddl_operation WHERE schema_version BETWEEN %d AND %d ORDER BY schema_version LIMIT %d", before, after, 2+3*len(hashes))
	rows, err := s.S.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	changed, err := counterJournal(rows, before, after, hashes)
	if err != nil {
		return nil, err
	}
	// For this exception require a still-existing ordinary table object with
	// a physical tablet and a table revision no newer than the original proof.
	// Partitioned tables and unsupported metadata formats keep exact reads.
	q = fmt.Sprintf("SELECT t.table_id FROM oceanbase.__all_table t JOIN oceanbase.__all_database d ON d.database_id=t.database_id WHERE d.database_name IN (%s) AND t.schema_version BETWEEN 1 AND %d AND t.part_level=0 AND t.tablet_id>0 AND t.partition_schema_version=0 AND t.truncate_version<=0", inList(schemas), before)
	rows, err = s.S.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	unchanged := make(map[string]bool)
	for _, row := range rows {
		if len(row) != 1 {
			return nil, errors.New("表结构版本查询缺列")
		}
		id := db.Str(row[0])
		n, err := strconv.ParseUint(id, 10, 64)
		if err != nil || n == 0 || unchanged[id] {
			return nil, errors.New("表对象编号无效或重复")
		}
		if !changed[id] {
			unchanged[id] = true
		}
	}
	return unchanged, nil
}
