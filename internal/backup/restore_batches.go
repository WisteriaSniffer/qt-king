package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"qt-king/internal/db"
	"qt-king/internal/mirror"
)

type batchReceipt struct {
	object string
	sum    signature
}

type journalName struct{ schema, token string }

func (j journalName) name() string    { return "__qtk_restore_" + j.token }
func (j journalName) sql() string     { return db.Ident(j.schema) + "." + db.Ident(j.name()) }
func (j journalName) comment() string { return "qt-king restore batches " + j.token }

// The temporary table lives in the first database this restore created. It is
// the only extra object allowed in the target catalog, and only with our token.
type restoreLedger interface {
	create(context.Context) error
	checkOwner(context.Context) error
	drop(context.Context) error
	objectID(context.Context, *mirror.Table) (string, error)
	receipts(context.Context, int) (map[int]batchReceipt, error)
	write(context.Context, int, int, string, *mirror.Table, piece) error
}

type sqlLedger struct {
	*database
	journalName
}

func (d *database) ledger(j journalName) restoreLedger { return &sqlLedger{d, j} }

func (l *sqlLedger) create(ctx context.Context) error {
	return l.exec(ctx, "CREATE TABLE "+l.sql()+" (table_no INT NOT NULL, batch_no BIGINT NOT NULL, object_id BIGINT UNSIGNED NOT NULL, row_count BIGINT UNSIGNED NOT NULL, digest BINARY(32) NOT NULL, PRIMARY KEY(table_no,batch_no)) COMMENT="+db.Quote(l.comment()))
}
func (l *sqlLedger) checkOwner(ctx context.Context) error {
	rows, err := l.store.S.Query(ctx, "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", l.schema, l.name())
	if err != nil {
		return err
	}
	if len(rows) != 1 || len(rows[0]) != 1 || db.Str(rows[0][0]) != l.comment() {
		return errors.New("目标批次记录表的归属与恢复断点不符")
	}
	return nil
}
func (l *sqlLedger) drop(ctx context.Context) error {
	if err := l.checkOwner(ctx); err != nil {
		return err
	}
	return l.exec(ctx, "DROP TABLE "+l.sql())
}

func (l *sqlLedger) objectID(ctx context.Context, t *mirror.Table) (string, error) {
	rows, err := l.store.S.Query(ctx, "SELECT OBJECT_ID FROM oceanbase.DBA_OBJECTS WHERE OBJECT_TYPE='TABLE' AND OWNER=? AND OBJECT_NAME=?", t.Schema, t.Name)
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) != 1 || db.Str(rows[0][0]) == "" {
		return "", fmt.Errorf("无法确认 %s 的恢复对象编号", t.FQN())
	}
	return db.Str(rows[0][0]), nil
}
func (l *sqlLedger) receipts(ctx context.Context, table int) (map[int]batchReceipt, error) {
	rows, err := l.store.S.Query(ctx, "SELECT batch_no,object_id,row_count,HEX(digest) FROM "+l.sql()+" WHERE table_no=?", table)
	if err != nil {
		return nil, err
	}
	out := make(map[int]batchReceipt, len(rows))
	for _, row := range rows {
		if len(row) != 4 {
			return nil, errors.New("恢复批次记录缺列")
		}
		i, e1 := strconv.Atoi(db.Str(row[0]))
		n, e2 := strconv.ParseUint(db.Str(row[2]), 10, 64)
		digest, e3 := hex.DecodeString(db.Str(row[3]))
		_, dup := out[i]
		if e1 != nil || e2 != nil || e3 != nil || i < 0 || n == 0 || len(digest) != sha256.Size || dup {
			return nil, errors.New("恢复批次记录无效")
		}
		out[i] = batchReceipt{db.Str(row[1]), signature{n, [32]byte(digest)}}
	}
	return out, nil
}
func (l *sqlLedger) write(ctx context.Context, table, batch int, object string, t *mirror.Table, p piece) error {
	// load pins one transaction on this session. A lost COMMIT reply leaves
	// either both the rows and this unique receipt visible, or neither.
	_, err := l.load(ctx, t, func(visit func([][]byte) error) (signature, error) {
		for _, row := range p.rows {
			if err := visit(row); err != nil {
				return signature{}, err
			}
		}
		stmt := fmt.Sprintf("INSERT INTO %s (table_no,batch_no,object_id,row_count,digest) VALUES (%d,%d,%s,%d,X'%x')", l.sql(), table, batch, db.Quote(object), p.sum.Count, p.sum.Sum)
		return p.sum, l.exec(ctx, stmt)
	})
	return err
}

type restoreJournal struct {
	name    journalName
	store   restoreLedger
	present bool
}

// Exclude only the positively identified ledger. Failing to find a ledger is
// valid before the first batch or after a successful cleanup.
func (j *restoreJournal) catalog(ctx context.Context, c Catalog) (Catalog, error) {
	if j == nil {
		return c, nil
	}
	j.present = false
	tables := make([]Table, 0, len(c.Tables))
	for _, t := range c.Tables {
		if t.Def.Schema == j.name.schema && strings.EqualFold(t.Def.Name, j.name.name()) {
			if err := j.store.checkOwner(ctx); err != nil {
				return Catalog{}, err
			}
			j.present = true
			continue
		}
		tables = append(tables, t)
	}
	c.Tables = tables
	return c, nil
}

func layoutDigest(batches [][]signature) string {
	h := sha256.New()
	// The archive seal is order-independent. Bind the contents of each ordinal
	// as well, so a differently packed archive cannot reuse the wrong receipts.
	_ = json.NewEncoder(h).Encode(batches)
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (j *restoreJournal) load(ctx context.Context, r *reader, table int, t Table, object string, have, total signature, expected []signature, report *progress) error {
	var saved map[int]batchReceipt
	if j.present {
		var err error
		saved, err = j.store.receipts(ctx, table)
		if err != nil {
			return err
		}
	}
	var committed signature
	for i, b := range saved {
		if i < 0 || i >= len(expected) || b.object != object || b.sum != expected[i] {
			return fmt.Errorf("%s 批次 %d 与归档或目标对象不符", t.Def.FQN(), i+1)
		}
		committed.merge(b.sum)
	}
	if have != committed && !(len(saved) == 0 && have == total) {
		return fmt.Errorf("%s 目标已有行与已提交的批次不符，恢复停止", t.Def.FQN())
	}
	complete := have == total
	if !complete && !j.present {
		if err := j.store.create(ctx); err != nil {
			return err
		}
		j.present = true
	}
	i := 0
	got, err := r.tableBatches(ctx, t, !complete, func(p piece) error {
		if i >= len(expected) || p.sum != expected[i] {
			return errors.New("两次读取的恢复批次内容不一致")
		}
		ordinal := i
		i++
		if _, ok := saved[ordinal]; complete || ok {
			return nil
		}
		if err := j.store.write(ctx, table, ordinal, object, &t.Def, p); err != nil {
			return fmt.Errorf("批次 %d/%d：%w", i, len(expected), err)
		}
		if report.due() {
			report.note("已提交 %s 第 %d/%d 批，本批 %d 行", t.Def.FQN(), i, len(expected), p.sum.Count)
		}
		return nil
	})
	if err == nil && (i != len(expected) || got != total) {
		return errors.New("恢复批次未覆盖全表")
	}
	return err
}
