package backup

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"qt-king/internal/mirror"
)

type memoryLedger struct {
	*memory
	journalName
	owner               string
	book                map[int]map[int]batchReceipt
	attempts            int
	stopBefore, loseAck int
}

func (m *memory) ledger(name journalName) restoreLedger {
	if m.journal == nil {
		m.journal = &memoryLedger{memory: m}
	}
	m.journal.journalName = name
	return m.journal
}
func (l *memoryLedger) create(context.Context) error {
	if l.owner != "" {
		return errors.New("ledger already exists")
	}
	l.owner = l.token
	l.book = map[int]map[int]batchReceipt{}
	l.Tables = append(l.Tables, Table{Def: mirror.Table{Schema: l.schema, Name: l.name()}})
	return nil
}
func (l *memoryLedger) checkOwner(context.Context) error {
	if l.owner != l.token {
		return errors.New("ledger ownership changed")
	}
	return nil
}
func (l *memoryLedger) drop(ctx context.Context) error {
	if err := l.checkOwner(ctx); err != nil {
		return err
	}
	l.Tables = slices.DeleteFunc(l.Tables, func(t Table) bool { return t.Def.Schema == l.schema && t.Def.Name == l.name() })
	l.owner = ""
	return nil
}
func (l *memoryLedger) objectID(ctx context.Context, t *mirror.Table) (string, error) {
	for _, entry := range l.Tables {
		if entry.Def.FQN() == t.FQN() {
			return entry.ObjectStamp, nil
		}
	}
	return "", errors.New("missing table")
}
func (l *memoryLedger) receipts(_ context.Context, i int) (map[int]batchReceipt, error) {
	return l.book[i], nil
}
func (l *memoryLedger) write(_ context.Context, table, i int, object string, t *mirror.Table, p piece) error {
	l.attempts++
	if l.attempts == l.stopBefore {
		return errors.New("aborted before commit")
	}
	if l.book[table] == nil {
		l.book[table] = map[int]batchReceipt{}
	}
	if _, ok := l.book[table][i]; ok {
		return errors.New("duplicate batch")
	}
	l.data[t.FQN()] = append(l.data[t.FQN()], p.rows...)
	l.book[table][i] = batchReceipt{object, p.sum}
	if l.attempts == l.loseAck {
		return errors.New("lost commit acknowledgement")
	}
	return nil
}

func TestResumeCommittedBatchesWithoutPrimaryKey(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	recoveryHome := t.TempDir()
	t.Setenv("QT_KING_RECOVERY_DIR", filepath.Join(recoveryHome, "state"))
	src := fixture()
	key := src.Tables[0].Def.FQN()
	src.data[key] = nil
	for i := range 10000 {
		src.data[key] = append(src.data[key], [][]byte{[]byte(fmt.Sprint(i % 137))})
	}
	a, b := filepath.Join(dir, "a.qtb"), filepath.Join(dir, "reordered.qtb")
	first, err := create(ctx, src, testID, names, a, Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(src.data[key])
	reordered, err := create(ctx, src, testID, names, b, Options{Workers: 1})
	if err != nil || first.Seal != reordered.Seal {
		t.Fatal(err, first.Seal, reordered.Seal)
	}
	dst := empty(src.Catalog)
	l := &memoryLedger{memory: dst, loseAck: 1}
	dst.journal = l
	run := func(path string, resume bool) error {
		_, err := restore(ctx, dst, testID, "dr", names, path, recoveryHome, true, resume, nil)
		return err
	}
	if err := run(a, false); err == nil || len(dst.data[key]) != 4096 {
		t.Fatal(err, len(dst.data[key]))
	}
	paths, err := RestoreArchives()
	if err != nil || len(paths) != 1 || paths[0] != a {
		t.Fatalf("missing cross-profile recovery claim: %v %v", paths, err)
	}
	if err := RemoveUnusedArchive(a); err == nil || !strings.Contains(err.Error(), "恢复仍引用") {
		t.Fatalf("archive could be removed after lost acknowledgement: %v", err)
	}
	if err := run(b, true); err == nil || l.attempts != 1 {
		t.Fatal("accepted reordered batches", err)
	}
	l.stopBefore = 2
	if err := run(a, true); err == nil || len(dst.data[key]) != 4096 {
		t.Fatal(err, len(dst.data[key]))
	}
	original := dst.data[key][0]
	dst.data[key][0] = [][]byte{[]byte("foreign")}
	if err := run(a, true); err == nil || l.attempts != 2 {
		t.Fatal("accepted modified partial table", err)
	}
	dst.data[key][0] = original
	// The last batch already committed while the middle receipt is absent.
	// Resume must select receipts by ordinal, even for duplicate heap rows.
	r, err := open(ctx, a, names)
	if err != nil {
		t.Fatal(err)
	}
	i := 0
	_, err = r.tableBatches(ctx, r.h.Tables[0], true, func(p piece) error {
		batch := i
		i++
		if batch == 2 {
			return l.write(ctx, 0, batch, l.book[0][0].object, &r.h.Tables[0].Def, p)
		}
		return nil
	})
	r.close()
	if err != nil || i != 3 || len(l.book[0]) != 2 {
		t.Fatal("failed to create a gap in committed receipts", i, err)
	}
	if err := run(a, true); err != nil || len(dst.data[key]) != 10000 || l.attempts != 4 || l.owner != "" {
		t.Fatal(err, len(dst.data[key]), l.attempts)
	}
	if paths, err := RestoreArchives(); err != nil || len(paths) != 0 {
		t.Fatalf("accepted restore retained claims: %v %v", paths, err)
	}
	if err := run(a, true); err != nil || l.attempts != 4 {
		t.Fatal(err, l.attempts)
	}
}

func TestResumeRejectsReplacedTableOrLedger(t *testing.T) {
	for _, what := range []string{"owner", "object", "batch"} {
		t.Run(what, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			src := wide()
			p := filepath.Join(dir, "ce")
			if _, err := create(ctx, src, testID, names, p, Options{Workers: 1}); err != nil {
				t.Fatal(err)
			}
			dst := empty(src.Catalog)
			l := &memoryLedger{memory: dst, loseAck: 1}
			dst.journal = l
			if _, err := restore(ctx, dst, testID, "dr", names, p, dir, true, false, nil); err == nil {
				t.Fatal("lost ack not injected")
			}
			switch what {
			case "owner":
				l.owner = "foreign"
			case "object":
				for i := range dst.Tables {
					if dst.Tables[i].Def.Name == "wide" {
						dst.Tables[i].ObjectStamp = "replacement"
					}
				}
			case "batch":
				r := l.book[1][0]
				r.sum.Count++
				l.book[1][0] = r
			}
			_, err := restore(ctx, dst, testID, "dr", names, p, dir, true, true, nil)
			if err == nil || l.attempts != 1 || strings.TrimSpace(l.owner) == "" {
				t.Fatal("unowned state was adopted", err)
			}
		})
	}
}
