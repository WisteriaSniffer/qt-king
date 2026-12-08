package backup

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"qt-king/internal/bytebudget"
	"qt-king/internal/db"
	"qt-king/internal/dbtest"
	"qt-king/internal/mirror"
)

// wide is a source with one table of rows of very different sizes: NULL, empty,
// short, several hundred kilobytes, and one row larger than a whole batch.
func wide() *memory {
	m := fixture()
	t := Table{Def: mirror.Table{Schema: "a", Name: "wide", Key: -1, Columns: []mirror.Column{
		{Name: "id", Type: "bigint", Kind: mirror.Number}, {Name: "body", Type: "longblob", Kind: mirror.BlobLOB}, {Name: "note", Type: "varchar", Kind: mirror.Text}}},
		DDL: "CREATE TABLE `a`.`wide` (\n`id` bigint NOT NULL,\n`body` longblob,\n`note` varchar(64)\n)", ObjectStamp: "13/v1", Fingerprint: "f3"}
	var rows [][][]byte
	for i := range 700 {
		row := [][]byte{[]byte(fmt.Sprint(i)), nil, []byte{}}
		switch {
		case i == 333:
			row[1] = bytes.Repeat([]byte{byte(i), 0, 255, '\n'}, (batchBytes+1<<20)/4)
		case i%97 == 0:
			row[1] = bytes.Repeat([]byte{byte(i)}, 300<<10)
		case i%3 == 0:
			row[1], row[2] = []byte{}, []byte("第 "+fmt.Sprint(i)+" 行")
		case i%3 == 1:
			row[1] = []byte(strings.Repeat("x", i))
		}
		rows = append(rows, row)
	}
	m.Tables = append(m.Tables, t)
	m.defs = m.Catalog
	m.data[t.Def.FQN()] = rows
	return m
}

func canonical(rows [][][]byte) []string {
	var out []string
	for _, r := range rows {
		var b strings.Builder
		for _, v := range r {
			if v == nil {
				b.WriteString("N|")
			} else {
				fmt.Fprintf(&b, "%d:%x|", len(v), v)
			}
		}
		out = append(out, b.String())
	}
	sort.Strings(out)
	return out
}

// within fails the test when f does not return: a stuck pipeline must not hang the suite.
func within(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("did not return")
	}
}

func TestPartsReadTogetherGiveTheSameArchive(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	one, four := filepath.Join(home, "one.qtb"), filepath.Join(home, "four.qtb")
	whole, err := create(ctx, wide(), testID, names, one, Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	src := wide()
	src.split = 4
	parted, err := create(ctx, src, testID, names, four, Options{Workers: 5})
	if err != nil {
		t.Fatal(err)
	}
	if whole.Seal != parted.Seal || whole.Rows != parted.Rows || whole.Bytes != parted.Bytes || parted.Rows != 704 {
		t.Fatal("dividing a table changed what was archived", whole, parted)
	}
	if src.together < 2 {
		t.Fatal("the parts were read one after another")
	}
	// Table by table, the two archives hold the same rows.
	_, a, errA := Inspect(ctx, one, names)
	_, b, errB := Inspect(ctx, four, names)
	if errA != nil || errB != nil || len(a) != 2 || a[1].Table != "a.wide" || a[1].Rows != 700 || a[0] != b[0] || a[1] != b[1] {
		t.Fatal(a, b, errA, errB)
	}
	dest := empty(src.Catalog)
	if _, err := restore(ctx, dest, testID, "dr", names, four, home, true, false, nil); err != nil {
		t.Fatal(err)
	}
	for name, rows := range src.data {
		if !slicesEqual(canonical(rows), canonical(dest.data[name])) {
			t.Fatal("restored rows differ from the source in " + name)
		}
	}
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestOverlappingOrFailingPartsStopTheBackup(t *testing.T) {
	for name, damage := range map[string]func(*memory){
		"实际读取":            func(m *memory) { m.overlap = true },
		"connection lost": func(m *memory) { m.broken = true },
	} {
		src := wide()
		src.split = 3
		damage(src)
		path := filepath.Join(t.TempDir(), "ce.qtb")
		within(t, func() {
			if _, err := create(context.Background(), src, testID, names, path, Options{Workers: 3}); err == nil || !strings.Contains(err.Error(), name) {
				t.Error("expected "+name, err)
			}
		})
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("left an archive behind")
		}
		if left, _ := os.ReadDir(filepath.Dir(path)); len(left) != 0 {
			t.Fatal("left a temporary file behind")
		}
	}
}

// sequential reads an archive the way the first version did: one gzip stream,
// one JSON decoder, frame after frame.
func sequential(t *testing.T, path string) (Header, []signature, string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	g, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(g)
	dec.DisallowUnknownFields()
	var h Header
	if err := dec.Decode(&h); err != nil {
		t.Fatal(err)
	}
	var totals []signature
	for _, table := range h.Tables {
		var sum signature
		for {
			var fr frame
			if err := dec.Decode(&fr); err != nil {
				t.Fatal(table.Def.FQN(), err)
			}
			if fr.End != nil {
				if *fr.End != sum {
					t.Fatal("end frame does not match the rows before it in " + table.Def.FQN())
				}
				break
			}
			sum.add(fr.Row)
		}
		totals = append(totals, sum)
	}
	var saved string
	if err := dec.Decode(&saved); err != nil {
		t.Fatal(err)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		t.Fatal("content after the seal")
	}
	return h, totals, saved
}

func TestArchiveReadsLikeOneSequentialStream(t *testing.T) {
	ctx := context.Background()
	src := wide()
	src.split = 4
	home := t.TempDir()
	path := filepath.Join(home, "new.qtb")
	made, err := create(ctx, src, testID, names, path, Options{Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	h, totals, saved := sequential(t, path)
	if saved != made.Seal || saved != seal(h, totals) {
		t.Fatal("the first version would not accept this archive")
	}

	// The same content written the first version's way: one member, one encoder.
	old := filepath.Join(home, "old.qtb")
	f, err := os.OpenFile(old, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	g := gzip.NewWriter(f)
	enc := json.NewEncoder(g)
	enc.Encode(h)
	for _, table := range h.Tables {
		var sum signature
		for _, row := range src.data[table.Def.FQN()] {
			sum.add(row)
			enc.Encode(frame{Row: row})
		}
		enc.Encode(frame{End: &sum})
	}
	enc.Encode(saved)
	g.Close()
	f.Close()
	got, err := Verify(ctx, old, names)
	if err != nil || got.Seal != made.Seal || got.Rows != made.Rows {
		t.Fatal("an archive written by the first version is no longer accepted", got, err)
	}
}

func TestReaderKeepsArchiveOrderAndStopsOnError(t *testing.T) {
	ctx := context.Background()
	src := wide()
	path := filepath.Join(t.TempDir(), "ce.qtb")
	if _, err := create(ctx, src, testID, names, path, Options{Workers: 1}); err != nil {
		t.Fatal(err)
	}
	// One worker and one stream write rows in source order.
	want := src.data["`a`.`wide`"]
	collect := func(stopAt int) (int, error) {
		r, err := open(ctx, path, names)
		if err != nil {
			t.Fatal(err)
		}
		defer r.close()
		n := 0
		for _, table := range r.h.Tables {
			_, err := r.table(ctx, table, func(row [][]byte) error {
				if table.Def.Name != "wide" {
					return nil
				}
				if n == stopAt {
					return errors.New("target refused the row")
				}
				if !bytes.Equal(row[0], want[n][0]) || !bytes.Equal(row[1], want[n][1]) || (row[1] == nil) != (want[n][1] == nil) {
					return fmt.Errorf("row %d arrived out of order or changed", n)
				}
				n++
				return nil
			})
			if err != nil {
				return n, err
			}
		}
		return n, nil
	}
	within(t, func() {
		if n, err := collect(-1); err != nil || n != len(want) {
			t.Error(n, err)
		}
		if n, err := collect(350); err == nil || err.Error() != "target refused the row" || n != 350 {
			t.Error("the reader did not stop where the visitor failed", n, err)
		}
	})
}

func TestReaderRejectsFramesItDidNotWrite(t *testing.T) {
	ctx := context.Background()
	src := fixture()
	path := filepath.Join(t.TempDir(), "ce.qtb")
	if _, err := create(ctx, src, testID, names, path, Options{}); err != nil {
		t.Fatal(err)
	}
	h, _, _ := sequential(t, path)
	// An archive of one table holding one NULL, sealed correctly, with the row frame as given.
	var sum signature
	sum.add([][]byte{nil})
	verify := func(row string) error {
		p := filepath.Join(t.TempDir(), "one.qtb")
		f, _ := os.OpenFile(p, os.O_WRONLY|os.O_CREATE, 0600)
		g := gzip.NewWriter(f)
		json.NewEncoder(g).Encode(h)
		io.WriteString(g, row+"\n")
		json.NewEncoder(g).Encode(frame{End: &sum})
		json.NewEncoder(g).Encode(seal(h, []signature{sum}))
		g.Close()
		f.Close()
		var err error
		within(t, func() { _, err = Verify(ctx, p, names) })
		return err
	}
	if err := verify(`{"row":[null]}`); err != nil {
		t.Fatal("the well-formed archive must pass, or the cases below prove nothing", err)
	}
	for label, row := range map[string]string{
		"an extra field":   `{"row":[null],"more":[1]}`,
		"an end in a row":  `{"row":[null],"end":{"Count":0,"Sum":[]}}`,
		"too many columns": `{"row":[null,null]}`,
		"not base64":       `{"row":["***"]}`,
		"a bare array":     `[null]`,
		"leading space":    ` {"row":[null]}`,
		"two values":       `{"row":[null]} {"row":[null]}`,
	} {
		if err := verify(row); err == nil {
			t.Error("accepted " + label)
		}
	}
}

func TestBudgetLetsAnOversizedBatchPassAlone(t *testing.T) {
	b := bytebudget.New(10)
	within(t, func() {
		b.Take(context.Background(), 4)
		entered := make(chan struct{})
		go func() { b.Take(context.Background(), 25); close(entered) }()
		select {
		case <-entered:
			t.Error("an oversized batch did not wait for the room to empty")
		case <-time.After(50 * time.Millisecond):
		}
		b.Give(4)
		<-entered
		b.Give(25)
		b.Take(context.Background(), 10)
	})
}

// Hold the first write so the other readers still have a live database row,
// but must not copy it while the first oversized row is being encoded/written.
type gatedWriter struct {
	first            sync.Once
	writing, release chan struct{}
}

func (w *gatedWriter) Write(b []byte) (int, error) {
	w.first.Do(func() { close(w.writing); <-w.release })
	return len(b), nil
}

func TestReadersReserveBeforeCopyAndSerializeWideRows(t *testing.T) {
	ctx := context.Background()
	w := &gatedWriter{writing: make(chan struct{}), release: make(chan struct{})}
	p := newPacker(ctx, w, 4)
	defer p.close()
	const size = 32 << 10
	p.room = bytebudget.New(size)
	if err := p.room.Take(ctx, size); err != nil {
		t.Fatal(err)
	}
	row := [][]byte{make([]byte, 2*size)}
	parts := make([]stream, 8)
	started, copied := make(chan struct{}, len(parts)), make(chan struct{}, len(parts))
	for i := range parts {
		parts[i] = func(_ context.Context, visit func([][]byte) error) error {
			started <- struct{}{}
			return visit(row)
		}
	}
	within(t, func() {
		done := make(chan error, 1)
		go func() {
			_, err := p.table(1, parts, func() { copied <- struct{}{} })
			done <- err
		}()
		for range parts {
			<-started
		}
		select {
		case <-copied:
			t.Error("copied a row before reserving room")
		case <-time.After(50 * time.Millisecond):
		}
		p.room.Give(size)
		<-w.writing
		if n := p.read.Load(); n != uint64(len(row[0])) {
			t.Errorf("copied %d bytes while one oversized row holds the budget", n)
		}
		close(w.release)
		if err := <-done; err != nil || p.room.Available() != size {
			t.Error("failed to drain and release the batch budget", err, p.room.Available())
		}
	})
}

func TestReaderReleasesPartialBatchAndCancelledReservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := newPacker(ctx, io.Discard, 1)
	defer p.close()
	p.room = bytebudget.New(1024)
	broken := errors.New("source stopped")
	err := p.feed(&tally{}, 1, func(_ context.Context, visit func([][]byte) error) error {
		if err := visit([][]byte{nil}); err != nil {
			return err
		}
		return broken
	}, func() {})
	if !errors.Is(err, broken) || p.room.Available() != p.room.Size() {
		t.Fatal("partial batch kept its reservation", err, p.room.Available())
	}
	p.room.Take(ctx, 1024)
	started := make(chan struct{})
	go func() { <-started; cancel() }()
	err = p.feed(&tally{}, 1, func(_ context.Context, visit func([][]byte) error) error {
		close(started)
		return visit([][]byte{nil})
	}, func() { t.Error("copied after cancellation") })
	if !errors.Is(err, context.Canceled) || p.room.Available() != 0 {
		t.Fatal("cancelled reader took room", err, p.room.Available())
	}
	p.room.Give(1024)
}

func TestLargeKeyedTableIsDividedIntoRangesThatCoverEveryKey(t *testing.T) {
	ctx := context.Background()
	table := mirror.Table{Schema: "a", Name: "big", Key: -1, Columns: []mirror.Column{{Name: "id", Type: "bigint", Kind: mirror.Number}, {Name: "body", Type: "longblob", Kind: mirror.BlobLOB}}}
	identity := dbtest.Rows(dbtest.Row("4.2.0.0", "5.7.25-OceanBase_CE-v4.2.0.0", "qt"))
	const read = "SELECT `id`, `body` FROM `a`.`big` AS OF SNAPSHOT 77"
	// A table of 1 GB with 1000 rows.
	pieces := (1 << 30) / rangeBytes
	step := 1000 / pieces
	if pieces < 8 || pieces > maxRanges || 1<<30 < splitBytes || (1<<30)/partBytes < 4 {
		t.Fatal("the constants no longer divide the table of this test")
	}
	session := func(name string) *dbtest.Fake {
		next := 0
		return &dbtest.Fake{Name: name, Handlers: []dbtest.Handler{
			{Match: "OB_VERSION()", Rows: identity},
			{Match: "SELECT TENANT_ID, CREATE_TIME", Rows: dbtest.Rows(dbtest.Row(1002, "2026-01-01 00:00:00.123456"))},
			// Every split point is the step-th key after the previous one.
			{Match: fmt.Sprintf("LIMIT 1 OFFSET %d", step-1), Fn: func(string) ([][]*string, error) {
				next++
				return dbtest.Rows(dbtest.Row(next * 100)), nil
			}},
			{Match: read, Rows: dbtest.Rows(dbtest.Row("1", "x"))},
		}}
	}
	sized := func(connect func(context.Context) (db.Session, error)) *database {
		first := session("first")
		id, err := db.ReadIdentity(ctx, first)
		if err != nil {
			t.Fatal(err)
		}
		key, err := TenantKey(ctx, first)
		if err != nil {
			t.Fatal(err)
		}
		return &database{store: mirror.SQLStore{S: first}, readers: 4, identity: id, tenantKey: key, keys: map[string]int{"`a`.`big`": 0}, sizes: map[string]int64{"`a`.`big`": 1 << 30}, connect: connect}
	}
	var opened []*dbtest.Fake
	d := sized(func(context.Context) (db.Session, error) {
		s := session(fmt.Sprint("extra", len(opened)))
		opened = append(opened, s)
		return s, nil
	})
	first := d.store.S.(*dbtest.Fake)
	parts, err := d.streams(ctx, &table, 77, 1000)
	if err != nil || len(parts) != 4 || len(opened) != 3 {
		t.Fatal(len(parts), len(opened), err)
	}
	if table.Key != -1 {
		t.Fatal("the archived definition gained a key")
	}
	// The connections share one queue of ranges. Whoever reads them, each range is read once.
	for _, part := range parts {
		if err := part(ctx, func([][]byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	var where []string
	for _, s := range append([]*dbtest.Fake{first}, opened...) {
		for _, q := range s.Queries {
			if strings.HasPrefix(q, read) {
				where = append(where, strings.TrimSpace(strings.TrimPrefix(q, read)))
			}
		}
	}
	want := []string{"WHERE `id` <= 100"}
	for i := 1; i < pieces-1; i++ {
		want = append(want, fmt.Sprintf("WHERE `id` > %d AND `id` <= %d", i*100, (i+1)*100))
	}
	want = append(want, fmt.Sprintf("WHERE `id` > %d", (pieces-1)*100))
	sort.Strings(where)
	sort.Strings(want)
	if !slicesEqual(where, want) {
		t.Fatal(where)
	}
	// Each split point is searched after the previous one, so the key is scanned once.
	var splits []string
	for _, q := range first.Queries {
		if strings.Contains(q, "LIMIT 1 OFFSET") {
			splits = append(splits, q)
		}
	}
	if len(splits) != pieces-1 || strings.Contains(splits[0], "WHERE") || !strings.Contains(splits[1], "WHERE `id` > 100 ") || !strings.Contains(splits[pieces-2], fmt.Sprintf("WHERE `id` > %d ", (pieces-2)*100)) {
		t.Fatal(splits)
	}
	d.close()

	// Small tables, tables without a single-column key and a single reader stay whole.
	for label, change := range map[string]func(*database){
		"small":      func(d *database) { d.sizes["`a`.`big`"] = splitBytes - 1 },
		"no key":     func(d *database) { delete(d.keys, "`a`.`big`") },
		"one reader": func(d *database) { d.readers = 1 },
	} {
		d := sized(func(context.Context) (db.Session, error) { return nil, errors.New("must not connect") })
		change(d)
		if parts, err := d.streams(ctx, &table, 77, 1000); err != nil || parts != nil {
			t.Fatal(label, len(parts), err)
		}
	}

	// A connection that lands on another tenant is refused.
	other := session("other")
	other.Handlers[0].Rows = dbtest.Rows(dbtest.Row("4.2.0.0", "5.7.25-OceanBase_CE-v4.2.0.0", "elsewhere"))
	d = sized(func(context.Context) (db.Session, error) { return other, nil })
	if _, err := d.streams(ctx, &table, 77, 1000); err == nil {
		t.Fatal("read part of a table from another tenant")
	}
	other = session("same-name")
	other.Handlers[1].Rows = dbtest.Rows(dbtest.Row(1002, "2026-01-01 00:00:00.123457"))
	d = sized(func(context.Context) (db.Session, error) { return other, nil })
	if _, err := d.streams(ctx, &table, 77, 1000); err == nil || !strings.Contains(err.Error(), "物理租户") || len(d.extra) != 0 {
		t.Fatal("accepted a replacement tenant with the same name and version", err)
	}
}
