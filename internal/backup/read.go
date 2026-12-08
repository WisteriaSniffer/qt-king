package backup

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"qt-king/internal/bytebudget"
)

// The writer puts every frame on its own line: json.Encoder ends each value with a
// newline and JSON strings cannot hold a raw one. Archives written in a single
// stream by earlier versions have the same lines.
var (
	rowOpen  = []byte(`{"row":[`)
	rowClose = []byte(`]}`)
	endOpen  = []byte(`{"end":`)
)

var errFrame = errors.New("归档帧无效")
var errCut = errors.New("归档被截断、损坏或含有额外数据")

// VerifiedFile identifies the open file inspected by this process. It is never
// persisted or used to avoid a full verification in a later invocation.
type VerifiedFile struct{ info os.FileInfo }

func (v VerifiedFile) Matches(info os.FileInfo) bool {
	return v.info != nil && info != nil && os.SameFile(v.info, info) &&
		info.Mode() == v.info.Mode() && info.Size() == v.info.Size() &&
		info.ModTime().Equal(v.info.ModTime()) && sameChangeTime(v.info, info)
}

// strict decodes exactly one JSON value and nothing else.
func strict(line []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return errFrame
	}
	return nil
}

// chunk is a run of row frames from one table, decoded together by one worker.
type chunk struct {
	lines   [][]byte
	size    int64
	columns int
	keep    bool // return the rows, not only their signature
	out     chan piece
}
type piece struct {
	sum  signature
	rows [][][]byte
	err  error
}

// reader decompresses independent gzip members and decodes row batches in parallel.
type reader struct {
	file  *os.File
	stamp VerifiedFile
	gz    *archiveInflater
	br    *bufio.Reader
	h     Header
	jobs  chan *chunk
	done  sync.WaitGroup
	room  *bytebudget.Budget
}

func open(ctx context.Context, path string, scopes []string) (*reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		f.Close()
		return nil, errors.New("归档须为私有普通文件（0600 或 0400）")
	}
	n := workers()
	g := newInflater(ctx, f, min(n, 4))
	r := &reader{file: f, stamp: VerifiedFile{info}, gz: g, br: bufio.NewReaderSize(g, 1<<20), jobs: make(chan *chunk, n), room: bytebudget.New(inFlightBytes)}
	for range n {
		r.done.Add(1)
		go r.work()
	}
	line, err := r.line()
	if err == nil {
		err = strict(line, &r.h)
	}
	if err == nil {
		err = checkHeader(r.h, scopes)
	}
	if err != nil {
		r.close()
		return nil, err
	}
	return r, nil
}

func (r *reader) close() {
	close(r.jobs)
	r.done.Wait()
	r.gz.close()
	r.file.Close()
}

// rewind starts the same open file again, so a path replaced meanwhile cannot
// substitute another archive.
func (r *reader) rewind() error {
	if err := r.checkFile(); err != nil {
		return err
	}
	r.gz.resetAt(0)
	r.br.Reset(r.gz)
	var again Header
	line, err := r.line()
	if err == nil {
		err = strict(line, &again)
	}
	if err != nil || !reflect.DeepEqual(again, r.h) {
		return errors.New("恢复前归档头发生变化")
	}
	return nil
}

func (r *reader) checkFile() error {
	info, err := r.file.Stat()
	if err != nil {
		return err
	}
	if !r.stamp.Matches(info) {
		return fmt.Errorf("通读期间归档已发生变化：%w", errCut)
	}
	return nil
}

// line returns the next frame. io.EOF means the archive ended cleanly before it.
func (r *reader) line() ([]byte, error) {
	b, err := r.br.ReadBytes('\n')
	switch {
	case err == nil:
		return b[:len(b)-1], nil
	case err == io.EOF && len(b) == 0:
		return nil, io.EOF
	case err == io.EOF:
		return nil, io.ErrUnexpectedEOF
	}
	return nil, err
}

func (r *reader) work() {
	defer r.done.Done()
	for c := range r.jobs {
		var p piece
		for _, line := range c.lines {
			if !bytes.HasPrefix(line, rowOpen) || !bytes.HasSuffix(line, rowClose) {
				p.err = errFrame
				break
			}
			// The array between the braces. Trailing content fails to parse.
			var row [][]byte
			if json.Unmarshal(line[len(rowOpen)-1:len(line)-1], &row) != nil {
				p.err = errFrame
				break
			}
			if len(row) != c.columns {
				p.err = errors.New("归档行的列数不符")
				break
			}
			p.sum.add(row)
			if c.keep {
				p.rows = append(p.rows, row)
			}
		}
		c.lines = nil
		c.out <- p
	}
}

// table reads the frames of one table up to its end frame. With visit, rows
// arrive in the order they have in the archive.
func (r *reader) table(ctx context.Context, t Table, visit func([][]byte) error) (signature, error) {
	return r.tableBatches(ctx, t, visit != nil, func(p piece) error {
		for _, row := range p.rows {
			if err := visit(row); err != nil {
				return err
			}
		}
		return nil
	})
}

// Batch boundaries depend only on the frames in the archive, never on worker timing.
func (r *reader) tableBatches(ctx context.Context, t Table, keep bool, accept func(piece) error) (signature, error) {
	queue := make(chan *chunk, cap(r.jobs))
	var stop atomic.Bool
	var end *signature
	var broken error
	// This goroutine is the only user of r.br until it closes queue.
	go func() {
		defer close(queue)
		var c *chunk
		send := func() {
			if c == nil {
				return
			}
			c.out = make(chan piece, 1)
			if err := r.room.Take(ctx, c.size); err != nil {
				broken, c = err, nil
				return
			}
			r.jobs <- c
			queue <- c
			c = nil
		}
		defer send()
		for !stop.Load() {
			if broken = ctx.Err(); broken != nil {
				return
			}
			line, err := r.line()
			if err == io.EOF {
				err = errCut
			}
			if err != nil {
				broken = err
				return
			}
			if bytes.HasPrefix(line, endOpen) {
				var f frame
				if strict(line, &f) != nil || f.Row != nil || f.End == nil {
					broken = errFrame
					return
				}
				end = f.End
				return
			}
			if c != nil && c.size+int64(len(line)) > batchBytes {
				send()
				if broken != nil {
					return
				}
			}
			if c == nil {
				c = &chunk{columns: len(t.Def.Columns), keep: keep}
			}
			c.lines = append(c.lines, line)
			c.size += int64(len(line))
			if c.size >= batchBytes || len(c.lines) >= 4096 {
				send()
			}
		}
	}()
	var total signature
	var failed error
	for c := range queue {
		p := <-c.out
		r.room.Give(c.size)
		if failed != nil {
			continue // keep draining so the goroutine above can finish
		}
		if failed = p.err; failed == nil {
			total.merge(p.sum)
			failed = accept(p)
		}
		if failed != nil {
			stop.Store(true)
		}
	}
	switch {
	case failed != nil:
		return total, failed
	case broken != nil:
		return total, broken
	case end == nil || *end != total:
		return total, errors.New("归档表行数或内容摘要不符")
	}
	return total, nil
}

func (r *reader) finish(totals []signature) (Summary, error) {
	var saved string
	want := seal(r.h, totals)
	line, err := r.line()
	if err == io.EOF {
		err = errCut
	}
	if err != nil {
		return Summary{}, err
	}
	if strict(line, &saved) != nil || saved != want {
		return Summary{}, errors.New("归档目录或尾部校验不符")
	}
	if _, err := r.line(); err != io.EOF {
		return Summary{}, errCut
	}
	// The input may have reached EOF several buffered members ago.
	if r.stamp.info.Size() != r.gz.offset {
		return Summary{}, errCut
	}
	if err := r.checkFile(); err != nil {
		return Summary{}, err
	}
	result := Summary{Source: r.h.Source, Snapshot: r.h.Snapshot, Schemas: len(r.h.Schemas), Tables: len(totals), Seal: saved, LegacyCounters: r.h.Format == legacyFormat}
	var scopes []string
	for _, s := range r.h.Schemas {
		scopes = append(scopes, s.Name)
	}
	result.Scope = strings.Join(scopes, ",")

	for _, t := range totals {
		result.Rows += t.Count
	}
	return result, nil
}

// Digest is what an archive holds of one table: the number of rows and a value
// that depends on their content but not on their order.
type Digest struct {
	Table  string
	Rows   uint64
	Digest string
}

func verifyReader(ctx context.Context, r *reader) (Summary, []Digest, error) {
	var totals []signature
	var tables []Digest
	for _, t := range r.h.Tables {
		s, err := r.table(ctx, t, nil)
		if err != nil {
			return Summary{}, nil, fmt.Errorf("%s：%w", t.Def.FQN(), err)
		}
		totals = append(totals, s)
		tables = append(tables, Digest{t.Def.ID(), s.Count, hex.EncodeToString(s.Sum[:])})
	}
	result, err := r.finish(totals)
	return result, tables, err
}

func Verify(ctx context.Context, path string, scopes []string) (Summary, error) {
	result, _, err := Inspect(ctx, path, scopes)
	return result, err
}

// Inspect verifies an archive like Verify and also returns the digest of every
// table, so that two archives of the same data can be compared table by table.
func Inspect(ctx context.Context, path string, scopes []string) (Summary, []Digest, error) {
	got, err := inspect(ctx, path, scopes, nil)
	return got.Summary, got.tables, err
}

type inspection struct {
	Summary
	tables []Digest
	file   VerifiedFile
}

func inspect(ctx context.Context, path string, scopes []string, stopped source) (inspection, error) {
	var got inspection
	r, err := open(ctx, path, scopes)
	if err != nil {
		return got, err
	}
	defer r.close()
	if stopped == nil {
		got.Summary, got.tables, err = verifyReader(ctx, r)
	} else {
		got.Summary, err = verifyStopped(ctx, stopped, r, scopes)
	}
	if err == nil {
		got.file = r.stamp
		got.Summary.VerityDigest, _ = verityDigest(r.file)
	}
	return got, err
}
