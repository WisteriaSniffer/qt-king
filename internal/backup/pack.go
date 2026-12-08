package backup

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"runtime"
	"sync"
	"sync/atomic"

	"qt-king/internal/bytebudget"
)

// Rows travel between goroutines in batches of about this many bytes.
const batchBytes = 4 << 20

// Budget for archive batches, including those being filled by readers.
// Driver buffers, JSON encoding and gzip have their own memory requirements.
const inFlightBytes = 256 << 20

// workers leaves two processors to the database driver and the rest of the host.
func workers() int {
	n := runtime.GOMAXPROCS(0)
	if n > 2 {
		n -= 2
	}
	return min(n, 32)
}

// tally collects the signature of one table from the batches that carried its rows.
type tally struct {
	mu      sync.Mutex
	sum     signature
	pending sync.WaitGroup
}

// batch owns a copy of its rows: the driver reuses a row's memory after the callback.
// Values lie back to back in data; sizes holds one length per value, -1 for NULL.
type batch struct {
	into     *tally
	columns  int
	reserved int64
	data     []byte
	sizes    []int
}

// weight is the memory a batch holds. A batch of NULLs has no data but still grows.
func (b *batch) weight() int64 { return int64(len(b.data)) + 8*int64(len(b.sizes)) }

func (b *batch) add(row [][]byte) {
	for _, v := range row {
		if v == nil {
			b.sizes = append(b.sizes, -1)
			continue
		}
		b.sizes = append(b.sizes, len(v))
		b.data = append(b.data, v...)
	}
}

func (b *batch) each(visit func([][]byte) error) error {
	row := make([][]byte, b.columns)
	at := 0
	for i := 0; i < len(b.sizes); i += b.columns {
		for c := range row {
			n := b.sizes[i+c]
			if n < 0 {
				row[c] = nil
				continue
			}
			// data is never nil, so an empty value stays distinct from NULL.
			row[c] = b.data[at : at+n : at+n]
			at += n
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return nil
}

// stream returns part of a table's rows. The row's memory is valid only during the call.
type stream func(context.Context, func([][]byte) error) error

// packer turns rows into archive frames on several processors. Each batch becomes
// one gzip member holding whole frames. Members written one after another are a
// single gzip stream, so the file reads exactly like one written in sequence.
// Within a table the order of rows does not matter: its signature is order
// independent and a restore inserts the rows whichever way they come.
type packer struct {
	ctx  context.Context
	fail context.CancelCauseFunc
	jobs chan *batch
	done sync.WaitGroup
	room *bytebudget.Budget
	read atomic.Uint64

	mu  sync.Mutex // guards out
	out io.Writer
	gz  *gzip.Writer // for write, which only the caller's goroutine uses
}

func newPacker(ctx context.Context, out io.Writer, n int) *packer {
	if n < 1 {
		n = workers()
	}
	p := &packer{out: out, jobs: make(chan *batch, n), room: bytebudget.New(inFlightBytes), gz: gzip.NewWriter(io.Discard)}
	p.ctx, p.fail = context.WithCancelCause(ctx)
	for range n {
		p.done.Add(1)
		go p.work()
	}
	return p
}

// close stops the workers. Every table must have returned first.
func (p *packer) close() {
	close(p.jobs)
	p.done.Wait()
	p.fail(nil)
}

func member(gz *gzip.Writer, packed *bytes.Buffer, text []byte) error {
	packed.Reset()
	gz.Reset(packed)
	if _, err := gz.Write(text); err != nil {
		return err
	}
	return gz.Close()
}

// write appends one frame in the caller's order: the header, the end of a table, the seal.
func (p *packer) write(v any) error {
	var text, packed bytes.Buffer
	if err := json.NewEncoder(&text).Encode(v); err != nil {
		return err
	}
	if err := member(p.gz, &packed, text.Bytes()); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := p.out.Write(packed.Bytes())
	return err
}

func (p *packer) work() {
	defer p.done.Done()
	var text, packed bytes.Buffer
	gz := gzip.NewWriter(io.Discard)
	for b := range p.jobs {
		if p.ctx.Err() == nil {
			if err := p.pack(b, gz, &text, &packed); err != nil {
				p.fail(err)
			}
		}
		// One very large row must not keep its buffers for the rest of the run.
		if text.Cap() > 4*batchBytes {
			text, packed = bytes.Buffer{}, bytes.Buffer{}
		}
		p.room.Give(b.reserved)
		b.into.pending.Done()
	}
}

func (p *packer) pack(b *batch, gz *gzip.Writer, text, packed *bytes.Buffer) error {
	text.Reset()
	enc := json.NewEncoder(text)
	var part signature
	err := b.each(func(row [][]byte) error {
		part.add(row)
		return enc.Encode(frame{Row: row})
	})
	if err != nil {
		return err
	}
	if err = member(gz, packed, text.Bytes()); err != nil {
		return err
	}
	p.mu.Lock()
	_, err = p.out.Write(packed.Bytes())
	p.mu.Unlock()
	if err != nil {
		return err
	}
	b.into.mu.Lock()
	b.into.sum.merge(part)
	b.into.mu.Unlock()
	return nil
}

// feed copies the rows of one stream into batches and hands them to the workers.
func (p *packer) feed(into *tally, columns int, read stream, seen func()) error {
	var b *batch
	limit := min(int64(batchBytes), p.room.Size())
	flush := func() error {
		if b == nil {
			return nil
		}
		ready := b
		b = nil
		into.pending.Add(1)
		select {
		case p.jobs <- ready:
			return nil
		case <-p.ctx.Done():
			p.room.Give(ready.reserved)
			into.pending.Done()
			return context.Cause(p.ctx)
		}
	}
	err := read(p.ctx, func(row [][]byte) error {
		if len(row) != columns {
			return errors.New("读取的列数不同")
		}
		var dataBytes int
		for _, v := range row {
			dataBytes += len(v)
		}
		weight := int64(dataBytes) + 8*int64(columns)
		// Hand off a partial batch before waiting for another reservation.
		// Otherwise readers can all hold some space and wait for one another.
		if b != nil && weight > limit-b.weight() {
			if err := flush(); err != nil {
				return err
			}
		}
		if b == nil {
			reserve := limit
			capacity := int(min(limit, 64<<10))
			if weight > limit {
				// A row wider than a batch owns the whole budget through encoding.
				reserve, capacity = p.room.Size(), dataBytes
			}
			if err := p.room.Take(p.ctx, reserve); err != nil {
				return err
			}
			b = &batch{into: into, columns: columns, reserved: reserve, data: make([]byte, 0, capacity)}
		}
		b.add(row)
		p.read.Add(uint64(dataBytes))
		seen()
		if b.weight() >= limit {
			return flush()
		}
		return nil
	})
	if err != nil {
		if b != nil {
			p.room.Give(b.reserved)
		}
		return err
	}
	return flush()
}

// table reads every stream of one table at the same time and returns the
// signature of the rows that reached the archive.
func (p *packer) table(columns int, parts []stream, seen func()) (signature, error) {
	var into tally
	failed := make(chan error, len(parts))
	for _, read := range parts {
		go func() { failed <- p.feed(&into, columns, read, seen) }()
	}
	var first error
	for range parts {
		if err := <-failed; err != nil && first == nil {
			first = err
			p.fail(err)
		}
	}
	into.pending.Wait()
	if p.ctx.Err() != nil {
		// The first failure, wherever it happened, not the cancellation it caused.
		return into.sum, context.Cause(p.ctx)
	}
	return into.sum, first
}
