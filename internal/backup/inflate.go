package backup

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
)

// packer writes concatenated, independent gzip members with this default Go
// header. A match in the compressed bytes is only a possible boundary.
var packHeader = []byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255}

const memberBuffer = 8 << 20

var streamMember = errors.New("read this gzip member in sequence")

type gzipBlock struct {
	packed, plain []byte
	in            bytes.Reader
	gz            gzip.Reader
	valid         bool
}

// candidate consumes up to the next apparent header. Keep the overlap so a
// header straddling two buffer fills is still found.
func (b *gzipBlock) candidate(in *bufio.Reader) error {
	b.valid = false
	head, err := in.Peek(len(packHeader))
	if err != nil && err != io.EOF {
		return err
	}
	if len(head) == 0 {
		return io.EOF
	}
	if !bytes.Equal(head, packHeader) {
		return streamMember
	}
	b.packed = append(b.packed[:0], head...)
	in.Discard(len(head))
	for {
		_, err := in.Peek(len(packHeader))
		if err != nil && err != io.EOF {
			return err
		}
		buf, _ := in.Peek(in.Buffered())
		next := bytes.Index(buf, packHeader)
		n := next
		if next < 0 {
			n = len(buf)
			if err != io.EOF {
				n -= len(packHeader) - 1
			}
		}
		if n > memberBuffer-len(b.packed) {
			return streamMember
		}
		b.packed = append(b.packed, buf[:n]...)
		in.Discard(n)
		if next >= 0 || err == io.EOF {
			return nil
		}
	}
}

func (b *gzipBlock) inflate(size int) {
	b.in.Reset(b.packed)
	if b.gz.Reset(&b.in) != nil {
		return
	}
	defer b.gz.Close()
	b.gz.Multistream(false)
	if cap(b.plain) < size {
		b.plain = make([]byte, size)
	}
	b.plain = b.plain[:size]
	if _, err := io.ReadFull(&b.gz, b.plain); err != nil {
		return
	}
	// Read through the trailer even if ReadFull returned the last data byte.
	// The decoder checks CRC and ISIZE. bytes.Reader implements ReadByte, so
	// unused bytes also disqualify an apparent boundary.
	var extra [1]byte
	n, err := b.gz.Read(extra[:])
	b.valid = n == 0 && err == io.EOF && b.in.Len() == 0
}

type archiveInflater struct {
	ctx     context.Context
	file    io.ReaderAt
	input   *bufio.Reader
	section *io.SectionReader
	base    int64 // file offset corresponding to position 0 of section
	offset  int64 // first byte after all fully validated members delivered so far
	blocks  []gzipBlock
	index   int
	count   int
	end     error
	data    []byte
	single  *gzip.Reader
}

func newInflater(ctx context.Context, f io.ReaderAt, n int) *archiveInflater {
	r := &archiveInflater{ctx: ctx, file: f, blocks: make([]gzipBlock, n), input: bufio.NewReaderSize(nil, 128<<10)}
	r.resetAt(0)
	return r
}

func (r *archiveInflater) resetAt(offset int64) {
	r.close()
	r.base, r.offset = offset, offset
	r.section = io.NewSectionReader(r.file, offset, math.MaxInt64-offset)
	r.input.Reset(r.section)
	r.index, r.count, r.end, r.data = 0, 0, nil, nil
}

func (r *archiveInflater) fill() {
	r.index, r.count = 0, 0
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := range r.blocks {
		b := &r.blocks[i]
		if err := b.candidate(r.input); err != nil {
			if err == streamMember {
				r.count++
			} else {
				r.end = err
			}
			return
		}
		r.count++
		if len(b.packed) < len(packHeader)+8 {
			return
		}
		// ISIZE is only an allocation hint until the whole member validates.
		size := binary.LittleEndian.Uint32(b.packed[len(b.packed)-4:])
		if size > memberBuffer {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.inflate(int(size))
		}()
	}
}

// Retry one member from the last proven boundary on the same open file. This
// handles a header inside deflate data, other gzip encoders, single-stream
// archives and arbitrarily large members. No tentative output has been used.
func (r *archiveInflater) startSingle() error {
	r.resetAt(r.offset)
	g, err := gzip.NewReader(r.input)
	if err != nil {
		return err
	}
	g.Multistream(false)
	r.single = g
	return nil
}

func (r *archiveInflater) Read(p []byte) (int, error) {
	for len(p) > 0 {
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		if len(r.data) > 0 {
			n := copy(p, r.data)
			r.data = r.data[n:]
			return n, nil
		}
		if r.single != nil {
			n, err := r.single.Read(p)
			if err != io.EOF {
				return n, err
			}
			pos, _ := r.section.Seek(0, io.SeekCurrent)
			r.offset = r.base + pos - int64(r.input.Buffered())
			r.close()
			if n > 0 {
				return n, nil
			}
			continue
		}
		if r.index == r.count {
			if r.end != nil {
				return 0, r.end
			}
			r.fill()
			if r.count == 0 {
				return 0, r.end
			}
		}
		b := &r.blocks[r.index]
		r.index++
		if !b.valid {
			if err := r.startSingle(); err != nil {
				return 0, err
			}
			continue
		}
		r.offset += int64(len(b.packed))
		r.data = b.plain
	}
	return 0, nil
}

func (r *archiveInflater) close() {
	if r.single != nil {
		r.single.Close()
		r.single = nil
	}
}
