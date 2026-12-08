package backup

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func testMember(t *testing.T, data []byte, level int, name string) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := gzip.NewWriterLevel(&out, level)
	if err != nil {
		t.Fatal(err)
	}
	w.Name = name
	if _, err = w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestInflaterConfirmsIndependentMembersBeforeDelivery(t *testing.T) {
	var archive, want bytes.Buffer
	for _, data := range []string{"first", "", "third", "fourth", "last"} {
		archive.Write(testMember(t, []byte(data), gzip.DefaultCompression, ""))
		want.WriteString(data)
	}
	r := newInflater(context.Background(), bytes.NewReader(archive.Bytes()), 4)
	defer r.close()
	p := make([]byte, 1)
	if _, err := io.ReadFull(r, p); err != nil || r.count != 4 {
		t.Fatalf("first batch contained %d members: %v", r.count, err)
	}
	for i := range r.blocks {
		if !r.blocks[i].valid {
			t.Fatalf("worker %d did not confirm its member", i)
		}
	}
	rest, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(append(p, rest...), want.Bytes()) || r.offset != int64(archive.Len()) {
		t.Fatalf("incorrect byte stream or physical end: %v", err)
	}
}

func TestInflaterFindsAHeaderSplitAcrossBufferFills(t *testing.T) {
	const wantSize = 128<<10 - 5
	data := make([]byte, wantSize)
	// Measure the stored-block overhead on the same side of the 64 KiB boundary.
	start := wantSize - 64
	overhead := len(testMember(t, data[:start], gzip.NoCompression, "")) - start
	first := testMember(t, data[:wantSize-overhead], gzip.NoCompression, "")
	if len(first) != wantSize {
		t.Fatal("fixture header does not cross the buffer boundary")
	}
	last := testMember(t, []byte("tail"), gzip.DefaultCompression, "")
	r := newInflater(context.Background(), bytes.NewReader(append(first, last...)), 4)
	defer r.close()
	got, err := io.ReadAll(r)
	if err != nil || !bytes.HasSuffix(got, []byte("tail")) || !r.blocks[0].valid || !r.blocks[1].valid {
		t.Fatal("split header forced a retry or lost data", err)
	}
}

func TestInflaterStreamsAmbiguousOrLargeMembersThenResumes(t *testing.T) {
	// A stored deflate block contains a literal identical to the header. A
	// signature scan alone would discard bytes or reject this valid archive.
	literal := bytes.Repeat([]byte("z"), 180<<10)
	copy(literal[128<<10-19:], packHeader)
	a := testMember(t, literal, gzip.NoCompression, "")
	if bytes.Count(a, packHeader) < 2 {
		t.Fatal("fixture lacks a false boundary")
	}
	large := bytes.Repeat([]byte("v"), memberBuffer+1)
	for _, tc := range []struct {
		name string
		data []byte
		body []byte
	}{
		{"embedded header", literal, a},
		{"gzip name", literal, testMember(t, literal, gzip.DefaultCompression, "old")},
		{"oversized compressed", large, testMember(t, large, gzip.NoCompression, "")},
		{"oversized decoded", large, testMember(t, large, gzip.DefaultCompression, "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := testMember(t, []byte("first"), gzip.DefaultCompression, "")
			tail := testMember(t, []byte("end"), gzip.DefaultCompression, "")
			archive := bytes.Join([][]byte{first, tc.body, tail, tail}, nil)
			r := newInflater(context.Background(), bytes.NewReader(archive), 4)
			defer r.close()
			got, err := io.ReadAll(r)
			want := bytes.Join([][]byte{[]byte("first"), tc.data, []byte("endend")}, nil)
			if err != nil || !bytes.Equal(got, want) || r.base != int64(len(first)) ||
				!r.blocks[0].valid || !bytes.Equal(r.blocks[0].plain, []byte("end")) {
				t.Fatalf("lost member boundary, data or parallel decoding after fallback: %v", err)
			}
		})
	}
}

func TestInflaterReportsDamageEvenAfterAValidPrefix(t *testing.T) {
	one := testMember(t, []byte("first"), gzip.DefaultCompression, "")
	two := testMember(t, bytes.Repeat([]byte("x"), 251), gzip.DefaultCompression, "")
	for _, at := range []int{10, len(two) - 8, len(two) - 4} {
		damaged := bytes.Clone(two)
		damaged[at] ^= 0xff
		r := newInflater(context.Background(), bytes.NewReader(bytes.Join([][]byte{one, damaged, one}, nil)), 4)
		if _, err := io.Copy(io.Discard, r); err == nil {
			t.Fatalf("accepted damaged byte %d", at)
		}
		r.close()
	}
	for i := 1; i < len(two); i++ {
		r := newInflater(context.Background(), bytes.NewReader(bytes.Join([][]byte{one, two[:i]}, nil)), 4)
		if _, err := io.Copy(io.Discard, r); err == nil {
			t.Fatalf("accepted a final member cut at %d", i)
		}
		r.close()
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := newInflater(ctx, bytes.NewReader(one), 4)
	defer r.close()
	cancel()
	if _, err := io.Copy(io.Discard, r); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled read: %v", err)
	}
}

func TestBufferedVerificationDetectsGrowthAndRewindUsesOpenFile(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "ce.qtb")
	old := path + ".original"
	made, err := create(ctx, fixture(), testID, names, old, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(old, path); err != nil {
		t.Fatal(err)
	}
	r, err := open(ctx, path, names)
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = r.rewind(); err != nil {
		t.Fatal(err)
	}
	got, _, err := verifyReader(ctx, r)
	if err != nil || got.Seal != made.Seal {
		t.Fatal("rewind lost the original descriptor", err)
	}
	other, err := os.Stat(path)
	if err != nil || r.stamp.Matches(other) {
		t.Fatal("verified identity came from the replacement path", err)
	}
	original, err := os.Stat(old)
	if err != nil || !r.stamp.Matches(original) {
		t.Fatal("verified identity differs from the file that was read", err)
	}
	if err = r.rewind(); err != nil {
		t.Fatal(err)
	}
	var totals []signature
	for _, table := range r.h.Tables {
		sum, err := r.table(ctx, table, nil)
		if err != nil {
			t.Fatal(err)
		}
		totals = append(totals, sum)
	}
	// Peek through EOF while preserving the seal in the logical reader.
	if _, err = r.br.Peek(r.br.Size()); err != io.EOF {
		t.Fatal("failed to prefetch the small archive", err)
	}
	f, err := os.OpenFile(old, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write([]byte("extra"))
	if closeErr := f.Close(); err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	if _, err = r.finish(totals); !errors.Is(err, errCut) {
		t.Fatalf("accepted growth after prefetch: %v", err)
	}
}
