package backup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestImmutableProofRequiresKernelDigest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive")
	if err := os.WriteFile(path, []byte("mutable"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"", strings.Repeat("0", 64)} {
		if _, err := VerifyImmutable(path, want); err == nil {
			t.Fatal("accepted unsealed bytes")
		}
	}
}

// Point QT_KING_VERITY_TEST_DIR at a private directory on an fs-verity enabled
// filesystem to exercise the kernel fast path on a new disposable file.
func TestKernelSealedArchive(t *testing.T) {
	parent := os.Getenv("QT_KING_VERITY_TEST_DIR")
	if parent == "" {
		t.Skip("no fs-verity test directory supplied")
	}
	dir, err := os.MkdirTemp(parent, "qt-verity-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "archive")
	summary, err := create(t.Context(), fixture(), testID, names, path, Options{FSVerity: true})
	if err != nil {
		t.Fatal(err)
	}
	f, err := VerifyImmutable(path, summary.VerityDigest)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || !f.Matches(info) {
		t.Fatal("wrong bound file", err)
	}
	if err := os.WriteFile(path, []byte("replace"), 0600); err == nil {
		t.Fatal("sealed content changed")
	}
	if _, err := VerifyImmutable(path, strings.Repeat("0", 64)); err == nil {
		t.Fatal("accepted different digest")
	}
}
