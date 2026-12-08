package disk

import (
	"path/filepath"
	"testing"
)

func TestAvailableBytesOnExistingVolume(t *testing.T) {
	dir := t.TempDir()
	if n, err := AvailableBytes(dir); err != nil || n < 0 {
		t.Fatal(n, err)
	}
	if _, err := AvailableBytes(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing volume path reported space")
	}
}
