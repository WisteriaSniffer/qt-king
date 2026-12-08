package disk

import (
	"syscall"
	"testing"
)

func TestLinuxFragmentAndIOSize(t *testing.T) {
	fs := syscall.Statfs_t{Bavail: 128, Frsize: 4096, Bsize: 1 << 20}
	got, err := availableBytes(&fs)
	if err != nil || got != 128*4096 {
		t.Fatal(got, err)
	}
	fs.Frsize = 0
	if got, err = availableBytes(&fs); err != nil || got != 128<<20 {
		t.Fatal(got, err)
	}
	fs.Bsize = 0
	if _, err = availableBytes(&fs); err == nil {
		t.Fatal("zero allocation unit")
	}
}
