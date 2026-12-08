package lock

import (
	"errors"
	"strings"
	"testing"
)

func TestOnlyOneHolder(t *testing.T) {
	home := t.TempDir()
	release, err := Acquire(home, "sync daemon")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Acquire(home, "switch"); !errors.Is(err, ErrBusy) || !strings.Contains(err.Error(), "sync daemon") {
		t.Fatalf("第二个应当被拒绝，并说明谁在占用：%v", err)
	}
	release()
	again, err := Acquire(home, "switch")
	if err != nil {
		t.Fatal(err)
	}
	again()
}
