package cutover

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// The request is written under the common lock just before the stable phase
// is published. A daemon crash leaves it for the next daemon to pick up.
type firstRoundRequest struct {
	ID      string `json:"id"`
	Cycle   string `json:"cycle"`
	Reverse bool   `json:"reverse"`
}

func firstRoundPath(home string) string { return filepath.Join(home, "state", "first-sync.json") }

func (s *Switch) requestFirstRound(cycle string, reverse bool) {
	if err := writeJSON(firstRoundPath(s.Home), firstRoundRequest{ID: rand.Text(), Cycle: cycle, Reverse: reverse}); err != nil {
		s.Logf("首轮同步通知未能保存，常驻服务将在正常周期核对当前方向：%v", err)
	}
}

// PendingFirstRound returns the identity of a ready request, or an empty string.
// It is a local read. The daemon checks it again under the
// writer lock so an old notification cannot choose the direction of a write.
func PendingFirstRound(home string) (string, error) {
	var req firstRoundRequest
	err := readJSON(firstRoundPath(home), &req)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("读取首轮同步通知：%w", err)
	}
	if req.ID == "" || req.Cycle == "" {
		return "", errors.New("首轮同步通知缺少标识或切换轮次")
	}
	rec, err := LoadRecord(home)
	if err != nil {
		return "", err
	}
	if req.Reverse {
		if rec != nil && rec.Cycle == req.Cycle && rec.Phase == "ee" && rec.Reverse && rec.ReverseStarted {
			return req.ID, nil
		}
		return "", nil
	}
	if rec != nil {
		return "", nil
	}
	var completed string
	err = readJSON(filepath.Join(home, "state", "last-return.json"), &completed)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err == nil && completed == req.Cycle {
		return req.ID, nil
	}
	return "", err
}

// FinishFirstRound is called after dispatch and before releasing the common
// lock. A failed round follows the usual retry interval and readiness checks.
func FinishFirstRound(home string) error {
	path := firstRoundPath(home)
	if err := os.Remove(path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}
