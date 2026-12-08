// Package record 负责“每一步都有记录”：改动之前先落盘，改动之后补上结果。
package record

import (
	"bufio"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Change 是对数据库、集群或管理机的一处改动。
type Change struct {
	ID        string `json:"id"`
	Time      string `json:"time"`
	Where     string `json:"where"`     // 位置，例如 企业版租户 csqt
	Statement string `json:"statement"` // 执行的原语句或动作
	Before    string `json:"before"`
	After     string `json:"after,omitempty"`
	By        string `json:"by"`
	Verified  string `json:"verified,omitempty"`
	Rollback  string `json:"rollback,omitempty"`
	Status    string `json:"status"` // planned、done、failed
	Error     string `json:"error,omitempty"`
}

// Log 是追加写的变更记录，每行一条 JSON。
type Log struct {
	Path string
	Now  func() time.Time
	By   string
}

// OpenLog 打开 home/logs/changes.jsonl，目录不存在时以 0700 创建。
func OpenLog(home string) (*Log, error) {
	dir := filepath.Join(home, "logs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	by := os.Getenv("SUDO_USER")
	if by == "" {
		by = os.Getenv("USER")
	}
	host, _ := os.Hostname()
	return &Log{Path: filepath.Join(dir, "changes.jsonl"), Now: time.Now, By: fmt.Sprintf("qt-king（%s@%s）", by, host)}, nil
}

func (l *Log) append(c Change) error {
	f, err := os.OpenFile(l.Path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	line, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

// Begin 在动手之前记下将要做的改动。写不进记录时返回错误，调用方不得继续执行。
func (l *Log) Begin(where, statement, before, rollback string) (Change, error) {
	now := l.Now()
	c := Change{ID: rand.Text(), Time: now.Format("2006-01-02 15:04:05"),
		Where: where, Statement: statement, Before: before, Rollback: rollback, By: l.By, Status: "planned"}
	return c, l.append(c)
}

// Finish 补上改动的结果。失败时 err 不为空。
func (l *Log) Finish(c Change, after, verified string, err error) error {
	c.After, c.Verified, c.Status = after, verified, "done"
	if err != nil {
		c.Status, c.Error = "failed", err.Error()
	}
	return l.append(c)
}

// ReadChanges 读出全部改动，同一个 ID 取最后一条，保持首次出现的顺序。
func ReadChanges(path string) ([]Change, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var order []string
	latest := map[string]Change{}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var c Change
		if err := json.Unmarshal(scanner.Bytes(), &c); err != nil {
			return nil, fmt.Errorf("变更记录有一行无法解析：%w", err)
		}
		if _, seen := latest[c.ID]; !seen {
			order = append(order, c.ID)
		}
		latest[c.ID] = c
	}
	out := make([]Change, 0, len(order))
	for _, id := range order {
		out = append(out, latest[id])
	}
	return out, scanner.Err()
}

func cell(s string) string {
	if s == "" {
		return "—"
	}
	return strings.NewReplacer("|", `\|`, "\n", " ").Replace(s)
}

// Markdown 把改动输出成可以直接贴进环境记录的表格。
func Markdown(changes []Change) string {
	var b strings.Builder
	b.WriteString("| 时间 | 位置 | 执行的操作 | 原值 → 新值 | 执行 | 验证 | 回退 | 状态 |\n|---|---|---|---|---|---|---|---|\n")
	for _, c := range changes {
		status := map[string]string{"planned": "已记录，未见结果", "done": "完成", "failed": "失败：" + c.Error}[c.Status]
		fmt.Fprintf(&b, "| %s | %s | `%s` | %s → %s | %s | %s | %s | %s |\n", c.Time, cell(c.Where), cell(c.Statement),
			cell(c.Before), cell(c.After), cell(c.By), cell(c.Verified), cell(c.Rollback), cell(status))
	}
	return b.String()
}

// SaveJSON 把一次检查的结果存成 home/logs 下带时间戳的文件，返回路径。
func SaveJSON(home, prefix string, now time.Time, value any) (string, error) {
	dir := filepath.Join(home, "logs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, fmt.Sprintf("%s-%s-%s.json", prefix, now.Format("20060102-150405"), rand.Text()))
	return path, os.WriteFile(path, append(data, '\n'), 0o600)
}
