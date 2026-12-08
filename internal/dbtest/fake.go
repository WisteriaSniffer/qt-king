// Package dbtest 提供测试用的内存数据库替身。
package dbtest

import (
	"context"
	"fmt"
	"strings"
)

// Handler 回答包含 Match 的语句。Fn 不为空时由它生成结果，可以借此修改测试里的状态。
type Handler struct {
	Match string
	Rows  [][]*string
	Err   error
	Fn    func(query string) ([][]*string, error)
}

// Fake 按顺序用第一个匹配的 Handler 回答，并记下收到的每一条语句。
type Fake struct {
	Name     string
	Handlers []Handler
	Queries  []string
	Execs    []string
}

func (f *Fake) Label() string { return f.Name }
func (f *Fake) Close() error  { return nil }

func (f *Fake) answer(query string) ([][]*string, error) {
	for _, h := range f.Handlers {
		if strings.Contains(query, h.Match) {
			if h.Fn != nil {
				return h.Fn(query)
			}
			return h.Rows, h.Err
		}
	}
	return nil, fmt.Errorf("%s 收到了测试没有预料到的语句：%s", f.Name, query)
}

func (f *Fake) Query(_ context.Context, query string, _ ...any) ([][]*string, error) {
	f.Queries = append(f.Queries, query)
	return f.answer(query)
}

func (f *Fake) Exec(_ context.Context, query string, _ ...any) error {
	f.Execs = append(f.Execs, query)
	_, err := f.answer(query)
	return err
}

// Row 用若干值拼出一行，nil 表示空值，其余按 %v 转成文本。
func Row(values ...any) []*string {
	row := make([]*string, len(values))
	for i, v := range values {
		if v != nil {
			s := fmt.Sprint(v)
			row[i] = &s
		}
	}
	return row
}

// Rows 把多行拼成结果集。
func Rows(rows ...[]*string) [][]*string { return rows }

// Stream 把 Query 的结果逐行交给回调。
func (f *Fake) Stream(ctx context.Context, query string, fn func(row [][]byte) error) error {
	rows, err := f.Query(ctx, query)
	if err != nil {
		return err
	}
	for _, r := range rows {
		row := make([][]byte, len(r))
		for i, v := range r {
			if v != nil {
				row[i] = []byte(*v)
			}
		}
		if err := fn(row); err != nil {
			return err
		}
	}
	return nil
}
