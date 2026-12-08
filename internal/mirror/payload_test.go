package mirror

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"qt-king/internal/bytebudget"
	"qt-king/internal/db"
)

func TestCopyBatchesBorrowsTheOversizedRowAndCopiesShortRows(t *testing.T) {
	large := make([]byte, maxBatchBytes)
	within := false
	writes := 0
	read := func(visit func([][]byte) error) error {
		small := [][]byte{[]byte("a"), nil, {}}
		if err := visit(small); err != nil {
			return err
		}
		small[0][0] = 'b' // 驱动复用字节
		within = true
		err := visit([][]byte{large})
		within = false
		if err != nil {
			return err
		}
		return visit(small)
	}
	err := copyBatches(read, func(rows [][][]byte, n int64) error {
		writes++
		if len(rows) != 1 {
			t.Fatalf("批次混入了其他行：%d", len(rows))
		}
		row := rows[0]
		if writes == 2 {
			if !within || &row[0][0] != &large[0] || n != int64(len(large)) {
				t.Fatal("超大行没有在源回调内原地写入")
			}
		} else if n != 1 || row[1] != nil || row[2] == nil || (writes == 1 && string(row[0]) != "a") || (writes == 3 && string(row[0]) != "b") {
			t.Fatal("小行内容、空值或计量有误")
		}
		return nil
	})
	if err != nil || writes != 3 {
		t.Fatalf("写入次数 %d，%v", writes, err)
	}
}

type payloadRows struct {
	Store
	read func(func([][]byte) error) error
}

func (s payloadRows) Rows(_ context.Context, _ *Table, _ Range, _ []string, _ int64, visit func([][]byte) error) error {
	return s.read(visit)
}

type discardStatements struct{ db.Session }

func (discardStatements) Exec(context.Context, string, ...any) error { return nil }

func TestRepairReservesPayloadBeforeStartingSourceQuery(t *testing.T) {
	ctx := context.Background()
	rs := &runState{e: &Engine{Logf: t.Logf}, round: &Round{}, mode: Full, payload: bytebudget.New(payloadBudget)}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	target := SQLStore{S: discardStatements{}}
	src := payloadRows{read: func(visit func([][]byte) error) error {
		close(started)
		<-release
		return visit([][]byte{[]byte("1"), []byte("blob")})
	}}
	large := &Table{Columns: []Column{{Kind: Number}, {Kind: BlobLOB}}}
	w := worker{runState: rs, ce: src, ee: target}
	go func() {
		_, err := w.repair(ctx, large, Range{}, 1, Digest{Count: 1}, Digest{}, false, 100)
		done <- err
	}()
	<-started
	w2 := worker{runState: rs, ce: payloadRows{read: func(func([][]byte) error) error {
		return errors.New("没有额度时已开始查询")
	}}, ee: target}
	deadline, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	_, err := w2.repair(deadline, &Table{Columns: []Column{{Kind: Text}}}, Range{}, 1, Digest{Count: 1}, Digest{}, false, 100)
	cancel()
	close(release)
	if first := <-done; first != nil || !errors.Is(err, context.DeadlineExceeded) || rs.payload.Available() != payloadBudget {
		t.Fatalf("并发写入结果 %v、%v，剩余额度 %d", first, err, rs.payload.Available())
	}
}

// 执行完整的 repair 和 SQL 编码路径。行在查询开始后才生成，SQL 接收端丢弃已提交的语句。
func BenchmarkRepairBlob(b *testing.B) {
	for _, tc := range []struct{ mb, workers int }{{45, 1}, {16, 1}, {16, 4}} {
		b.Run(fmt.Sprintf("%dMiB-%dworkers", tc.mb, tc.workers), func(b *testing.B) {
			rs := &runState{e: &Engine{Logf: func(string, ...any) {}}, round: &Round{}, mode: Full,
				payload: bytebudget.New(payloadBudget)}
			pattern := bytes.Repeat([]byte{'a'}, 64)
			pattern[63] = 0
			src := payloadRows{read: func(visit func([][]byte) error) error {
				return visit([][]byte{[]byte("1"), bytes.Repeat(pattern, (tc.mb<<20)/len(pattern))})
			}}
			tb := &Table{Columns: []Column{{Name: "id", Kind: Number}, {Name: "v", Kind: BlobLOB}}}
			b.SetBytes(int64(tc.workers*tc.mb) << 20)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var wg sync.WaitGroup
				for range tc.workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						w := worker{runState: rs, ce: src, ee: SQLStore{S: discardStatements{}}}
						if _, err := w.repair(context.Background(), tb, Range{}, 1, Digest{Count: 1}, Digest{}, false, 100); err != nil {
							b.Error(err)
						}
					}()
				}
				wg.Wait()
			}
		})
	}
}
