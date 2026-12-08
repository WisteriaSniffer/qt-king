package bytebudget

import (
	"context"
	"sync"
)

// Budget limits bytes reserved across concurrent readers and writers. A request
// larger than the budget takes the full capacity and runs alone.
type Budget struct {
	mu         sync.Mutex
	wake       *sync.Cond
	free, size int64
}

func New(size int64) *Budget {
	b := &Budget{free: size, size: size}
	b.wake = sync.NewCond(&b.mu)
	return b
}

func (b *Budget) Take(ctx context.Context, n int64) error {
	n = min(n, b.size)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.free < n {
		stop := context.AfterFunc(ctx, func() {
			b.mu.Lock()
			b.wake.Broadcast()
			b.mu.Unlock()
		})
		defer stop()
		for b.free < n && ctx.Err() == nil {
			b.wake.Wait()
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	b.free -= n
	return nil
}

func (b *Budget) Give(n int64) {
	b.mu.Lock()
	b.free += min(n, b.size)
	b.mu.Unlock()
	b.wake.Broadcast()
}

func (b *Budget) Size() int64 { return b.size }

func (b *Budget) Available() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.free
}
