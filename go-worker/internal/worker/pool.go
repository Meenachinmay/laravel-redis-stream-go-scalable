package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Pool bounds how many events one consumer processes at once.
//
// The rule both consumers follow: take a slot BEFORE taking a message. A consumer
// never pulls more work from Redis than it can start right now, so under load the
// backlog stays in Redis (visible, durable, shareable with other replicas) instead
// of piling up in this process's memory.
type Pool struct {
	slots     chan struct{}
	wg        sync.WaitGroup
	inflight  atomic.Int64
	processed atomic.Int64
	failed    atomic.Int64
}

func NewPool(size int) *Pool {
	return &Pool{slots: make(chan struct{}, size)}
}

func (p *Pool) Size() int { return cap(p.slots) }

// Acquire blocks until a slot is free. False means ctx ended first.
func (p *Pool) Acquire(ctx context.Context) bool {
	select {
	case p.slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// TryAcquire takes up to max free slots without blocking and returns how many it got.
func (p *Pool) TryAcquire(max int) int {
	n := 0
	for n < max {
		select {
		case p.slots <- struct{}{}:
			n++
		default:
			return n
		}
	}
	return n
}

// Release gives back n slots that were acquired but not used.
func (p *Pool) Release(n int) {
	for i := 0; i < n; i++ {
		<-p.slots
	}
}

// Go runs fn on a slot the caller already acquired, and frees it when fn returns.
func (p *Pool) Go(fn func()) {
	p.wg.Add(1)
	p.inflight.Add(1)
	go func() {
		defer func() {
			p.inflight.Add(-1)
			<-p.slots
			p.wg.Done()
		}()
		fn()
	}()
}

// Wait waits for running work to finish, up to timeout. False means it timed out.
func (p *Pool) Wait(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

type PoolStats struct {
	Concurrency int   `json:"concurrency"`
	Inflight    int64 `json:"inflight"`
	Processed   int64 `json:"processed"`
	Failed      int64 `json:"failed"`
}

func (p *Pool) Stats() PoolStats {
	if p == nil {
		return PoolStats{}
	}
	return PoolStats{
		Concurrency: p.Size(),
		Inflight:    p.inflight.Load(),
		Processed:   p.processed.Load(),
		Failed:      p.failed.Load(),
	}
}
