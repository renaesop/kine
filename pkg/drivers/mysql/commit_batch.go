package mysql

import (
	"sync"
	"time"
)

// commitBatch wakes the poller immediately when idle. During a burst, a
// single timer delivers the largest pending hint at the next window boundary.
// Hints only wake SQL; the contiguous watch cursor determines what to deliver.
type commitBatch struct {
	window time.Duration
	notify func(int64)

	mu      sync.Mutex
	next    time.Time
	timer   *time.Timer
	pending int64
}

func (b *commitBatch) add(rev int64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.pending = max(b.pending, rev)
	if b.timer != nil {
		return
	}
	if delay := time.Until(b.next); delay > 0 {
		b.timer = time.AfterFunc(delay, b.flush)
		return
	}
	b.send()
}

// Also called when the stream exits, so a disconnect cannot strand its tail.
func (b *commitBatch) flush() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
		b.send()
	}
}

func (b *commitBatch) send() {
	b.next = time.Now().Add(b.window)
	b.notify(b.pending)
	b.pending = 0
}
