package mysql

import (
	"sync"
	"time"
)

// commitBatch wakes the poller immediately for sparse commits. During a burst, a
// single timer delivers the largest pending hint at the next window boundary.
// Hints only wake SQL; the contiguous watch cursor determines what to deliver.
type commitBatch struct {
	window time.Duration
	notify func(int64)

	mu sync.Mutex
	// Timestamps of the two previous commits, independent of wakeup times.
	previous, latest time.Time
	next             time.Time
	timer            *time.Timer
	pending          int64
}

func (b *commitBatch) add(rev int64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Three matching commits in a rolling window justify sharing a wakeup.
	now := time.Now()
	dense := !b.previous.IsZero() && now.Sub(b.previous) < b.window
	b.previous, b.latest = b.latest, now
	b.pending = max(b.pending, rev)
	if b.timer != nil {
		return
	}
	if delay := b.next.Sub(now); dense && delay > 0 {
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
