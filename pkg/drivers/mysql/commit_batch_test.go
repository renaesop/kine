package mysql

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestCommitBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hints := make(chan int64, 32)
		check := func(want ...int64) {
			t.Helper()
			var got []int64
			for len(hints) > 0 {
				got = append(got, <-hints)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("got hints %v, want %v", got, want)
			}
		}
		b := commitBatch{window: 16 * time.Millisecond, notify: func(rev int64) { hints <- rev }}
		b.add(1)
		for i := range 15 {
			time.Sleep(time.Millisecond)
			b.add(int64(i + 2))
		}
		b.add(7) // a lower revision can commit later
		check(1)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		check(16)
		time.Sleep(time.Second)
		b.add(17)
		check(17)
		b.add(18)
		b.flush() // disconnect with a pending tail
		time.Sleep(time.Second)
		synctest.Wait()
		check(18)
	})
}
