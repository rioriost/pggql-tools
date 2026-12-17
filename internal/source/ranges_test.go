// SPDX-License-Identifier: MIT
package source

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestOrderedRangesBoundedLookahead(t *testing.T) {
	started := make(chan int64, 10)
	next, cancel, done := OrderedRanges(1, 1_600_000, func(ctx context.Context, lo, hi int64) int64 {
		started <- hi - lo + 1
		<-ctx.Done()
		return lo
	})
	defer cancel()
	if cap(next) > 3 {
		t.Fatal("too many decoded ranges in flight")
	}
	for i := 0; i < cap(next); i++ {
		select {
		case n := <-started:
			if n > 10_000 {
				t.Fatalf("prefetch of %d keys", n)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("range worker did not start")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("abandoned range scan did not shut down")
	}
}

func TestOrderedRangesLastKey(t *testing.T) {
	const last = int64(math.MaxInt64)
	first := last - 2*RangeKeys
	next, cancel, done := OrderedRanges(first, last, func(_ context.Context, lo, hi int64) [2]int64 {
		return [2]int64{lo, hi}
	})
	defer cancel()
	for _, want := range [][2]int64{{first, first + RangeKeys - 1}, {first + RangeKeys, last - 1}, {last, last}} {
		select {
		case slot, ok := <-next:
			if !ok {
				t.Fatal("short scan")
			}
			if got := <-slot; got != want {
				t.Fatalf("got %v, want %v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("stuck final interval")
		}
	}
	if _, ok := <-next; ok {
		t.Fatal("scan overflow")
	}
	<-done
}
