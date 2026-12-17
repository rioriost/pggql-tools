// SPDX-License-Identifier: MIT
package source

import (
	"context"
	"sync"
)

// RangeKeys bounds the numeric key interval decoded by one worker. The reader
// consumes one interval at a time. Queue only three more: decoded properties
// and cursors are much larger than their wire representation.
const RangeKeys = 10_000

const lookahead = 3

// OrderedRanges schedules queries in key order, even if they finish out of
// order. A worker starts only after reserving a queue slot. Call cancel before
// waiting for done when abandoning a scan, including on a worker error.
func OrderedRanges[T any](first, last int64, fetch func(context.Context, int64, int64) T) (<-chan chan T, context.CancelFunc, <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	queue := make(chan chan T, lookahead)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(queue)
		var workers sync.WaitGroup
		defer workers.Wait()
		for lo := first; lo <= last; {
			hi := lo + (RangeKeys - 1)
			if hi < lo || hi > last {
				hi = last
			}
			result := make(chan T, 1)
			select {
			case <-ctx.Done():
				return
			case queue <- result:
			}
			start := lo
			workers.Go(func() {
				result <- fetch(ctx, start, hi)
			})
			if hi == last {
				return
			}
			lo = hi + 1
		}
	}()
	return queue, cancel, done
}
