// SPDX-License-Identifier: MIT

// Package timing measures consecutive phases on the calling goroutine.
package timing

import "time"

// Timer partitions the interval since start. A phase containing concurrent
// workers measures wall time once, after all the workers have returned.
type Timer struct {
	start   time.Time
	Elapsed time.Duration
	Phases  map[string]time.Duration
}

func New(start time.Time) *Timer {
	return &Timer{start: start, Phases: make(map[string]time.Duration)}
}

// Mark ends a phase and starts the next one at the same monotonic timestamp.
func (t *Timer) Mark(name string) {
	elapsed := time.Since(t.start)
	t.Phases[name] += elapsed - t.Elapsed
	t.Elapsed = elapsed
}
