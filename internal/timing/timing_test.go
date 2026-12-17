// SPDX-License-Identifier: MIT

package timing

import (
	"testing"
	"time"
)

func TestMarkPartitionsElapsedTime(t *testing.T) {
	timer := New(time.Now().Add(-time.Second))
	timer.Mark("first")
	first := timer.Elapsed
	timer.Mark("second")
	second := timer.Elapsed - first
	timer.Mark("first")
	if first < time.Second || len(timer.Phases) != 2 || timer.Phases["second"] != second ||
		timer.Phases["first"] != timer.Elapsed-second {
		t.Fatalf("phases %v do not partition %v", timer.Phases, timer.Elapsed)
	}
}
