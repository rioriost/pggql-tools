package pggql

import (
	"math"
	"testing"
)

func TestBuildGraphIDRanges(t *testing.T) {
	if got := buildGraphIDRanges(10, 5); got != nil {
		t.Fatalf("expected nil for inverted bounds, got %v", got)
	}

	single := buildGraphIDRanges(42, 42)
	if len(single) != 1 || single[0] != [2]int64{42, 42} {
		t.Fatalf("unexpected single-element range: %v", single)
	}

	small := buildGraphIDRanges(1, 65536)
	if len(small) != 1 || small[0] != [2]int64{1, 65536} {
		t.Fatalf("unexpected small range: %v", small)
	}

	p3 := buildGraphIDRanges(1, 160_000_000)
	if len(p3) != finalizeMaxRangeSegments {
		t.Fatalf("expected %d segments for P3, got %d", finalizeMaxRangeSegments, len(p3))
	}
	assertContiguousClosedRanges(t, p3, 1, 160_000_000)

	nearMax := buildGraphIDRanges(math.MaxInt64-5_000_000, math.MaxInt64)
	assertContiguousClosedRanges(t, nearMax, math.MaxInt64-5_000_000, math.MaxInt64)
}

func assertContiguousClosedRanges(t *testing.T, ranges [][2]int64, minID, maxID int64) {
	t.Helper()
	if len(ranges) == 0 {
		t.Fatalf("expected non-empty ranges for [%d..%d]", minID, maxID)
	}
	if ranges[0][0] != minID {
		t.Fatalf("first range start = %d, want %d", ranges[0][0], minID)
	}
	if ranges[len(ranges)-1][1] != maxID {
		t.Fatalf("last range end = %d, want %d", ranges[len(ranges)-1][1], maxID)
	}
	for i, r := range ranges {
		if r[0] > r[1] {
			t.Fatalf("range %d inverted: %v", i, r)
		}
		if i > 0 && r[0] != ranges[i-1][1]+1 {
			t.Fatalf("gap/overlap between range %d (%v) and %d (%v)", i-1, ranges[i-1], i, r)
		}
	}
}
