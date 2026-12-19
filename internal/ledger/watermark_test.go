package ledger

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rioriost/pggql-tools/internal/model"
)

type stalledProgress struct{}

func (stalledProgress) Exec(ctx context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	// Simulate a lost response even though PostgreSQL applied the UPDATE.
	select {
	case <-ctx.Done():
		return pgconn.CommandTag{}, ctx.Err()
	case <-time.After(2 * time.Minute):
		return pgconn.CommandTag{}, errors.New("still waiting for PostgreSQL")
	}
}

func TestWatermarkLostResponse(t *testing.T) {
	for _, phase := range []string{PhaseNodes, PhaseEdges} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				for _, parentTimeout := range []time.Duration{3 * time.Minute, time.Second} {
					limit := min(parentTimeout, time.Minute)
					start := time.Now()
					ctx, cancel := context.WithTimeout(t.Context(), parentTimeout)
					err := AdvanceJobWatermark(ctx, stalledProgress{}, "job", phase, 2, model.Cursor{}, "STAGE_"+phase)
					cancel()
					if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != limit {
						t.Fatalf("expected deadline after %s, got %v after %s", limit, err, time.Since(start))
					}
				}
			})
		})
	}
}
