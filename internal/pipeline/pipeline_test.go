package pipeline

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

func TestSlidingWindowContiguousWatermarkAndResume(t *testing.T) {
	ctx := context.Background()

	var mu sync.Mutex
	batchLog := make(map[int64][32]byte)
	var watermarks []int64
	var lastWatermarkCursor model.Cursor

	makeBatch := func(seq int64) model.Batch {
		k := model.NewInt64Key(model.KindNode, "Person", seq)
		cur := model.Cursor{Snapshot: "snap", LastKey: seq, HasLastKey: true}
		return model.Batch{
			Phase:  model.PhaseNodes,
			Seq:    seq,
			Nodes:  []model.NodeRecord{{Key: k, Labels: []string{"Person"}, Cursor: cur}},
			Cursor: cur,
		}
	}

	// Run 1: 6 workers, batch 3 fails AFTER batches 1, 2 (contiguous prefix) and 4, 5, 6 (out-of-order) commit.
	errBoom := errors.New("simulated transient failure on seq 3")
	gateSeq3 := make(chan struct{})
	var committedHigher sync.WaitGroup
	committedHigher.Add(5) // seq 1, 2, 4, 5, 6
	go func() {
		committedHigher.Wait()
		close(gateSeq3)
	}()

	err := runSlidingWindowBatches(
		ctx,
		0,
		6, 256<<20,
		func(streamCtx context.Context, emit func(model.Batch) error) error {
			for seq := int64(1); seq <= 8; seq++ {
				if err := emit(makeBatch(seq)); err != nil {
					return err
				}
			}
			return nil
		},
		func(workerCtx context.Context, workerID int, batch model.Batch) (bool, error) {
			if batch.Seq == 3 {
				<-gateSeq3
				return false, errBoom
			}
			mu.Lock()
			batchLog[batch.Seq] = batch.Digest()
			mu.Unlock()
			if batch.Seq == 1 || batch.Seq == 2 || (batch.Seq >= 4 && batch.Seq <= 6) {
				committedHigher.Done()
			}
			return true, nil
		},
		nil,
		func(contiguousSeq int64, contiguousCursor model.Cursor) error {
			mu.Lock()
			watermarks = append(watermarks, contiguousSeq)
			lastWatermarkCursor = contiguousCursor
			mu.Unlock()
			return nil
		},
	)
	if !errors.Is(err, errBoom) {
		t.Fatalf("expected errBoom, got %v", err)
	}

	mu.Lock()
	if len(watermarks) == 0 {
		t.Fatalf("expected watermark to advance for seq 1..2")
	}
	highWM := watermarks[len(watermarks)-1]
	if highWM != 2 {
		t.Fatalf("expected contiguous watermark to stop at 2 before gap 3, got %d (all=%v)", highWM, watermarks)
	}
	if lastWatermarkCursor.LastKey != 2 {
		t.Fatalf("expected contiguous cursor LastKey=2, got %d", lastWatermarkCursor.LastKey)
	}
	if _, ok := batchLog[3]; ok {
		t.Fatalf("seq 3 must not be in batchLog")
	}
	for _, s := range []int64{4, 5, 6} {
		if _, ok := batchLog[s]; !ok {
			t.Fatalf("expected out-of-order seq %d to be in batchLog", s)
		}
	}
	mu.Unlock()

	// Run 2 (Resume from watermark=2): replays seq 3..12 across 8 workers; skips already-committed out-of-order batches.
	var committedCount, skippedCount int64
	err = runSlidingWindowBatches(
		ctx,
		highWM,
		8, 256<<20,
		func(streamCtx context.Context, emit func(model.Batch) error) error {
			for seq := highWM + 1; seq <= 12; seq++ {
				if err := emit(makeBatch(seq)); err != nil {
					return err
				}
			}
			return nil
		},
		func(workerCtx context.Context, workerID int, batch model.Batch) (bool, error) {
			if batch.Seq%2 == 1 {
				time.Sleep(2 * time.Millisecond)
			}
			d := batch.Digest()
			mu.Lock()
			defer mu.Unlock()
			if prev, exists := batchLog[batch.Seq]; exists {
				if prev != d {
					return false, errors.New("digest mismatch")
				}
				return false, nil
			}
			batchLog[batch.Seq] = d
			return true, nil
		},
		func(committed bool, rows int64) {
			if committed {
				committedCount += rows
			} else {
				skippedCount += rows
			}
		},
		func(contiguousSeq int64, contiguousCursor model.Cursor) error {
			mu.Lock()
			if len(watermarks) > 0 && contiguousSeq <= watermarks[len(watermarks)-1] {
				mu.Unlock()
				return errors.New("non-monotonic watermark")
			}
			watermarks = append(watermarks, contiguousSeq)
			lastWatermarkCursor = contiguousCursor
			mu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if watermarks[len(watermarks)-1] != 12 || lastWatermarkCursor.LastKey != 12 {
		t.Fatalf("expected final watermark 12, got seq=%d cursor=%+v", watermarks[len(watermarks)-1], lastWatermarkCursor)
	}
	if len(batchLog) != 12 {
		t.Fatalf("expected 12 unique committed batches in batchLog, got %d", len(batchLog))
	}
	if committedCount+skippedCount != 10 {
		t.Fatalf("expected 10 replayed batches (seq 3..12), got committed=%d skipped=%d", committedCount, skippedCount)
	}
	if skippedCount < 3 {
		t.Fatalf("expected at least 3 skipped out-of-order batches (4,5,6), got %d", skippedCount)
	}
}

func TestResolveWriterWorkers(t *testing.T) {
	t.Setenv("PGGQL_WRITER_WORKERS", "")

	lowMem := &config.JobConfig{
		Limits: config.LimitsConfig{MemoryBytes: 16 * 1024 * 1024},
	}
	if got := resolveWriterWorkers(lowMem); got != 1 {
		t.Fatalf("expected 1 worker for low memory, got %d", got)
	}

	explicit := &config.JobConfig{
		Limits: config.LimitsConfig{MemoryBytes: 256 * 1024 * 1024, Workers: 7},
	}
	if got := resolveWriterWorkers(explicit); got != 7 {
		t.Fatalf("expected 7 explicit workers, got %d", got)
	}

	t.Setenv("PGGQL_WRITER_WORKERS", "9")
	if got := resolveWriterWorkers(explicit); got != 9 {
		t.Fatalf("expected env override 9 workers, got %d", got)
	}
}

func TestSlidingWindowHighConcurrencyStress(t *testing.T) {
	ctx := context.Background()
	const total = 200

	var mu sync.Mutex
	seen := make(map[int64]bool, total)
	var finalSeq int64
	var rowsTotal int64

	err := runSlidingWindowBatches(
		ctx,
		0,
		12, 256<<20,
		func(streamCtx context.Context, emit func(model.Batch) error) error {
			for seq := int64(1); seq <= total; seq++ {
				k := model.NewInt64Key(model.KindNode, "Node", seq)
				cur := model.Cursor{Snapshot: "stress", LastKey: seq, HasLastKey: true}
				if err := emit(model.Batch{
					Phase:  model.PhaseNodes,
					Seq:    seq,
					Nodes:  []model.NodeRecord{{Key: k, Labels: []string{"Node"}, Cursor: cur}},
					Cursor: cur,
				}); err != nil {
					return err
				}
			}
			return nil
		},
		func(workerCtx context.Context, workerID int, batch model.Batch) (bool, error) {
			time.Sleep(time.Duration(batch.Seq%5) * 200 * time.Microsecond)
			mu.Lock()
			seen[batch.Seq] = true
			mu.Unlock()
			return true, nil
		},
		func(committed bool, rows int64) {
			if committed {
				rowsTotal += rows
			}
		},
		func(contiguousSeq int64, contiguousCursor model.Cursor) error {
			if contiguousSeq <= finalSeq || contiguousCursor.LastKey != contiguousSeq {
				return errors.New("watermark violated contiguous monotonicity")
			}
			finalSeq = contiguousSeq
			return nil
		},
	)
	if err != nil {
		t.Fatalf("stress failed: %v", err)
	}
	if finalSeq != total || rowsTotal != total || len(seen) != total {
		t.Fatalf("unexpected totals: finalSeq=%d rows=%d seen=%d", finalSeq, rowsTotal, len(seen))
	}
}

func TestWorkerPayloadBudget(t *testing.T) {
	var mu sync.Mutex
	var used int64
	err := runSlidingWindowBatches(context.Background(), 0, 8, 10, func(ctx context.Context, emit func(model.Batch) error) error {
		for seq := int64(1); seq <= 20; seq++ {
			if err := emit(model.Batch{Seq: seq, ByteSize: 6}); err != nil {
				return err
			}
		}
		return nil
	}, func(ctx context.Context, id int, b model.Batch) (bool, error) {
		mu.Lock()
		used += b.ByteSize
		if used > 10 {
			t.Error("worker payload budget exceeded")
		}
		mu.Unlock()
		time.Sleep(time.Millisecond)
		mu.Lock()
		used -= b.ByteSize
		mu.Unlock()
		return true, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
}

func TestLostWatermarkResponseStopsFurtherProgressWrites(t *testing.T) {
	second := make(chan struct{})
	writes := 0
	err := runSlidingWindowBatches(t.Context(), 0, 1, 256<<20,
		func(_ context.Context, emit func(model.Batch) error) error {
			for seq := int64(1); seq <= 2; seq++ {
				if err := emit(model.Batch{Seq: seq}); err != nil {
					return err
				}
			}
			return nil
		},
		func(_ context.Context, _ int, b model.Batch) (bool, error) {
			if b.Seq == 2 {
				close(second)
			}
			return true, nil
		}, nil, func(_ int64, _ model.Cursor) error {
			<-second
			writes++
			return context.DeadlineExceeded
		})
	if !errors.Is(err, context.DeadlineExceeded) || writes != 1 {
		t.Fatalf("expected one failed update, got %d updates and %v", writes, err)
	}
}
