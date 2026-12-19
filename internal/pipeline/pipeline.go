package pipeline

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
	"github.com/rioriost/pggql-tools/internal/target/pggql"
	"github.com/rioriost/pggql-tools/internal/timing"
	"golang.org/x/sync/semaphore"
)

const (
	ErrSourceFingerprintMismatch   = "ERR_SOURCE_FINGERPRINT_MISMATCH"
	ErrUnsupportedPropertyType     = "ERR_UNSUPPORTED_PROPERTY_TYPE"
	ErrSingleRecordExceedsMemLimit = "ERR_SINGLE_RECORD_EXCEEDS_MEMORY_LIMIT"
)

type RunStats struct {
	JobID                  string        `json:"jobId,omitempty"`
	TargetGraph            string        `json:"targetGraph,omitempty"`
	ShadowGraph            string        `json:"shadowGraph,omitempty"`
	StorageSchema          string        `json:"storageSchema,omitempty"`
	State                  string        `json:"state,omitempty"`
	NodeBatches            int64         `json:"nodeBatches"`
	NodeRows               int64         `json:"nodeRows"`
	SkippedNodeBatches     int64         `json:"skippedNodeBatches"`
	EdgeBatches            int64         `json:"edgeBatches"`
	EdgeRows               int64         `json:"edgeRows"`
	SkippedEdgeBatches     int64         `json:"skippedEdgeBatches"`
	CompactedAdjacencyRows int           `json:"compactedAdjacencyRows"`
	WriterWorkers          int           `json:"writerWorkers"`
	FinalizeDuration       time.Duration `json:"finalizeDuration"`
	Duration               time.Duration `json:"duration"`

	PhaseNs map[string]time.Duration `json:"phaseNs,omitempty"`
}

// RunLoad executes or resumes the bounded node-and-edge migration pipeline from reader into pggql.
func RunLoad(ctx context.Context, pool *pgxpool.Pool, reader source.Reader, cfg *config.JobConfig, planDoc *config.PlanDocument) (*RunStats, error) {
	return RunLoadWithJobID(ctx, pool, reader, cfg, planDoc, "")
}

// RunLoadWithJobID executes or resumes the bounded node-and-edge migration pipeline using an explicit jobID if provided.
func RunLoadWithJobID(ctx context.Context, pool *pgxpool.Pool, reader source.Reader, cfg *config.JobConfig, planDoc *config.PlanDocument, jobID string) (*RunStats, error) {
	start := time.Now()

	if cfg == nil && planDoc != nil {
		c := planDoc.Config
		cfg = &c
	}
	if cfg == nil {
		return nil, fmt.Errorf("job config is required")
	}
	cfg.ApplyDefaults()

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	{
		insp, err := reader.Inspect(ctx)
		if err != nil {
			return nil, fmt.Errorf("inspect source: %w", err)
		}
		if cfg.Mapping.Unsupported == "fail" && len(insp.UnsupportedTypes) > 0 {
			return nil, fmt.Errorf("%s: source reported unsupported property types: %v", ErrUnsupportedPropertyType, insp.UnsupportedTypes)
		}

		if planDoc == nil {
			doc, err := config.NewPlanDocument(*cfg, insp.SnapshotFingerprint, insp.EstimatedNodes, insp.EstimatedEdges, insp.SupportsResume, nil)
			if err != nil {
				return nil, fmt.Errorf("build plan document: %w", err)
			}
			planDoc = doc
		} else if planDoc.SourceFingerprint != insp.SnapshotFingerprint {
			return nil, fmt.Errorf(
				"%s: plan fingerprint %q != current source fingerprint %q",
				ErrSourceFingerprintMismatch,
				planDoc.SourceFingerprint,
				insp.SnapshotFingerprint,
			)
		}
	}

	planSHA, err := hex.DecodeString(planDoc.PlanHash)
	if err != nil {
		return nil, fmt.Errorf("decode planHash %q: %w", planDoc.PlanHash, err)
	}

	if hash, err := config.ComputePlanHash(*cfg, planDoc.SourceFingerprint); err != nil || hash != planDoc.PlanHash {
		return nil, fmt.Errorf("%s: inconsistent configuration", ledger.ErrResumePlanMismatch)
	}
	if _, err := pggql.PreflightCheck(ctx, pool, cfg.Target.Graph); err != nil {
		return nil, err
	}
	if err := ledger.EnsureMetadata(ctx, pool); err != nil {
		return nil, err
	}
	conn, release, err := ledger.LockGraph(ctx, pool, cfg.Target.Graph)
	if err != nil {
		return nil, err
	}
	defer release()
	if strings.TrimSpace(jobID) == "" {
		jobID = planDoc.PlanHash
	}
	job, epoch, err := pggql.PrepareJob(ctx, conn, ledger.JobRecord{
		JobID: jobID, PlanSHA256: planSHA, TargetGraph: cfg.Target.Graph,
		SourceURI: fmt.Sprintf("%s:%s@%s", cfg.Source.Kind, cfg.Source.Dataset, cfg.Source.Snapshot),
	})
	if err != nil {
		return nil, err
	}
	ctx = ledger.WithEpoch(ctx, epoch)
	stats := &RunStats{
		JobID:         job.JobID,
		TargetGraph:   job.TargetGraph,
		ShadowGraph:   job.ShadowGraph,
		StorageSchema: job.StorageSchema,
		State:         job.State,
	}

	deduplicateLabels := cfg.Mapping.Labels == "deduplicate"
	batchRows := cfg.Limits.BatchRows
	batchBytes := cfg.Limits.BatchBytes
	memoryBytes := cfg.Limits.MemoryBytes
	// Keep capacity for both the session lock and progress updates.
	workers := min(resolveWriterWorkers(cfg), int(pool.Config().MaxConns)-2)
	stats.WriterWorkers = workers
	if workers < 1 {
		return nil, fmt.Errorf("load needs at least three target connections")
	}

	timer := timing.New(start)
	timer.Mark("prepare")
	// Phase 1: Stream & commit node batches if prior to FINALIZE_NODES.
	if shouldRunNodes(job.State) {
		if err := streamNodes(ctx, pool, reader, job, job.StorageSchema, deduplicateLabels, batchRows, batchBytes, memoryBytes, workers, stats); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		timer.Mark("nodes")
		if err := pggql.FinalizeNodes(ctx, pool, job.JobID, job.StorageSchema); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		job.State = ledger.StateFinalizeNodes
		stats.State = job.State
		timer.Mark("finalizeNodes")
	}

	// Phase 2: Stream & commit edge batches if prior to FINALIZE_GRAPH.
	if shouldRunEdges(job.State) {
		if err := streamEdges(ctx, pool, reader, job, job.StorageSchema, batchRows, batchBytes, memoryBytes, workers, stats); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		timer.Mark("edges")
		finalStart := timer.Elapsed
		compacted, err := pggql.FinalizeGraph(ctx, pool, job.JobID, job.StorageSchema, batchRows, timer)
		if err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		timer.Mark("finalizeState")
		stats.FinalizeDuration = timer.Elapsed - finalStart
		stats.CompactedAdjacencyRows = compacted
		job.State = ledger.StateFinalizeGraph
		stats.State = job.State
	}

	stats.PhaseNs = timer.Phases
	stats.Duration = timer.Elapsed
	return stats, nil
}

func resolveWriterWorkers(cfg *config.JobConfig) int {
	if raw := strings.TrimSpace(os.Getenv("PGGQL_WRITER_WORKERS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > 32 {
				return 32
			}
			return n
		}
	}
	if cfg != nil && cfg.Limits.Workers > 0 {
		if cfg.Limits.Workers > 32 {
			return 32
		}
		return cfg.Limits.Workers
	}
	if cfg != nil && cfg.Limits.MemoryBytes > 0 && cfg.Limits.MemoryBytes < 64*1024*1024 {
		return 1
	}
	procs := runtime.GOMAXPROCS(0)
	if procs < 1 {
		procs = 1
	}
	// Automatic concurrency must also accommodate small target servers.
	if procs > 4 {
		procs = 4
	}
	return procs
}

func shouldRunNodes(state string) bool {
	switch state {
	case ledger.StatePlanned, ledger.StatePreflighted, ledger.StateStageNodes:
		return true
	default:
		return false
	}
}

func shouldRunEdges(state string) bool {
	switch state {
	case ledger.StateFinalizeNodes, ledger.StateStageEdges:
		return true
	default:
		return false
	}
}

type batchCommitResult struct {
	seq       int64
	cursor    model.Cursor
	rows      int64
	committed bool
	err       error
}

// runSlidingWindowBatches executes producer + W parallel commitFn workers while advancing the contiguous
// watermark monotonically whenever all batches <= seq have finished.
func runSlidingWindowBatches(
	ctx context.Context,
	initialSeq int64,
	workers int,
	memoryBytes int64,
	produce func(streamCtx context.Context, emit func(model.Batch) error) error,
	commitBatch func(workerCtx context.Context, workerID int, batch model.Batch) (bool, error),
	onBatchCommitted func(committed bool, rows int64),
	onWatermarkAdvance func(contiguousSeq int64, contiguousCursor model.Cursor) error,
) error {
	if workers < 1 {
		workers = 1
	}
	maxWindow := workers * 3
	if maxWindow < 4 {
		maxWindow = 4
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	budget := semaphore.NewWeighted(memoryBytes)
	windowSem := make(chan struct{}, maxWindow)
	batchCh := make(chan model.Batch, workers)
	doneCh := make(chan batchCommitResult, maxWindow)
	readerErrCh := make(chan error, 1)

	go func() {
		defer close(batchCh)
		err := produce(streamCtx, func(b model.Batch) error {
			if b.ByteSize > memoryBytes {
				return fmt.Errorf("%s: batch exceeds memory budget", ErrSingleRecordExceedsMemLimit)
			}
			if err := budget.Acquire(streamCtx, b.ByteSize); err != nil {
				return err
			}
			select {
			case windowSem <- struct{}{}:
			case <-streamCtx.Done():
				return streamCtx.Err()
			}
			select {
			case batchCh <- b:
				return nil
			case <-streamCtx.Done():
				<-windowSem
				return streamCtx.Err()
			}
		})
		readerErrCh <- err
	}()

	var workerWg sync.WaitGroup
	for w := 0; w < workers; w++ {
		workerID := w
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for batch := range batchCh {
				if streamCtx.Err() != nil {
					doneCh <- batchCommitResult{seq: batch.Seq, err: streamCtx.Err()}
					return
				}
				committed, err := commitBatch(streamCtx, workerID, batch)
				budget.Release(batch.ByteSize)
				cursorHi := batch.Cursor
				if batch.Phase == model.PhaseNodes && len(batch.Nodes) > 0 && cursorHi.Snapshot == "" && !cursorHi.HasLastKey && len(cursorHi.Token) == 0 {
					cursorHi = batch.Nodes[len(batch.Nodes)-1].Cursor
				} else if batch.Phase == model.PhaseEdges && len(batch.Edges) > 0 && cursorHi.Snapshot == "" && !cursorHi.HasLastKey && len(cursorHi.Token) == 0 {
					cursorHi = batch.Edges[len(batch.Edges)-1].Cursor
				}
				doneCh <- batchCommitResult{
					seq:       batch.Seq,
					cursor:    cursorHi,
					rows:      int64(batch.RowCount()),
					committed: committed,
					err:       err,
				}
				if err != nil {
					return
				}
			}
		}()
	}

	go func() {
		workerWg.Wait()
		close(doneCh)
	}()

	contiguousSeq := initialSeq
	var contiguousCursor model.Cursor
	completed := make(map[int64]model.Cursor, maxWindow)
	var firstErr error

	for res := range doneCh {
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
				cancel()
			}
			continue
		}
		if onBatchCommitted != nil {
			onBatchCommitted(res.committed, res.rows)
		}
		completed[res.seq] = res.cursor
		advanced := false
		for {
			nextCur, ok := completed[contiguousSeq+1]
			if !ok {
				break
			}
			delete(completed, contiguousSeq+1)
			contiguousSeq++
			contiguousCursor = nextCur
			<-windowSem
			advanced = true
		}
		if advanced && onWatermarkAdvance != nil && ctx.Err() == nil {
			if wErr := onWatermarkAdvance(contiguousSeq, contiguousCursor); wErr != nil {
				// Drain in-flight results without issuing more updates after
				// losing the acknowledgement of a previous watermark.
				onWatermarkAdvance = nil
				if firstErr == nil {
					firstErr = wErr
					cancel()
				}
			}
		}
	}

	rErr := <-readerErrCh
	if firstErr != nil {
		return firstErr
	}
	if rErr != nil {
		return rErr
	}
	return nil
}

func streamNodes(
	ctx context.Context,
	pool *pgxpool.Pool,
	reader source.Reader,
	job *ledger.JobRecord,
	storageSchema string,
	deduplicateLabels bool,
	batchRows int,
	batchBytes int64,
	memoryBytes int64,
	workers int,
	stats *RunStats,
) error {
	iter, err := reader.OpenNodes(ctx, job.LastNodeCursor)
	if err != nil {
		return fmt.Errorf("open source nodes: %w", err)
	}
	defer func() {
		_ = iter.Close()
	}()

	if job.State != ledger.StateStageNodes {
		if err := ledger.UpdateJobState(ctx, pool, job.JobID, ledger.StateStageNodes); err != nil {
			return err
		}
		job.State = ledger.StateStageNodes
	}

	workerConns := make([]*pgxpool.Conn, workers)
	defer func() {
		for _, c := range workerConns {
			if c != nil {
				c.Release()
			}
		}
	}()

	return runSlidingWindowBatches(
		ctx,
		job.LastNodeBatch,
		workers, memoryBytes,
		func(streamCtx context.Context, emit func(model.Batch) error) error {
			seq := job.LastNodeBatch + 1
			cur := model.Batch{
				Phase: model.PhaseNodes,
				Seq:   seq,
				Nodes: make([]model.NodeRecord, 0, minInt(batchRows, 1024)),
			}
			for {
				rec, ok, err := iter.Next(streamCtx)
				if err != nil {
					return fmt.Errorf("read node record: %w", err)
				}
				if !ok {
					break
				}
				normLabels, err := model.NormalizeNodeLabels(rec.Labels, deduplicateLabels)
				if err != nil {
					return err
				}
				rec.Labels = normLabels
				recBytes := rec.ApproxBytes()
				if recBytes > memoryBytes {
					return fmt.Errorf("%s: node %s size %d exceeds memoryBytes %d", ErrSingleRecordExceedsMemLimit, rec.Key, recBytes, memoryBytes)
				}
				if len(cur.Nodes) > 0 && (len(cur.Nodes) >= batchRows || cur.ByteSize+recBytes > batchBytes) {
					if err := emit(cur); err != nil {
						return err
					}
					seq++
					cur = model.Batch{
						Phase: model.PhaseNodes,
						Seq:   seq,
						Nodes: make([]model.NodeRecord, 0, minInt(batchRows, 1024)),
					}
				}
				cur.Nodes = append(cur.Nodes, rec)
				cur.ByteSize += recBytes
				cur.Cursor = rec.Cursor
			}
			if len(cur.Nodes) > 0 {
				if err := emit(cur); err != nil {
					return err
				}
			}
			return nil
		},
		func(workerCtx context.Context, workerID int, batch model.Batch) (bool, error) {
			conn := workerConns[workerID]
			if conn == nil {
				acquired, err := pool.Acquire(workerCtx)
				if err != nil {
					return false, fmt.Errorf("acquire node writer connection: %w", err)
				}
				_, _ = acquired.Exec(workerCtx, `SET temp_buffers = '64MB'`)
				workerConns[workerID] = acquired
				conn = acquired
			}
			return pggql.CommitNodeBatchWorker(workerCtx, conn, job.JobID, storageSchema, batch, deduplicateLabels)
		},
		func(committed bool, rows int64) {
			if committed {
				stats.NodeBatches++
				stats.NodeRows += rows
			} else {
				stats.SkippedNodeBatches++
			}
		},
		func(contiguousSeq int64, contiguousCursor model.Cursor) error {
			if err := ledger.AdvanceJobWatermark(ctx, pool, job.JobID, ledger.PhaseNodes, contiguousSeq, contiguousCursor, ledger.StateStageNodes); err != nil {
				return err
			}
			job.LastNodeBatch = contiguousSeq
			c := contiguousCursor
			job.LastNodeCursor = &c
			return nil
		},
	)
}

func streamEdges(
	ctx context.Context,
	pool *pgxpool.Pool,
	reader source.Reader,
	job *ledger.JobRecord,
	storageSchema string,
	batchRows int,
	batchBytes int64,
	memoryBytes int64,
	workers int,
	stats *RunStats,
) error {
	iter, err := reader.OpenEdges(ctx, job.LastEdgeCursor)
	if err != nil {
		return fmt.Errorf("open source edges: %w", err)
	}
	defer func() {
		_ = iter.Close()
	}()

	if job.State != ledger.StateStageEdges {
		if err := ledger.UpdateJobState(ctx, pool, job.JobID, ledger.StateStageEdges); err != nil {
			return err
		}
		job.State = ledger.StateStageEdges
	}

	workerConns := make([]*pgxpool.Conn, workers)
	defer func() {
		for _, c := range workerConns {
			if c != nil {
				c.Release()
			}
		}
	}()

	return runSlidingWindowBatches(
		ctx,
		job.LastEdgeBatch,
		workers, memoryBytes,
		func(streamCtx context.Context, emit func(model.Batch) error) error {
			seq := job.LastEdgeBatch + 1
			cur := model.Batch{
				Phase: model.PhaseEdges,
				Seq:   seq,
				Edges: make([]model.EdgeRecord, 0, minInt(batchRows, 1024)),
			}
			for {
				rec, ok, err := iter.Next(streamCtx)
				if err != nil {
					return fmt.Errorf("read edge record: %w", err)
				}
				if !ok {
					break
				}
				recBytes := rec.ApproxBytes()
				if recBytes > memoryBytes {
					return fmt.Errorf("%s: edge %s size %d exceeds memoryBytes %d", ErrSingleRecordExceedsMemLimit, rec.Key, recBytes, memoryBytes)
				}
				if len(cur.Edges) > 0 && (len(cur.Edges) >= batchRows || cur.ByteSize+recBytes > batchBytes) {
					if err := emit(cur); err != nil {
						return err
					}
					seq++
					cur = model.Batch{
						Phase: model.PhaseEdges,
						Seq:   seq,
						Edges: make([]model.EdgeRecord, 0, minInt(batchRows, 1024)),
					}
				}
				cur.Edges = append(cur.Edges, rec)
				cur.ByteSize += recBytes
				cur.Cursor = rec.Cursor
			}
			if len(cur.Edges) > 0 {
				if err := emit(cur); err != nil {
					return err
				}
			}
			return nil
		},
		func(workerCtx context.Context, workerID int, batch model.Batch) (bool, error) {
			conn := workerConns[workerID]
			if conn == nil {
				acquired, err := pool.Acquire(workerCtx)
				if err != nil {
					return false, fmt.Errorf("acquire edge writer connection: %w", err)
				}
				_, _ = acquired.Exec(workerCtx, `SET temp_buffers = '64MB'`)
				workerConns[workerID] = acquired
				conn = acquired
			}
			return pggql.CommitEdgeBatchWorker(workerCtx, conn, job.JobID, storageSchema, batch)
		},
		func(committed bool, rows int64) {
			if committed {
				stats.EdgeBatches++
				stats.EdgeRows += rows
			} else {
				stats.SkippedEdgeBatches++
			}
		},
		func(contiguousSeq int64, contiguousCursor model.Cursor) error {
			if err := ledger.AdvanceJobWatermark(ctx, pool, job.JobID, ledger.PhaseEdges, contiguousSeq, contiguousCursor, ledger.StateStageEdges); err != nil {
				return err
			}
			job.LastEdgeBatch = contiguousSeq
			c := contiguousCursor
			job.LastEdgeCursor = &c
			return nil
		},
	)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
