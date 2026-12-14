package pipeline

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
	"github.com/rioriost/pggql-tools/internal/target/pggql"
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
	Duration               time.Duration `json:"duration"`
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

	if planDoc == nil || cfg.Source.Consistency != "frozen" || cfg.Source.Snapshot == "" || planDoc.EstimatedNodes < 10000 {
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
		} else if planDoc.SourceFingerprint != "" && insp.SnapshotFingerprint != "" && planDoc.SourceFingerprint != insp.SnapshotFingerprint {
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

	if err := ledger.EnsureSchema(ctx, pool); err != nil {
		return nil, err
	}

	preflight, err := pggql.PreflightAndEnsureShadowGraph(ctx, pool, cfg.Target.Graph, cfg.Target.Graph)
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(jobID) == "" {
		jobID = planDoc.PlanHash
	}
	sourceURI := fmt.Sprintf("%s:%s@%s", cfg.Source.Kind, cfg.Source.Dataset, cfg.Source.Snapshot)

	job, err := ledger.GetOrCreateJob(ctx, pool, ledger.JobRecord{
		JobID:         jobID,
		PlanSHA256:    planSHA,
		SourceURI:     sourceURI,
		TargetGraph:   cfg.Target.Graph,
		ShadowGraph:   preflight.ShadowGraph,
		StorageSchema: preflight.StorageSchema,
		State:         ledger.StatePreflighted,
	})
	if err != nil {
		return nil, err
	}

	stats := &RunStats{
		JobID:         job.JobID,
		TargetGraph:   job.TargetGraph,
		ShadowGraph:   job.ShadowGraph,
		StorageSchema: preflight.StorageSchema,
		State:         job.State,
	}

	deduplicateLabels := cfg.Mapping.Labels == "deduplicate"
	batchRows := cfg.Limits.BatchRows
	batchBytes := cfg.Limits.BatchBytes
	memoryBytes := cfg.Limits.MemoryBytes

	// Phase 1: Stream & commit node batches if prior to FINALIZE_NODES.
	if shouldRunNodes(job.State) {
		if err := streamNodes(ctx, pool, reader, job, preflight.StorageSchema, deduplicateLabels, batchRows, batchBytes, memoryBytes, stats); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		if err := pggql.FinalizeNodes(ctx, pool, job.JobID, preflight.StorageSchema); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		job.State = ledger.StateFinalizeNodes
		stats.State = job.State
	}

	// Phase 2: Stream & commit edge batches if prior to FINALIZE_GRAPH.
	if shouldRunEdges(job.State) {
		if err := streamEdges(ctx, pool, reader, job, preflight.StorageSchema, batchRows, batchBytes, memoryBytes, stats); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		compacted, err := pggql.FinalizeGraph(ctx, pool, job.JobID, preflight.StorageSchema, batchRows)
		if err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
		stats.CompactedAdjacencyRows = compacted
		job.State = ledger.StateFinalizeGraph
		stats.State = job.State
	}

	stats.Duration = time.Since(start)
	return stats, nil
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
	stats *RunStats,
) error {
	iter, err := reader.OpenNodes(ctx, job.LastNodeCursor)
	if err != nil {
		return fmt.Errorf("open source nodes: %w", err)
	}
	defer func() {
		_ = iter.Close()
	}()

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	batchCh := make(chan model.Batch, 2)
	errCh := make(chan error, 1)

	go func() {
		defer close(batchCh)
		seq := job.LastNodeBatch + 1
		cur := model.Batch{
			Phase: model.PhaseNodes,
			Seq:   seq,
			Nodes: make([]model.NodeRecord, 0, minInt(batchRows, 1024)),
		}
		for {
			rec, ok, err := iter.Next(streamCtx)
			if err != nil {
				errCh <- fmt.Errorf("read node record: %w", err)
				return
			}
			if !ok {
				break
			}
			normLabels, err := model.NormalizeNodeLabels(rec.Labels, deduplicateLabels)
			if err != nil {
				errCh <- err
				return
			}
			rec.Labels = normLabels
			if err := model.ValidateProperties(rec.Properties); err != nil {
				errCh <- err
				return
			}
			recBytes := rec.ApproxBytes()
			if recBytes > memoryBytes {
				errCh <- fmt.Errorf("%s: node %s size %d exceeds memoryBytes %d", ErrSingleRecordExceedsMemLimit, rec.Key, recBytes, memoryBytes)
				return
			}
			if len(cur.Nodes) > 0 && (len(cur.Nodes) >= batchRows || cur.ByteSize+recBytes > batchBytes) {
				select {
				case batchCh <- cur:
				case <-streamCtx.Done():
					errCh <- streamCtx.Err()
					return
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
			select {
			case batchCh <- cur:
			case <-streamCtx.Done():
				errCh <- streamCtx.Err()
				return
			}
		}
		errCh <- nil
	}()

	for batch := range batchCh {
		committed, err := pggql.CommitNodeBatchWithLabelsMode(ctx, pool, job.JobID, storageSchema, batch, deduplicateLabels)
		if err != nil {
			cancel()
			return err
		}
		if committed {
			stats.NodeBatches++
			stats.NodeRows += int64(len(batch.Nodes))
		} else {
			stats.SkippedNodeBatches++
		}
		job.LastNodeBatch = batch.Seq
		c := batch.Cursor
		job.LastNodeCursor = &c
	}

	if err := <-errCh; err != nil {
		return err
	}
	return nil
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
	stats *RunStats,
) error {
	iter, err := reader.OpenEdges(ctx, job.LastEdgeCursor)
	if err != nil {
		return fmt.Errorf("open source edges: %w", err)
	}
	defer func() {
		_ = iter.Close()
	}()

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	batchCh := make(chan model.Batch, 2)
	errCh := make(chan error, 1)

	go func() {
		defer close(batchCh)
		seq := job.LastEdgeBatch + 1
		cur := model.Batch{
			Phase: model.PhaseEdges,
			Seq:   seq,
			Edges: make([]model.EdgeRecord, 0, minInt(batchRows, 1024)),
		}
		for {
			rec, ok, err := iter.Next(streamCtx)
			if err != nil {
				errCh <- fmt.Errorf("read edge record: %w", err)
				return
			}
			if !ok {
				break
			}
			if err := model.ValidateIdentifier(rec.Label); err != nil {
				errCh <- fmt.Errorf("invalid edge label %q: %w", rec.Label, err)
				return
			}
			if err := model.ValidateProperties(rec.Properties); err != nil {
				errCh <- err
				return
			}
			recBytes := rec.ApproxBytes()
			if recBytes > memoryBytes {
				errCh <- fmt.Errorf("%s: edge %s size %d exceeds memoryBytes %d", ErrSingleRecordExceedsMemLimit, rec.Key, recBytes, memoryBytes)
				return
			}
			if len(cur.Edges) > 0 && (len(cur.Edges) >= batchRows || cur.ByteSize+recBytes > batchBytes) {
				select {
				case batchCh <- cur:
				case <-streamCtx.Done():
					errCh <- streamCtx.Err()
					return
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
			select {
			case batchCh <- cur:
			case <-streamCtx.Done():
				errCh <- streamCtx.Err()
				return
			}
		}
		errCh <- nil
	}()

	for batch := range batchCh {
		committed, err := pggql.CommitEdgeBatch(ctx, pool, job.JobID, storageSchema, batch)
		if err != nil {
			cancel()
			return err
		}
		if committed {
			stats.EdgeBatches++
			stats.EdgeRows += int64(len(batch.Edges))
		} else {
			stats.SkippedEdgeBatches++
		}
		job.LastEdgeBatch = batch.Seq
		c := batch.Cursor
		job.LastEdgeCursor = &c
	}

	if err := <-errCh; err != nil {
		return err
	}
	return nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
