package verify

import (
	"context"
	"encoding/hex"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/source"
	"github.com/rioriost/pggql-tools/internal/source/factory"
)

// Verify invalidates a previous pass durably BEFORE opening the source. A
// crash, cancellation or I/O failure leaves an INCOMPLETE audit record.
func Verify(ctx context.Context, pool *pgxpool.Pool, reader source.Reader, cfg *config.JobConfig, jobID, expectedPlan string) (out *Result, failure error) {
	if cfg == nil {
		return nil, fmt.Errorf("verification requires the original migration configuration")
	}
	defer func() {
		if failure != nil && out != nil {
			out.Passed = false
			out.Status = StatusIncomplete
		}
	}()
	cfg.ApplyDefaults()
	var job *ledger.JobRecord
	var err error
	if jobID != "" {
		job, err = ledger.GetJob(ctx, pool, jobID)
	} else {
		job, err = ledger.GetJobByTargetGraph(ctx, pool, cfg.Target.Graph)
	}
	if err != nil {
		return nil, err
	}
	if cfg.Target.Graph != job.TargetGraph {
		return nil, fmt.Errorf("job target mismatch")
	}
	c, release, err := ledger.LockGraph(ctx, pool, job.TargetGraph)
	if err != nil {
		return nil, err
	}
	defer release()
	if err = ledger.EnsureMetadata(ctx, pool); err != nil {
		return nil, err
	}
	job, err = ledger.GetJob(ctx, c, job.JobID)
	if err != nil {
		return nil, err
	}
	res := &Result{JobID: job.JobID, TargetGraph: job.TargetGraph, ShadowGraph: job.ShadowGraph, StorageSchema: job.StorageSchema, Status: StatusIncomplete}
	if job.State != ledger.StateFinalizeGraph && job.State != ledger.StateVerified && job.State != ledger.StatePublished {
		return res, fmt.Errorf("cannot verify job in state %s: resume through FINALIZE_GRAPH first", job.State)
	}
	epoch, err := ledger.CheckOwner(ctx, c, job)
	if err != nil {
		return res, err
	}
	var checkID int64
	err = c.QueryRow(ctx, `WITH started AS (
 UPDATE pgt_meta.migration_job SET state=CASE WHEN state='VERIFIED' THEN 'FINALIZE_GRAPH' ELSE state END,
 updated_at=clock_timestamp() WHERE job_id=$1 AND state IN ('VERIFIED','FINALIZE_GRAPH','PUBLISHED')
 RETURNING job_id,plan_sha256)
 INSERT INTO pgt_meta.checks(job_id,epoch,plan_sha256,status)
 SELECT job_id,$2,plan_sha256,'INCOMPLETE' FROM started RETURNING check_id`, job.JobID, epoch).Scan(&checkID)
	if err != nil {
		return res, err
	}
	if expectedPlan != "" && hex.EncodeToString(job.PlanSHA256) != expectedPlan {
		return res, fmt.Errorf("job plan mismatch")
	}
	if reader == nil {
		reader, err = factory.OpenReader(ctx, cfg)
		if err != nil {
			return res, fmt.Errorf("open verification source: %w", err)
		}
		defer reader.Close()
	}
	insp, err := reader.Inspect(ctx)
	if err != nil {
		return res, fmt.Errorf("inspect verification source: %w", err)
	}
	hash, err := config.ComputePlanHash(*cfg, insp.SnapshotFingerprint)
	if err != nil {
		return res, err
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback(ctx)
	if err = ledger.PinGraph(ctx, tx, job); err != nil {
		return res, err
	}
	var generation int64
	if err = tx.QueryRow(ctx, "SELECT generation FROM "+pgx.Identifier{job.StorageSchema}.Sanitize()+"._graph").Scan(&generation); err != nil {
		return res, err
	}
	res, err = compare(ctx, pool, reader, cfg, job)
	if err != nil {
		return res, err
	}
	if hash != hex.EncodeToString(job.PlanSHA256) {
		res.Mismatches = append(res.Mismatches, "source fingerprint or configuration differs from the loaded plan")
		res.Passed = false
		res.Tier1.Passed = false
		res.Status = StatusFail
	}
	if insp.ExactCounts && (res.Tier1.SourceNodes != insp.EstimatedNodes || res.Tier1.SourceEdges != insp.EstimatedEdges) {
		res.Mismatches = append(res.Mismatches, "source scan did not cover the inspected graph")
		res.Passed = false
		res.Tier1.Passed = false
		res.Status = StatusFail
	}
	tag, err := tx.Exec(ctx, `UPDATE pgt_meta.checks v SET status=$2,generation=$3 FROM pgt_meta.graph_owner o
 WHERE v.check_id=$1 AND v.job_id=o.job_id AND v.epoch=o.epoch`, checkID, res.Status, generation)
	if err != nil {
		return res, err
	}
	if tag.RowsAffected() != 1 {
		return res, fmt.Errorf("graph changed during verification")
	}
	if res.Passed && job.State != ledger.StatePublished {
		tag, err = tx.Exec(ctx, `UPDATE pgt_meta.migration_job SET state='VERIFIED',updated_at=clock_timestamp()
    WHERE job_id=$1 AND state='FINALIZE_GRAPH'`, job.JobID)
		if err != nil {
			return res, err
		}
		if tag.RowsAffected() != 1 {
			return res, fmt.Errorf("verification lost ownership")
		}
	}
	return res, tx.Commit(ctx)
}

// Verify both CSR directions against the entire edge relation, not just a
// count. EXCEPT ALL preserves parallel edges and detects duplicate entries.
func checkAdjacency(ctx context.Context, pool *pgxpool.Pool, schema string) (bool, error) {
	for _, incoming := range []bool{false, true} {
		endpoint, neighbor := "source", "target"
		if incoming {
			endpoint, neighbor = neighbor, endpoint
		}
		q := fmt.Sprintf(`WITH actual AS (
  SELECT b.node_id::bigint AS node,u.edge_id::bigint AS edge,u.neighbor_id::bigint AS neighbor
  FROM %[1]s._adj_base b CROSS JOIN LATERAL gql._unpack_adjacency(b.payload) u
  WHERE b.incoming=$1
 ), expected AS (
  SELECT %[2]s::bigint,id::bigint,%[3]s::bigint FROM %[1]s.edges
 )
 SELECT NOT EXISTS ((TABLE expected EXCEPT ALL TABLE actual) UNION ALL (TABLE actual EXCEPT ALL TABLE expected))`, schema, endpoint, neighbor)
		var ok bool
		if err := pool.QueryRow(ctx, q, incoming).Scan(&ok); err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}
