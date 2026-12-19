package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/model"
)

const (
	StatePlanned       = "PLANNED"
	StatePreflighted   = "PREFLIGHTED"
	StateStageNodes    = "STAGE_NODES"
	StateFinalizeNodes = "FINALIZE_NODES"
	StateStageEdges    = "STAGE_EDGES"
	StateFinalizeGraph = "FINALIZE_GRAPH"
	StateVerified      = "VERIFIED"
	StatePublished     = "PUBLISHED"
	StateFailed        = "FAILED"
)

const (
	PhaseNodes = "NODES"
	PhaseEdges = "EDGES"
)

const (
	ErrResumePlanMismatch   = "ERR_RESUME_PLAN_MISMATCH"
	ErrResumeDigestMismatch = "ERR_RESUME_DIGEST_MISMATCH"
)

// DBExec is satisfied by *pgxpool.Pool, *pgxpool.Conn, *pgx.Conn, and pgx.Tx.
type DBExec interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

type JobRecord struct {
	JobID          string        `json:"jobId"`
	PlanSHA256     []byte        `json:"planSha256"`
	SourceURI      string        `json:"sourceUri"`
	TargetGraph    string        `json:"targetGraph"`
	ShadowGraph    string        `json:"shadowGraph"`
	StorageSchema  string        `json:"storageSchema"`
	State          string        `json:"state"`
	LastNodeBatch  int64         `json:"lastNodeBatch"`
	LastNodeCursor *model.Cursor `json:"lastNodeCursor,omitempty"`
	LastEdgeBatch  int64         `json:"lastEdgeBatch"`
	LastEdgeCursor *model.Cursor `json:"lastEdgeCursor,omitempty"`
	UpdatedAt      time.Time     `json:"updatedAt"`
}

// NormalizeJobUUID returns jobID unchanged if it is already a valid 36-char UUID,
// or deterministically derives a UUID v5-style representation from any arbitrary job name (e.g. "crm-01").
func NormalizeJobUUID(jobID string) string {
	s := strings.TrimSpace(strings.ToLower(jobID))
	if isCanonicalUUID(s) {
		return s
	}
	if len(s) == 32 && isHex(s) {
		return fmt.Sprintf("%s-%s-%s-%s-%s", s[0:8], s[8:12], s[12:16], s[16:20], s[20:32])
	}
	sum := sha256.Sum256([]byte("pggql.tools/job-id:" + jobID))
	b := sum[:16]
	b[6] = (b[6] & 0x0f) | 0x50 // version 5
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	h := hex.EncodeToString(b)
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[0:8], h[8:12], h[12:16], h[16:20], h[20:32])
}

func isCanonicalUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if s[i] != '-' {
				return false
			}
			continue
		}
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func normalizeBatchPhase(phase string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(phase)) {
	case PhaseNodes:
		return PhaseNodes, nil
	case PhaseEdges:
		return PhaseEdges, nil
	default:
		return "", fmt.Errorf("invalid batch phase %q (must be NODES or EDGES)", phase)
	}
}

// NamespaceForKey returns the smallint namespace identifier for a canonical model.Key.
func NamespaceForKey(k model.Key) int16 {
	return int16(k.Type)
}

// EnsureSchema creates the pgt_meta schema and ledger tables if they do not already exist.
func EnsureSchema(ctx context.Context, conn DBExec) error {
	const ddl = `
CREATE SCHEMA IF NOT EXISTS pgt_meta;

CREATE TABLE IF NOT EXISTS pgt_meta.migration_job (
    job_id uuid PRIMARY KEY,
    plan_sha256 bytea NOT NULL,
    source_uri text NOT NULL,
    target_graph text NOT NULL,
    shadow_graph text NOT NULL,
    storage_schema name NOT NULL,
    state text NOT NULL CHECK (state IN ('PLANNED','PREFLIGHTED','STAGE_NODES','FINALIZE_NODES','STAGE_EDGES','FINALIZE_GRAPH','VERIFIED','PUBLISHED','FAILED')),
    last_node_batch bigint NOT NULL DEFAULT 0,
    last_node_cursor jsonb,
    last_edge_batch bigint NOT NULL DEFAULT 0,
    last_edge_cursor jsonb,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS pgt_meta.id_map (
    job_id uuid NOT NULL REFERENCES pgt_meta.migration_job(job_id) ON DELETE CASCADE,
    src_namespace smallint NOT NULL,
    src_key bytea NOT NULL,
    dst_node_id bigint NOT NULL,
    PRIMARY KEY (job_id, src_namespace, src_key) INCLUDE (dst_node_id),
    UNIQUE (job_id, dst_node_id)
);


CREATE TABLE IF NOT EXISTS pgt_meta.edge_map (
    job_id uuid NOT NULL REFERENCES pgt_meta.migration_job(job_id) ON DELETE CASCADE,
    src_key bytea NOT NULL,
    dst_edge_id bigint NOT NULL,
    PRIMARY KEY (job_id, src_key),
    UNIQUE (job_id, dst_edge_id)
);
CREATE TABLE IF NOT EXISTS pgt_meta.graph_owner (
    target_graph text PRIMARY KEY,
    job_id uuid NOT NULL UNIQUE REFERENCES pgt_meta.migration_job(job_id) ON DELETE CASCADE,
    schema_oid oid NOT NULL,
    epoch bigint NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS pgt_meta.checks (
    check_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES pgt_meta.migration_job(job_id) ON DELETE CASCADE,
    epoch bigint NOT NULL,
    plan_sha256 bytea NOT NULL,
    generation bigint,
    status text NOT NULL CHECK(status IN ('INCOMPLETE','FAIL','PASS')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS pgt_checks_by_job ON pgt_meta.checks(job_id,check_id DESC);

CREATE OR REPLACE FUNCTION pgt_meta.invalidate_check() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    UPDATE pgt_meta.graph_owner SET epoch=epoch+1 WHERE job_id=TG_ARGV[0]::uuid;
    UPDATE pgt_meta.migration_job SET state='FINALIZE_GRAPH', updated_at=clock_timestamp()
    WHERE job_id=TG_ARGV[0]::uuid AND state='VERIFIED';
    RETURN NULL;
END $$;


CREATE TABLE IF NOT EXISTS pgt_meta.batch_log (
    job_id uuid NOT NULL REFERENCES pgt_meta.migration_job(job_id) ON DELETE CASCADE,
    phase text NOT NULL CHECK (phase IN ('NODES','EDGES')),
    batch_seq bigint NOT NULL,
    cursor_lo jsonb NOT NULL,
    cursor_hi jsonb NOT NULL,
    row_count integer NOT NULL CHECK (row_count >= 0),
    payload_sha256 bytea NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, phase, batch_seq)
);
-- Ledger edits outside the fenced bulk writer invalidate the corresponding
-- graph check too. Normal COPY transactions suppress these triggers.
CREATE OR REPLACE FUNCTION pgt_meta.mapping_changed() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    UPDATE pgt_meta.graph_owner SET epoch=epoch+1
      WHERE job_id IN (OLD.job_id, NEW.job_id);
    UPDATE pgt_meta.migration_job SET state='FINALIZE_GRAPH',updated_at=clock_timestamp()
      WHERE job_id IN (OLD.job_id, NEW.job_id) AND state='VERIFIED';
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER pgt_mapping_changed AFTER INSERT OR UPDATE OR DELETE ON pgt_meta.id_map
 FOR EACH ROW EXECUTE FUNCTION pgt_meta.mapping_changed();
CREATE OR REPLACE TRIGGER pgt_mapping_changed AFTER INSERT OR UPDATE OR DELETE ON pgt_meta.edge_map
 FOR EACH ROW EXECUTE FUNCTION pgt_meta.mapping_changed();
CREATE OR REPLACE TRIGGER pgt_mapping_changed AFTER INSERT OR UPDATE OR DELETE ON pgt_meta.batch_log
 FOR EACH ROW EXECUTE FUNCTION pgt_meta.mapping_changed();
-- Older checks could survive an INSERT or TRUNCATE. A previously
-- VERIFIED job must be rechecked once before publication after the upgrade.
WITH stale AS (
    UPDATE pgt_meta.migration_job SET state='FINALIZE_GRAPH', updated_at=clock_timestamp()
    WHERE state='VERIFIED' AND job_id IN (SELECT job_id FROM pgt_meta.graph_owner)
      AND to_regprocedure('pgt_meta.mapping_truncated()') IS NULL
    RETURNING job_id
)
UPDATE pgt_meta.graph_owner SET epoch=epoch+1 WHERE job_id IN (SELECT job_id FROM stale);

-- TRUNCATE has no row images. Invalidate all leases on the shared ledger.
CREATE OR REPLACE FUNCTION pgt_meta.mapping_truncated() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    UPDATE pgt_meta.graph_owner SET epoch=epoch+1;
    UPDATE pgt_meta.migration_job SET state='FINALIZE_GRAPH',updated_at=clock_timestamp()
      WHERE state='VERIFIED';
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER pgt_mapping_truncated AFTER TRUNCATE ON pgt_meta.id_map
 FOR EACH STATEMENT EXECUTE FUNCTION pgt_meta.mapping_truncated();
CREATE OR REPLACE TRIGGER pgt_mapping_truncated AFTER TRUNCATE ON pgt_meta.edge_map
 FOR EACH STATEMENT EXECUTE FUNCTION pgt_meta.mapping_truncated();
CREATE OR REPLACE TRIGGER pgt_mapping_truncated AFTER TRUNCATE ON pgt_meta.batch_log
 FOR EACH STATEMENT EXECUTE FUNCTION pgt_meta.mapping_truncated();

-- The database also rejects accidental direct state promotions. A superuser
-- who disables triggers or rewrites the ledger is outside the trust boundary.
CREATE OR REPLACE FUNCTION pgt_meta.check_promotion() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE
    valid boolean;
    gen bigint;
BEGIN
    IF NEW.state = OLD.state THEN RETURN NEW; END IF;
    IF OLD.state='PUBLISHED' THEN RAISE EXCEPTION 'published job is terminal'; END IF;
    IF NEW.state NOT IN ('VERIFIED','PUBLISHED') THEN RETURN NEW; END IF;
    IF (NEW.state='VERIFIED' AND OLD.state<>'FINALIZE_GRAPH') OR
       (NEW.state='PUBLISHED' AND (OLD.state<>'VERIFIED' OR NEW.storage_schema::text<>NEW.target_graph))
    THEN RAISE EXCEPTION 'invalid graph promotion'; END IF;
    EXECUTE format('SELECT generation FROM %I._graph', NEW.storage_schema) INTO STRICT gen;
    SELECT v.status='PASS' AND v.generation=gen AND v.epoch=o.epoch AND v.plan_sha256=NEW.plan_sha256
      AND o.schema_oid=to_regnamespace(quote_ident(NEW.storage_schema))::oid AND o.target_graph=NEW.target_graph
      INTO valid FROM pgt_meta.graph_owner o JOIN pgt_meta.checks v USING(job_id)
      WHERE o.job_id=NEW.job_id ORDER BY v.check_id DESC LIMIT 1;
    IF valid IS DISTINCT FROM true THEN RAISE EXCEPTION 'missing current verification'; END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER pgt_check_promotion BEFORE UPDATE OF state ON pgt_meta.migration_job
 FOR EACH ROW EXECUTE FUNCTION pgt_meta.check_promotion();
`
	if _, err := conn.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("ensure pgt_meta schema: %w", err)
	}
	return nil
}

// GetOrCreateJob inserts a new migration job or loads the existing one, verifying plan_sha256 equality.
func GetOrCreateJob(ctx context.Context, pool pgx.Tx, job JobRecord) (*JobRecord, error) {
	jobUUID := NormalizeJobUUID(job.JobID)
	state := job.State
	if state == "" {
		state = StatePreflighted
	}
	shadowGraph := job.ShadowGraph
	if shadowGraph == "" {
		shadowGraph = job.TargetGraph
	}
	storageSchema := job.StorageSchema
	if storageSchema == "" {
		storageSchema = shadowGraph
	}

	var nodeCursorJSON, edgeCursorJSON []byte
	if job.LastNodeCursor != nil {
		b, err := json.Marshal(job.LastNodeCursor)
		if err != nil {
			return nil, fmt.Errorf("marshal initial node cursor: %w", err)
		}
		nodeCursorJSON = b
	}
	if job.LastEdgeCursor != nil {
		b, err := json.Marshal(job.LastEdgeCursor)
		if err != nil {
			return nil, fmt.Errorf("marshal initial edge cursor: %w", err)
		}
		edgeCursorJSON = b
	}

	const insertSQL = `
INSERT INTO pgt_meta.migration_job (
    job_id, plan_sha256, source_uri, target_graph, shadow_graph, storage_schema,
    state, last_node_batch, last_node_cursor, last_edge_batch, last_edge_cursor, updated_at
)
VALUES ($1::uuid, $2, $3, $4, $5, $6::name, $7, $8, $9::jsonb, $10, $11::jsonb, clock_timestamp())
ON CONFLICT (job_id) DO NOTHING
`
	if _, err := pool.Exec(
		ctx,
		insertSQL,
		jobUUID,
		job.PlanSHA256,
		job.SourceURI,
		job.TargetGraph,
		shadowGraph,
		storageSchema,
		state,
		job.LastNodeBatch,
		nullableJSONBytes(nodeCursorJSON),
		job.LastEdgeBatch,
		nullableJSONBytes(edgeCursorJSON),
	); err != nil {
		return nil, fmt.Errorf("insert migration_job %s: %w", jobUUID, err)
	}

	existing, err := GetJob(ctx, pool, jobUUID)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(existing.PlanSHA256, job.PlanSHA256) {
		return nil, fmt.Errorf(
			"%s: job %s has plan_sha256 %x, expected %x",
			ErrResumePlanMismatch,
			existing.JobID,
			existing.PlanSHA256,
			job.PlanSHA256,
		)
	}
	return existing, nil
}

// GetJob loads a JobRecord by jobID from pgt_meta.migration_job.
func GetJob(ctx context.Context, pool Queryer, jobID string) (*JobRecord, error) {
	jobUUID := NormalizeJobUUID(jobID)
	const query = `
SELECT job_id::text, plan_sha256, source_uri, target_graph, shadow_graph, storage_schema::text,
       state, last_node_batch, last_node_cursor, last_edge_batch, last_edge_cursor, updated_at
FROM pgt_meta.migration_job
WHERE job_id = $1::uuid
`
	return scanJobRow(pool.QueryRow(ctx, query, jobUUID))
}

// GetJobByTargetGraph loads the unique JobRecord for targetGraph.
func GetJobByTargetGraph(ctx context.Context, pool *pgxpool.Pool, targetGraph string) (*JobRecord, error) {
	const query = `
SELECT job_id::text, plan_sha256, source_uri, target_graph, shadow_graph, storage_schema::text,
       state, last_node_batch, last_node_cursor, last_edge_batch, last_edge_cursor, updated_at
FROM pgt_meta.migration_job
WHERE target_graph = $1
AND (SELECT count(*) FROM pgt_meta.migration_job WHERE target_graph=$1)=1
`
	return scanJobRow(pool.QueryRow(ctx, query, targetGraph))
}

func scanJobRow(row pgx.Row) (*JobRecord, error) {
	var rec JobRecord
	var nodeCursorRaw, edgeCursorRaw []byte
	if err := row.Scan(
		&rec.JobID,
		&rec.PlanSHA256,
		&rec.SourceURI,
		&rec.TargetGraph,
		&rec.ShadowGraph,
		&rec.StorageSchema,
		&rec.State,
		&rec.LastNodeBatch,
		&nodeCursorRaw,
		&rec.LastEdgeBatch,
		&edgeCursorRaw,
		&rec.UpdatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("migration job not found: %w", err)
		}
		return nil, fmt.Errorf("scan migration_job: %w", err)
	}
	if len(nodeCursorRaw) > 0 && string(nodeCursorRaw) != "null" {
		var c model.Cursor
		if err := json.Unmarshal(nodeCursorRaw, &c); err != nil {
			return nil, fmt.Errorf("unmarshal last_node_cursor: %w", err)
		}
		rec.LastNodeCursor = &c
	}
	if len(edgeCursorRaw) > 0 && string(edgeCursorRaw) != "null" {
		var c model.Cursor
		if err := json.Unmarshal(edgeCursorRaw, &c); err != nil {
			return nil, fmt.Errorf("unmarshal last_edge_cursor: %w", err)
		}
		rec.LastEdgeCursor = &c
	}
	return &rec, nil
}

// UpdateJobState updates the state and updated_at timestamp of a migration job.
func UpdateJobState(ctx context.Context, tx DBExec, jobID string, state string) error {
	jobUUID := NormalizeJobUUID(jobID)
	const sql = `
UPDATE pgt_meta.migration_job
SET state = $2, updated_at = clock_timestamp()
WHERE job_id = $1::uuid
  AND (state,$2::text) IN (('PREFLIGHTED','STAGE_NODES'),('STAGE_NODES','FINALIZE_NODES'),
      ('FINALIZE_NODES','STAGE_EDGES'),('STAGE_EDGES','FINALIZE_GRAPH'))
  AND EXISTS(SELECT 1 FROM pgt_meta.graph_owner WHERE job_id=$1 AND epoch=$3)
`
	tag, err := tx.Exec(ctx, sql, jobUUID, state, Epoch(ctx))
	if err != nil {
		return fmt.Errorf("update job %s state to %s: %w", jobUUID, state, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update job %s state to %s: invalid transition or stale epoch", jobUUID, state)
	}
	return nil
}

// CheckBatchInTx checks whether (jobID, phase, batchSeq) is already recorded in pgt_meta.batch_log.
func CheckBatchInTx(ctx context.Context, tx pgx.Tx, jobID string, phase string, batchSeq int64, payloadSHA256 []byte) (bool, error) {
	jobUUID := NormalizeJobUUID(jobID)
	normPhase, err := normalizeBatchPhase(phase)
	if err != nil {
		return false, err
	}
	const query = `
SELECT payload_sha256
FROM pgt_meta.batch_log
WHERE job_id = $1::uuid AND phase = $2 AND batch_seq = $3
`
	var existingDigest []byte
	err = tx.QueryRow(ctx, query, jobUUID, normPhase, batchSeq).Scan(&existingDigest)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("query batch_log (%s, %s, %d): %w", jobUUID, normPhase, batchSeq, err)
	}
	if !bytes.Equal(existingDigest, payloadSHA256) {
		return false, fmt.Errorf(
			"%s: batch (%s, %s, %d) has committed digest %x, but current batch has %x",
			ErrResumeDigestMismatch,
			jobUUID,
			normPhase,
			batchSeq,
			existingDigest,
			payloadSHA256,
		)
	}
	return true, nil
}

// RecordBatchLogOnlyInTx inserts a batch commit entry into pgt_meta.batch_log without updating pgt_meta.migration_job.
// This allows parallel writer workers to commit disjoint batches concurrently without serializing on the migration_job row lock,
// while a coordinator advances migration_job's contiguous watermark via AdvanceJobWatermark.
func RecordBatchLogOnlyInTx(ctx context.Context, tx pgx.Tx, jobID string, phase string, batch model.Batch, payloadSHA256 []byte) error {
	_, _, err := insertBatchLogRowInTx(ctx, tx, jobID, phase, batch, payloadSHA256)
	return err
}

func insertBatchLogRowInTx(ctx context.Context, tx pgx.Tx, jobID string, phase string, batch model.Batch, payloadSHA256 []byte) (string, string, error) {
	jobUUID := NormalizeJobUUID(jobID)
	normPhase, err := normalizeBatchPhase(phase)
	if err != nil {
		return "", "", err
	}

	cursorLo := batch.Cursor
	cursorHi := batch.Cursor
	if normPhase == PhaseNodes && len(batch.Nodes) > 0 {
		cursorLo = batch.Nodes[0].Cursor
		if cursorHi.Snapshot == "" && !cursorHi.HasLastKey && len(cursorHi.Token) == 0 {
			cursorHi = batch.Nodes[len(batch.Nodes)-1].Cursor
		}
	} else if normPhase == PhaseEdges && len(batch.Edges) > 0 {
		cursorLo = batch.Edges[0].Cursor
		if cursorHi.Snapshot == "" && !cursorHi.HasLastKey && len(cursorHi.Token) == 0 {
			cursorHi = batch.Edges[len(batch.Edges)-1].Cursor
		}
	}

	loJSON, err := json.Marshal(cursorLo)
	if err != nil {
		return "", "", fmt.Errorf("marshal cursor_lo: %w", err)
	}
	hiJSON, err := json.Marshal(cursorHi)
	if err != nil {
		return "", "", fmt.Errorf("marshal cursor_hi: %w", err)
	}

	digestBytes := payloadSHA256
	if len(digestBytes) != sha256.Size {
		d := batch.Digest()
		digestBytes = d[:]
	}

	const insertLogSQL = `
INSERT INTO pgt_meta.batch_log (
    job_id, phase, batch_seq, cursor_lo, cursor_hi, row_count, payload_sha256, committed_at
)
VALUES ($1::uuid, $2, $3, $4::jsonb, $5::jsonb, $6, $7, clock_timestamp())
`
	if _, err := tx.Exec(
		ctx,
		insertLogSQL,
		jobUUID,
		normPhase,
		batch.Seq,
		string(loJSON),
		string(hiJSON),
		batch.RowCount(),
		digestBytes,
	); err != nil {
		return "", "", fmt.Errorf("insert batch_log (%s, %s, %d): %w", jobUUID, normPhase, batch.Seq, err)
	}

	return jobUUID, string(hiJSON), nil
}

// AdvanceJobWatermark monotonically advances pgt_meta.migration_job's contiguous batch watermark for the given phase.
func AdvanceJobWatermark(ctx context.Context, pool DBExec, jobID string, phase string, contiguousSeq int64, contiguousCursor model.Cursor, nextState string) error {
	// This single-row UPDATE can have committed even when the client never
	// receives a reply. Bound the wait and let resume reconcile batch_log.
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	jobUUID := NormalizeJobUUID(jobID)
	normPhase, err := normalizeBatchPhase(phase)
	if err != nil {
		return err
	}
	hiJSON, err := json.Marshal(contiguousCursor)
	if err != nil {
		return fmt.Errorf("marshal watermark cursor: %w", err)
	}
	if normPhase == PhaseNodes {
		const updateNodeJobSQL = `
UPDATE pgt_meta.migration_job
SET last_node_batch = $2,
    last_node_cursor = $3::jsonb,
    state = $4,
    updated_at = clock_timestamp()
WHERE job_id = $1::uuid
  AND state=$4 AND last_node_batch < $2 AND EXISTS(SELECT 1 FROM pgt_meta.graph_owner WHERE job_id=$1 AND epoch=$5)
`
		if _, err := pool.Exec(ctx, updateNodeJobSQL, jobUUID, contiguousSeq, string(hiJSON), nextState, Epoch(ctx)); err != nil {
			return fmt.Errorf("advance migration_job node watermark to %d: %w", contiguousSeq, err)
		}
		return nil
	}
	const updateEdgeJobSQL = `
UPDATE pgt_meta.migration_job
SET last_edge_batch = $2,
    last_edge_cursor = $3::jsonb,
    state = $4,
    updated_at = clock_timestamp()
WHERE job_id = $1::uuid
  AND state=$4 AND last_edge_batch < $2 AND EXISTS(SELECT 1 FROM pgt_meta.graph_owner WHERE job_id=$1 AND epoch=$5)
`
	if _, err := pool.Exec(ctx, updateEdgeJobSQL, jobUUID, contiguousSeq, string(hiJSON), nextState, Epoch(ctx)); err != nil {
		return fmt.Errorf("advance migration_job edge watermark to %d: %w", contiguousSeq, err)
	}
	return nil
}

// RecordBatchInTx inserts a batch commit entry into pgt_meta.batch_log and updates pgt_meta.migration_job.
func RecordBatchInTx(ctx context.Context, tx pgx.Tx, jobID string, phase string, batch model.Batch, nextState string) error {
	normPhase, err := normalizeBatchPhase(phase)
	if err != nil {
		return err
	}
	jobUUID, hiJSON, err := insertBatchLogRowInTx(ctx, tx, jobID, normPhase, batch, nil)
	if err != nil {
		return err
	}

	if normPhase == PhaseNodes {
		const updateNodeJobSQL = `
UPDATE pgt_meta.migration_job
SET last_node_batch = $2,
    last_node_cursor = $3::jsonb,
    state = $4,
    updated_at = clock_timestamp()
WHERE job_id = $1::uuid
`
		if _, err := tx.Exec(ctx, updateNodeJobSQL, jobUUID, batch.Seq, hiJSON, nextState); err != nil {
			return fmt.Errorf("update migration_job node progress: %w", err)
		}
	} else {
		const updateEdgeJobSQL = `
UPDATE pgt_meta.migration_job
SET last_edge_batch = $2,
    last_edge_cursor = $3::jsonb,
    state = $4,
    updated_at = clock_timestamp()
WHERE job_id = $1::uuid
`
		if _, err := tx.Exec(ctx, updateEdgeJobSQL, jobUUID, batch.Seq, hiJSON, nextState); err != nil {
			return fmt.Errorf("update migration_job edge progress: %w", err)
		}
	}

	return nil
}

func nullableJSONBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}
