package pggql

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/timing"
)

const (
	ErrPreflightWalLevelLogical = "ERR_PREFLIGHT_WAL_LEVEL_LOGICAL"
	ErrPreflightEncoding        = "ERR_PREFLIGHT_ENCODING"
	ErrPreflightExtension       = "ERR_PREFLIGHT_EXTENSION"
	ErrPreflightStorageVersion  = "ERR_PREFLIGHT_STORAGE_VERSION"
	ErrPreflightRoundTrip       = "ERR_PREFLIGHT_NUMERIC_ROUNDTRIP"
	ErrDanglingEdgeEndpoint     = "ERR_DANGLING_EDGE_ENDPOINT"
	ErrPublishNotVerified       = "ERR_PUBLISH_NOT_VERIFIED"
)

const ExpectedStorageVersion = "native-typed-v3"

type PreflightInfo struct {
	PGVersionNum     int    `json:"pgVersionNum"`
	ServerEncoding   string `json:"serverEncoding"`
	WalLevel         string `json:"walLevel"`
	ExtensionVersion string `json:"extensionVersion"`
	TargetGraph      string `json:"targetGraph"`
	ShadowGraph      string `json:"shadowGraph"`
	StorageSchema    string `json:"storageSchema"`
}

func (p *PreflightInfo) ToMap() map[string]any {
	if p == nil {
		return nil
	}
	return map[string]any{
		"pgVersionNum":     p.PGVersionNum,
		"serverEncoding":   p.ServerEncoding,
		"walLevel":         p.WalLevel,
		"extensionVersion": p.ExtensionVersion,
		"targetGraph":      p.TargetGraph,
		"shadowGraph":      p.ShadowGraph,
		"storageSchema":    p.StorageSchema,
	}
}

// PreflightCheck validates target PostgreSQL and pg_gql 1.0.0+ compatibility without mutating any graph.
func PreflightCheck(ctx context.Context, pool *pgxpool.Pool, targetGraph string) (*PreflightInfo, error) {
	info := &PreflightInfo{
		TargetGraph: targetGraph,
		ShadowGraph: targetGraph,
	}

	const settingsSQL = `
SELECT current_setting('server_version_num')::int,
       current_setting('server_encoding'),
       current_setting('wal_level')
`
	if err := pool.QueryRow(ctx, settingsSQL).Scan(&info.PGVersionNum, &info.ServerEncoding, &info.WalLevel); err != nil {
		return nil, fmt.Errorf("query server settings: %w", err)
	}
	if info.ServerEncoding != "UTF8" {
		return nil, fmt.Errorf("%s: pggql requires UTF8 server_encoding, got %q", ErrPreflightEncoding, info.ServerEncoding)
	}
	if info.WalLevel == "logical" {
		return nil, fmt.Errorf("%s: pggql native writes do not support wal_level = logical", ErrPreflightWalLevelLogical)
	}

	const extSQL = `SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_gql'`
	if err := pool.QueryRow(ctx, extSQL).Scan(&info.ExtensionVersion); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%s: extension pg_gql is not installed", ErrPreflightExtension)
		}
		return nil, fmt.Errorf("query pg_extension for pg_gql: %w", err)
	}

	var procsOK bool
	const procsSQL = `
SELECT to_regprocedure('gql.pack_property_scalar(bigint)') IS NOT NULL
   AND to_regprocedure('gql.pack_property_scalar(numeric)') IS NOT NULL
`
	if err := pool.QueryRow(ctx, procsSQL).Scan(&procsOK); err != nil {
		return nil, fmt.Errorf("check gql.pack_property_scalar signatures: %w", err)
	}
	if !procsOK {
		return nil, fmt.Errorf("%s: missing required gql.pack_property_scalar(bigint/numeric) functions", ErrPreflightExtension)
	}

	var roundTripOK bool
	const roundTripSQL = `
WITH sample AS (
  SELECT gql.pack_property_map(
    ARRAY['lo', 'i32min', 'hi', 'amount', 'zero4'],
    ARRAY[gql.pack_property_scalar((-9223372036854775808)::bigint),
          gql.pack_property_scalar((-2147483648)::bigint),
          gql.pack_property_scalar(9223372036854775807::bigint),
          gql.pack_property_scalar(12345678901234567890.1250::numeric),
          gql.pack_property_scalar(0.0000::numeric)]
  )::text::gql.property_map AS m
)
SELECT lo.exact = (-9223372036854775808)::numeric
   AND i32.exact = (-2147483648)::numeric
   AND get_byte(gql.property_scalar_send(gql.get_property_scalar(s.m, 'i32min')), 0) = 21
   AND hi.exact = 9223372036854775807::numeric
   AND d.exact = 12345678901234567890.1250::numeric
   AND scale(d.exact) = 4
   AND z.exact = 0.0000::numeric
   AND scale(z.exact) = 4
   AND num_nonnulls(lo.approximate, i32.approximate, hi.approximate, d.approximate, z.approximate) = 0
   AS round_trip_ok
FROM sample s,
  LATERAL gql.unpack_numeric_scalar(gql.get_property_scalar(s.m, 'lo')) lo,
  LATERAL gql.unpack_numeric_scalar(gql.get_property_scalar(s.m, 'i32min')) i32,
  LATERAL gql.unpack_numeric_scalar(gql.get_property_scalar(s.m, 'hi')) hi,
  LATERAL gql.unpack_numeric_scalar(gql.get_property_scalar(s.m, 'amount')) d,
  LATERAL gql.unpack_numeric_scalar(gql.get_property_scalar(s.m, 'zero4')) z
`
	if err := pool.QueryRow(ctx, roundTripSQL).Scan(&roundTripOK); err != nil {
		return nil, fmt.Errorf("%s: numeric round-trip check failed: %w", ErrPreflightRoundTrip, err)
	}
	if !roundTripOK {
		return nil, fmt.Errorf("%s: numeric round-trip check returned false", ErrPreflightRoundTrip)
	}

	var existingSchema string
	if err := pool.QueryRow(ctx, `SELECT storage_schema::text FROM gql.graphs WHERE graph_name = $1`, targetGraph).Scan(&existingSchema); err == nil {
		info.StorageSchema = existingSchema
	}

	return info, nil
}

// PrepareJob is called under the target advisory lock. Creating a private
// graph and registering its OID is atomic, including on first-run crashes.
func PrepareJob(ctx context.Context, conn *pgxpool.Conn, record ledger.JobRecord) (*ledger.JobRecord, int64, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback(ctx)
	record.JobID = ledger.NormalizeJobUUID(record.JobID)
	existing, err := ledger.GetJob(ctx, tx, record.JobID)
	if err == nil {
		if !bytes.Equal(existing.PlanSHA256, record.PlanSHA256) || existing.TargetGraph != record.TargetGraph {
			return nil, 0, fmt.Errorf("%s: job %s", ledger.ErrResumePlanMismatch, record.JobID)
		}
		epoch, err := ledger.CheckOwner(ctx, tx, existing)
		if err != nil {
			return nil, 0, err
		}
		switch existing.State {
		case ledger.StatePreflighted, ledger.StateStageNodes, ledger.StateFinalizeNodes, ledger.StateStageEdges:
			err = tx.QueryRow(ctx, `UPDATE pgt_meta.graph_owner SET epoch=epoch+1 WHERE job_id=$1 RETURNING epoch`, existing.JobID).Scan(&epoch)
			if err != nil {
				return nil, 0, err
			}
		case ledger.StateFinalizeGraph, ledger.StateVerified, ledger.StatePublished:
		default:
			return nil, 0, fmt.Errorf("job cannot resume from %s", existing.State)
		}
		return existing, epoch, tx.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, err
	}
	var occupied bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)
 OR EXISTS(SELECT 1 FROM pgt_meta.migration_job WHERE target_graph=$1)
 OR EXISTS(SELECT 1 FROM gql.graphs WHERE graph_name=$1)`, record.TargetGraph).Scan(&occupied)
	if err != nil {
		return nil, 0, err
	}
	if occupied {
		return nil, 0, fmt.Errorf("target graph %q already exists or is reserved", record.TargetGraph)
	}
	record.ShadowGraph = "pgt_mig_" + strings.ReplaceAll(record.JobID, "-", "")
	if record.TargetGraph == record.ShadowGraph {
		return nil, 0, fmt.Errorf("target conflicts with private schema")
	}
	if _, err = tx.Exec(ctx, `SELECT gql.request(format('CREATE GRAPH %I ANY', $1::text))`, record.ShadowGraph); err != nil {
		return nil, 0, fmt.Errorf("create private graph: %w", err)
	}
	if err = tx.QueryRow(ctx, `SELECT storage_schema::text FROM gql.graphs WHERE graph_name=$1 AND gql._check_graph(storage_schema,false) AND gql._graph_storage_version(storage_schema)=$2`, record.ShadowGraph, ExpectedStorageVersion).Scan(&record.StorageSchema); err != nil {
		return nil, 0, fmt.Errorf("%s: %w", ErrPreflightStorageVersion, err)
	}
	if record.StorageSchema != record.ShadowGraph {
		return nil, 0, fmt.Errorf("unexpected schema for private graph")
	}
	schema := pgx.Identifier{record.StorageSchema}.Sanitize()
	if _, err = tx.Exec(ctx, fmt.Sprintf("REVOKE ALL ON SCHEMA %[1]s FROM PUBLIC; ALTER SEQUENCE %[1]s.id_seq CACHE 4096", schema)); err != nil {
		return nil, 0, err
	}
	j, err := ledger.GetOrCreateJob(ctx, tx, record)
	if err != nil {
		return nil, 0, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO pgt_meta.graph_owner(target_graph,job_id,schema_oid) VALUES($1,$2,$3::regnamespace::oid)`, record.TargetGraph, record.JobID, record.StorageSchema); err != nil {
		return nil, 0, err
	}
	for _, rel := range protectedTables {
		// The loader and rebuild transactions run with replica triggers suppressed.
		// Any subsequent user write revokes the current verification.
		if _, err = tx.Exec(ctx, fmt.Sprintf("CREATE TRIGGER pgt_dirty AFTER INSERT OR DELETE OR UPDATE OR TRUNCATE ON %s.%s FOR EACH STATEMENT EXECUTE FUNCTION pgt_meta.invalidate_check('%s')", schema, rel, j.JobID)); err != nil {
			return nil, 0, err
		}
	}
	return j, 1, tx.Commit(ctx)
}

var protectedTables = []string{"_graph", "nodes", "edges", "_adj_base", "_adj_delta"}

// FinalizeNodes analyzes the ID mapping and node tables and updates the job state to FINALIZE_NODES.
func FinalizeNodes(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string) error {
	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()
	if _, err := pool.Exec(ctx, `VACUUM ANALYZE pgt_meta.id_map`); err != nil {
		return fmt.Errorf("vacuum analyze pgt_meta.id_map: %w", err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %s._ids`, schemaIdent)); err != nil {
		return fmt.Errorf("analyze %s._ids: %w", storageSchema, err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %s.nodes`, schemaIdent)); err != nil {
		return fmt.Errorf("analyze %s.nodes: %w", storageSchema, err)
	}
	return ledger.UpdateJobState(ctx, pool, jobID, ledger.StateFinalizeNodes)
}

// CommitNodeBatchWorker writes records and the batch receipt in the same transaction.
func CommitNodeBatchWorker(ctx context.Context, conn *pgxpool.Conn, jobID string, storageSchema string, batch model.Batch, deduplicateLabels bool) (bool, error) {
	jobUUID := ledger.NormalizeJobUUID(jobID)

	nodeRows := make([][]any, 0, len(batch.Nodes))
	for i := range batch.Nodes {
		ord := int32(i + 1)
		n := &batch.Nodes[i]
		normLabels, err := model.NormalizeNodeLabels(n.Labels, deduplicateLabels)
		if err != nil {
			return false, fmt.Errorf("node batch %d ord %d (%s): %w", batch.Seq, ord, n.Key, err)
		}
		n.Labels = normLabels
		if err := model.ValidateProperties(n.Properties); err != nil {
			return false, fmt.Errorf("node batch %d ord %d (%s): %w", batch.Seq, ord, n.Key, err)
		}
		propsHex, err := encodePropertyMapHex(n.Properties)
		if err != nil {
			return false, fmt.Errorf("node batch %d ord %d (%s): %w", batch.Seq, ord, n.Key, err)
		}
		nodeRows = append(nodeRows, []any{
			ord,
			ledger.NamespaceForKey(n.Key),
			n.Key.CanonicalBytes(),
			normLabels,
			propsHex,
		})
	}

	digest := batch.Digest()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin node batch %d tx: %w", batch.Seq, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if err := ledger.Fence(ctx, tx, jobUUID, storageSchema, ledger.StateStageNodes); err != nil {
		return false, err
	}
	alreadyCommitted, err := ledger.CheckBatchInTx(ctx, tx, jobUUID, ledger.PhaseNodes, batch.Seq, digest[:])
	if err != nil {
		return false, err
	}
	if alreadyCommitted {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit skipped node batch %d: %w", batch.Seq, err)
		}
		return false, nil
	}

	if len(nodeRows) > 0 {
		const stageDDL = `
CREATE TEMP TABLE IF NOT EXISTS _pgt_stage_nodes (
    ord integer NOT NULL,
    src_namespace smallint NOT NULL,
    src_key bytea NOT NULL,
    labels text[] NOT NULL,
    props_hex text NOT NULL
) ON COMMIT DELETE ROWS;
TRUNCATE _pgt_stage_nodes;
`
		if _, err := tx.Exec(ctx, stageDDL); err != nil {
			return false, fmt.Errorf("prepare node staging temp tables: %w", err)
		}

		if _, err := tx.CopyFrom(
			ctx,
			pgx.Identifier{"_pgt_stage_nodes"},
			[]string{"ord", "src_namespace", "src_key", "labels", "props_hex"},
			pgx.CopyFromRows(nodeRows),
		); err != nil {
			return false, fmt.Errorf("copy _pgt_stage_nodes (batch %d): %w", batch.Seq, err)
		}

		if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica; SET LOCAL jit = off;`); err != nil {
			return false, fmt.Errorf("configure session for _pgt_stage_nodes (batch %d): %w", batch.Seq, err)
		}

		schemaIdent := pgx.Identifier{storageSchema}.Sanitize()

		insertSQL := fmt.Sprintf(`
WITH reserved AS (
    INSERT INTO %s._ids (kind)
    SELECT 'n' FROM _pgt_stage_nodes ORDER BY ord
    RETURNING id::bigint AS dst_node_id
),
numbered_ids AS (
    SELECT row_number() OVER (ORDER BY dst_node_id) AS rn, dst_node_id
    FROM reserved
),
numbered_stage AS (
    SELECT row_number() OVER (ORDER BY ord) AS rn,
           ord, src_namespace, src_key, labels, props_hex
    FROM _pgt_stage_nodes
),
allocated AS (
    SELECT s.ord, s.src_namespace, s.src_key, s.labels, s.props_hex, i.dst_node_id
    FROM numbered_stage s
    JOIN numbered_ids i USING (rn)
),
ins_nodes AS (
    INSERT INTO %s.nodes (id, labels, properties, _incarnation)
    SELECT a.dst_node_id::gql.graphid,
           a.labels,
           a.props_hex::gql.property_map,
           pg_catalog.gen_random_uuid()
    FROM allocated a
    ORDER BY a.dst_node_id
)
INSERT INTO pgt_meta.id_map (job_id, src_namespace, src_key, dst_node_id)
SELECT $1::uuid, a.src_namespace, a.src_key, a.dst_node_id
FROM allocated a
ORDER BY a.src_namespace, a.src_key
`, schemaIdent, schemaIdent)
		if _, err := tx.Exec(ctx, insertSQL, jobUUID); err != nil {
			return false, fmt.Errorf("insert nodes and id_map (batch %d): %w", batch.Seq, err)
		}
	}

	if err := ledger.RecordBatchLogOnlyInTx(ctx, tx, jobUUID, ledger.PhaseNodes, batch, digest[:]); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit node batch %d: %w", batch.Seq, err)
	}
	return true, nil
}

// CommitEdgeBatchWorker stages and commits a single batch of edges on a dedicated worker connection,
// recording the batch in pgt_meta.batch_log without locking pgt_meta.migration_job.
func CommitEdgeBatchWorker(ctx context.Context, conn *pgxpool.Conn, jobID string, storageSchema string, batch model.Batch) (bool, error) {
	jobUUID := ledger.NormalizeJobUUID(jobID)

	edgeRows := make([][]any, 0, len(batch.Edges))
	for i := range batch.Edges {
		ord := int32(i + 1)
		e := &batch.Edges[i]
		if err := model.ValidateIdentifier(e.Label); err != nil {
			return false, fmt.Errorf("edge batch %d ord %d (%s) invalid label %q: %w", batch.Seq, ord, e.Key, e.Label, err)
		}
		if err := model.ValidateProperties(e.Properties); err != nil {
			return false, fmt.Errorf("edge batch %d ord %d (%s): %w", batch.Seq, ord, e.Key, err)
		}
		propsHex, err := encodePropertyMapHex(e.Properties)
		if err != nil {
			return false, fmt.Errorf("edge batch %d ord %d (%s): %w", batch.Seq, ord, e.Key, err)
		}
		edgeRows = append(edgeRows, []any{
			ord,
			ledger.NamespaceForKey(e.Key),
			e.Key.CanonicalBytes(),
			ledger.NamespaceForKey(e.FromKey),
			e.FromKey.CanonicalBytes(),
			ledger.NamespaceForKey(e.ToKey),
			e.ToKey.CanonicalBytes(),
			e.Label,
			e.Directed,
			propsHex,
		})
	}

	digest := batch.Digest()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin edge batch %d tx: %w", batch.Seq, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if err := ledger.Fence(ctx, tx, jobUUID, storageSchema, ledger.StateStageEdges); err != nil {
		return false, err
	}
	alreadyCommitted, err := ledger.CheckBatchInTx(ctx, tx, jobUUID, ledger.PhaseEdges, batch.Seq, digest[:])
	if err != nil {
		return false, err
	}
	if alreadyCommitted {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit skipped edge batch %d: %w", batch.Seq, err)
		}
		return false, nil
	}

	if len(edgeRows) > 0 {
		const stageDDL = `
CREATE TEMP TABLE IF NOT EXISTS _pgt_stage_edges (
    ord integer NOT NULL,
    src_namespace smallint NOT NULL,
    src_edge_key bytea NOT NULL,
    src_from_ns smallint NOT NULL,
    src_from_key bytea NOT NULL,
    src_to_ns smallint NOT NULL,
    src_to_key bytea NOT NULL,
    label text NOT NULL,
    directed boolean NOT NULL,
    props_hex text NOT NULL
) ON COMMIT DELETE ROWS;
TRUNCATE _pgt_stage_edges;
`
		if _, err := tx.Exec(ctx, stageDDL); err != nil {
			return false, fmt.Errorf("prepare edge staging temp tables: %w", err)
		}

		if _, err := tx.CopyFrom(
			ctx,
			pgx.Identifier{"_pgt_stage_edges"},
			[]string{"ord", "src_namespace", "src_edge_key", "src_from_ns", "src_from_key", "src_to_ns", "src_to_key", "label", "directed", "props_hex"},
			pgx.CopyFromRows(edgeRows),
		); err != nil {
			return false, fmt.Errorf("copy _pgt_stage_edges (batch %d): %w", batch.Seq, err)
		}

		if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica; SET LOCAL jit = off; ANALYZE _pgt_stage_edges;`); err != nil {
			return false, fmt.Errorf("configure session and analyze _pgt_stage_edges (batch %d): %w", batch.Seq, err)
		}

		schemaIdent := pgx.Identifier{storageSchema}.Sanitize()

		edgeSQL := fmt.Sprintf(`
WITH resolved AS MATERIALIZED (
    SELECT s.ord,
           s.src_edge_key,
           s.src_from_key,
           s.src_to_key,
           s.label,
           s.directed,
           s.props_hex,
           mf.dst_node_id AS from_id,
           mt.dst_node_id AS to_id
    FROM _pgt_stage_edges s
    LEFT JOIN pgt_meta.id_map mf
      ON mf.job_id = $1::uuid AND mf.src_namespace = s.src_from_ns AND mf.src_key = s.src_from_key
    LEFT JOIN pgt_meta.id_map mt
      ON mt.job_id = $1::uuid AND mt.src_namespace = s.src_to_ns AND mt.src_key = s.src_to_key
),
counts AS (
    SELECT count(*) AS total_cnt,
           count(*) FILTER (WHERE from_id IS NOT NULL AND to_id IS NOT NULL) AS valid_cnt
    FROM resolved
),
reserved AS (
    INSERT INTO %s._ids (kind)
    SELECT 'e'
    FROM resolved, counts
    WHERE counts.valid_cnt = counts.total_cnt
    ORDER BY resolved.ord
    RETURNING id::bigint AS dst_edge_id
),
numbered_ids AS (
    SELECT row_number() OVER (ORDER BY dst_edge_id) AS rn, dst_edge_id
    FROM reserved
),
numbered_stage AS (
    SELECT row_number() OVER (ORDER BY resolved.ord) AS rn,
           resolved.ord, resolved.src_edge_key,
           resolved.from_id,
           resolved.to_id,
           resolved.label,
           resolved.directed,
           resolved.props_hex
    FROM resolved, counts
    WHERE counts.valid_cnt = counts.total_cnt
),
ins_keys AS (
    INSERT INTO pgt_meta.edge_map (job_id,src_key,dst_edge_id)
    SELECT $1::uuid,s.src_edge_key,i.dst_edge_id
    FROM numbered_stage s JOIN numbered_ids i USING (rn)
),
ins_edges AS (
    INSERT INTO %s.edges (id, source, target, label, directed, properties, _incarnation)
    SELECT i.dst_edge_id::gql.graphid,
           s.from_id::gql.graphid,
           s.to_id::gql.graphid,
           s.label,
           s.directed,
           s.props_hex::gql.property_map,
           pg_catalog.gen_random_uuid()
    FROM numbered_stage s
    JOIN numbered_ids i USING (rn)
    ORDER BY i.dst_edge_id
)
SELECT ord, src_edge_key, src_from_key, src_to_key,
       (from_id IS NULL) AS missing_from,
       (to_id IS NULL) AS missing_to
FROM resolved
WHERE from_id IS NULL OR to_id IS NULL
ORDER BY ord
LIMIT 1
`, schemaIdent, schemaIdent)

		var badOrd int32
		var badEdgeKey, badFromKey, badToKey []byte
		var missingFrom, missingTo bool
		err := tx.QueryRow(ctx, edgeSQL, jobUUID).Scan(&badOrd, &badEdgeKey, &badFromKey, &badToKey, &missingFrom, &missingTo)
		if err == nil {
			edgeK, _ := model.DecodeKey(badEdgeKey)
			fromK, _ := model.DecodeKey(badFromKey)
			toK, _ := model.DecodeKey(badToKey)
			return false, fmt.Errorf(
				"%s: edge batch %d ord %d (edge=%s) has unresolved endpoint (from=%s missing=%v, to=%s missing=%v)",
				ErrDanglingEdgeEndpoint,
				batch.Seq,
				badOrd,
				edgeK,
				fromK,
				missingFrom,
				toK,
				missingTo,
			)
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf("insert edges into %s.edges (batch %d): %w", storageSchema, batch.Seq, err)
		}
	}

	if err := ledger.RecordBatchLogOnlyInTx(ctx, tx, jobUUID, ledger.PhaseEdges, batch, digest[:]); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit edge batch %d: %w", batch.Seq, err)
	}
	return true, nil
}

const (
	finalizeGraphWorkers     = 4
	finalizeMinChunkIDs      = 65536
	finalizeMaxRangeSegments = 256
)

func buildGraphIDRanges(minID, maxID int64) [][2]int64 {
	if maxID < minID {
		return nil
	}
	span := uint64(maxID) - uint64(minID)
	if span < finalizeMinChunkIDs {
		return [][2]int64{{minID, maxID}}
	}
	n := int(span/finalizeMinChunkIDs) + 1
	if n > finalizeMaxRangeSegments {
		n = finalizeMaxRangeSegments
	}
	step := span / uint64(n)
	ranges := make([][2]int64, 0, n)
	cur := minID
	for i := 0; i < n; i++ {
		if i == n-1 || uint64(maxID)-uint64(cur) <= step {
			ranges = append(ranges, [2]int64{cur, maxID})
			break
		}
		hi := int64(uint64(cur) + step)
		ranges = append(ranges, [2]int64{cur, hi})
		cur = hi + 1
	}
	return ranges
}

// FinalizeGraph builds compressed _adj_base slices from <storageSchema>.edges using parallel covering-index range scans,
// checks _adj_delta is empty, analyzes the graph and edge mapping, and transitions the job state to FINALIZE_GRAPH.
func FinalizeGraph(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string, chunkSize int, timer *timing.Timer) (int, error) {
	if chunkSize <= 0 {
		chunkSize = 4096
	}
	if chunkSize > 65536 {
		chunkSize = 65536
	}

	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()

	initTx, err := pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin FinalizeGraph init tx: %w", err)
	}
	if err := ledger.Fence(ctx, initTx, jobID, storageSchema, ledger.StateStageEdges); err != nil {
		_ = initTx.Rollback(ctx)
		return 0, err
	}
	if _, err := initTx.Exec(ctx, `SET LOCAL session_replication_role = replica;`); err != nil {
		_ = initTx.Rollback(ctx)
		return 0, fmt.Errorf("configure FinalizeGraph init tx: %w", err)
	}
	var generation int64
	if err := initTx.QueryRow(ctx, fmt.Sprintf(`UPDATE %s._graph SET generation = generation + 1 RETURNING generation::bigint`, schemaIdent)).Scan(&generation); err != nil {
		_ = initTx.Rollback(ctx)
		return 0, fmt.Errorf("advance %s._graph generation: %w", storageSchema, err)
	}
	if _, err := initTx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s._adj_delta; DELETE FROM %s._adj_base;`, schemaIdent, schemaIdent)); err != nil {
		_ = initTx.Rollback(ctx)
		return 0, fmt.Errorf("clear %s adjacency tables: %w", storageSchema, err)
	}
	if err := initTx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit FinalizeGraph init tx: %w", err)
	}

	timer.Mark("finalizeInit")
	// Set visibility-map bits and planner stats on nodes and edges so Index Only Scans on outgoing/incoming avoid heap fetches.
	for _, rel := range []string{"nodes", "edges"} {
		if _, err := pool.Exec(ctx, fmt.Sprintf(`VACUUM (ANALYZE) %s.%s`, schemaIdent, rel)); err != nil {
			return 0, fmt.Errorf("vacuum analyze %s.%s: %w", storageSchema, rel, err)
		}
		timer.Mark("vacuum." + rel)
	}

	boundsSQL := fmt.Sprintf(`
SELECT
    (SELECT e.source::bigint FROM %s.edges e ORDER BY e.source USING OPERATOR(gql.<) LIMIT 1),
    (SELECT e.source::bigint FROM %s.edges e ORDER BY e.source USING OPERATOR(gql.>) LIMIT 1),
    (SELECT e.target::bigint FROM %s.edges e ORDER BY e.target USING OPERATOR(gql.<) LIMIT 1),
    (SELECT e.target::bigint FROM %s.edges e ORDER BY e.target USING OPERATOR(gql.>) LIMIT 1)
`, schemaIdent, schemaIdent, schemaIdent, schemaIdent)

	var minSrc, maxSrc, minDst, maxDst *int64
	if err := pool.QueryRow(ctx, boundsSQL).Scan(&minSrc, &maxSrc, &minDst, &maxDst); err != nil {
		return 0, fmt.Errorf("query %s.edges endpoint bounds: %w", storageSchema, err)
	}

	var totalCompacted atomic.Int64

	runDirectionPass := func(incoming bool, minBound, maxBound *int64) error {
		if minBound == nil || maxBound == nil {
			return nil
		}
		ranges := buildGraphIDRanges(*minBound, *maxBound)
		if len(ranges) == 0 {
			return nil
		}

		endpointCol := "source"
		neighborCol := "target"
		incomingLit := "false"
		dirLabel := "outgoing"
		if incoming {
			endpointCol = "target"
			neighborCol = "source"
			incomingLit = "true"
			dirLabel = "incoming"
		}

		chunkSQL := fmt.Sprintf(`
WITH ranked AS (
    SELECT %[1]s AS node_id,
           id,
           %[2]s AS neighbor_id,
           (row_number() OVER (PARTITION BY %[1]s ORDER BY id USING OPERATOR(gql.<)) - 1) / 256 AS part
    FROM %[3]s.edges
    WHERE %[1]s OPERATOR(gql.>=) $2::bigint::gql.graphid
      AND %[1]s OPERATOR(gql.<=) $3::bigint::gql.graphid
),
batches AS (
    SELECT node_id,
           part,
           array_agg(id) AS ids,
           array_agg(neighbor_id) AS neighbors,
           lead(part) OVER (PARTITION BY node_id ORDER BY part) AS next_part
    FROM (SELECT * FROM ranked ORDER BY node_id USING OPERATOR(gql.<), part, id USING OPERATOR(gql.<)) r
    GROUP BY node_id, part
)
INSERT INTO %[3]s._adj_base (node_id, incoming, upper_id, generation, payload)
SELECT b.node_id,
       %[4]s AS incoming,
       CASE WHEN b.next_part IS NOT NULL
            THEN b.ids[cardinality(b.ids)]
            ELSE 9223372036854775807::bigint::gql.graphid
       END AS upper_id,
       $1::bigint,
       gql._pack_adjacency(b.ids, b.neighbors) AS payload
FROM batches b
ORDER BY b.node_id USING OPERATOR(gql.<), b.part
`, endpointCol, neighborCol, schemaIdent, incomingLit)

		sessionSQL := `SET LOCAL session_replication_role = replica; SET LOCAL jit = off; SET LOCAL enable_hashagg = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;`

		workers := finalizeGraphWorkers
		if len(ranges) < workers {
			workers = len(ranges)
		}

		passCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		var nextIdx atomic.Int64
		var wg sync.WaitGroup
		var firstErr error
		var errOnce sync.Once

		recordErr := func(e error) {
			errOnce.Do(func() {
				firstErr = e
				cancel()
			})
		}

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(ranges) || passCtx.Err() != nil {
						return
					}
					rng := ranges[idx]
					tx, txErr := pool.Begin(passCtx)
					if txErr != nil {
						if passCtx.Err() == nil {
							recordErr(fmt.Errorf("begin %s _adj_base chunk [%d..%d]: %w", dirLabel, rng[0], rng[1], txErr))
						}
						return
					}
					if err := ledger.Fence(passCtx, tx, jobID, storageSchema, ledger.StateStageEdges); err != nil {
						_ = tx.Rollback(passCtx)
						recordErr(err)
						return
					}
					if _, sErr := tx.Exec(passCtx, sessionSQL); sErr != nil {
						_ = tx.Rollback(passCtx)
						if passCtx.Err() == nil {
							recordErr(fmt.Errorf("configure %s _adj_base chunk [%d..%d]: %w", dirLabel, rng[0], rng[1], sErr))
						}
						return
					}
					tag, execErr := tx.Exec(passCtx, chunkSQL, generation, rng[0], rng[1])
					if execErr != nil {
						_ = tx.Rollback(passCtx)
						if passCtx.Err() == nil {
							recordErr(fmt.Errorf("rebuild %s %s._adj_base [%d..%d]: %w", dirLabel, storageSchema, rng[0], rng[1], execErr))
						}
						return
					}
					if cErr := tx.Commit(passCtx); cErr != nil {
						if passCtx.Err() == nil {
							recordErr(fmt.Errorf("commit %s %s._adj_base [%d..%d]: %w", dirLabel, storageSchema, rng[0], rng[1], cErr))
						}
						return
					}
					totalCompacted.Add(tag.RowsAffected())
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
		return ctx.Err()
	}

	timer.Mark("adjacencyBounds")
	if err := runDirectionPass(false, minSrc, maxSrc); err != nil {
		return int(totalCompacted.Load()), err
	}
	timer.Mark("adjacencyOut")
	if err := runDirectionPass(true, minDst, maxDst); err != nil {
		return int(totalCompacted.Load()), err
	}
	timer.Mark("adjacencyIn")

	// All edges were inserted with triggers suppressed. A residual delta
	// indicates an unexpected writer, not work to silently merge.
	var dirty bool
	if err := pool.QueryRow(ctx, fmt.Sprintf("SELECT EXISTS(TABLE %s._adj_delta)", schemaIdent)).Scan(&dirty); err != nil {
		return 0, err
	}
	if dirty {
		return 0, fmt.Errorf("unexpected adjacency delta during bulk rebuild")
	}
	for _, rel := range []string{"_adj_base", "_adj_delta"} {
		if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %s.%s`, schemaIdent, rel)); err != nil {
			return int(totalCompacted.Load()), fmt.Errorf("analyze %s.%s: %w", storageSchema, rel, err)
		}
	}
	timer.Mark("adjacencyStats")
	// Autoanalyze can miss this job or its later edge IDs. Stale estimates
	// can make verification rescan an entire mapping range for each edge.
	if _, err := pool.Exec(ctx, `ANALYZE pgt_meta.edge_map`); err != nil {
		return int(totalCompacted.Load()), fmt.Errorf("analyze pgt_meta.edge_map: %w", err)
	}
	timer.Mark("analyzeEdgeMap")

	if err := ledger.UpdateJobState(ctx, pool, jobID, ledger.StateFinalizeGraph); err != nil {
		return int(totalCompacted.Load()), err
	}
	return int(totalCompacted.Load()), nil
}

// PublishGraph rechecks the latest verification while holding the graph and
// ledger locks. The schema switch, grants and state change commit together.
func PublishGraph(ctx context.Context, pool *pgxpool.Pool, jobID, role, expectedGraph, expectedPlan string) (*ledger.JobRecord, error) {
	j, err := ledger.GetJob(ctx, pool, jobID)
	if err != nil {
		return nil, err
	}
	if (expectedGraph != "" && j.TargetGraph != expectedGraph) || (expectedPlan != "" && hex.EncodeToString(j.PlanSHA256) != expectedPlan) {
		return nil, errors.New(ledger.ErrResumePlanMismatch)
	}
	c, release, err := ledger.LockGraph(ctx, pool, j.TargetGraph)
	if err != nil {
		return nil, err
	}
	defer release()
	if err = ledger.EnsureMetadata(ctx, pool); err != nil {
		return nil, err
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	j, err = ledger.GetJob(ctx, tx, j.JobID)
	if err != nil {
		return nil, err
	}
	if err = ledger.PinGraph(ctx, tx, j); err != nil {
		return nil, err
	}
	if j.State != ledger.StatePublished {
		if j.State != ledger.StateVerified || j.ShadowGraph == j.TargetGraph {
			return nil, fmt.Errorf("%s: state %s", ErrPublishNotVerified, j.State)
		}
		from := pgx.Identifier{j.StorageSchema}.Sanitize()
		target := pgx.Identifier{j.TargetGraph}.Sanitize()
		sql := fmt.Sprintf(`SELECT v.status='PASS' AND v.plan_sha256=j.plan_sha256 AND v.epoch=o.epoch
      AND v.generation=(SELECT generation FROM %s._graph) AND j.state='VERIFIED'
      FROM pgt_meta.migration_job j JOIN pgt_meta.graph_owner o USING(job_id)
      JOIN pgt_meta.checks v USING(job_id)
      WHERE j.job_id=$1 ORDER BY v.check_id DESC LIMIT 1 FOR UPDATE OF j,o`, from)
		var pass bool
		if err = tx.QueryRow(ctx, sql, j.JobID).Scan(&pass); err != nil {
			return nil, fmt.Errorf("%s: %w", ErrPublishNotVerified, err)
		}
		if !pass {
			return nil, errors.New(ErrPublishNotVerified)
		}
		for _, rel := range protectedTables {
			if _, err = tx.Exec(ctx, fmt.Sprintf("DROP TRIGGER pgt_dirty ON %s.%s", from, rel)); err != nil {
				return nil, err
			}
		}
		if _, err = tx.Exec(ctx, fmt.Sprintf("ALTER SCHEMA %s RENAME TO %s", from, target)); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `UPDATE pgt_meta.migration_job SET state='PUBLISHED',shadow_graph=target_graph,storage_schema=target_graph::name,updated_at=clock_timestamp() WHERE job_id=$1`, j.JobID); err != nil {
			return nil, err
		}
		j, err = ledger.GetJob(ctx, tx, j.JobID)
		if err != nil {
			return nil, err
		}
		if _, err = ledger.CheckOwner(ctx, tx, j); err != nil {
			return nil, err
		}
	}
	if err = GrantReadPrivileges(ctx, tx, j.StorageSchema, role); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return j, nil
}

// GrantReadPrivileges grants read-only GQL access on storageSchema to appRole if appRole is non-empty.
func GrantReadPrivileges(ctx context.Context, pool pgx.Tx, storageSchema, appRole string) error {
	appRole = strings.TrimSpace(appRole)
	if appRole == "" {
		return nil
	}
	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()
	roleIdent := pgx.Identifier{appRole}.Sanitize()
	stmts := []string{
		fmt.Sprintf(`GRANT USAGE ON SCHEMA %s TO %s`, schemaIdent, roleIdent),
		fmt.Sprintf(`GRANT SELECT ON %s._graph, %s.nodes, %s.edges, %s._adj_base, %s._adj_delta TO %s`,
			schemaIdent, schemaIdent, schemaIdent, schemaIdent, schemaIdent, roleIdent),
	}
	for _, stmt := range stmts {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("grant read privileges on %s to %s: %w", storageSchema, appRole, err)
		}
	}
	return nil
}

// encodePropertyMapHex encodes props into the exact pg_gql native-typed-v3 property_map text representation ("\x...").
func encodePropertyMapHex(props map[string]model.Value) (string, error) {
	raw, err := encodePropertyMapBytes(props)
	if err != nil {
		return "", err
	}
	dst := make([]byte, 2+len(raw)*2)
	dst[0] = '\\'
	dst[1] = 'x'
	hex.Encode(dst[2:], raw)
	return string(dst), nil
}

// encodePropertyMapBytes encodes props into the exact pg_gql native-typed-v3 binary property_map layout.
func encodePropertyMapBytes(props map[string]model.Value) ([]byte, error) {
	if len(props) == 0 {
		return []byte{0x01, 0x00, 0x00, 0x00, 0x00}, nil
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	n := len(keys)
	headerSize := 5 + 4*n
	totalSize := headerSize
	versionByte := byte(0x01)

	type encodedEntry struct {
		key string
		val []byte
	}
	entries := make([]encodedEntry, n)
	for i, k := range keys {
		v := props[k]
		var valBytes []byte
		switch v.Kind {
		case model.ValNull:
			versionByte = 0x02
			valBytes = []byte{0x00}
		case model.ValBool:
			if v.Bool {
				valBytes = []byte{0x11, 0x01}
			} else {
				valBytes = []byte{0x11, 0x00}
			}
		case model.ValInt64:
			if v.Int64 >= -2147483647 && v.Int64 <= 2147483647 {
				var b [5]byte
				b[0] = 0x12
				binary.BigEndian.PutUint32(b[1:5], uint32(int32(v.Int64)))
				valBytes = b[:]
			} else {
				s := fmt.Sprintf("%d", v.Int64)
				valBytes = make([]byte, 1+len(s))
				valBytes[0] = 0x15
				copy(valBytes[1:], s)
			}
		case model.ValFloat64:
			var b [9]byte
			b[0] = 0x13
			binary.BigEndian.PutUint64(b[1:9], math.Float64bits(v.Float64))
			valBytes = b[:]
		case model.ValString:
			valBytes = make([]byte, 1+len(v.Str))
			valBytes[0] = 0x14
			copy(valBytes[1:], v.Str)
		case model.ValDecimal:
			decText := DecimalNormalizedText(v.Decimal)
			valBytes = make([]byte, 1+len(decText))
			valBytes[0] = 0x15
			copy(valBytes[1:], decText)
		case model.ValUnsupported:
			return nil, fmt.Errorf("property %q has unsupported value type %q", k, v.UnsupportedType)
		default:
			return nil, fmt.Errorf("property %q has unknown value kind 0x%02x", k, byte(v.Kind))
		}
		entries[i] = encodedEntry{key: k, val: valBytes}
		totalSize += 4 + len(k) + len(valBytes)
	}

	buf := make([]byte, totalSize)
	buf[0] = versionByte
	binary.BigEndian.PutUint32(buf[1:5], uint32(n))

	pos := headerSize
	for i, e := range entries {
		binary.BigEndian.PutUint32(buf[5+4*i:5+4*(i+1)], uint32(pos))
		binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(e.key)))
		pos += 4
		copy(buf[pos:pos+len(e.key)], e.key)
		pos += len(e.key)
		copy(buf[pos:pos+len(e.val)], e.val)
		pos += len(e.val)
	}
	return buf, nil
}

// DecimalNormalizedText returns the canonical exact decimal string preserving trailing zeros.
func DecimalNormalizedText(d model.DecimalValue) string {
	if d.Text != "" {
		return d.Text
	}
	if d.Coefficient == nil {
		return "0"
	}
	neg := d.Coefficient.Sign() < 0
	absStr := new(strings.Builder)
	digits := d.Coefficient.Abs(d.Coefficient).String()
	scale := int(d.Scale)
	if neg {
		absStr.WriteByte('-')
	}
	if scale <= 0 {
		absStr.WriteString(digits)
		if scale < 0 {
			absStr.WriteString(strings.Repeat("0", -scale))
		}
		return absStr.String()
	}
	if scale >= len(digits) {
		absStr.WriteString("0.")
		absStr.WriteString(strings.Repeat("0", scale-len(digits)))
		absStr.WriteString(digits)
		return absStr.String()
	}
	split := len(digits) - scale
	absStr.WriteString(digits[:split])
	absStr.WriteByte('.')
	absStr.WriteString(digits[split:])
	return absStr.String()
}
