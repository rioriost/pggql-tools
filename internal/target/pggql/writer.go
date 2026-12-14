package pggql

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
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

// PreflightCheck validates target PostgreSQL and pg_gql 1.0.0-rc3 compatibility without mutating any graph.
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

// PreflightAndEnsureShadowGraph runs preflight checks and creates shadowGraph as an open typed graph if it does not exist.
func PreflightAndEnsureShadowGraph(ctx context.Context, pool *pgxpool.Pool, targetGraph, shadowGraph string) (*PreflightInfo, error) {
	if strings.TrimSpace(shadowGraph) == "" {
		shadowGraph = targetGraph
	}
	info, err := PreflightCheck(ctx, pool, targetGraph)
	if err != nil {
		return nil, err
	}
	info.ShadowGraph = shadowGraph

	var storageSchema string
	err = pool.QueryRow(ctx, `SELECT storage_schema::text FROM gql.graphs WHERE graph_name = $1`, shadowGraph).Scan(&storageSchema)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("lookup graph %q in gql.graphs: %w", shadowGraph, err)
		}
		if _, err := pool.Exec(ctx, `SELECT gql.request(pg_catalog.format('CREATE GRAPH %I ANY', $1::text))`, shadowGraph); err != nil {
			return nil, fmt.Errorf("create shadow graph %q: %w", shadowGraph, err)
		}
		if err := pool.QueryRow(ctx, `SELECT storage_schema::text FROM gql.graphs WHERE graph_name = $1`, shadowGraph).Scan(&storageSchema); err != nil {
			return nil, fmt.Errorf("resolve storage_schema for %q: %w", shadowGraph, err)
		}
	}
	info.StorageSchema = storageSchema

	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ALTER SEQUENCE %s.id_seq CACHE 4096`, schemaIdent)); err != nil {
		return nil, fmt.Errorf("alter sequence %s.id_seq cache: %w", storageSchema, err)
	}

	var checkOK bool
	var storageVersion string
	const verifyStorageSQL = `SELECT gql._check_graph($1, false), gql._graph_storage_version($1)`
	if err := pool.QueryRow(ctx, verifyStorageSQL, storageSchema).Scan(&checkOK, &storageVersion); err != nil {
		return nil, fmt.Errorf("verify graph storage %q: %w", storageSchema, err)
	}
	if !checkOK || storageVersion != ExpectedStorageVersion {
		return nil, fmt.Errorf(
			"%s: graph %q (schema %q) has storage version %q (check=%v), expected %q",
			ErrPreflightStorageVersion,
			shadowGraph,
			storageSchema,
			storageVersion,
			checkOK,
			ExpectedStorageVersion,
		)
	}

	return info, nil
}

// CommitNodeBatch stages and commits a single batch of nodes, their ID mappings, and the batch ledger entry in one transaction.
func CommitNodeBatch(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string, batch model.Batch) (bool, error) {
	return CommitNodeBatchWithLabelsMode(ctx, pool, jobID, storageSchema, batch, false)
}

// CommitNodeBatchWithLabelsMode is like CommitNodeBatch but allows specifying whether duplicate node labels should be deduplicated.
func CommitNodeBatchWithLabelsMode(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string, batch model.Batch, deduplicateLabels bool) (bool, error) {
	jobUUID := ledger.NormalizeJobUUID(jobID)

	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin node batch %d tx: %w", batch.Seq, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	digest := batch.Digest()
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

	if len(batch.Nodes) > 0 {
		const stageDDL = `
CREATE TEMP TABLE IF NOT EXISTS _pgt_stage_nodes (
    ord integer PRIMARY KEY,
    src_namespace smallint NOT NULL,
    src_key bytea NOT NULL,
    labels text[] NOT NULL
) ON COMMIT DROP;
TRUNCATE _pgt_stage_nodes;

CREATE TEMP TABLE IF NOT EXISTS _pgt_stage_node_props (
    ord integer NOT NULL,
    prop_key text NOT NULL,
    val_tag smallint NOT NULL,
    bool_val boolean,
    i64_val bigint,
    f64_val double precision,
    str_val bytea,
    dec_val text
) ON COMMIT DROP;
CREATE INDEX IF NOT EXISTS _pgt_stage_node_props_ord_idx ON _pgt_stage_node_props (ord);
TRUNCATE _pgt_stage_node_props;

CREATE TEMP TABLE IF NOT EXISTS _pgt_alloc_nodes (
    ord integer PRIMARY KEY,
    src_namespace smallint NOT NULL,
    src_key bytea NOT NULL,
    labels text[] NOT NULL,
    dst_node_id bigint NOT NULL
) ON COMMIT DROP;
TRUNCATE _pgt_alloc_nodes;
`
		if _, err := tx.Exec(ctx, stageDDL); err != nil {
			return false, fmt.Errorf("prepare node staging temp tables: %w", err)
		}

		nodeRows := make([][]any, 0, len(batch.Nodes))
		propRows := make([][]any, 0, len(batch.Nodes)*2)

		for i, n := range batch.Nodes {
			ord := int32(i + 1)
			normLabels, err := model.NormalizeNodeLabels(n.Labels, deduplicateLabels)
			if err != nil {
				return false, fmt.Errorf("node batch %d ord %d (%s): %w", batch.Seq, ord, n.Key, err)
			}
			if err := model.ValidateProperties(n.Properties); err != nil {
				return false, fmt.Errorf("node batch %d ord %d (%s): %w", batch.Seq, ord, n.Key, err)
			}
			nodeRows = append(nodeRows, []any{
				ord,
				ledger.NamespaceForKey(n.Key),
				n.Key.CanonicalBytes(),
				normLabels,
			})
			rows, err := buildPropertyStageRows(ord, n.Properties)
			if err != nil {
				return false, fmt.Errorf("node batch %d ord %d (%s): %w", batch.Seq, ord, n.Key, err)
			}
			propRows = append(propRows, rows...)
		}

		if _, err := tx.CopyFrom(
			ctx,
			pgx.Identifier{"_pgt_stage_nodes"},
			[]string{"ord", "src_namespace", "src_key", "labels"},
			pgx.CopyFromRows(nodeRows),
		); err != nil {
			return false, fmt.Errorf("copy _pgt_stage_nodes (batch %d): %w", batch.Seq, err)
		}

		if len(propRows) > 0 {
			if _, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{"_pgt_stage_node_props"},
				[]string{"ord", "prop_key", "val_tag", "bool_val", "i64_val", "f64_val", "str_val", "dec_val"},
				pgx.CopyFromRows(propRows),
			); err != nil {
				return false, fmt.Errorf("copy _pgt_stage_node_props (batch %d): %w", batch.Seq, err)
			}
		}

		if _, err := tx.Exec(ctx, `ANALYZE _pgt_stage_nodes; ANALYZE _pgt_stage_node_props;`); err != nil {
			return false, fmt.Errorf("analyze node staging tables (batch %d): %w", batch.Seq, err)
		}

		schemaIdent := pgx.Identifier{storageSchema}.Sanitize()

		// Step 1: Reserve fresh node IDs in <storageSchema>._ids so BEFORE INSERT trigger gql._fresh_id('n')
		// sees the committed-to-command-counter reservation rows in the subsequent statement.
		reserveSQL := fmt.Sprintf(`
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
    SELECT row_number() OVER (ORDER BY ord) AS rn, ord, src_namespace, src_key, labels
    FROM _pgt_stage_nodes
)
INSERT INTO _pgt_alloc_nodes (ord, src_namespace, src_key, labels, dst_node_id)
SELECT s.ord, s.src_namespace, s.src_key, s.labels, i.dst_node_id
FROM numbered_stage s
JOIN numbered_ids i USING (rn)
`, schemaIdent)
		if _, err := tx.Exec(ctx, reserveSQL); err != nil {
			return false, fmt.Errorf("reserve node IDs in %s._ids (batch %d): %w", storageSchema, batch.Seq, err)
		}

		if _, err := tx.Exec(ctx, `ANALYZE _pgt_alloc_nodes;`); err != nil {
			return false, fmt.Errorf("analyze _pgt_alloc_nodes (batch %d): %w", batch.Seq, err)
		}

		if batch.Seq == 1 {
			if _, err := tx.Exec(ctx, fmt.Sprintf(`ANALYZE %s._ids`, schemaIdent)); err != nil {
				return false, fmt.Errorf("analyze %s._ids (batch %d): %w", storageSchema, batch.Seq, err)
			}
		}

		// Step 2: Single set-based CTE inserting into <storageSchema>.nodes and pgt_meta.id_map.
		insertSQL := fmt.Sprintf(`
WITH pm AS (
    SELECT p.ord,
           gql.pack_property_map(
               array_agg(p.prop_key ORDER BY p.prop_key COLLATE "C"),
               array_agg(
                   CASE p.val_tag
                       WHEN 0 THEN NULL::gql.property_scalar
                       WHEN 1 THEN gql.pack_property_scalar(p.bool_val)
                       WHEN 2 THEN gql.pack_property_scalar(p.i64_val)
                       WHEN 3 THEN gql.pack_property_scalar(p.f64_val)
                       WHEN 4 THEN gql.pack_property_scalar(p.str_val)
                       WHEN 5 THEN gql.pack_property_scalar(p.dec_val::pg_catalog.numeric)
                   END
                   ORDER BY p.prop_key COLLATE "C"
               )
           ) AS props
    FROM _pgt_stage_node_props p
    GROUP BY p.ord
),
ins_nodes AS (
    INSERT INTO %s.nodes (id, labels, properties)
    SELECT a.dst_node_id::gql.graphid,
           a.labels,
           COALESCE(pm.props, gql.pack_property_map('{}'::text[], '{}'::gql.property_scalar[]))
    FROM _pgt_alloc_nodes a
    LEFT JOIN pm USING (ord)
    ORDER BY a.ord
)
INSERT INTO pgt_meta.id_map (job_id, src_namespace, src_key, dst_node_id)
SELECT $1::uuid, a.src_namespace, a.src_key, a.dst_node_id
FROM _pgt_alloc_nodes a
ORDER BY a.ord
`, schemaIdent)
		if _, err := tx.Exec(ctx, insertSQL, jobUUID); err != nil {
			return false, fmt.Errorf("insert nodes and id_map (batch %d): %w", batch.Seq, err)
		}
	}

	if err := ledger.RecordBatchInTx(ctx, tx, jobUUID, ledger.PhaseNodes, batch, ledger.StateStageNodes); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit node batch %d: %w", batch.Seq, err)
	}
	return true, nil
}

// FinalizeNodes analyzes the ID mapping and node tables and updates the job state to FINALIZE_NODES.
func FinalizeNodes(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string) error {
	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()
	if _, err := pool.Exec(ctx, `ANALYZE pgt_meta.id_map`); err != nil {
		return fmt.Errorf("analyze pgt_meta.id_map: %w", err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %s._ids`, schemaIdent)); err != nil {
		return fmt.Errorf("analyze %s._ids: %w", storageSchema, err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %s.nodes`, schemaIdent)); err != nil {
		return fmt.Errorf("analyze %s.nodes: %w", storageSchema, err)
	}
	return ledger.UpdateJobState(ctx, pool, jobID, ledger.StateFinalizeNodes)
}

// CommitEdgeBatch stages and commits a single batch of edges and the batch ledger entry in one transaction.
func CommitEdgeBatch(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string, batch model.Batch) (bool, error) {
	jobUUID := ledger.NormalizeJobUUID(jobID)

	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin edge batch %d tx: %w", batch.Seq, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	digest := batch.Digest()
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

	if len(batch.Edges) > 0 {
		const stageDDL = `
CREATE TEMP TABLE IF NOT EXISTS _pgt_stage_edges (
    ord integer PRIMARY KEY,
    src_namespace smallint NOT NULL,
    src_edge_key bytea NOT NULL,
    src_from_ns smallint NOT NULL,
    src_from_key bytea NOT NULL,
    src_to_ns smallint NOT NULL,
    src_to_key bytea NOT NULL,
    label text NOT NULL,
    directed boolean NOT NULL
) ON COMMIT DROP;
TRUNCATE _pgt_stage_edges;

CREATE TEMP TABLE IF NOT EXISTS _pgt_stage_edge_props (
    ord integer NOT NULL,
    prop_key text NOT NULL,
    val_tag smallint NOT NULL,
    bool_val boolean,
    i64_val bigint,
    f64_val double precision,
    str_val bytea,
    dec_val text
) ON COMMIT DROP;
CREATE INDEX IF NOT EXISTS _pgt_stage_edge_props_ord_idx ON _pgt_stage_edge_props (ord);
TRUNCATE _pgt_stage_edge_props;

CREATE TEMP TABLE IF NOT EXISTS _pgt_alloc_edges (
    ord integer PRIMARY KEY,
    dst_edge_id bigint NOT NULL
) ON COMMIT DROP;
TRUNCATE _pgt_alloc_edges;
`
		if _, err := tx.Exec(ctx, stageDDL); err != nil {
			return false, fmt.Errorf("prepare edge staging temp tables: %w", err)
		}

		edgeRows := make([][]any, 0, len(batch.Edges))
		propRows := make([][]any, 0, len(batch.Edges)*2)

		for i, e := range batch.Edges {
			ord := int32(i + 1)
			if err := model.ValidateIdentifier(e.Label); err != nil {
				return false, fmt.Errorf("edge batch %d ord %d (%s) invalid label %q: %w", batch.Seq, ord, e.Key, e.Label, err)
			}
			if err := model.ValidateProperties(e.Properties); err != nil {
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
			})
			rows, err := buildPropertyStageRows(ord, e.Properties)
			if err != nil {
				return false, fmt.Errorf("edge batch %d ord %d (%s): %w", batch.Seq, ord, e.Key, err)
			}
			propRows = append(propRows, rows...)
		}

		if _, err := tx.CopyFrom(
			ctx,
			pgx.Identifier{"_pgt_stage_edges"},
			[]string{"ord", "src_namespace", "src_edge_key", "src_from_ns", "src_from_key", "src_to_ns", "src_to_key", "label", "directed"},
			pgx.CopyFromRows(edgeRows),
		); err != nil {
			return false, fmt.Errorf("copy _pgt_stage_edges (batch %d): %w", batch.Seq, err)
		}

		if len(propRows) > 0 {
			if _, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{"_pgt_stage_edge_props"},
				[]string{"ord", "prop_key", "val_tag", "bool_val", "i64_val", "f64_val", "str_val", "dec_val"},
				pgx.CopyFromRows(propRows),
			); err != nil {
				return false, fmt.Errorf("copy _pgt_stage_edge_props (batch %d): %w", batch.Seq, err)
			}
		}

		if _, err := tx.Exec(ctx, `ANALYZE _pgt_stage_edges; ANALYZE _pgt_stage_edge_props;`); err != nil {
			return false, fmt.Errorf("analyze edge staging tables (batch %d): %w", batch.Seq, err)
		}

		// Verify all edge endpoints resolve in pgt_meta.id_map for this job.
		const danglingCheckSQL = `
SELECT s.ord, s.src_edge_key, s.src_from_key, s.src_to_key,
       (mf.dst_node_id IS NULL) AS missing_from,
       (mt.dst_node_id IS NULL) AS missing_to
FROM _pgt_stage_edges s
LEFT JOIN pgt_meta.id_map mf
  ON mf.job_id = $1::uuid AND mf.src_namespace = s.src_from_ns AND mf.src_key = s.src_from_key
LEFT JOIN pgt_meta.id_map mt
  ON mt.job_id = $1::uuid AND mt.src_namespace = s.src_to_ns AND mt.src_key = s.src_to_key
WHERE mf.dst_node_id IS NULL OR mt.dst_node_id IS NULL
ORDER BY s.ord
LIMIT 1
`
		var badOrd int32
		var badEdgeKey, badFromKey, badToKey []byte
		var missingFrom, missingTo bool
		err := tx.QueryRow(ctx, danglingCheckSQL, jobUUID).Scan(&badOrd, &badEdgeKey, &badFromKey, &badToKey, &missingFrom, &missingTo)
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
			return false, fmt.Errorf("check dangling edge endpoints (batch %d): %w", batch.Seq, err)
		}

		schemaIdent := pgx.Identifier{storageSchema}.Sanitize()

		// Step 1: Reserve fresh edge IDs in <storageSchema>._ids so BEFORE INSERT trigger gql._fresh_id('e')
		// sees the reservation rows in the subsequent statement.
		reserveSQL := fmt.Sprintf(`
WITH reserved AS (
    INSERT INTO %s._ids (kind)
    SELECT 'e' FROM _pgt_stage_edges ORDER BY ord
    RETURNING id::bigint AS dst_edge_id
),
numbered_ids AS (
    SELECT row_number() OVER (ORDER BY dst_edge_id) AS rn, dst_edge_id
    FROM reserved
),
numbered_stage AS (
    SELECT row_number() OVER (ORDER BY ord) AS rn, ord
    FROM _pgt_stage_edges
)
INSERT INTO _pgt_alloc_edges (ord, dst_edge_id)
SELECT s.ord, i.dst_edge_id
FROM numbered_stage s
JOIN numbered_ids i USING (rn)
`, schemaIdent)
		if _, err := tx.Exec(ctx, reserveSQL); err != nil {
			return false, fmt.Errorf("reserve edge IDs in %s._ids (batch %d): %w", storageSchema, batch.Seq, err)
		}

		if _, err := tx.Exec(ctx, `ANALYZE _pgt_alloc_edges;`); err != nil {
			return false, fmt.Errorf("analyze _pgt_alloc_edges (batch %d): %w", batch.Seq, err)
		}

		// Step 2: Insert edges into <storageSchema>.edges ordered by s.ord.
		insertSQL := fmt.Sprintf(`
WITH pm AS (
    SELECT p.ord,
           gql.pack_property_map(
               array_agg(p.prop_key ORDER BY p.prop_key COLLATE "C"),
               array_agg(
                   CASE p.val_tag
                       WHEN 0 THEN NULL::gql.property_scalar
                       WHEN 1 THEN gql.pack_property_scalar(p.bool_val)
                       WHEN 2 THEN gql.pack_property_scalar(p.i64_val)
                       WHEN 3 THEN gql.pack_property_scalar(p.f64_val)
                       WHEN 4 THEN gql.pack_property_scalar(p.str_val)
                       WHEN 5 THEN gql.pack_property_scalar(p.dec_val::pg_catalog.numeric)
                   END
                   ORDER BY p.prop_key COLLATE "C"
               )
           ) AS props
    FROM _pgt_stage_edge_props p
    GROUP BY p.ord
)
INSERT INTO %s.edges (id, source, target, label, directed, properties)
SELECT a.dst_edge_id::gql.graphid,
       mf.dst_node_id::gql.graphid,
       mt.dst_node_id::gql.graphid,
       s.label,
       s.directed,
       COALESCE(pm.props, gql.pack_property_map('{}'::text[], '{}'::gql.property_scalar[]))
FROM _pgt_stage_edges s
JOIN _pgt_alloc_edges a USING (ord)
JOIN pgt_meta.id_map mf
  ON mf.job_id = $1::uuid AND mf.src_namespace = s.src_from_ns AND mf.src_key = s.src_from_key
JOIN pgt_meta.id_map mt
  ON mt.job_id = $1::uuid AND mt.src_namespace = s.src_to_ns AND mt.src_key = s.src_to_key
LEFT JOIN pm USING (ord)
ORDER BY s.ord
`, schemaIdent)
		if _, err := tx.Exec(ctx, insertSQL, jobUUID); err != nil {
			return false, fmt.Errorf("insert edges into %s.edges (batch %d): %w", storageSchema, batch.Seq, err)
		}
	}

	if err := ledger.RecordBatchInTx(ctx, tx, jobUUID, ledger.PhaseEdges, batch, ledger.StateStageEdges); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit edge batch %d: %w", batch.Seq, err)
	}
	return true, nil
}

// FinalizeGraph runs gql.compact in a loop until all _adj_delta entries are compacted into _adj_base,
// runs ANALYZE on graph tables, and transitions the job state to FINALIZE_GRAPH.
func FinalizeGraph(ctx context.Context, pool *pgxpool.Pool, jobID string, storageSchema string, chunkSize int) (int, error) {
	if chunkSize <= 0 {
		chunkSize = 4096
	}
	if chunkSize > 65536 {
		chunkSize = 65536
	}

	totalCompacted := 0
	for {
		var processed int64
		if err := pool.QueryRow(ctx, `SELECT gql.compact($1, $2)`, storageSchema, int32(chunkSize)).Scan(&processed); err != nil {
			return totalCompacted, fmt.Errorf("gql.compact(%q, %d): %w", storageSchema, chunkSize, err)
		}
		if processed <= 0 {
			break
		}
		totalCompacted += int(processed)
	}

	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()
	for _, rel := range []string{"nodes", "edges", "_adj_base", "_adj_delta"} {
		if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %s.%s`, schemaIdent, rel)); err != nil {
			return totalCompacted, fmt.Errorf("analyze %s.%s: %w", storageSchema, rel, err)
		}
	}

	if err := ledger.UpdateJobState(ctx, pool, jobID, ledger.StateFinalizeGraph); err != nil {
		return totalCompacted, err
	}
	return totalCompacted, nil
}

// PublishGraph verifies the job is in VERIFIED state (or PUBLISHED idempotently), promotes shadowGraph if needed,
// and marks the job PUBLISHED.
func PublishGraph(ctx context.Context, pool *pgxpool.Pool, jobID string) (*ledger.JobRecord, error) {
	job, err := ledger.GetJob(ctx, pool, jobID)
	if err != nil {
		return nil, err
	}
	if job.State == ledger.StatePublished {
		return job, nil
	}
	if job.State != ledger.StateVerified {
		return nil, fmt.Errorf(
			"%s: job %s is in state %q, must be %q before publish",
			ErrPublishNotVerified,
			job.JobID,
			job.State,
			ledger.StateVerified,
		)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin publish tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if job.ShadowGraph != "" && job.TargetGraph != "" && job.ShadowGraph != job.TargetGraph {
		var existing int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM gql.graphs WHERE graph_name = $1`, job.TargetGraph).Scan(&existing); err != nil {
			return nil, fmt.Errorf("check target graph %q in gql.graphs: %w", job.TargetGraph, err)
		}
		if existing == 0 && job.StorageSchema == job.ShadowGraph {
			fromIdent := pgx.Identifier{job.ShadowGraph}.Sanitize()
			toIdent := pgx.Identifier{job.TargetGraph}.Sanitize()
			if _, err := tx.Exec(ctx, fmt.Sprintf(`ALTER SCHEMA %s RENAME TO %s`, fromIdent, toIdent)); err != nil {
				return nil, fmt.Errorf("rename shadow schema %q to %q: %w", job.ShadowGraph, job.TargetGraph, err)
			}
			if _, err := tx.Exec(
				ctx,
				`UPDATE pgt_meta.migration_job SET shadow_graph = $2, storage_schema = $2::name WHERE job_id = $1::uuid`,
				job.JobID,
				job.TargetGraph,
			); err != nil {
				return nil, fmt.Errorf("update migration_job schema after rename: %w", err)
			}
		}
	}

	if err := ledger.UpdateJobState(ctx, tx, job.JobID, ledger.StatePublished); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit publish tx: %w", err)
	}

	return ledger.GetJob(ctx, pool, job.JobID)
}

// GrantReadPrivileges grants read-only GQL access on storageSchema to appRole if appRole is non-empty.
func GrantReadPrivileges(ctx context.Context, pool *pgxpool.Pool, storageSchema, appRole string) error {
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

func buildPropertyStageRows(ord int32, props map[string]model.Value) ([][]any, error) {
	if len(props) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	rows := make([][]any, 0, len(keys))
	for _, k := range keys {
		v := props[k]
		switch v.Kind {
		case model.ValNull:
			rows = append(rows, []any{ord, k, int16(0), nil, nil, nil, nil, nil})
		case model.ValBool:
			rows = append(rows, []any{ord, k, int16(1), v.Bool, nil, nil, nil, nil})
		case model.ValInt64:
			rows = append(rows, []any{ord, k, int16(2), nil, v.Int64, nil, nil, nil})
		case model.ValFloat64:
			rows = append(rows, []any{ord, k, int16(3), nil, nil, v.Float64, nil, nil})
		case model.ValString:
			rows = append(rows, []any{ord, k, int16(4), nil, nil, nil, []byte(v.Str), nil})
		case model.ValDecimal:
			decText := DecimalNormalizedText(v.Decimal)
			rows = append(rows, []any{ord, k, int16(5), nil, nil, nil, nil, decText})
		case model.ValUnsupported:
			return nil, fmt.Errorf("property %q has unsupported value type %q", k, v.UnsupportedType)
		default:
			return nil, fmt.Errorf("property %q has unknown value kind 0x%02x", k, byte(v.Kind))
		}
	}
	return rows, nil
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
