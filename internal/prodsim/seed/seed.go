// SPDX-License-Identifier: MIT

package seed

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
)

const (
	// DefaultPostgresSchema is the source relational schema created by SeedPostgres.
	DefaultPostgresSchema = "sim_src"
	// DefaultAGEGraphName is the default Apache AGE graph name created by SeedAGE.
	DefaultAGEGraphName = "sim_age_graph"
	// DefaultNeo4jBatchSize is the default UNWIND batch size for SeedNeo4j.
	DefaultNeo4jBatchSize = 5000
	// DefaultCosmosPartitionBuckets is the number of synthetic partition buckets per label/type.
	DefaultCosmosPartitionBuckets = 64
)

// SeedPostgres creates schema sim_src with 9 vertex tables and 9 edge tables and bulk-loads all
// fixture CSV shards using pgx CopyFrom.
func SeedPostgres(ctx context.Context, dsn, fixtureDir string) error {
	return SeedPostgresSchema(ctx, dsn, DefaultPostgresSchema, fixtureDir)
}

// SeedPostgresSchema creates the given schema with 9 vertex tables and 9 edge tables and bulk-loads
// all fixture CSV shards using pgx CopyFrom.
func SeedPostgresSchema(ctx context.Context, dsn, schemaName, fixtureDir string) error {
	if strings.TrimSpace(dsn) == "" {
		return errors.New("postgres dsn is required")
	}
	if strings.TrimSpace(schemaName) == "" {
		schemaName = DefaultPostgresSchema
	}
	manifest, err := fixture.Verify(fixtureDir)
	if err != nil {
		return fmt.Errorf("verify fixture: %w", err)
	}
	baseDir := fixtureBaseDir(fixtureDir)

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()

	schemaIdent := pgx.Identifier{schemaName}.Sanitize()
	if _, err := pool.Exec(ctx, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE; CREATE SCHEMA %s;", schemaIdent, schemaIdent)); err != nil {
		return fmt.Errorf("recreate schema %s: %w", schemaName, err)
	}

	vertexColumns := []string{
		"id", "source_key", "external_id", "name", "region", "created_at",
		"status", "score", "active", "tier_rank", "global_seq", "unit_cost", "description",
	}
	for _, spec := range manifest.Plan.VertexSpecs {
		tblIdent := pgx.Identifier{schemaName, spec.Label}.Sanitize()
		ddl := fmt.Sprintf(`
CREATE TABLE %s (
    id bigint PRIMARY KEY,
    source_key bigint NOT NULL,
    external_id text NOT NULL,
    name text NOT NULL,
    region text NOT NULL,
    created_at text NOT NULL,
    status text,
    score double precision NOT NULL,
    active boolean NOT NULL,
    tier_rank bigint NOT NULL,
    global_seq bigint NOT NULL,
    unit_cost numeric(18,4) NOT NULL,
    description text NOT NULL
)`, tblIdent)
		if _, err := pool.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("create vertex table %s.%s: %w", schemaName, spec.Label, err)
		}

		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "node" || fileEntry.Name != spec.Label || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			src, err := newCSVCopySource(fullPath, true)
			if err != nil {
				return err
			}
			copied, copyErr := pool.CopyFrom(ctx, pgx.Identifier{schemaName, spec.Label}, vertexColumns, src)
			_ = src.Close()
			if copyErr != nil {
				return fmt.Errorf("copy vertex shard %s: %w", fileEntry.Path, copyErr)
			}
			if copied != fileEntry.Rows {
				return fmt.Errorf("vertex shard %s copied %d rows, expected %d", fileEntry.Path, copied, fileEntry.Rows)
			}
		}

		if _, err := pool.Exec(ctx, fmt.Sprintf("ANALYZE %s", tblIdent)); err != nil {
			return fmt.Errorf("analyze %s.%s: %w", schemaName, spec.Label, err)
		}
	}

	edgeColumns := []string{
		"id", "source_key", "relationship_id", "start_key", "end_key", "occurred_at",
		"quantity", "batch_epoch", "status", "distance_km", "expedited", "freight_cost", "notes",
	}
	for _, spec := range manifest.Plan.EdgeSpecs {
		tblIdent := pgx.Identifier{schemaName, spec.Type}.Sanitize()
		ddl := fmt.Sprintf(`
CREATE TABLE %s (
    id bigint PRIMARY KEY,
    source_key bigint NOT NULL,
    relationship_id text NOT NULL,
    start_key bigint NOT NULL,
    end_key bigint NOT NULL,
    occurred_at text NOT NULL,
    quantity bigint NOT NULL,
    batch_epoch bigint NOT NULL,
    status text NOT NULL,
    distance_km double precision NOT NULL,
    expedited boolean NOT NULL,
    freight_cost numeric(18,4) NOT NULL,
    notes text NOT NULL
)`, tblIdent)
		if _, err := pool.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("create edge table %s.%s: %w", schemaName, spec.Type, err)
		}

		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "edge" || fileEntry.Name != spec.Type || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			src, err := newCSVCopySource(fullPath, false)
			if err != nil {
				return err
			}
			copied, copyErr := pool.CopyFrom(ctx, pgx.Identifier{schemaName, spec.Type}, edgeColumns, src)
			_ = src.Close()
			if copyErr != nil {
				return fmt.Errorf("copy edge shard %s: %w", fileEntry.Path, copyErr)
			}
			if copied != fileEntry.Rows {
				return fmt.Errorf("edge shard %s copied %d rows, expected %d", fileEntry.Path, copied, fileEntry.Rows)
			}
		}

		if _, err := pool.Exec(ctx, fmt.Sprintf("ANALYZE %s", tblIdent)); err != nil {
			return fmt.Errorf("analyze %s.%s: %w", schemaName, spec.Type, err)
		}
	}

	return nil
}

type csvCopySource struct {
	file   *os.File
	reader *csv.Reader
	isNode bool
	cur    []any
	err    error
}

func newCSVCopySource(path string, isNode bool) (*csvCopySource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open shard %s: %w", path, err)
	}
	r := csv.NewReader(f)
	r.ReuseRecord = true
	if _, err := r.Read(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("read header of %s: %w", path, err)
	}
	return &csvCopySource{
		file:   f,
		reader: r,
		isNode: isNode,
	}, nil
}

func (s *csvCopySource) Next() bool {
	row, err := s.reader.Read()
	if err == io.EOF {
		return false
	}
	if err != nil {
		s.err = err
		return false
	}
	if s.isNode {
		if len(row) != 12 {
			s.err = fmt.Errorf("vertex CSV row has %d columns, expected 12", len(row))
			return false
		}
		sourceKey, err := strconv.ParseInt(row[0], 10, 64)
		if err != nil {
			s.err = fmt.Errorf("parse vertex source_key %q: %w", row[0], err)
			return false
		}
		score, err := strconv.ParseFloat(row[6], 64)
		if err != nil {
			s.err = fmt.Errorf("parse vertex score %q: %w", row[6], err)
			return false
		}
		active, err := strconv.ParseBool(row[7])
		if err != nil {
			s.err = fmt.Errorf("parse vertex active %q: %w", row[7], err)
			return false
		}
		tierRank, err := strconv.ParseInt(row[8], 10, 64)
		if err != nil {
			s.err = fmt.Errorf("parse vertex tier_rank %q: %w", row[8], err)
			return false
		}
		globalSeq, err := strconv.ParseInt(row[9], 10, 64)
		if err != nil {
			s.err = fmt.Errorf("parse vertex global_seq %q: %w", row[9], err)
			return false
		}
		var status any
		if row[5] != "" {
			status = row[5]
		}
		s.cur = []any{
			sourceKey, sourceKey, row[1], row[2], row[3], row[4],
			status, score, active, tierRank, globalSeq, row[10], row[11],
		}
		return true
	}

	if len(row) != 12 {
		s.err = fmt.Errorf("edge CSV row has %d columns, expected 12", len(row))
		return false
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		s.err = fmt.Errorf("parse edge source_key %q: %w", row[0], err)
		return false
	}
	startKey, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil {
		s.err = fmt.Errorf("parse edge start_key %q: %w", row[2], err)
		return false
	}
	endKey, err := strconv.ParseInt(row[3], 10, 64)
	if err != nil {
		s.err = fmt.Errorf("parse edge end_key %q: %w", row[3], err)
		return false
	}
	quantity, err := strconv.ParseInt(row[5], 10, 64)
	if err != nil {
		s.err = fmt.Errorf("parse edge quantity %q: %w", row[5], err)
		return false
	}
	batchEpoch, err := strconv.ParseInt(row[6], 10, 64)
	if err != nil {
		s.err = fmt.Errorf("parse edge batch_epoch %q: %w", row[6], err)
		return false
	}
	distanceKM, err := strconv.ParseFloat(row[8], 64)
	if err != nil {
		s.err = fmt.Errorf("parse edge distance_km %q: %w", row[8], err)
		return false
	}
	expedited, err := strconv.ParseBool(row[9])
	if err != nil {
		s.err = fmt.Errorf("parse edge expedited %q: %w", row[9], err)
		return false
	}
	s.cur = []any{
		sourceKey, sourceKey, row[1], startKey, endKey, row[4],
		quantity, batchEpoch, row[7], distanceKM, expedited, row[10], row[11],
	}
	return true
}

func (s *csvCopySource) Values() ([]any, error) {
	return s.cur, s.err
}

func (s *csvCopySource) Err() error {
	return s.err
}

func (s *csvCopySource) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}

// SeedAGE creates an Apache AGE graph with all 9 vertex labels and 9 edge labels, bulk-loads
// staging tables, inserts vertices and edges with agtype properties (preserving ::numeric for
// unit_cost and freight_cost), creates start_id/end_id indexes, and runs VACUUM ANALYZE.
func SeedAGE(ctx context.Context, dsn, graphName, fixtureDir string) error {
	if strings.TrimSpace(dsn) == "" {
		return errors.New("age postgres dsn is required")
	}
	if strings.TrimSpace(graphName) == "" {
		graphName = DefaultAGEGraphName
	}
	manifest, err := fixture.Verify(fixtureDir)
	if err != nil {
		return fmt.Errorf("verify fixture: %w", err)
	}
	baseDir := fixtureBaseDir(fixtureDir)

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect age postgres: %w", err)
	}
	defer pool.Close()

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire age connection: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS age; LOAD 'age'; SET search_path = ag_catalog, "$user", public;`); err != nil {
		return fmt.Errorf("init age extension: %w", err)
	}

	var graphExists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM ag_catalog.ag_graph WHERE name = $1)`, graphName).Scan(&graphExists); err != nil {
		return fmt.Errorf("check existing age graph %q: %w", graphName, err)
	}
	if graphExists {
		if _, err := conn.Exec(ctx, `SELECT ag_catalog.drop_graph($1, true)`, graphName); err != nil {
			return fmt.Errorf("drop existing age graph %q: %w", graphName, err)
		}
	}
	if _, err := conn.Exec(ctx, `SELECT ag_catalog.create_graph($1)`, graphName); err != nil {
		return fmt.Errorf("create age graph %q: %w", graphName, err)
	}

	var graphOID uint32
	if err := conn.QueryRow(ctx, `SELECT graphid FROM ag_catalog.ag_graph WHERE name = $1`, graphName).Scan(&graphOID); err != nil {
		return fmt.Errorf("lookup age graphoid for %q: %w", graphName, err)
	}

	vLabelIDs := make(map[string]int32, len(manifest.Plan.VertexSpecs))
	for _, spec := range manifest.Plan.VertexSpecs {
		if _, err := conn.Exec(ctx, `SELECT ag_catalog.create_vlabel($1, $2)`, graphName, spec.Label); err != nil {
			return fmt.Errorf("create age vlabel %s: %w", spec.Label, err)
		}
		var labelID int32
		if err := conn.QueryRow(ctx, `SELECT id FROM ag_catalog.ag_label WHERE graph = $1 AND name = $2`, graphOID, spec.Label).Scan(&labelID); err != nil {
			return fmt.Errorf("lookup age vlabel id for %s: %w", spec.Label, err)
		}
		vLabelIDs[spec.Label] = labelID
	}

	eLabelIDs := make(map[string]int32, len(manifest.Plan.EdgeSpecs))
	for _, spec := range manifest.Plan.EdgeSpecs {
		if _, err := conn.Exec(ctx, `SELECT ag_catalog.create_elabel($1, $2)`, graphName, spec.Type); err != nil {
			return fmt.Errorf("create age elabel %s: %w", spec.Type, err)
		}
		var labelID int32
		if err := conn.QueryRow(ctx, `SELECT id FROM ag_catalog.ag_label WHERE graph = $1 AND name = $2`, graphOID, spec.Type).Scan(&labelID); err != nil {
			return fmt.Errorf("lookup age elabel id for %s: %w", spec.Type, err)
		}
		eLabelIDs[spec.Type] = labelID
	}

	if _, err := conn.Exec(ctx, `
CREATE TEMP TABLE _age_vertex_stage (
    source_key bigint NOT NULL,
    props_text text NOT NULL
);
CREATE TEMP TABLE _age_edge_stage (
    source_key bigint NOT NULL,
    start_key bigint NOT NULL,
    end_key bigint NOT NULL,
    props_text text NOT NULL
);`); err != nil {
		return fmt.Errorf("create age staging tables: %w", err)
	}

	for _, spec := range manifest.Plan.VertexSpecs {
		if _, err := conn.Exec(ctx, `TRUNCATE _age_vertex_stage`); err != nil {
			return err
		}
		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "node" || fileEntry.Name != spec.Label || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			src, err := newAGEStagingCopySource(fullPath, true)
			if err != nil {
				return err
			}
			copied, copyErr := conn.Conn().CopyFrom(ctx, pgx.Identifier{"_age_vertex_stage"}, []string{"source_key", "props_text"}, src)
			_ = src.Close()
			if copyErr != nil {
				return fmt.Errorf("copy age vertex shard %s: %w", fileEntry.Path, copyErr)
			}
			if copied != fileEntry.Rows {
				return fmt.Errorf("age vertex shard %s copied %d rows, expected %d", fileEntry.Path, copied, fileEntry.Rows)
			}
		}

		tblIdent := pgx.Identifier{graphName, spec.Label}.Sanitize()
		insertSQL := fmt.Sprintf(`
INSERT INTO %s (id, properties)
SELECT ag_catalog._graphid($1::int4, source_key), props_text::ag_catalog.agtype
FROM _age_vertex_stage
ORDER BY source_key ASC`, tblIdent)
		if _, err := conn.Exec(ctx, insertSQL, vLabelIDs[spec.Label]); err != nil {
			return fmt.Errorf("insert age vertices into %s.%s: %w", graphName, spec.Label, err)
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("VACUUM ANALYZE %s", tblIdent)); err != nil {
			return fmt.Errorf("vacuum analyze age vertex table %s.%s: %w", graphName, spec.Label, err)
		}
	}

	for _, spec := range manifest.Plan.EdgeSpecs {
		if _, err := conn.Exec(ctx, `TRUNCATE _age_edge_stage`); err != nil {
			return err
		}
		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "edge" || fileEntry.Name != spec.Type || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			src, err := newAGEStagingCopySource(fullPath, false)
			if err != nil {
				return err
			}
			copied, copyErr := conn.Conn().CopyFrom(ctx, pgx.Identifier{"_age_edge_stage"}, []string{"source_key", "start_key", "end_key", "props_text"}, src)
			_ = src.Close()
			if copyErr != nil {
				return fmt.Errorf("copy age edge shard %s: %w", fileEntry.Path, copyErr)
			}
			if copied != fileEntry.Rows {
				return fmt.Errorf("age edge shard %s copied %d rows, expected %d", fileEntry.Path, copied, fileEntry.Rows)
			}
		}

		tblIdent := pgx.Identifier{graphName, spec.Type}.Sanitize()
		insertSQL := fmt.Sprintf(`
INSERT INTO %s (id, start_id, end_id, properties)
SELECT ag_catalog._graphid($1::int4, source_key),
       ag_catalog._graphid($2::int4, start_key),
       ag_catalog._graphid($3::int4, end_key),
       props_text::ag_catalog.agtype
FROM _age_edge_stage
ORDER BY source_key ASC`, tblIdent)
		if _, err := conn.Exec(ctx, insertSQL, eLabelIDs[spec.Type], vLabelIDs[spec.Start], vLabelIDs[spec.End]); err != nil {
			return fmt.Errorf("insert age edges into %s.%s: %w", graphName, spec.Type, err)
		}

		startIdx := pgx.Identifier{fmt.Sprintf("idx_%s_start_id", strings.ToLower(spec.Type))}.Sanitize()
		endIdx := pgx.Identifier{fmt.Sprintf("idx_%s_end_id", strings.ToLower(spec.Type))}.Sanitize()
		if _, err := conn.Exec(ctx, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (start_id)", startIdx, tblIdent)); err != nil {
			return fmt.Errorf("create start_id index on %s.%s: %w", graphName, spec.Type, err)
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (end_id)", endIdx, tblIdent)); err != nil {
			return fmt.Errorf("create end_id index on %s.%s: %w", graphName, spec.Type, err)
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("VACUUM ANALYZE %s", tblIdent)); err != nil {
			return fmt.Errorf("vacuum analyze age edge table %s.%s: %w", graphName, spec.Type, err)
		}
	}

	return nil
}

// BuildAGEVertexAgtype formats a vertex CSV row (12 columns) as an Apache AGE agtype literal string.
func BuildAGEVertexAgtype(row []string) (int64, string, error) {
	if len(row) != 12 {
		return 0, "", fmt.Errorf("vertex row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("parse vertex source_key %q: %w", row[0], err)
	}
	active, err := strconv.ParseBool(row[7])
	if err != nil {
		return 0, "", fmt.Errorf("parse vertex active %q: %w", row[7], err)
	}
	tierRank, err := strconv.ParseInt(row[8], 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("parse vertex tier_rank %q: %w", row[8], err)
	}
	globalSeq, err := strconv.ParseInt(row[9], 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("parse vertex global_seq %q: %w", row[9], err)
	}

	var b strings.Builder
	b.Grow(len(row[11]) + 256)
	b.WriteByte('{')
	fmt.Fprintf(&b, `"active": %t`, active)
	fmt.Fprintf(&b, `, "created_at": %s`, jsonQuote(row[4]))
	fmt.Fprintf(&b, `, "description": %s`, jsonQuote(row[11]))
	fmt.Fprintf(&b, `, "external_id": %s`, jsonQuote(row[1]))
	fmt.Fprintf(&b, `, "global_seq": %d`, globalSeq)
	fmt.Fprintf(&b, `, "name": %s`, jsonQuote(row[2]))
	fmt.Fprintf(&b, `, "region": %s`, jsonQuote(row[3]))
	fmt.Fprintf(&b, `, "score": %s`, ensureFloatLiteral(row[6]))
	fmt.Fprintf(&b, `, "source_key": %d`, sourceKey)
	if row[5] != "" {
		fmt.Fprintf(&b, `, "status": %s`, jsonQuote(row[5]))
	}
	fmt.Fprintf(&b, `, "tier_rank": %d`, tierRank)
	fmt.Fprintf(&b, `, "unit_cost": %s::numeric`, row[10])
	b.WriteByte('}')
	return sourceKey, b.String(), nil
}

// BuildAGEEdgeAgtype formats an edge CSV row (12 columns) as an Apache AGE agtype literal string.
func BuildAGEEdgeAgtype(row []string) (int64, int64, int64, string, error) {
	if len(row) != 12 {
		return 0, 0, 0, "", fmt.Errorf("edge row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("parse edge source_key %q: %w", row[0], err)
	}
	startKey, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("parse edge start_key %q: %w", row[2], err)
	}
	endKey, err := strconv.ParseInt(row[3], 10, 64)
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("parse edge end_key %q: %w", row[3], err)
	}
	quantity, err := strconv.ParseInt(row[5], 10, 64)
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("parse edge quantity %q: %w", row[5], err)
	}
	batchEpoch, err := strconv.ParseInt(row[6], 10, 64)
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("parse edge batch_epoch %q: %w", row[6], err)
	}
	expedited, err := strconv.ParseBool(row[9])
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("parse edge expedited %q: %w", row[9], err)
	}

	var b strings.Builder
	b.Grow(len(row[11]) + 256)
	b.WriteByte('{')
	fmt.Fprintf(&b, `"batch_epoch": %d`, batchEpoch)
	fmt.Fprintf(&b, `, "distance_km": %s`, ensureFloatLiteral(row[8]))
	fmt.Fprintf(&b, `, "expedited": %t`, expedited)
	fmt.Fprintf(&b, `, "freight_cost": %s::numeric`, row[10])
	fmt.Fprintf(&b, `, "notes": %s`, jsonQuote(row[11]))
	fmt.Fprintf(&b, `, "occurred_at": %s`, jsonQuote(row[4]))
	fmt.Fprintf(&b, `, "quantity": %d`, quantity)
	fmt.Fprintf(&b, `, "relationship_id": %s`, jsonQuote(row[1]))
	fmt.Fprintf(&b, `, "source_key": %d`, sourceKey)
	fmt.Fprintf(&b, `, "status": %s`, jsonQuote(row[7]))
	b.WriteByte('}')
	return sourceKey, startKey, endKey, b.String(), nil
}

type ageStagingCopySource struct {
	file   *os.File
	reader *csv.Reader
	isNode bool
	cur    []any
	err    error
}

func newAGEStagingCopySource(path string, isNode bool) (*ageStagingCopySource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open shard %s: %w", path, err)
	}
	r := csv.NewReader(f)
	r.ReuseRecord = true
	if _, err := r.Read(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("read header of %s: %w", path, err)
	}
	return &ageStagingCopySource{
		file:   f,
		reader: r,
		isNode: isNode,
	}, nil
}

func (s *ageStagingCopySource) Next() bool {
	row, err := s.reader.Read()
	if err == io.EOF {
		return false
	}
	if err != nil {
		s.err = err
		return false
	}
	if s.isNode {
		sourceKey, agtypeStr, err := BuildAGEVertexAgtype(row)
		if err != nil {
			s.err = err
			return false
		}
		s.cur = []any{sourceKey, agtypeStr}
		return true
	}
	sourceKey, startKey, endKey, agtypeStr, err := BuildAGEEdgeAgtype(row)
	if err != nil {
		s.err = err
		return false
	}
	s.cur = []any{sourceKey, startKey, endKey, agtypeStr}
	return true
}

func (s *ageStagingCopySource) Values() ([]any, error) {
	return s.cur, s.err
}

func (s *ageStagingCopySource) Err() error {
	return s.err
}

func (s *ageStagingCopySource) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}

// SeedNeo4j connects via the Neo4j Bolt driver, creates indexes on :<Label>(source_key) and
// :<Type>(source_key), and streams all vertex and edge shards using UNWIND $rows AS row.
func SeedNeo4j(ctx context.Context, uri, user, pass, database, fixtureDir string, batchSize int) error {
	if strings.TrimSpace(uri) == "" {
		return errors.New("neo4j uri is required")
	}
	if batchSize <= 0 {
		batchSize = DefaultNeo4jBatchSize
	}
	manifest, err := fixture.Verify(fixtureDir)
	if err != nil {
		return fmt.Errorf("verify fixture: %w", err)
	}
	baseDir := fixtureBaseDir(fixtureDir)

	var auth neo4j.AuthToken
	if strings.TrimSpace(user) == "" && strings.TrimSpace(pass) == "" {
		auth = neo4j.NoAuth()
	} else {
		auth = neo4j.BasicAuth(user, pass, "")
	}
	driver, err := neo4j.NewDriver(uri, auth)
	if err != nil {
		return fmt.Errorf("create neo4j driver: %w", err)
	}
	defer func() { _ = driver.Close(ctx) }()

	if err := driver.VerifyConnectivity(ctx); err != nil {
		return fmt.Errorf("verify neo4j connectivity: %w", err)
	}

	session := driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: strings.TrimSpace(database),
		AccessMode:   neo4j.AccessModeWrite,
	})
	defer func() { _ = session.Close(ctx) }()

	// Delete any existing vertices/edges in bounded batches.
	for {
		res, err := session.Run(ctx, `MATCH (n) WITH n LIMIT 10000 DETACH DELETE n RETURN count(*) AS deleted`, nil)
		if err != nil {
			return fmt.Errorf("clear existing neo4j graph: %w", err)
		}
		var deleted int64
		if res.Next(ctx) {
			if v, ok := res.Record().Get("deleted"); ok {
				if n, ok := v.(int64); ok {
					deleted = n
				}
			}
		}
		if err := res.Err(); err != nil {
			return fmt.Errorf("clear existing neo4j graph: %w", err)
		}
		if deleted == 0 {
			break
		}
	}

	for _, spec := range manifest.Plan.VertexSpecs {
		idxCypher := fmt.Sprintf("CREATE INDEX idx_%s_source_key IF NOT EXISTS FOR (n:`%s`) ON (n.source_key)", strings.ToLower(spec.Label), spec.Label)
		if _, err := session.Run(ctx, idxCypher, nil); err != nil {
			return fmt.Errorf("create neo4j vertex index on %s(source_key): %w", spec.Label, err)
		}
	}
	for _, spec := range manifest.Plan.EdgeSpecs {
		idxCypher := fmt.Sprintf("CREATE INDEX idx_%s_source_key IF NOT EXISTS FOR ()-[r:`%s`]-() ON (r.source_key)", strings.ToLower(spec.Type), spec.Type)
		// Neo4j 4.4+ supports relationship property indexes; ignore if unsupported on older editions.
		_, _ = session.Run(ctx, idxCypher, nil)
	}

	for _, spec := range manifest.Plan.VertexSpecs {
		cypher := fmt.Sprintf("UNWIND $rows AS row CREATE (n:`%s`) SET n = row.props", spec.Label)
		rowsBatch := make([]map[string]any, 0, batchSize)
		flush := func() error {
			if len(rowsBatch) == 0 {
				return nil
			}
			res, err := session.Run(ctx, cypher, map[string]any{"rows": rowsBatch})
			if err != nil {
				return fmt.Errorf("insert neo4j vertex batch for %s: %w", spec.Label, err)
			}
			if _, err := res.Consume(ctx); err != nil {
				return fmt.Errorf("consume neo4j vertex batch for %s: %w", spec.Label, err)
			}
			rowsBatch = rowsBatch[:0]
			return nil
		}

		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "node" || fileEntry.Name != spec.Label || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			if err := streamCSVRows(fullPath, func(row []string) error {
				props, err := buildNeo4jVertexProps(row)
				if err != nil {
					return err
				}
				rowsBatch = append(rowsBatch, map[string]any{"props": props})
				if len(rowsBatch) >= batchSize {
					return flush()
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}

	for _, spec := range manifest.Plan.EdgeSpecs {
		cypher := fmt.Sprintf(
			"UNWIND $rows AS row MATCH (a:`%s` {source_key: row.start_key}) MATCH (b:`%s` {source_key: row.end_key}) CREATE (a)-[r:`%s`]->(b) SET r = row.props",
			spec.Start, spec.End, spec.Type,
		)
		rowsBatch := make([]map[string]any, 0, batchSize)
		flush := func() error {
			if len(rowsBatch) == 0 {
				return nil
			}
			res, err := session.Run(ctx, cypher, map[string]any{"rows": rowsBatch})
			if err != nil {
				return fmt.Errorf("insert neo4j edge batch for %s: %w", spec.Type, err)
			}
			if _, err := res.Consume(ctx); err != nil {
				return fmt.Errorf("consume neo4j edge batch for %s: %w", spec.Type, err)
			}
			rowsBatch = rowsBatch[:0]
			return nil
		}

		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "edge" || fileEntry.Name != spec.Type || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			if err := streamCSVRows(fullPath, func(row []string) error {
				startKey, endKey, props, err := buildNeo4jEdgeProps(row)
				if err != nil {
					return err
				}
				rowsBatch = append(rowsBatch, map[string]any{
					"start_key": startKey,
					"end_key":   endKey,
					"props":     props,
				})
				if len(rowsBatch) >= batchSize {
					return flush()
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}

	return nil
}

func buildNeo4jVertexProps(row []string) (map[string]any, error) {
	if len(row) != 12 {
		return nil, fmt.Errorf("vertex row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return nil, err
	}
	score, err := strconv.ParseFloat(row[6], 64)
	if err != nil {
		return nil, err
	}
	active, err := strconv.ParseBool(row[7])
	if err != nil {
		return nil, err
	}
	tierRank, err := strconv.ParseInt(row[8], 10, 64)
	if err != nil {
		return nil, err
	}
	globalSeq, err := strconv.ParseInt(row[9], 10, 64)
	if err != nil {
		return nil, err
	}
	props := map[string]any{
		"source_key":  sourceKey,
		"external_id": row[1],
		"name":        row[2],
		"region":      row[3],
		"created_at":  row[4],
		"score":       score,
		"active":      active,
		"tier_rank":   tierRank,
		"global_seq":  globalSeq,
		"unit_cost":   row[10],
		"description": row[11],
	}
	if row[5] != "" {
		props["status"] = row[5]
	}
	return props, nil
}

func buildNeo4jEdgeProps(row []string) (int64, int64, map[string]any, error) {
	if len(row) != 12 {
		return 0, 0, nil, fmt.Errorf("edge row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return 0, 0, nil, err
	}
	startKey, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil {
		return 0, 0, nil, err
	}
	endKey, err := strconv.ParseInt(row[3], 10, 64)
	if err != nil {
		return 0, 0, nil, err
	}
	quantity, err := strconv.ParseInt(row[5], 10, 64)
	if err != nil {
		return 0, 0, nil, err
	}
	batchEpoch, err := strconv.ParseInt(row[6], 10, 64)
	if err != nil {
		return 0, 0, nil, err
	}
	distanceKM, err := strconv.ParseFloat(row[8], 64)
	if err != nil {
		return 0, 0, nil, err
	}
	expedited, err := strconv.ParseBool(row[9])
	if err != nil {
		return 0, 0, nil, err
	}
	props := map[string]any{
		"source_key":      sourceKey,
		"relationship_id": row[1],
		"occurred_at":     row[4],
		"quantity":        quantity,
		"batch_epoch":     batchEpoch,
		"status":          row[7],
		"distance_km":     distanceKM,
		"expedited":       expedited,
		"freight_cost":    row[10],
		"notes":           row[11],
	}
	return startKey, endKey, props, nil
}

// WriteNeo4jAdminImportScript writes a shell script for high-speed offline neo4j-admin database import
// suitable for P2/P3 scale fixtures.
func WriteNeo4jAdminImportScript(fixtureDir, outScript string) error {
	manifest, err := fixture.Verify(fixtureDir)
	if err != nil {
		return fmt.Errorf("verify fixture: %w", err)
	}
	baseDir, err := filepath.Abs(fixtureBaseDir(fixtureDir))
	if err != nil {
		return err
	}

	var b strings.Builder
	b.WriteString("#!/usr/bin/env bash\n")
	b.WriteString("set -euo pipefail\n\n")
	b.WriteString("DB_NAME=\"${NEO4J_DATABASE:-neo4j}\"\n")
	fmt.Fprintf(&b, "FIXTURE_DIR=${FIXTURE_DIR:-%q}\n\n", baseDir)
	b.WriteString("neo4j-admin database import full \"$DB_NAME\" \\\n")
	b.WriteString("  --overwrite-destination=true \\\n")

	for _, spec := range manifest.Plan.VertexSpecs {
		var shards []string
		for _, f := range manifest.Files {
			if f.Kind == "node" && f.Name == spec.Label && f.Rows > 0 {
				shards = append(shards, fmt.Sprintf("\"$FIXTURE_DIR/%s\"", f.Path))
			}
		}
		if len(shards) > 0 {
			fmt.Fprintf(&b, "  --nodes=%s=%s \\\n", spec.Label, strings.Join(shards, ","))
		}
	}
	for i, spec := range manifest.Plan.EdgeSpecs {
		var shards []string
		for _, f := range manifest.Files {
			if f.Kind == "edge" && f.Name == spec.Type && f.Rows > 0 {
				shards = append(shards, fmt.Sprintf("\"$FIXTURE_DIR/%s\"", f.Path))
			}
		}
		if len(shards) > 0 {
			suffix := " \\\n"
			if i == len(manifest.Plan.EdgeSpecs)-1 {
				suffix = "\n"
			}
			fmt.Fprintf(&b, "  --relationships=%s=%s%s", spec.Type, strings.Join(shards, ","), suffix)
		}
	}

	if err := os.MkdirAll(filepath.Dir(outScript), 0o755); err != nil {
		return err
	}
	return os.WriteFile(outScript, []byte(b.String()), 0o755)
}

// SeedCosmos seeds Azure Cosmos DB in either "nosql" mode (JSON pointer documents) or "gremlin" mode
// (Cosmos DB Gremlin internal vertex/edge document format).
// When key is empty, SeedCosmos authenticates via Entra ID DefaultAzureCredential (for disableLocalAuth=true accounts).
func SeedCosmos(ctx context.Context, endpoint, key, database, container, mode, fixtureDir string, workers int) error {
	if strings.TrimSpace(endpoint) == "" {
		return errors.New("cosmos endpoint is required")
	}
	if strings.TrimSpace(database) == "" {
		return errors.New("cosmos database is required")
	}
	normMode := strings.ToLower(strings.TrimSpace(mode))
	if normMode == "" {
		normMode = "nosql"
	}
	if normMode != "nosql" && normMode != "gremlin" {
		return fmt.Errorf("unsupported cosmos seed mode %q (expected nosql or gremlin)", mode)
	}
	if strings.TrimSpace(container) == "" || container == "graph" {
		if normMode == "gremlin" {
			container = "gremlin_graph"
		} else {
			container = "nosql_graph"
		}
	}
	if workers <= 0 {
		workers = max(128, runtime.GOMAXPROCS(0)*8)
	}

	manifest, err := fixture.ReadManifest(fixtureDir)
	if err != nil {
		return fmt.Errorf("read fixture manifest: %w", err)
	}
	baseDir := fixtureBaseDir(fixtureDir)

	client, err := newCosmosClient(endpoint, key)
	if err != nil {
		return err
	}

	if strings.TrimSpace(key) != "" {
		_, err = client.CreateDatabase(ctx, azcosmos.DatabaseProperties{ID: database}, nil)
		if err != nil && !isCosmosConflict(err) && !isCosmosForbidden(err) {
			return fmt.Errorf("create cosmos database %q: %w", database, err)
		}
		dbClient, err := client.NewDatabase(database)
		if err != nil {
			return fmt.Errorf("open cosmos database %q: %w", database, err)
		}
		_, err = dbClient.CreateContainer(ctx, azcosmos.ContainerProperties{
			ID: container,
			PartitionKeyDefinition: azcosmos.PartitionKeyDefinition{
				Paths: []string{"/partitionKey"},
			},
		}, nil)
		if err != nil && !isCosmosConflict(err) && !isCosmosForbidden(err) {
			return fmt.Errorf("create cosmos container %q: %w", container, err)
		}
	}
	containerClient, err := client.NewContainer(database, container)
	if err != nil {
		return fmt.Errorf("open cosmos container %q: %w", container, err)
	}

	if err := clearCosmosContainer(ctx, containerClient, workers); err != nil {
		return fmt.Errorf("clear cosmos container %q: %w", container, err)
	}

	verticesByLabel := make(map[string]fixture.VertexSpec, len(manifest.Plan.VertexSpecs))
	for _, spec := range manifest.Plan.VertexSpecs {
		verticesByLabel[spec.Label] = spec
	}

	type cosmosBatch struct {
		pk   string
		docs [][]byte
	}
	const maxBatchDocs = 90
	const maxBatchBytes = 1500 * 1024

	workCh := make(chan cosmosBatch, workers*4)
	errCh := make(chan error, 1)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range workCh {
				pk := azcosmos.NewPartitionKeyString(b.pk)
				if err := upsertCosmosBatchWithRetry(ctx, containerClient, pk, b.docs); err != nil {
					select {
					case errCh <- err:
					default:
					}
					cancel()
					return
				}
			}
		}()
	}

	pendingByPK := make(map[string][][]byte, DefaultCosmosPartitionBuckets*2)
	pendingBytesByPK := make(map[string]int, DefaultCosmosPartitionBuckets*2)

	sendBatch := func(pk string, docs [][]byte) error {
		if len(docs) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			select {
			case err := <-errCh:
				return err
			default:
				return ctx.Err()
			}
		case err := <-errCh:
			return err
		case workCh <- cosmosBatch{pk: pk, docs: docs}:
			return nil
		}
	}

	enqueue := func(pk string, body []byte) error {
		cur := pendingByPK[pk]
		curBytes := pendingBytesByPK[pk]
		if len(cur) > 0 && (len(cur) >= maxBatchDocs || curBytes+len(body) > maxBatchBytes) {
			if err := sendBatch(pk, cur); err != nil {
				return err
			}
			cur = nil
			curBytes = 0
		}
		if cur == nil {
			cur = make([][]byte, 0, maxBatchDocs)
		}
		pendingByPK[pk] = append(cur, body)
		pendingBytesByPK[pk] = curBytes + len(body)
		return nil
	}

	flushPending := func() error {
		for pk, docs := range pendingByPK {
			if len(docs) > 0 {
				if err := sendBatch(pk, docs); err != nil {
					return err
				}
			}
			delete(pendingByPK, pk)
			delete(pendingBytesByPK, pk)
		}
		return nil
	}

	for _, spec := range manifest.Plan.VertexSpecs {
		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "node" || fileEntry.Name != spec.Label || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			if err := streamCSVRows(fullPath, func(row []string) error {
				var (
					pk   string
					body []byte
					err  error
				)
				if normMode == "gremlin" {
					pk, body, err = BuildCosmosGremlinVertexDoc(spec.Label, row)
				} else {
					pk, body, err = BuildCosmosNoSQLVertexDoc(spec.Label, row)
				}
				if err != nil {
					return err
				}
				return enqueue(pk, body)
			}); err != nil {
				close(workCh)
				wg.Wait()
				return err
			}
		}
		if err := flushPending(); err != nil {
			close(workCh)
			wg.Wait()
			return err
		}
	}

	for _, spec := range manifest.Plan.EdgeSpecs {
		for _, fileEntry := range manifest.Files {
			if fileEntry.Kind != "edge" || fileEntry.Name != spec.Type || fileEntry.Rows == 0 {
				continue
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fileEntry.Path))
			if err := streamCSVRows(fullPath, func(row []string) error {
				var (
					pk   string
					body []byte
					err  error
				)
				if normMode == "gremlin" {
					pk, body, err = BuildCosmosGremlinEdgeDoc(spec, verticesByLabel, row)
				} else {
					pk, body, err = BuildCosmosNoSQLEdgeDoc(spec.Type, row)
				}
				if err != nil {
					return err
				}
				return enqueue(pk, body)
			}); err != nil {
				close(workCh)
				wg.Wait()
				return err
			}
		}
		if err := flushPending(); err != nil {
			close(workCh)
			wg.Wait()
			return err
		}
	}

	if err := flushPending(); err != nil {
		close(workCh)
		wg.Wait()
		return err
	}
	close(workCh)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

// BuildCosmosNoSQLVertexDoc builds a Cosmos DB NoSQL vertex JSON document and partitionKey.
func BuildCosmosNoSQLVertexDoc(label string, row []string) (string, []byte, error) {
	if len(row) != 12 {
		return "", nil, fmt.Errorf("vertex row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return "", nil, err
	}
	active, err := strconv.ParseBool(row[7])
	if err != nil {
		return "", nil, err
	}
	tierRank, err := strconv.ParseInt(row[8], 10, 64)
	if err != nil {
		return "", nil, err
	}
	globalSeq, err := strconv.ParseInt(row[9], 10, 64)
	if err != nil {
		return "", nil, err
	}

	pk := fmt.Sprintf("%s-%d", label, sourceKey%DefaultCosmosPartitionBuckets)
	doc := map[string]any{
		"id":           fmt.Sprintf("v-%012d", sourceKey),
		"partitionKey": pk,
		"kind":         "node",
		"label":        label,
		"source_key":   sourceKey,
		"external_id":  row[1],
		"name":         row[2],
		"region":       row[3],
		"created_at":   row[4],
		"score":        json.RawMessage(ensureFloatLiteral(row[6])),
		"active":       active,
		"tier_rank":    tierRank,
		"global_seq":   globalSeq,
		"unit_cost":    row[10],
		"description":  row[11],
	}
	if row[5] != "" {
		doc["status"] = row[5]
	}
	raw, err := json.Marshal(doc)
	return pk, raw, err
}

// BuildCosmosNoSQLEdgeDoc builds a Cosmos DB NoSQL edge JSON document and partitionKey.
func BuildCosmosNoSQLEdgeDoc(edgeType string, row []string) (string, []byte, error) {
	if len(row) != 12 {
		return "", nil, fmt.Errorf("edge row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return "", nil, err
	}
	startKey, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil {
		return "", nil, err
	}
	endKey, err := strconv.ParseInt(row[3], 10, 64)
	if err != nil {
		return "", nil, err
	}
	quantity, err := strconv.ParseInt(row[5], 10, 64)
	if err != nil {
		return "", nil, err
	}
	batchEpoch, err := strconv.ParseInt(row[6], 10, 64)
	if err != nil {
		return "", nil, err
	}
	expedited, err := strconv.ParseBool(row[9])
	if err != nil {
		return "", nil, err
	}

	pk := fmt.Sprintf("%s-%d", edgeType, sourceKey%DefaultCosmosPartitionBuckets)
	doc := map[string]any{
		"id":              fmt.Sprintf("e-%015d", sourceKey),
		"partitionKey":    pk,
		"kind":            "edge",
		"label":           edgeType,
		"from":            fmt.Sprintf("v-%012d", startKey),
		"to":              fmt.Sprintf("v-%012d", endKey),
		"source_key":      sourceKey,
		"relationship_id": row[1],
		"occurred_at":     row[4],
		"quantity":        quantity,
		"batch_epoch":     batchEpoch,
		"status":          row[7],
		"distance_km":     json.RawMessage(ensureFloatLiteral(row[8])),
		"expedited":       expedited,
		"freight_cost":    row[10],
		"notes":           row[11],
	}
	raw, err := json.Marshal(doc)
	return pk, raw, err
}

// BuildCosmosGremlinVertexDoc builds a Cosmos DB Gremlin internal vertex document and partitionKey.
func BuildCosmosGremlinVertexDoc(label string, row []string) (string, []byte, error) {
	if len(row) != 12 {
		return "", nil, fmt.Errorf("vertex row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return "", nil, err
	}
	active, err := strconv.ParseBool(row[7])
	if err != nil {
		return "", nil, err
	}
	tierRank, err := strconv.ParseInt(row[8], 10, 64)
	if err != nil {
		return "", nil, err
	}
	globalSeq, err := strconv.ParseInt(row[9], 10, 64)
	if err != nil {
		return "", nil, err
	}

	vp := func(prop string, val any) []map[string]any {
		return []map[string]any{
			{
				"id":     fmt.Sprintf("vp-%d-%s", sourceKey, prop),
				"_value": val,
			},
		}
	}

	pk := fmt.Sprintf("%s-%d", label, sourceKey%DefaultCosmosPartitionBuckets)
	doc := map[string]any{
		"id":           fmt.Sprintf("v-%012d", sourceKey),
		"label":        label,
		"partitionKey": pk,
		"source_key":   vp("source_key", sourceKey),
		"external_id":  vp("external_id", row[1]),
		"name":         vp("name", row[2]),
		"region":       vp("region", row[3]),
		"created_at":   vp("created_at", row[4]),
		"score":        vp("score", json.RawMessage(ensureFloatLiteral(row[6]))),
		"active":       vp("active", active),
		"tier_rank":    vp("tier_rank", tierRank),
		"global_seq":   vp("global_seq", globalSeq),
		"unit_cost":    vp("unit_cost", row[10]),
		"description":  vp("description", row[11]),
	}
	if row[5] != "" {
		doc["status"] = vp("status", row[5])
	}
	raw, err := json.Marshal(doc)
	return pk, raw, err
}

// BuildCosmosGremlinEdgeDoc builds a Cosmos DB Gremlin internal edge document and partitionKey.
func BuildCosmosGremlinEdgeDoc(spec fixture.EdgeSpec, vertices map[string]fixture.VertexSpec, row []string) (string, []byte, error) {
	_ = vertices
	if len(row) != 12 {
		return "", nil, fmt.Errorf("edge row has %d columns, expected 12", len(row))
	}
	sourceKey, err := strconv.ParseInt(row[0], 10, 64)
	if err != nil {
		return "", nil, err
	}
	startKey, err := strconv.ParseInt(row[2], 10, 64)
	if err != nil {
		return "", nil, err
	}
	endKey, err := strconv.ParseInt(row[3], 10, 64)
	if err != nil {
		return "", nil, err
	}
	quantity, err := strconv.ParseInt(row[5], 10, 64)
	if err != nil {
		return "", nil, err
	}
	batchEpoch, err := strconv.ParseInt(row[6], 10, 64)
	if err != nil {
		return "", nil, err
	}
	expedited, err := strconv.ParseBool(row[9])
	if err != nil {
		return "", nil, err
	}

	pk := fmt.Sprintf("%s-%d", spec.Start, startKey%DefaultCosmosPartitionBuckets)
	sinkPK := fmt.Sprintf("%s-%d", spec.End, endKey%DefaultCosmosPartitionBuckets)
	doc := map[string]any{
		"id":              fmt.Sprintf("e-%015d", sourceKey),
		"label":           spec.Type,
		"_isEdge":         true,
		"_vertexId":       fmt.Sprintf("v-%012d", startKey),
		"_vertexLabel":    spec.Start,
		"_sink":           fmt.Sprintf("v-%012d", endKey),
		"_sinkLabel":      spec.End,
		"_sinkPartition":  sinkPK,
		"partitionKey":    pk,
		"source_key":      sourceKey,
		"relationship_id": row[1],
		"occurred_at":     row[4],
		"quantity":        quantity,
		"batch_epoch":     batchEpoch,
		"status":          row[7],
		"distance_km":     json.RawMessage(ensureFloatLiteral(row[8])),
		"expedited":       expedited,
		"freight_cost":    row[10],
		"notes":           row[11],
	}
	raw, err := json.Marshal(doc)
	return pk, raw, err
}

func fixtureBaseDir(dirOrManifestPath string) string {
	info, err := os.Stat(dirOrManifestPath)
	if err == nil && !info.IsDir() {
		return filepath.Dir(dirOrManifestPath)
	}
	return dirOrManifestPath
}

func streamCSVRows(path string, fn func([]string) error) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open shard %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	r := csv.NewReader(f)
	r.ReuseRecord = true
	if _, err := r.Read(); err != nil {
		return fmt.Errorf("read header of %s: %w", path, err)
	}
	for {
		row, err := r.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read row from %s: %w", path, err)
		}
		if err := fn(row); err != nil {
			return err
		}
	}
}

func jsonQuote(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}

func ensureFloatLiteral(s string) string {
	if strings.ContainsAny(s, ".eE") {
		return s
	}
	return s + ".0"
}

func newCosmosClient(endpoint, key string) (*azcosmos.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 512
	tr.MaxIdleConnsPerHost = 512
	tr.MaxConnsPerHost = 0
	if isLocalCosmosEmulator(endpoint) {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // local Cosmos emulator uses self-signed cert
	}
	httpClient := &http.Client{Transport: tr}
	clientOpts := &azcosmos.ClientOptions{
		ClientOptions: policy.ClientOptions{
			Transport: httpClient,
			Retry: policy.RetryOptions{
				MaxRetries:    10,
				RetryDelay:    200 * time.Millisecond,
				MaxRetryDelay: 10 * time.Second,
			},
		},
	}
	if strings.TrimSpace(key) != "" {
		cred, err := azcosmos.NewKeyCredential(strings.TrimSpace(key))
		if err != nil {
			return nil, fmt.Errorf("cosmos key credential: %w", err)
		}
		return azcosmos.NewClientWithKey(endpoint, cred, clientOpts)
	}
	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("cosmos default azure credential: %w", err)
	}
	return azcosmos.NewClient(endpoint, cred, clientOpts)
}

func upsertCosmosBatchWithRetry(ctx context.Context, c *azcosmos.ContainerClient, pk azcosmos.PartitionKey, docs [][]byte) error {
	if len(docs) == 0 {
		return nil
	}
	if len(docs) == 1 {
		return upsertCosmosWithRetry(ctx, c, pk, docs[0])
	}
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		batch := c.NewTransactionalBatch(pk)
		for _, doc := range docs {
			batch.UpsertItem(doc, nil)
		}
		resp, err := c.ExecuteTransactionalBatch(ctx, batch, nil)
		if err == nil && resp.Success {
			return nil
		}
		throttled := isCosmosTooManyRequests(err)
		if err == nil && !resp.Success {
			for _, op := range resp.OperationResults {
				if op.StatusCode == http.StatusTooManyRequests {
					throttled = true
					break
				}
			}
			if !throttled {
				// Fall back to individual upserts if batch rejected for a non-429 reason (e.g. payload size).
				for _, doc := range docs {
					if uErr := upsertCosmosWithRetry(ctx, c, pk, doc); uErr != nil {
						return uErr
					}
				}
				return nil
			}
		}
		if err != nil && !throttled {
			for _, doc := range docs {
				if uErr := upsertCosmosWithRetry(ctx, c, pk, doc); uErr != nil {
					return uErr
				}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			if backoff < 3*time.Second {
				backoff *= 2
			}
		}
	}
	for _, doc := range docs {
		if err := upsertCosmosWithRetry(ctx, c, pk, doc); err != nil {
			return err
		}
	}
	return nil
}

func upsertCosmosWithRetry(ctx context.Context, c *azcosmos.ContainerClient, pk azcosmos.PartitionKey, body []byte) error {
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		_, err := c.UpsertItem(ctx, pk, body, nil)
		if err == nil {
			return nil
		}
		if !isCosmosTooManyRequests(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			if backoff < 3*time.Second {
				backoff *= 2
			}
		}
	}
	_, err := c.UpsertItem(ctx, pk, body, nil)
	return err
}

func deleteCosmosBatchWithRetry(ctx context.Context, c *azcosmos.ContainerClient, pk azcosmos.PartitionKey, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < 6; attempt++ {
		batch := c.NewTransactionalBatch(pk)
		for _, id := range ids {
			batch.DeleteItem(id, nil)
		}
		resp, err := c.ExecuteTransactionalBatch(ctx, batch, nil)
		if err == nil && resp.Success {
			return nil
		}
		throttled := isCosmosTooManyRequests(err)
		if err == nil && !resp.Success {
			for _, op := range resp.OperationResults {
				if op.StatusCode == http.StatusTooManyRequests {
					throttled = true
					break
				}
			}
		}
		if !throttled {
			for _, id := range ids {
				if _, dErr := c.DeleteItem(ctx, pk, id, nil); dErr != nil && !isCosmosNotFound(dErr) {
					return dErr
				}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			if backoff < 3*time.Second {
				backoff *= 2
			}
		}
	}
	for _, id := range ids {
		if _, dErr := c.DeleteItem(ctx, pk, id, nil); dErr != nil && !isCosmosNotFound(dErr) {
			return dErr
		}
	}
	return nil
}

func clearCosmosContainer(ctx context.Context, c *azcosmos.ContainerClient, workers int) error {
	type idPK struct {
		ID           string `json:"id"`
		PartitionKey string `json:"partitionKey"`
	}
	type delBatch struct {
		pk  string
		ids []string
	}
	const maxDelBatch = 90
	delCh := make(chan delBatch, workers*4)
	errCh := make(chan error, 1)
	delCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range delCh {
				pk := azcosmos.NewPartitionKeyString(b.pk)
				if err := deleteCosmosBatchWithRetry(delCtx, c, pk, b.ids); err != nil {
					select {
					case errCh <- err:
					default:
					}
					cancel()
					return
				}
			}
		}()
	}

	pending := make(map[string][]string, 256)
	sendDel := func(pk string, ids []string) error {
		select {
		case <-delCtx.Done():
			return delCtx.Err()
		case delCh <- delBatch{pk: pk, ids: ids}:
			return nil
		}
	}

	pager := c.NewQueryItemsPager("SELECT c.id, c.partitionKey FROM c", azcosmos.NewPartitionKey(), &azcosmos.QueryOptions{
		PageSizeHint: 1000,
	})
	var pagerErr error
	for pager.More() {
		page, err := pager.NextPage(delCtx)
		if err != nil {
			pagerErr = err
			break
		}
		for _, raw := range page.Items {
			var doc idPK
			if err := json.Unmarshal(raw, &doc); err != nil {
				pagerErr = err
				break
			}
			ids := append(pending[doc.PartitionKey], doc.ID)
			if len(ids) >= maxDelBatch {
				if err := sendDel(doc.PartitionKey, ids); err != nil {
					pagerErr = err
					break
				}
				delete(pending, doc.PartitionKey)
			} else {
				pending[doc.PartitionKey] = ids
			}
		}
		if pagerErr != nil {
			break
		}
	}
	if pagerErr == nil {
		for pk, ids := range pending {
			if len(ids) > 0 {
				if err := sendDel(pk, ids); err != nil {
					pagerErr = err
					break
				}
			}
		}
	}
	close(delCh)
	wg.Wait()

	select {
	case err := <-errCh:
		return err
	default:
		return pagerErr
	}
}

func isLocalCosmosEmulator(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func isCosmosConflict(err error) bool {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusConflict
	}
	return false
}

func isCosmosForbidden(err error) bool {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusForbidden
	}
	return false
}

func isCosmosNotFound(err error) bool {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusNotFound
	}
	return false
}

func isCosmosTooManyRequests(err error) bool {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusTooManyRequests || respErr.StatusCode == http.StatusServiceUnavailable
	}
	return false
}
