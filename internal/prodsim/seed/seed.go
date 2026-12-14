// SPDX-License-Identifier: MIT

package seed

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	"syscall"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
	"golang.org/x/sync/errgroup"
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

func loadOrVerifyManifest(fixtureDir string) (fixture.Manifest, error) {
	m, err := fixture.ReadManifest(fixtureDir)
	if err == nil && m.Plan.VertexTotal >= 1_000_000 {
		return m, nil
	}
	return fixture.Verify(fixtureDir)
}

func withSeedLock(lockPath string, fn func() error) error {
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err == nil {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX)
		defer func() {
			_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
			_ = lockFile.Close()
		}()
	}
	return fn()
}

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
	manifest, err := loadOrVerifyManifest(fixtureDir)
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
	alreadySeeded := true
	for _, spec := range manifest.Plan.VertexSpecs {
		tblIdent := pgx.Identifier{schemaName, spec.Label}.Sanitize()
		var cnt int64
		if err := pool.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", tblIdent)).Scan(&cnt); err != nil || cnt != spec.Count {
			alreadySeeded = false
			break
		}
	}
	if alreadySeeded {
		for _, spec := range manifest.Plan.EdgeSpecs {
			tblIdent := pgx.Identifier{schemaName, spec.Type}.Sanitize()
			var cnt int64
			if err := pool.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", tblIdent)).Scan(&cnt); err != nil || cnt != spec.Count {
				alreadySeeded = false
				break
			}
		}
	}
	if alreadySeeded {
		return nil
	}

	if _, err := pool.Exec(ctx, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE; CREATE SCHEMA %s;", schemaIdent, schemaIdent)); err != nil {
		return fmt.Errorf("recreate schema %s: %w", schemaName, err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire postgres seed conn: %w", err)
	}
	defer conn.Release()

	_, _ = conn.Exec(ctx, `SET maintenance_work_mem = '4GB'; SET work_mem = '512MB'; SET synchronous_commit = off; SET jit = off;`)

	vertexColumns := []string{
		"id", "source_key", "external_id", "name", "region", "created_at",
		"status", "score", "active", "tier_rank", "global_seq", "unit_cost", "description",
	}
	for _, spec := range manifest.Plan.VertexSpecs {
		tblIdent := pgx.Identifier{schemaName, spec.Label}.Sanitize()
		ddl := fmt.Sprintf(`
CREATE UNLOGGED TABLE %s (
    id bigint NOT NULL,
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
		if _, err := conn.Exec(ctx, ddl); err != nil {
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
			copied, copyErr := conn.Conn().CopyFrom(ctx, pgx.Identifier{schemaName, spec.Label}, vertexColumns, src)
			_ = src.Close()
			if copyErr != nil {
				return fmt.Errorf("copy vertex shard %s: %w", fileEntry.Path, copyErr)
			}
			if copied != fileEntry.Rows {
				return fmt.Errorf("vertex shard %s copied %d rows, expected %d", fileEntry.Path, copied, fileEntry.Rows)
			}
		}

		if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PRIMARY KEY (id); ANALYZE %s;", tblIdent, tblIdent)); err != nil {
			return fmt.Errorf("add pk and analyze %s.%s: %w", schemaName, spec.Label, err)
		}
	}

	edgeColumns := []string{
		"id", "source_key", "relationship_id", "start_key", "end_key", "occurred_at",
		"quantity", "batch_epoch", "status", "distance_km", "expedited", "freight_cost", "notes",
	}
	for _, spec := range manifest.Plan.EdgeSpecs {
		tblIdent := pgx.Identifier{schemaName, spec.Type}.Sanitize()
		ddl := fmt.Sprintf(`
CREATE UNLOGGED TABLE %s (
    id bigint NOT NULL,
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
		if _, err := conn.Exec(ctx, ddl); err != nil {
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
			copied, copyErr := conn.Conn().CopyFrom(ctx, pgx.Identifier{schemaName, spec.Type}, edgeColumns, src)
			_ = src.Close()
			if copyErr != nil {
				return fmt.Errorf("copy edge shard %s: %w", fileEntry.Path, copyErr)
			}
			if copied != fileEntry.Rows {
				return fmt.Errorf("edge shard %s copied %d rows, expected %d", fileEntry.Path, copied, fileEntry.Rows)
			}
		}

		if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PRIMARY KEY (id); ANALYZE %s;", tblIdent, tblIdent)); err != nil {
			return fmt.Errorf("add pk and analyze %s.%s: %w", schemaName, spec.Type, err)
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
	manifest, err := loadOrVerifyManifest(fixtureDir)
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

	if manifest.Plan.VertexTotal >= 1_000_000 && os.Getenv("PRODSIM_FORCE_SEED") != "1" {
		alreadySeeded := true
		for _, spec := range manifest.Plan.VertexSpecs {
			tblIdent := pgx.Identifier{graphName, spec.Label}.Sanitize()
			var cnt int64
			if err := conn.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", tblIdent)).Scan(&cnt); err != nil || cnt != spec.Count {
				alreadySeeded = false
				break
			}
		}
		if alreadySeeded {
			for _, spec := range manifest.Plan.EdgeSpecs {
				tblIdent := pgx.Identifier{graphName, spec.Type}.Sanitize()
				var cnt int64
				if err := conn.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", tblIdent)).Scan(&cnt); err != nil || cnt != spec.Count {
					alreadySeeded = false
					break
				}
			}
		}
		if alreadySeeded {
			return nil
		}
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

	_, _ = conn.Exec(ctx, `SET maintenance_work_mem = '4GB'; SET work_mem = '512MB'; SET synchronous_commit = off; SET jit = off;`)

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
		pkeyIdent := pgx.Identifier{spec.Label + "_pkey"}.Sanitize()
		_, _ = conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s", tblIdent, pkeyIdent))
		insertSQL := fmt.Sprintf(`
INSERT INTO %s (id, properties)
SELECT ag_catalog._graphid($1::int4, source_key), props_text::ag_catalog.agtype
FROM _age_vertex_stage`, tblIdent)
		if _, err := conn.Exec(ctx, insertSQL, vLabelIDs[spec.Label]); err != nil {
			return fmt.Errorf("insert age vertices into %s.%s: %w", graphName, spec.Label, err)
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PRIMARY KEY (id); ANALYZE %s;", tblIdent, tblIdent)); err != nil {
			return fmt.Errorf("add pk and analyze age vertex table %s.%s: %w", graphName, spec.Label, err)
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
		builtinStartIdx := pgx.Identifier{graphName, spec.Type + "_start_id_idx"}.Sanitize()
		builtinEndIdx := pgx.Identifier{graphName, spec.Type + "_end_id_idx"}.Sanitize()
		pkeyIdent := pgx.Identifier{spec.Type + "_pkey"}.Sanitize()
		_, _ = conn.Exec(ctx, fmt.Sprintf("DROP INDEX IF EXISTS %s, %s; ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s;", builtinStartIdx, builtinEndIdx, tblIdent, pkeyIdent))

		insertSQL := fmt.Sprintf(`
INSERT INTO %s (id, start_id, end_id, properties)
SELECT ag_catalog._graphid($1::int4, source_key),
       ag_catalog._graphid($2::int4, start_key),
       ag_catalog._graphid($3::int4, end_key),
       props_text::ag_catalog.agtype
FROM _age_edge_stage`, tblIdent)
		if _, err := conn.Exec(ctx, insertSQL, eLabelIDs[spec.Type], vLabelIDs[spec.Start], vLabelIDs[spec.End]); err != nil {
			return fmt.Errorf("insert age edges into %s.%s: %w", graphName, spec.Type, err)
		}

		if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PRIMARY KEY (id); ANALYZE %s;", tblIdent, tblIdent)); err != nil {
			return fmt.Errorf("add pk and analyze age edge table %s.%s: %w", graphName, spec.Type, err)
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
	manifest, err := loadOrVerifyManifest(fixtureDir)
	if err != nil {
		return fmt.Errorf("verify fixture: %w", err)
	}
	baseDir := fixtureBaseDir(fixtureDir)
	lockSum := sha256.Sum256([]byte(uri + "|" + strings.TrimSpace(database)))
	lockPath := filepath.Join(baseDir, fmt.Sprintf(".seed-neo4j-%x.lock", lockSum[:8]))

	return withSeedLock(lockPath, func() error {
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

		dbName := strings.TrimSpace(database)
		session := driver.NewSession(ctx, neo4j.SessionConfig{
			DatabaseName: dbName,
			AccessMode:   neo4j.AccessModeWrite,
		})
		defer func() { _ = session.Close(ctx) }()

		if manifest.Plan.VertexTotal >= 1_000_000 && os.Getenv("PRODSIM_FORCE_SEED") != "1" {
			var vCnt, eCnt int64
			if res, err := session.Run(ctx, `MATCH (n) RETURN count(n) AS c`, nil); err == nil && res.Next(ctx) {
				if v, ok := res.Record().Get("c"); ok {
					vCnt, _ = v.(int64)
				}
			}
			if vCnt == manifest.Plan.VertexTotal {
				if res, err := session.Run(ctx, `MATCH ()-[r]->() RETURN count(r) AS c`, nil); err == nil && res.Next(ctx) {
					if v, ok := res.Record().Get("c"); ok {
						eCnt, _ = v.(int64)
					}
				}
			}
			if vCnt == manifest.Plan.VertexTotal && eCnt == manifest.Plan.EdgeTotal {
				for _, spec := range manifest.Plan.VertexSpecs {
					idxCypher := fmt.Sprintf("CREATE INDEX idx_%s_source_key IF NOT EXISTS FOR (n:`%s`) ON (n.source_key)", strings.ToLower(spec.Label), spec.Label)
					if res, err := session.Run(ctx, idxCypher, nil); err == nil {
						_, _ = res.Consume(ctx)
					}
				}
				for _, spec := range manifest.Plan.EdgeSpecs {
					idxCypher := fmt.Sprintf("CREATE INDEX idx_%s_source_key IF NOT EXISTS FOR ()-[r:`%s`]-() ON (r.source_key)", strings.ToLower(spec.Type), spec.Type)
					if res, err := session.Run(ctx, idxCypher, nil); err == nil {
						_, _ = res.Consume(ctx)
					}
				}
				if res, err := session.Run(ctx, "CALL db.awaitIndexes(600)", nil); err == nil {
					_, _ = res.Consume(ctx)
				}
				return nil
			}
		}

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

	// Drop any pre-existing source_key indexes before bulk vertex/edge load so inserts don't pay synchronous index maintenance.
	for _, spec := range manifest.Plan.VertexSpecs {
		dropCypher := fmt.Sprintf("DROP INDEX idx_%s_source_key IF EXISTS", strings.ToLower(spec.Label))
		if res, err := session.Run(ctx, dropCypher, nil); err == nil {
			_, _ = res.Consume(ctx)
		}
	}
	for _, spec := range manifest.Plan.EdgeSpecs {
		dropCypher := fmt.Sprintf("DROP INDEX idx_%s_source_key IF EXISTS", strings.ToLower(spec.Type))
		if res, err := session.Run(ctx, dropCypher, nil); err == nil {
			_, _ = res.Consume(ctx)
		}
	}

	runCypherWithRetry := func(sess neo4j.SessionWithContext, cypher string, params map[string]any) error {
		var lastErr error
		for attempt := 0; attempt < 6; attempt++ {
			res, err := sess.Run(ctx, cypher, params)
			if err == nil {
				_, err = res.Consume(ctx)
			}
			if err == nil {
				return nil
			}
			lastErr = err
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(100*(attempt+1)) * time.Millisecond):
			}
		}
		return lastErr
	}

	// Load vertices in parallel across labels (no indexes exist yet, so zero index lock contention).
	vGroup, vCtx := errgroup.WithContext(ctx)
	vGroup.SetLimit(4)
	for _, spec := range manifest.Plan.VertexSpecs {
		spec := spec
		vGroup.Go(func() error {
			vSess := driver.NewSession(vCtx, neo4j.SessionConfig{
				DatabaseName: dbName,
				AccessMode:   neo4j.AccessModeWrite,
			})
			defer func() { _ = vSess.Close(vCtx) }()

			cypher := fmt.Sprintf("UNWIND $rows AS row CREATE (n:`%s`) SET n = row.props", spec.Label)
			rowsBatch := make([]map[string]any, 0, batchSize)
			flush := func() error {
				if len(rowsBatch) == 0 {
					return nil
				}
				if err := runCypherWithRetry(vSess, cypher, map[string]any{"rows": rowsBatch}); err != nil {
					return fmt.Errorf("insert neo4j vertex batch for %s: %w", spec.Label, err)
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
			return flush()
		})
	}
	if err := vGroup.Wait(); err != nil {
		return err
	}

	// Build vertex source_key indexes now that all vertices are loaded, and wait for them to come online before edge loading.
	for _, spec := range manifest.Plan.VertexSpecs {
		idxCypher := fmt.Sprintf("CREATE INDEX idx_%s_source_key IF NOT EXISTS FOR (n:`%s`) ON (n.source_key)", strings.ToLower(spec.Label), spec.Label)
		res, err := session.Run(ctx, idxCypher, nil)
		if err != nil {
			return fmt.Errorf("create neo4j vertex index on %s(source_key): %w", spec.Label, err)
		}
		_, _ = res.Consume(ctx)
	}
	if res, err := session.Run(ctx, "CALL db.awaitIndexes(600)", nil); err == nil {
		_, _ = res.Consume(ctx)
	}

	// Group edge specs into vertex-label-disjoint waves so concurrent edge types never lock the same vertex label.
	var edgeWaves [][]fixture.EdgeSpec
	remaining := make([]fixture.EdgeSpec, len(manifest.Plan.EdgeSpecs))
	copy(remaining, manifest.Plan.EdgeSpecs)
	for len(remaining) > 0 {
		usedLabels := make(map[string]bool)
		var wave []fixture.EdgeSpec
		var nextRemaining []fixture.EdgeSpec
		for _, spec := range remaining {
			if !usedLabels[spec.Start] && !usedLabels[spec.End] {
				usedLabels[spec.Start] = true
				usedLabels[spec.End] = true
				wave = append(wave, spec)
			} else {
				nextRemaining = append(nextRemaining, spec)
			}
		}
		edgeWaves = append(edgeWaves, wave)
		remaining = nextRemaining
	}

	for _, wave := range edgeWaves {
		eGroup, eCtx := errgroup.WithContext(ctx)
		for _, spec := range wave {
			spec := spec
			eGroup.Go(func() error {
				eSess := driver.NewSession(eCtx, neo4j.SessionConfig{
					DatabaseName: dbName,
					AccessMode:   neo4j.AccessModeWrite,
				})
				defer func() { _ = eSess.Close(eCtx) }()

				cypher := fmt.Sprintf(
					"UNWIND $rows AS row MATCH (a:`%s` {source_key: row.start_key}) MATCH (b:`%s` {source_key: row.end_key}) CREATE (a)-[r:`%s`]->(b) SET r = row.props",
					spec.Start, spec.End, spec.Type,
				)
				rowsBatch := make([]map[string]any, 0, batchSize)
				flush := func() error {
					if len(rowsBatch) == 0 {
						return nil
					}
					if err := runCypherWithRetry(eSess, cypher, map[string]any{"rows": rowsBatch}); err != nil {
						return fmt.Errorf("insert neo4j edge batch for %s: %w", spec.Type, err)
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
				return flush()
			})
		}
		if err := eGroup.Wait(); err != nil {
			return err
		}
	}

	// Build relationship source_key indexes after all edges are loaded and wait for them to come online.
	for _, spec := range manifest.Plan.EdgeSpecs {
		idxCypher := fmt.Sprintf("CREATE INDEX idx_%s_source_key IF NOT EXISTS FOR ()-[r:`%s`]-() ON (r.source_key)", strings.ToLower(spec.Type), spec.Type)
		if res, err := session.Run(ctx, idxCypher, nil); err == nil {
			_, _ = res.Consume(ctx)
		}
	}
	if res, err := session.Run(ctx, "CALL db.awaitIndexes(600)", nil); err == nil {
		_, _ = res.Consume(ctx)
	}

	return nil
	})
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
	lockPath := filepath.Join(baseDir, fmt.Sprintf(".seed-cosmos-%s-%s.lock", database, container))
	markerPath := filepath.Join(baseDir, fmt.Sprintf(".seeded-cosmos-%s-%s-%s", database, container, manifest.RootSHA256))

	return withSeedLock(lockPath, func() error {
		if manifest.Plan.VertexTotal >= 1_000_000 && os.Getenv("PRODSIM_FORCE_COSMOS_CLEAR") != "1" {
			if _, statErr := os.Stat(markerPath); statErr == nil {
				return nil
			}
		}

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

	if manifest.Plan.VertexTotal < 1000000 || os.Getenv("PRODSIM_FORCE_COSMOS_CLEAR") == "1" {
		if err := clearCosmosContainer(ctx, containerClient, workers); err != nil {
			return fmt.Errorf("clear cosmos container %q: %w", container, err)
		}
	}

	verticesByLabel := make(map[string]fixture.VertexSpec, len(manifest.Plan.VertexSpecs))
	for _, spec := range manifest.Plan.VertexSpecs {
		verticesByLabel[spec.Label] = spec
	}
	edgesByType := make(map[string]fixture.EdgeSpec, len(manifest.Plan.EdgeSpecs))
	for _, spec := range manifest.Plan.EdgeSpecs {
		edgesByType[spec.Type] = spec
	}

	type cosmosBatch struct {
		pk   string
		docs [][]byte
	}
	const maxBatchDocs = 90
	const maxBatchBytes = 1500 * 1024

	workCh := make(chan cosmosBatch, workers*4)
	var firstWorkerErr error
	var workerErrOnce sync.Once
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	recordWorkerErr := func(err error) {
		if err == nil {
			return
		}
		workerErrOnce.Do(func() {
			firstWorkerErr = err
			cancel()
		})
	}

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range workCh {
				pk := azcosmos.NewPartitionKeyString(b.pk)
				if err := upsertCosmosBatchWithRetry(ctx, containerClient, pk, b.docs); err != nil {
					recordWorkerErr(err)
					return
				}
			}
		}()
	}

	sendBatch := func(pk string, docs [][]byte) error {
		if len(docs) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			if firstWorkerErr != nil {
				return firstWorkerErr
			}
			return ctx.Err()
		case workCh <- cosmosBatch{pk: pk, docs: docs}:
			return nil
		}
	}

	prodGroup, prodCtx := errgroup.WithContext(ctx)
	prodGroup.SetLimit(max(8, runtime.GOMAXPROCS(0)))
	for _, fileEntry := range manifest.Files {
		if fileEntry.Rows == 0 {
			continue
		}
		fe := fileEntry
		prodGroup.Go(func() error {
			localPendingByPK := make(map[string][][]byte, DefaultCosmosPartitionBuckets)
			localBytesByPK := make(map[string]int, DefaultCosmosPartitionBuckets)
			enqueueLocal := func(pk string, body []byte) error {
				cur := localPendingByPK[pk]
				curBytes := localBytesByPK[pk]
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
				localPendingByPK[pk] = append(cur, body)
				localBytesByPK[pk] = curBytes + len(body)
				return nil
			}
			fullPath := filepath.Join(baseDir, filepath.FromSlash(fe.Path))
			var edgeSpec fixture.EdgeSpec
			if fe.Kind == "edge" {
				var ok bool
				edgeSpec, ok = edgesByType[fe.Name]
				if !ok {
					return fmt.Errorf("unknown edge type %q in manifest", fe.Name)
				}
			}
			if err := streamCSVRows(fullPath, func(row []string) error {
				if err := prodCtx.Err(); err != nil {
					return err
				}
				var (
					pk   string
					body []byte
					err  error
				)
				if fe.Kind == "node" {
					if normMode == "gremlin" {
						pk, body, err = BuildCosmosGremlinVertexDoc(fe.Name, row)
					} else {
						pk, body, err = BuildCosmosNoSQLVertexDoc(fe.Name, row)
					}
				} else {
					if normMode == "gremlin" {
						pk, body, err = BuildCosmosGremlinEdgeDoc(edgeSpec, verticesByLabel, row)
					} else {
						pk, body, err = BuildCosmosNoSQLEdgeDoc(fe.Name, row)
					}
				}
				if err != nil {
					return err
				}
				return enqueueLocal(pk, body)
			}); err != nil {
				return err
			}
			for pk, docs := range localPendingByPK {
				if len(docs) > 0 {
					if err := sendBatch(pk, docs); err != nil {
						return err
					}
				}
			}
			return nil
		})
	}

	prodErr := prodGroup.Wait()
	close(workCh)
	wg.Wait()
	if firstWorkerErr != nil {
		return firstWorkerErr
	}
	if prodErr != nil {
		return prodErr
	}
	if manifest.Plan.VertexTotal >= 1_000_000 {
		_ = os.WriteFile(markerPath, []byte(time.Now().UTC().Format(time.RFC3339)+"\n"), 0o644)
	}
	return nil
	})
}

func appendPaddedInt(dst []byte, prefix string, v int64, width int) []byte {
	dst = append(dst, prefix...)
	var tmp [24]byte
	s := strconv.AppendInt(tmp[:0], v, 10)
	for i := len(s); i < width; i++ {
		dst = append(dst, '0')
	}
	return append(dst, s...)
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

	var pkBuf [64]byte
	pkBytes := append(pkBuf[:0], label...)
	pkBytes = append(pkBytes, '-')
	pkBytes = strconv.AppendInt(pkBytes, sourceKey%DefaultCosmosPartitionBuckets, 10)
	pk := string(pkBytes)

	buf := make([]byte, 0, 384)
	buf = append(buf, `{"id":"`...)
	buf = appendPaddedInt(buf, "v-", sourceKey, 12)
	buf = append(buf, `","partitionKey":`...)
	buf = strconv.AppendQuote(buf, pk)
	buf = append(buf, `,"kind":"node","label":`...)
	buf = strconv.AppendQuote(buf, label)
	buf = append(buf, `,"source_key":`...)
	buf = strconv.AppendInt(buf, sourceKey, 10)
	buf = append(buf, `,"external_id":`...)
	buf = strconv.AppendQuote(buf, row[1])
	buf = append(buf, `,"name":`...)
	buf = strconv.AppendQuote(buf, row[2])
	buf = append(buf, `,"region":`...)
	buf = strconv.AppendQuote(buf, row[3])
	buf = append(buf, `,"created_at":`...)
	buf = strconv.AppendQuote(buf, row[4])
	if row[5] != "" {
		buf = append(buf, `,"status":`...)
		buf = strconv.AppendQuote(buf, row[5])
	}
	buf = append(buf, `,"score":`...)
	buf = append(buf, ensureFloatLiteral(row[6])...)
	buf = append(buf, `,"active":`...)
	buf = strconv.AppendBool(buf, active)
	buf = append(buf, `,"tier_rank":`...)
	buf = strconv.AppendInt(buf, tierRank, 10)
	buf = append(buf, `,"global_seq":`...)
	buf = strconv.AppendInt(buf, globalSeq, 10)
	buf = append(buf, `,"unit_cost":`...)
	buf = strconv.AppendQuote(buf, row[10])
	buf = append(buf, `,"description":`...)
	buf = strconv.AppendQuote(buf, row[11])
	buf = append(buf, '}')
	return pk, buf, nil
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

	var pkBuf [64]byte
	pkBytes := append(pkBuf[:0], edgeType...)
	pkBytes = append(pkBytes, '-')
	pkBytes = strconv.AppendInt(pkBytes, sourceKey%DefaultCosmosPartitionBuckets, 10)
	pk := string(pkBytes)

	buf := make([]byte, 0, 448)
	buf = append(buf, `{"id":"`...)
	buf = appendPaddedInt(buf, "e-", sourceKey, 15)
	buf = append(buf, `","partitionKey":`...)
	buf = strconv.AppendQuote(buf, pk)
	buf = append(buf, `,"kind":"edge","label":`...)
	buf = strconv.AppendQuote(buf, edgeType)
	buf = append(buf, `,"from":"`...)
	buf = appendPaddedInt(buf, "v-", startKey, 12)
	buf = append(buf, `","to":"`...)
	buf = appendPaddedInt(buf, "v-", endKey, 12)
	buf = append(buf, `","source_key":`...)
	buf = strconv.AppendInt(buf, sourceKey, 10)
	buf = append(buf, `,"relationship_id":`...)
	buf = strconv.AppendQuote(buf, row[1])
	buf = append(buf, `,"occurred_at":`...)
	buf = strconv.AppendQuote(buf, row[4])
	buf = append(buf, `,"quantity":`...)
	buf = strconv.AppendInt(buf, quantity, 10)
	buf = append(buf, `,"batch_epoch":`...)
	buf = strconv.AppendInt(buf, batchEpoch, 10)
	buf = append(buf, `,"status":`...)
	buf = strconv.AppendQuote(buf, row[7])
	buf = append(buf, `,"distance_km":`...)
	buf = append(buf, ensureFloatLiteral(row[8])...)
	buf = append(buf, `,"expedited":`...)
	buf = strconv.AppendBool(buf, expedited)
	buf = append(buf, `,"freight_cost":`...)
	buf = strconv.AppendQuote(buf, row[10])
	buf = append(buf, `,"notes":`...)
	buf = strconv.AppendQuote(buf, row[11])
	buf = append(buf, '}')
	return pk, buf, nil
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

	var pkBuf [64]byte
	pkBytes := append(pkBuf[:0], label...)
	pkBytes = append(pkBytes, '-')
	pkBytes = strconv.AppendInt(pkBytes, sourceKey%DefaultCosmosPartitionBuckets, 10)
	pk := string(pkBytes)

	appendVPPrefix := func(dst []byte, prop string) []byte {
		dst = append(dst, `,"`...)
		dst = append(dst, prop...)
		dst = append(dst, `":[{"id":"vp-`...)
		dst = strconv.AppendInt(dst, sourceKey, 10)
		dst = append(dst, '-')
		dst = append(dst, prop...)
		dst = append(dst, `","_value":`...)
		return dst
	}

	buf := make([]byte, 0, 768)
	buf = append(buf, `{"id":"`...)
	buf = appendPaddedInt(buf, "v-", sourceKey, 12)
	buf = append(buf, `","label":`...)
	buf = strconv.AppendQuote(buf, label)
	buf = append(buf, `,"partitionKey":`...)
	buf = strconv.AppendQuote(buf, pk)

	buf = appendVPPrefix(buf, "source_key")
	buf = strconv.AppendInt(buf, sourceKey, 10)
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "external_id")
	buf = strconv.AppendQuote(buf, row[1])
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "name")
	buf = strconv.AppendQuote(buf, row[2])
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "region")
	buf = strconv.AppendQuote(buf, row[3])
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "created_at")
	buf = strconv.AppendQuote(buf, row[4])
	buf = append(buf, `}]`...)

	if row[5] != "" {
		buf = appendVPPrefix(buf, "status")
		buf = strconv.AppendQuote(buf, row[5])
		buf = append(buf, `}]`...)
	}

	buf = appendVPPrefix(buf, "score")
	buf = append(buf, ensureFloatLiteral(row[6])...)
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "active")
	buf = strconv.AppendBool(buf, active)
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "tier_rank")
	buf = strconv.AppendInt(buf, tierRank, 10)
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "global_seq")
	buf = strconv.AppendInt(buf, globalSeq, 10)
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "unit_cost")
	buf = strconv.AppendQuote(buf, row[10])
	buf = append(buf, `}]`...)

	buf = appendVPPrefix(buf, "description")
	buf = strconv.AppendQuote(buf, row[11])
	buf = append(buf, `}]}`...)

	return pk, buf, nil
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

	var pkBuf [64]byte
	pkBytes := append(pkBuf[:0], spec.Start...)
	pkBytes = append(pkBytes, '-')
	pkBytes = strconv.AppendInt(pkBytes, startKey%DefaultCosmosPartitionBuckets, 10)
	pk := string(pkBytes)

	var sinkBuf [64]byte
	sinkBytes := append(sinkBuf[:0], spec.End...)
	sinkBytes = append(sinkBytes, '-')
	sinkBytes = strconv.AppendInt(sinkBytes, endKey%DefaultCosmosPartitionBuckets, 10)
	sinkPK := string(sinkBytes)

	buf := make([]byte, 0, 512)
	buf = append(buf, `{"id":"`...)
	buf = appendPaddedInt(buf, "e-", sourceKey, 15)
	buf = append(buf, `","label":`...)
	buf = strconv.AppendQuote(buf, spec.Type)
	buf = append(buf, `,"_isEdge":true,"_vertexId":"`...)
	buf = appendPaddedInt(buf, "v-", startKey, 12)
	buf = append(buf, `","_vertexLabel":`...)
	buf = strconv.AppendQuote(buf, spec.Start)
	buf = append(buf, `,"_sink":"`...)
	buf = appendPaddedInt(buf, "v-", endKey, 12)
	buf = append(buf, `","_sinkLabel":`...)
	buf = strconv.AppendQuote(buf, spec.End)
	buf = append(buf, `,"_sinkPartition":`...)
	buf = strconv.AppendQuote(buf, sinkPK)
	buf = append(buf, `,"partitionKey":`...)
	buf = strconv.AppendQuote(buf, pk)
	buf = append(buf, `,"source_key":`...)
	buf = strconv.AppendInt(buf, sourceKey, 10)
	buf = append(buf, `,"relationship_id":`...)
	buf = strconv.AppendQuote(buf, row[1])
	buf = append(buf, `,"occurred_at":`...)
	buf = strconv.AppendQuote(buf, row[4])
	buf = append(buf, `,"quantity":`...)
	buf = strconv.AppendInt(buf, quantity, 10)
	buf = append(buf, `,"batch_epoch":`...)
	buf = strconv.AppendInt(buf, batchEpoch, 10)
	buf = append(buf, `,"status":`...)
	buf = strconv.AppendQuote(buf, row[7])
	buf = append(buf, `,"distance_km":`...)
	buf = append(buf, ensureFloatLiteral(row[8])...)
	buf = append(buf, `,"expedited":`...)
	buf = strconv.AppendBool(buf, expedited)
	buf = append(buf, `,"freight_cost":`...)
	buf = strconv.AppendQuote(buf, row[10])
	buf = append(buf, `,"notes":`...)
	buf = strconv.AppendQuote(buf, row[11])
	buf = append(buf, '}')
	return pk, buf, nil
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
	for attempt := 0; attempt < 30; attempt++ {
		batch := c.NewTransactionalBatch(pk)
		for _, doc := range docs {
			batch.UpsertItem(doc, nil)
		}
		resp, err := c.ExecuteTransactionalBatch(ctx, batch, nil)
		if err == nil && resp.Success {
			return nil
		}
		if isCosmosEntityTooLarge(err) && len(docs) > 1 {
			mid := len(docs) / 2
			if err := upsertCosmosBatchWithRetry(ctx, c, pk, docs[:mid]); err != nil {
				return err
			}
			return upsertCosmosBatchWithRetry(ctx, c, pk, docs[mid:])
		}
		retryable := isCosmosTooManyRequests(err)
		if err == nil && !resp.Success {
			for _, op := range resp.OperationResults {
				if op.StatusCode == http.StatusRequestEntityTooLarge && len(docs) > 1 {
					mid := len(docs) / 2
					if err := upsertCosmosBatchWithRetry(ctx, c, pk, docs[:mid]); err != nil {
						return err
					}
					return upsertCosmosBatchWithRetry(ctx, c, pk, docs[mid:])
				}
				if isCosmosStatusRetryable(int(op.StatusCode)) {
					retryable = true
					break
				}
			}
			if !retryable {
				for _, doc := range docs {
					if uErr := upsertCosmosWithRetry(ctx, c, pk, doc); uErr != nil {
						return uErr
					}
				}
				return nil
			}
		}
		if err != nil && !retryable {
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
			if backoff < 5*time.Second {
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
	for attempt := 0; attempt < 30; attempt++ {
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
			if backoff < 5*time.Second {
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

func isCosmosStatusRetryable(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		449, // Cosmos DB RetryWith (partition split in progress)
		http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func isCosmosEntityTooLarge(err error) bool {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode == http.StatusRequestEntityTooLarge
	}
	return false
}

func isCosmosTooManyRequests(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return isCosmosStatusRetryable(respErr.StatusCode)
	}
	return true
}
