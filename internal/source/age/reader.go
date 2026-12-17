package age

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
)

const (
	defaultFetchRows      = 4096
	internalVertexLabel   = "_ag_label_vertex"
	internalEdgeLabel     = "_ag_label_edge"
	agtypeNumericSentinel = "__pggql_agtype_numeric__"
	ageParallelMinRows    = 50000
	ageParallelStep       = 100000
	ageParallelWorkers    = 8
	ageParallelWindow     = 16
)

type Option func(*readerOptions)

type readerOptions struct {
	dsn               string
	pool              *pgxpool.Pool
	dataset           string
	snapshot          string
	deduplicateLabels bool
}

func WithDSN(dsn string) Option {
	return func(o *readerOptions) {
		o.dsn = strings.TrimSpace(dsn)
	}
}

func WithPool(pool *pgxpool.Pool) Option {
	return func(o *readerOptions) {
		o.pool = pool
	}
}

func WithDeduplicateLabels(dedup bool) Option {
	return func(o *readerOptions) {
		o.deduplicateLabels = dedup
	}
}

func WithSourceConfig(src config.SourceConfig) Option {
	return func(o *readerOptions) {
		if src.DSNEnv != "" {
			if v := strings.TrimSpace(os.Getenv(src.DSNEnv)); v != "" {
				o.dsn = v
			}
		}
		if src.Dataset != "" {
			o.dataset = src.Dataset
		}
		if src.Snapshot != "" {
			o.snapshot = src.Snapshot
		}
	}
}

type labelTable struct {
	id       int32
	name     string
	kind     string
	relation string
	rowCount int64
}

type Reader struct {
	cfg               config.AGEConfig
	dsn               string
	pool              *pgxpool.Pool
	ownsPool          bool
	dataset           string
	snapshot          string
	deduplicateLabels bool
}

var _ source.Reader = (*Reader)(nil)

func NewReader(ctx context.Context, cfg config.AGEConfig, opts ...Option) (*Reader, error) {
	cfg.GraphName = strings.TrimSpace(cfg.GraphName)
	if cfg.GraphName == "" {
		return nil, errors.New("age graphName is required")
	}
	if err := model.ValidateIdentifier(cfg.GraphName); err != nil {
		return nil, fmt.Errorf("invalid age graphName %q: %w", cfg.GraphName, err)
	}
	if cfg.FetchRows <= 0 {
		cfg.FetchRows = defaultFetchRows
	}

	ro := readerOptions{
		dsn:               resolveDefaultDSN(),
		dataset:           cfg.GraphName,
		snapshot:          cfg.GraphName,
		deduplicateLabels: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}

	r := &Reader{
		cfg:               cfg,
		dsn:               ro.dsn,
		pool:              ro.pool,
		dataset:           ro.dataset,
		snapshot:          ro.snapshot,
		deduplicateLabels: ro.deduplicateLabels,
	}
	if r.pool == nil && r.dsn != "" {
		pool, err := newAGEPool(ctx, r.dsn)
		if err != nil {
			return nil, fmt.Errorf("create age postgres pool: %w", err)
		}
		r.pool = pool
		r.ownsPool = true
	}
	return r, nil
}

func newAGEPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if poolCfg.MaxConns < 16 {
		poolCfg.MaxConns = 16
	}
	return pgxpool.NewWithConfig(ctx, poolCfg)
}

func NewReaderWithDSN(ctx context.Context, dsn string, cfg config.AGEConfig) (*Reader, error) {
	return NewReader(ctx, cfg, WithDSN(dsn))
}

func NewReaderWithPool(pool *pgxpool.Pool, cfg config.AGEConfig) (*Reader, error) {
	return NewReader(context.Background(), cfg, WithPool(pool))
}

func resolveDefaultDSN() string {
	for _, env := range []string{"AGE_DSN", "POSTGRES_DSN", "PGGQL_SOURCE_DSN", "PG_SOURCE_DSN", "DATABASE_URL"} {
		if v := strings.TrimSpace(os.Getenv(env)); v != "" {
			return v
		}
	}
	return ""
}

func (r *Reader) ensurePool(ctx context.Context) (*pgxpool.Pool, error) {
	if r.pool != nil {
		return r.pool, nil
	}
	dsn := r.dsn
	if dsn == "" {
		dsn = resolveDefaultDSN()
	}
	if dsn == "" {
		return nil, errors.New("age source DSN is not configured")
	}
	pool, err := newAGEPool(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect age postgres source: %w", err)
	}
	r.pool = pool
	r.ownsPool = true
	return r.pool, nil
}

func (r *Reader) discoverLabels(ctx context.Context, tx pgx.Tx) (vertexLabels []labelTable, edgeLabels []labelTable, err error) {
	const catalogQuery = `
SELECT l.id::pg_catalog.int4,
       l.name::pg_catalog.text,
       l.kind::pg_catalog.text,
       l.relation::pg_catalog.regclass::pg_catalog.text
FROM ag_catalog.ag_label AS l
JOIN ag_catalog.ag_graph AS g ON l.graph = g.graphid
WHERE g.name = $1
ORDER BY l.id ASC`

	rows, err := tx.Query(ctx, catalogQuery, r.cfg.GraphName)
	if err != nil {
		return nil, nil, fmt.Errorf("query ag_catalog.ag_label for graph %q: %w", r.cfg.GraphName, err)
	}
	var rawLabels []labelTable
	for rows.Next() {
		var lt labelTable
		if err := rows.Scan(&lt.id, &lt.name, &lt.kind, &lt.relation); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("scan ag_catalog.ag_label row: %w", err)
		}
		rawLabels = append(rawLabels, lt)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, nil, fmt.Errorf("iterate ag_catalog.ag_label rows: %w", err)
	}
	rows.Close()

	excluded := make(map[string]bool, len(r.cfg.ExcludeLabels))
	for _, ex := range r.cfg.ExcludeLabels {
		excluded[strings.TrimSpace(ex)] = true
	}

	for _, lt := range rawLabels {
		if excluded[lt.name] {
			continue
		}
		// Use FROM ONLY so that _ag_label_vertex / _ag_label_edge only count rows
		// directly stored in the parent table (unlabeled vertices/edges), not rows
		// inherited from child label tables.
		countSQL := fmt.Sprintf("SELECT count(*)::pg_catalog.int8 FROM ONLY %s", lt.relation)
		if err := tx.QueryRow(ctx, countSQL).Scan(&lt.rowCount); err != nil {
			return nil, nil, fmt.Errorf("count rows in age relation %s: %w", lt.relation, err)
		}
		if (lt.name == internalVertexLabel || lt.name == internalEdgeLabel) && lt.rowCount == 0 {
			continue
		}
		switch lt.kind {
		case "v":
			vertexLabels = append(vertexLabels, lt)
		case "e":
			edgeLabels = append(edgeLabels, lt)
		}
	}

	return vertexLabels, edgeLabels, nil
}

func (r *Reader) Inspect(ctx context.Context) (*source.Inspection, error) {
	pool, err := r.ensurePool(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire age connection: %w", err)
	}
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin age repeatable read tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	vLabels, eLabels, err := r.discoverLabels(ctx, tx)
	if err != nil {
		return nil, err
	}

	hasher := sha256.New()
	_, _ = fmt.Fprintf(hasher, "age-v1:graph=%s:vlabels=%d:elabels=%d\n",
		r.cfg.GraphName, len(vLabels), len(eLabels))

	var totalNodes int64
	for i, lt := range vLabels {
		totalNodes += lt.rowCount
		_, _ = fmt.Fprintf(hasher, "v:%d:id=%d:name=%s:rel=%s:rows=%d\n",
			i, lt.id, lt.name, lt.relation, lt.rowCount)
	}

	var totalEdges int64
	for i, lt := range eLabels {
		totalEdges += lt.rowCount
		_, _ = fmt.Fprintf(hasher, "e:%d:id=%d:name=%s:rel=%s:rows=%d\n",
			i, lt.id, lt.name, lt.relation, lt.rowCount)
	}

	return &source.Inspection{
		Kind:                "age",
		Dataset:             r.dataset,
		SnapshotFingerprint: hex.EncodeToString(hasher.Sum(nil)),
		ExactCounts:         true,
		EstimatedNodes:      totalNodes,
		EstimatedEdges:      totalEdges,
		SupportsResume:      true,
	}, nil
}

func (r *Reader) OpenNodes(ctx context.Context, cursor *model.Cursor) (source.NodeIterator, error) {
	pool, err := r.ensurePool(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire age connection for nodes: %w", err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("begin age node tx: %w", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL search_path = ag_catalog, "$user", public`); err != nil {
		_ = tx.Rollback(context.Background())
		conn.Release()
		return nil, fmt.Errorf("set age search_path for nodes: %w", err)
	}

	vLabels, _, err := r.discoverLabels(ctx, tx)
	if err != nil {
		_ = tx.Rollback(context.Background())
		conn.Release()
		return nil, err
	}

	var snapshotID string
	_ = tx.QueryRow(ctx, "SELECT pg_catalog.pg_export_snapshot()").Scan(&snapshotID)

	res := parseAGECursor(cursor)
	return &ageNodeIterator{
		reader:      r,
		conn:        conn,
		tx:          tx,
		snapshotID:  snapshotID,
		labels:      vLabels,
		fileIndex:   res.fileIndex,
		resumeState: res,
	}, nil
}

func (r *Reader) OpenEdges(ctx context.Context, cursor *model.Cursor) (source.EdgeIterator, error) {
	pool, err := r.ensurePool(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire age connection for edges: %w", err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("begin age edge tx: %w", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL search_path = ag_catalog, "$user", public`); err != nil {
		_ = tx.Rollback(context.Background())
		conn.Release()
		return nil, fmt.Errorf("set age search_path for edges: %w", err)
	}

	_, eLabels, err := r.discoverLabels(ctx, tx)
	if err != nil {
		_ = tx.Rollback(context.Background())
		conn.Release()
		return nil, err
	}

	var snapshotID string
	_ = tx.QueryRow(ctx, "SELECT pg_catalog.pg_export_snapshot()").Scan(&snapshotID)

	res := parseAGECursor(cursor)
	return &ageEdgeIterator{
		reader:      r,
		conn:        conn,
		tx:          tx,
		snapshotID:  snapshotID,
		labels:      eLabels,
		fileIndex:   res.fileIndex,
		resumeState: res,
	}, nil
}

func (r *Reader) Close() error {
	if r.ownsPool && r.pool != nil {
		r.pool.Close()
		r.pool = nil
	}
	return nil
}

type ageResumeState struct {
	hasCursor  bool
	fileIndex  int
	hasLastInt bool
	lastInt    int64
}

func parseAGECursor(cursor *model.Cursor) ageResumeState {
	if cursor == nil {
		return ageResumeState{}
	}
	st := ageResumeState{
		hasCursor:  true,
		fileIndex:  cursor.MappingIndex,
		hasLastInt: cursor.HasLastKey,
		lastInt:    cursor.LastKey,
	}
	if cursor.Token != nil {
		if st.fileIndex == 0 {
			if v, ok := tokenToFileIndex(cursor.Token, "fileIndex", "mappingIndex"); ok {
				st.fileIndex = v
			}
		}
		if !st.hasLastInt {
			if v, ok := tokenToInt64(cursor.Token, "lastInt", "lastKey", "lastID", "last_int"); ok {
				st.hasLastInt = true
				st.lastInt = v
			}
		}
	}
	return st
}

func (st ageResumeState) shouldSkip(fileIndex int, gid int64) bool {
	if !st.hasCursor {
		return false
	}
	if fileIndex < st.fileIndex {
		return true
	}
	if fileIndex > st.fileIndex {
		return false
	}
	if st.hasLastInt {
		return gid <= st.lastInt
	}
	return false
}

type ageNodeChunkResult struct {
	records []model.NodeRecord
	err     error
}

type ageEdgeChunkResult struct {
	records []model.EdgeRecord
	err     error
}

type ageNodeIterator struct {
	reader      *Reader
	conn        *pgxpool.Conn
	tx          pgx.Tx
	snapshotID  string
	labels      []labelTable
	fileIndex   int
	resumeState ageResumeState

	rows        pgx.Rows
	buf         []model.NodeRecord
	bufIdx      int
	orderedCh   <-chan chan ageNodeChunkResult
	rangeCancel context.CancelFunc
	rangeDone   <-chan struct{}
	closed      bool
}

func (it *ageNodeIterator) closeRangeStream() {
	if it.rangeCancel != nil {
		it.rangeCancel()
		it.rangeCancel = nil
	}
	if it.rangeDone != nil {
		<-it.rangeDone
		it.rangeDone = nil
	}
	it.orderedCh = nil
	it.buf = nil
	it.bufIdx = 0
}

func (it *ageNodeIterator) Next(ctx context.Context) (model.NodeRecord, bool, error) {
	if it.closed {
		return model.NodeRecord{}, false, errors.New("age node iterator is closed")
	}
	for {
		if err := ctx.Err(); err != nil {
			return model.NodeRecord{}, false, err
		}
		if it.orderedCh != nil {
			for it.bufIdx >= len(it.buf) {
				var (
					resCh chan ageNodeChunkResult
					ok    bool
				)
				select {
				case <-ctx.Done():
					return model.NodeRecord{}, false, ctx.Err()
				case resCh, ok = <-it.orderedCh:
				}
				if !ok {
					it.closeRangeStream()
					it.fileIndex++
					break
				}
				var chunk ageNodeChunkResult
				select {
				case <-ctx.Done():
					return model.NodeRecord{}, false, ctx.Err()
				case chunk = <-resCh:
				}
				if chunk.err != nil {
					it.closeRangeStream()
					return model.NodeRecord{}, false, chunk.err
				}
				it.buf = chunk.records
				it.bufIdx = 0
			}
			if it.orderedCh == nil {
				continue
			}
			rec := it.buf[it.bufIdx]
			it.bufIdx++
			if it.resumeState.shouldSkip(it.fileIndex, rec.Key.Int64) {
				continue
			}
			return rec, true, nil
		}

		if it.rows == nil {
			if it.fileIndex >= len(it.labels) {
				return model.NodeRecord{}, false, nil
			}
			started, empty, err := it.tryStartRangeStream(ctx)
			if err != nil {
				return model.NodeRecord{}, false, err
			}
			if empty {
				it.fileIndex++
				continue
			}
			if started {
				continue
			}
			if err := it.openCurrentTable(ctx); err != nil {
				return model.NodeRecord{}, false, err
			}
		}

		if !it.rows.Next() {
			err := it.rows.Err()
			it.rows.Close()
			it.rows = nil
			if err != nil {
				return model.NodeRecord{}, false, fmt.Errorf("iterate age vertex table[%d]: %w", it.fileIndex, err)
			}
			it.fileIndex++
			continue
		}

		var gid int64
		var rawProps string
		if err := it.rows.Scan(&gid, &rawProps); err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("scan age vertex row: %w", err)
		}
		if it.resumeState.shouldSkip(it.fileIndex, gid) {
			continue
		}

		lt := it.labels[it.fileIndex]
		var rawLabels []string
		if lt.name != internalVertexLabel && lt.name != "" {
			rawLabels = append(rawLabels, lt.name)
		}

		props, extraLabels, err := parseAgtypePropertiesWithLabels(rawProps, it.reader.cfg.LabelsProperty)
		if err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("age vertex %d (%s) properties: %w", gid, lt.name, err)
		}
		rawLabels = append(rawLabels, extraLabels...)
		labels, err := model.NormalizeNodeLabels(rawLabels, it.reader.deduplicateLabels)
		if err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("age vertex %d (%s) labels: %w", gid, lt.name, err)
		}
		if err := model.ValidateProperties(props); err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("age vertex %d (%s): %w", gid, lt.name, err)
		}

		key := model.NewGraphIDKey(model.KindNode, it.reader.cfg.GraphName, gid)
		cursor := buildAGECursor(it.reader.snapshot, model.PhaseNodes, it.fileIndex, gid)
		return model.NodeRecord{
			Key:        key,
			Labels:     labels,
			Properties: props,
			Cursor:     cursor,
		}, true, nil
	}
}

func (it *ageNodeIterator) tryStartRangeStream(ctx context.Context) (started bool, empty bool, err error) {
	lt := it.labels[it.fileIndex]
	if it.snapshotID == "" || lt.rowCount < ageParallelMinRows || it.reader.pool == nil {
		return false, false, nil
	}

	var minGID, maxGID int64
	if it.resumeState.hasCursor && it.fileIndex == it.resumeState.fileIndex && it.resumeState.hasLastInt {
		minSQL := fmt.Sprintf(
			`SELECT id::pg_catalog.text::pg_catalog.int8 FROM ONLY %s WHERE id OPERATOR(ag_catalog.>) ($1::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid ORDER BY id ASC LIMIT 1`,
			lt.relation,
		)
		if qErr := it.tx.QueryRow(ctx, minSQL, it.resumeState.lastInt).Scan(&minGID); qErr != nil {
			if errors.Is(qErr, pgx.ErrNoRows) {
				return false, true, nil
			}
			return false, false, nil
		}
	} else {
		minSQL := fmt.Sprintf(
			`SELECT id::pg_catalog.text::pg_catalog.int8 FROM ONLY %s ORDER BY id ASC LIMIT 1`,
			lt.relation,
		)
		if qErr := it.tx.QueryRow(ctx, minSQL).Scan(&minGID); qErr != nil {
			if errors.Is(qErr, pgx.ErrNoRows) {
				return false, true, nil
			}
			return false, false, nil
		}
	}

	maxSQL := fmt.Sprintf(
		`SELECT id::pg_catalog.text::pg_catalog.int8 FROM ONLY %s ORDER BY id DESC LIMIT 1`,
		lt.relation,
	)
	if qErr := it.tx.QueryRow(ctx, maxSQL).Scan(&maxGID); qErr != nil {
		if errors.Is(qErr, pgx.ErrNoRows) {
			return false, true, nil
		}
		return false, false, nil
	}
	if minGID < 0 || maxGID < minGID || maxGID-minGID < ageParallelMinRows {
		return false, false, nil
	}

	step := int64(ageParallelStep)
	if (maxGID-minGID)/step > 4096 {
		step = (maxGID-minGID)/4096 + 1
	}

	fileIdx := it.fileIndex
	snapSQL := fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", strings.ReplaceAll(it.snapshotID, "'", "''"))
	rangeSQL := fmt.Sprintf(
		`SELECT id::pg_catalog.text::pg_catalog.int8 AS gid,
		        properties::pg_catalog.text AS properties
		 FROM ONLY %s
		 WHERE id OPERATOR(ag_catalog.>=) ($1::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid
		   AND id OPERATOR(ag_catalog.<=) ($2::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid
		 ORDER BY id ASC`,
		lt.relation,
	)
	labelsProp := it.reader.cfg.LabelsProperty
	dedup := it.reader.deduplicateLabels
	graphName := it.reader.cfg.GraphName
	snapshotName := it.reader.snapshot
	pool := it.reader.pool

	rangeCtx, rangeCancel := context.WithCancel(context.Background())
	orderedCh := make(chan chan ageNodeChunkResult, ageParallelWindow)
	doneCh := make(chan struct{})

	go func() {
		defer close(doneCh)
		var wg sync.WaitGroup
		sem := make(chan struct{}, ageParallelWorkers)

		for lo := minGID; lo <= maxGID; {
			hi := lo + step - 1
			if hi > maxGID || hi < lo {
				hi = maxGID
			}
			select {
			case <-rangeCtx.Done():
				lo = maxGID + 1
				continue
			case sem <- struct{}{}:
			}

			resCh := make(chan ageNodeChunkResult, 1)
			select {
			case <-rangeCtx.Done():
				<-sem
				lo = maxGID + 1
				continue
			case orderedCh <- resCh:
			}

			chunkLo, chunkHi := lo, hi
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()

				records, wErr := fetchAGENodeRange(rangeCtx, pool, snapSQL, rangeSQL, lt, fileIdx, labelsProp, dedup, graphName, snapshotName, chunkLo, chunkHi)
				resCh <- ageNodeChunkResult{records: records, err: wErr}
			}()

			if hi == maxGID {
				break
			}
			lo = hi + 1
		}

		wg.Wait()
		close(orderedCh)
	}()

	it.orderedCh = orderedCh
	it.rangeCancel = rangeCancel
	it.rangeDone = doneCh
	return true, false, nil
}

func fetchAGENodeRange(
	ctx context.Context,
	pool *pgxpool.Pool,
	snapSQL string,
	rangeSQL string,
	lt labelTable,
	fileIdx int,
	labelsProp string,
	dedup bool,
	graphName string,
	snapshotName string,
	lo, hi int64,
) ([]model.NodeRecord, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire age range worker conn: %w", err)
	}
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin age range worker tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := tx.Exec(ctx, snapSQL); err != nil {
		return nil, fmt.Errorf("set age worker snapshot: %w", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL search_path = ag_catalog, "$user", public`); err != nil {
		return nil, fmt.Errorf("set age worker search_path: %w", err)
	}

	rows, err := tx.Query(ctx, rangeSQL, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("query age vertex range %s [%d..%d]: %w", lt.relation, lo, hi, err)
	}
	defer rows.Close()

	capHint := ageParallelStep
	if lo >= 0 && hi >= lo && hi-lo < int64(ageParallelStep) {
		capHint = int(hi-lo) + 1
	}
	out := make([]model.NodeRecord, 0, capHint)
	var staticLabels []string
	if lt.name != internalVertexLabel && lt.name != "" {
		staticLabels, err = model.NormalizeNodeLabels([]string{lt.name}, dedup)
		if err != nil {
			return nil, fmt.Errorf("age vertex label %s: %w", lt.name, err)
		}
	}

	for rows.Next() {
		var gid int64
		var rawProps string
		if err := rows.Scan(&gid, &rawProps); err != nil {
			return nil, fmt.Errorf("scan age vertex row: %w", err)
		}
		props, extraLabels, err := parseAgtypePropertiesWithLabels(rawProps, labelsProp)
		if err != nil {
			return nil, fmt.Errorf("age vertex %d (%s) properties: %w", gid, lt.name, err)
		}
		labels := staticLabels
		if len(extraLabels) > 0 {
			var rawLabels []string
			if lt.name != internalVertexLabel && lt.name != "" {
				rawLabels = append(rawLabels, lt.name)
			}
			rawLabels = append(rawLabels, extraLabels...)
			labels, err = model.NormalizeNodeLabels(rawLabels, dedup)
			if err != nil {
				return nil, fmt.Errorf("age vertex %d (%s) labels: %w", gid, lt.name, err)
			}
		}
		if err := model.ValidateProperties(props); err != nil {
			return nil, fmt.Errorf("age vertex %d (%s): %w", gid, lt.name, err)
		}
		key := model.NewGraphIDKey(model.KindNode, graphName, gid)
		cursor := buildAGECursor(snapshotName, model.PhaseNodes, fileIdx, gid)
		out = append(out, model.NodeRecord{
			Key:        key,
			Labels:     labels,
			Properties: props,
			Cursor:     cursor,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate age vertex range %s [%d..%d]: %w", lt.relation, lo, hi, err)
	}
	return out, nil
}

func (it *ageNodeIterator) openCurrentTable(ctx context.Context) error {
	lt := it.labels[it.fileIndex]
	if it.resumeState.hasCursor && it.fileIndex == it.resumeState.fileIndex && it.resumeState.hasLastInt {
		sqlStr := fmt.Sprintf(
			`SELECT id::pg_catalog.text::pg_catalog.int8 AS gid,
			        properties::pg_catalog.text AS properties
			 FROM ONLY %s
			 WHERE id OPERATOR(ag_catalog.>) ($1::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid
			 ORDER BY id ASC`,
			lt.relation,
		)
		rows, err := it.tx.Query(ctx, sqlStr, it.resumeState.lastInt)
		if err != nil {
			return fmt.Errorf("query age vertex table %s: %w", lt.relation, err)
		}
		it.rows = rows
		return nil
	}

	sqlStr := fmt.Sprintf(
		`SELECT id::pg_catalog.text::pg_catalog.int8 AS gid,
		        properties::pg_catalog.text AS properties
		 FROM ONLY %s
		 ORDER BY id ASC`,
		lt.relation,
	)
	rows, err := it.tx.Query(ctx, sqlStr)
	if err != nil {
		return fmt.Errorf("query age vertex table %s: %w", lt.relation, err)
	}
	it.rows = rows
	return nil
}

func (it *ageNodeIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	it.closeRangeStream()
	if it.rows != nil {
		it.rows.Close()
		it.rows = nil
	}
	if it.tx != nil {
		_ = it.tx.Rollback(context.Background())
		it.tx = nil
	}
	if it.conn != nil {
		it.conn.Release()
		it.conn = nil
	}
	return nil
}

type ageEdgeIterator struct {
	reader      *Reader
	conn        *pgxpool.Conn
	tx          pgx.Tx
	snapshotID  string
	labels      []labelTable
	fileIndex   int
	resumeState ageResumeState

	rows        pgx.Rows
	buf         []model.EdgeRecord
	bufIdx      int
	orderedCh   <-chan chan ageEdgeChunkResult
	rangeCancel context.CancelFunc
	rangeDone   <-chan struct{}
	closed      bool
}

func (it *ageEdgeIterator) closeRangeStream() {
	if it.rangeCancel != nil {
		it.rangeCancel()
		it.rangeCancel = nil
	}
	if it.rangeDone != nil {
		<-it.rangeDone
		it.rangeDone = nil
	}
	it.orderedCh = nil
	it.buf = nil
	it.bufIdx = 0
}

func (it *ageEdgeIterator) Next(ctx context.Context) (model.EdgeRecord, bool, error) {
	if it.closed {
		return model.EdgeRecord{}, false, errors.New("age edge iterator is closed")
	}
	for {
		if err := ctx.Err(); err != nil {
			return model.EdgeRecord{}, false, err
		}
		if it.orderedCh != nil {
			for it.bufIdx >= len(it.buf) {
				var (
					resCh chan ageEdgeChunkResult
					ok    bool
				)
				select {
				case <-ctx.Done():
					return model.EdgeRecord{}, false, ctx.Err()
				case resCh, ok = <-it.orderedCh:
				}
				if !ok {
					it.closeRangeStream()
					it.fileIndex++
					break
				}
				var chunk ageEdgeChunkResult
				select {
				case <-ctx.Done():
					return model.EdgeRecord{}, false, ctx.Err()
				case chunk = <-resCh:
				}
				if chunk.err != nil {
					it.closeRangeStream()
					return model.EdgeRecord{}, false, chunk.err
				}
				it.buf = chunk.records
				it.bufIdx = 0
			}
			if it.orderedCh == nil {
				continue
			}
			rec := it.buf[it.bufIdx]
			it.bufIdx++
			if it.resumeState.shouldSkip(it.fileIndex, rec.Key.Int64) {
				continue
			}
			return rec, true, nil
		}

		if it.rows == nil {
			if it.fileIndex >= len(it.labels) {
				return model.EdgeRecord{}, false, nil
			}
			started, empty, err := it.tryStartRangeStream(ctx)
			if err != nil {
				return model.EdgeRecord{}, false, err
			}
			if empty {
				it.fileIndex++
				continue
			}
			if started {
				continue
			}
			if err := it.openCurrentTable(ctx); err != nil {
				return model.EdgeRecord{}, false, err
			}
		}

		if !it.rows.Next() {
			err := it.rows.Err()
			it.rows.Close()
			it.rows = nil
			if err != nil {
				return model.EdgeRecord{}, false, fmt.Errorf("iterate age edge table[%d]: %w", it.fileIndex, err)
			}
			it.fileIndex++
			continue
		}

		var gid, startID, endID int64
		var rawProps string
		if err := it.rows.Scan(&gid, &startID, &endID, &rawProps); err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("scan age edge row: %w", err)
		}
		if it.resumeState.shouldSkip(it.fileIndex, gid) {
			continue
		}

		lt := it.labels[it.fileIndex]
		label := lt.name
		if err := model.ValidateIdentifier(label); err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("invalid age edge label %q: %w", label, err)
		}

		props, err := ParseAgtypeProperties(rawProps)
		if err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("age edge %d (%s) properties: %w", gid, label, err)
		}
		if err := model.ValidateProperties(props); err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("age edge %d (%s): %w", gid, label, err)
		}

		scope := it.reader.cfg.GraphName
		key := model.NewGraphIDKey(model.KindEdge, scope, gid)
		fromKey := model.NewGraphIDKey(model.KindNode, scope, startID)
		toKey := model.NewGraphIDKey(model.KindNode, scope, endID)
		cursor := buildAGECursor(it.reader.snapshot, model.PhaseEdges, it.fileIndex, gid)
		return model.EdgeRecord{
			Key:        key,
			FromKey:    fromKey,
			ToKey:      toKey,
			Label:      label,
			Directed:   true,
			Properties: props,
			Cursor:     cursor,
		}, true, nil
	}
}

func (it *ageEdgeIterator) tryStartRangeStream(ctx context.Context) (started bool, empty bool, err error) {
	lt := it.labels[it.fileIndex]
	if it.snapshotID == "" || lt.rowCount < ageParallelMinRows || it.reader.pool == nil {
		return false, false, nil
	}
	if err := model.ValidateIdentifier(lt.name); err != nil {
		return false, false, fmt.Errorf("invalid age edge label %q: %w", lt.name, err)
	}

	var minGID, maxGID int64
	if it.resumeState.hasCursor && it.fileIndex == it.resumeState.fileIndex && it.resumeState.hasLastInt {
		minSQL := fmt.Sprintf(
			`SELECT id::pg_catalog.text::pg_catalog.int8 FROM ONLY %s WHERE id OPERATOR(ag_catalog.>) ($1::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid ORDER BY id ASC LIMIT 1`,
			lt.relation,
		)
		if qErr := it.tx.QueryRow(ctx, minSQL, it.resumeState.lastInt).Scan(&minGID); qErr != nil {
			if errors.Is(qErr, pgx.ErrNoRows) {
				return false, true, nil
			}
			return false, false, nil
		}
	} else {
		minSQL := fmt.Sprintf(
			`SELECT id::pg_catalog.text::pg_catalog.int8 FROM ONLY %s ORDER BY id ASC LIMIT 1`,
			lt.relation,
		)
		if qErr := it.tx.QueryRow(ctx, minSQL).Scan(&minGID); qErr != nil {
			if errors.Is(qErr, pgx.ErrNoRows) {
				return false, true, nil
			}
			return false, false, nil
		}
	}

	maxSQL := fmt.Sprintf(
		`SELECT id::pg_catalog.text::pg_catalog.int8 FROM ONLY %s ORDER BY id DESC LIMIT 1`,
		lt.relation,
	)
	if qErr := it.tx.QueryRow(ctx, maxSQL).Scan(&maxGID); qErr != nil {
		if errors.Is(qErr, pgx.ErrNoRows) {
			return false, true, nil
		}
		return false, false, nil
	}
	if minGID < 0 || maxGID < minGID || maxGID-minGID < ageParallelMinRows {
		return false, false, nil
	}

	step := int64(ageParallelStep)
	if (maxGID-minGID)/step > 4096 {
		step = (maxGID-minGID)/4096 + 1
	}

	fileIdx := it.fileIndex
	snapSQL := fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", strings.ReplaceAll(it.snapshotID, "'", "''"))
	rangeSQL := fmt.Sprintf(
		`SELECT id::pg_catalog.text::pg_catalog.int8 AS gid,
		        start_id::pg_catalog.text::pg_catalog.int8 AS start_id,
		        end_id::pg_catalog.text::pg_catalog.int8 AS end_id,
		        properties::pg_catalog.text AS properties
		 FROM ONLY %s
		 WHERE id OPERATOR(ag_catalog.>=) ($1::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid
		   AND id OPERATOR(ag_catalog.<=) ($2::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid
		 ORDER BY id ASC`,
		lt.relation,
	)
	graphName := it.reader.cfg.GraphName
	snapshotName := it.reader.snapshot
	pool := it.reader.pool

	rangeCtx, rangeCancel := context.WithCancel(context.Background())
	orderedCh := make(chan chan ageEdgeChunkResult, ageParallelWindow)
	doneCh := make(chan struct{})

	go func() {
		defer close(doneCh)
		var wg sync.WaitGroup
		sem := make(chan struct{}, ageParallelWorkers)

		for lo := minGID; lo <= maxGID; {
			hi := lo + step - 1
			if hi > maxGID || hi < lo {
				hi = maxGID
			}
			select {
			case <-rangeCtx.Done():
				lo = maxGID + 1
				continue
			case sem <- struct{}{}:
			}

			resCh := make(chan ageEdgeChunkResult, 1)
			select {
			case <-rangeCtx.Done():
				<-sem
				lo = maxGID + 1
				continue
			case orderedCh <- resCh:
			}

			chunkLo, chunkHi := lo, hi
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()

				records, wErr := fetchAGEEdgeRange(rangeCtx, pool, snapSQL, rangeSQL, lt, fileIdx, graphName, snapshotName, chunkLo, chunkHi)
				resCh <- ageEdgeChunkResult{records: records, err: wErr}
			}()

			if hi == maxGID {
				break
			}
			lo = hi + 1
		}

		wg.Wait()
		close(orderedCh)
	}()

	it.orderedCh = orderedCh
	it.rangeCancel = rangeCancel
	it.rangeDone = doneCh
	return true, false, nil
}

func fetchAGEEdgeRange(
	ctx context.Context,
	pool *pgxpool.Pool,
	snapSQL string,
	rangeSQL string,
	lt labelTable,
	fileIdx int,
	graphName string,
	snapshotName string,
	lo, hi int64,
) ([]model.EdgeRecord, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire age edge range worker conn: %w", err)
	}
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin age edge range worker tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := tx.Exec(ctx, snapSQL); err != nil {
		return nil, fmt.Errorf("set age edge worker snapshot: %w", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL search_path = ag_catalog, "$user", public`); err != nil {
		return nil, fmt.Errorf("set age edge worker search_path: %w", err)
	}

	rows, err := tx.Query(ctx, rangeSQL, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("query age edge range %s [%d..%d]: %w", lt.relation, lo, hi, err)
	}
	defer rows.Close()

	capHint := ageParallelStep
	if lo >= 0 && hi >= lo && hi-lo < int64(ageParallelStep) {
		capHint = int(hi-lo) + 1
	}
	out := make([]model.EdgeRecord, 0, capHint)
	label := lt.name

	for rows.Next() {
		var gid, startID, endID int64
		var rawProps string
		if err := rows.Scan(&gid, &startID, &endID, &rawProps); err != nil {
			return nil, fmt.Errorf("scan age edge row: %w", err)
		}
		props, err := ParseAgtypeProperties(rawProps)
		if err != nil {
			return nil, fmt.Errorf("age edge %d (%s) properties: %w", gid, label, err)
		}
		if err := model.ValidateProperties(props); err != nil {
			return nil, fmt.Errorf("age edge %d (%s): %w", gid, label, err)
		}
		key := model.NewGraphIDKey(model.KindEdge, graphName, gid)
		fromKey := model.NewGraphIDKey(model.KindNode, graphName, startID)
		toKey := model.NewGraphIDKey(model.KindNode, graphName, endID)
		cursor := buildAGECursor(snapshotName, model.PhaseEdges, fileIdx, gid)
		out = append(out, model.EdgeRecord{
			Key:        key,
			FromKey:    fromKey,
			ToKey:      toKey,
			Label:      label,
			Directed:   true,
			Properties: props,
			Cursor:     cursor,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate age edge range %s [%d..%d]: %w", lt.relation, lo, hi, err)
	}
	return out, nil
}

func (it *ageEdgeIterator) openCurrentTable(ctx context.Context) error {
	lt := it.labels[it.fileIndex]
	if it.resumeState.hasCursor && it.fileIndex == it.resumeState.fileIndex && it.resumeState.hasLastInt {
		sqlStr := fmt.Sprintf(
			`SELECT id::pg_catalog.text::pg_catalog.int8 AS gid,
			        start_id::pg_catalog.text::pg_catalog.int8 AS start_id,
			        end_id::pg_catalog.text::pg_catalog.int8 AS end_id,
			        properties::pg_catalog.text AS properties
			 FROM ONLY %s
			 WHERE id OPERATOR(ag_catalog.>) ($1::pg_catalog.int8::pg_catalog.text)::ag_catalog.graphid
			 ORDER BY id ASC`,
			lt.relation,
		)
		rows, err := it.tx.Query(ctx, sqlStr, it.resumeState.lastInt)
		if err != nil {
			return fmt.Errorf("query age edge table %s: %w", lt.relation, err)
		}
		it.rows = rows
		return nil
	}

	sqlStr := fmt.Sprintf(
		`SELECT id::pg_catalog.text::pg_catalog.int8 AS gid,
		        start_id::pg_catalog.text::pg_catalog.int8 AS start_id,
		        end_id::pg_catalog.text::pg_catalog.int8 AS end_id,
		        properties::pg_catalog.text AS properties
		 FROM ONLY %s
		 ORDER BY id ASC`,
		lt.relation,
	)
	rows, err := it.tx.Query(ctx, sqlStr)
	if err != nil {
		return fmt.Errorf("query age edge table %s: %w", lt.relation, err)
	}
	it.rows = rows
	return nil
}

func (it *ageEdgeIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	it.closeRangeStream()
	if it.rows != nil {
		it.rows.Close()
		it.rows = nil
	}
	if it.tx != nil {
		_ = it.tx.Rollback(context.Background())
		it.tx = nil
	}
	if it.conn != nil {
		it.conn.Release()
		it.conn = nil
	}
	return nil
}

func buildAGECursor(snapshot string, phase model.Phase, fileIndex int, gid int64) model.Cursor {
	return model.Cursor{
		Snapshot:     snapshot,
		Phase:        phase,
		MappingIndex: fileIndex,
		HasLastKey:   true,
		LastKey:      gid,
		Token: map[string]any{
			"fileIndex":    fileIndex,
			"mappingIndex": fileIndex,
			"lastInt":      gid,
		},
	}
}

func tokenToFileIndex(token map[string]any, keys ...string) (int, bool) {
	v, ok := tokenToInt64(token, keys...)
	if !ok || v <= 0 || v > math.MaxInt32 {
		return 0, false
	}
	return int(v), true
}

func tokenToInt64(token map[string]any, keys ...string) (int64, bool) {
	for _, k := range keys {
		raw, exists := token[k]
		if !exists || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case int:
			return int64(v), true
		case int64:
			return v, true
		case int32:
			return int64(v), true
		case float64:
			return int64(v), true
		case json.Number:
			if n, err := v.Int64(); err == nil {
				return n, true
			}
		case string:
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				return n, true
			}
		}
	}
	return 0, false
}

// ParseAgtypeProperties parses an Apache AGE agtype object textual representation
// into a map of property names to model.Value.
//
// It strips agtype suffixes (::numeric, ::vertex, ::edge, ::path, etc.) outside string
// literals while preserving ::numeric exact decimal scale/precision (including trailing
// zeros such as 123.4500::numeric), integer vs float distinction (via json.Decoder.UseNumber),
// negative zero (-0.0), booleans, strings, and omitting null properties.
func ParseAgtypeProperties(raw string) (map[string]model.Value, error) {
	props, _, err := parseAgtypePropertiesWithLabels(raw, "")
	return props, err
}

func parseAgtypePropertiesWithLabels(raw string, labelsProperty string) (map[string]model.Value, []string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" {
		return map[string]model.Value{}, nil, nil
	}

	normalizedJSON, err := normalizeAgtypeToJSON(trimmed)
	if err != nil {
		return nil, nil, err
	}

	dec := json.NewDecoder(strings.NewReader(normalizedJSON))
	dec.UseNumber()

	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, nil, fmt.Errorf("decode agtype json: %w", err)
	}
	if err := ensureDecoderEOF(dec); err != nil {
		return nil, nil, err
	}
	if root == nil {
		return map[string]model.Value{}, nil, nil
	}

	obj, ok := root.(map[string]any)
	if !ok {
		return nil, nil, fmt.Errorf("expected agtype object map, got %T", root)
	}

	props := make(map[string]model.Value, len(obj))
	var extraLabels []string
	labelsProp := strings.TrimSpace(labelsProperty)

	for k, v := range obj {
		if v == nil {
			continue
		}
		if labelsProp != "" && k == labelsProp {
			lbls, err := extractAgtypeLabels(v)
			if err != nil {
				return nil, nil, fmt.Errorf("labelsProperty %q: %w", k, err)
			}
			extraLabels = append(extraLabels, lbls...)
			continue
		}
		if err := model.ValidateIdentifier(k); err != nil {
			return nil, nil, fmt.Errorf("invalid property name %q: %w", k, err)
		}
		val, include, err := convertDecodedAgtypeValue(v)
		if err != nil {
			return nil, nil, fmt.Errorf("property %q: %w", k, err)
		}
		if include {
			props[k] = val
		}
	}

	return props, extraLabels, nil
}

func ensureDecoderEOF(dec *json.Decoder) error {
	var extra any
	err := dec.Decode(&extra)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("trailing tokens in agtype json: %w", err)
	}
	return fmt.Errorf("unexpected trailing value in agtype json: %v", extra)
}

func extractAgtypeLabels(v any) ([]string, error) {
	switch x := v.(type) {
	case []any:
		var out []string
		for _, item := range x {
			if item == nil {
				continue
			}
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("expected string element in labels array, got %T", item)
			}
			s = strings.TrimSpace(s)
			if s != "" {
				out = append(out, s)
			}
		}
		return out, nil
	case string:
		var out []string
		for _, part := range strings.Split(x, ";") {
			part = strings.TrimSpace(part)
			if part != "" {
				out = append(out, part)
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported labels property type %T", v)
	}
}

func convertDecodedAgtypeValue(v any) (model.Value, bool, error) {
	if v == nil {
		return model.Value{}, false, nil
	}
	switch x := v.(type) {
	case bool:
		return model.BoolValue(x), true, nil
	case string:
		sv, err := model.StringValue(x)
		if err != nil {
			return model.Value{}, false, err
		}
		return sv, true, nil
	case json.Number:
		numStr := x.String()
		if !strings.ContainsAny(numStr, ".eE") {
			if i, err := strconv.ParseInt(numStr, 10, 64); err == nil {
				return model.Int64Value(i), true, nil
			}
			dv, err := model.DecimalFromString(numStr)
			if err != nil {
				return model.Value{}, false, fmt.Errorf("parse integer %q: %w", numStr, err)
			}
			return dv, true, nil
		}
		f, err := strconv.ParseFloat(numStr, 64)
		if err != nil {
			return model.Value{}, false, fmt.Errorf("parse float %q: %w", numStr, err)
		}
		fv, err := model.Float64Value(f)
		if err != nil {
			return model.Value{}, false, err
		}
		return fv, true, nil
	case map[string]any:
		if len(x) == 1 {
			if rawNum, exists := x[agtypeNumericSentinel]; exists {
				numStr, ok := rawNum.(string)
				if !ok {
					return model.Value{}, false, fmt.Errorf("invalid numeric sentinel value %T", rawNum)
				}
				dv, err := model.DecimalFromString(numStr)
				if err != nil {
					return model.Value{}, false, err
				}
				return dv, true, nil
			}
		}
		rawBytes, err := json.Marshal(x)
		if err != nil {
			return model.Value{}, false, err
		}
		sv, err := model.StringValue(string(rawBytes))
		if err != nil {
			return model.Value{}, false, err
		}
		return sv, true, nil
	case []any:
		rawBytes, err := json.Marshal(x)
		if err != nil {
			return model.Value{}, false, err
		}
		sv, err := model.StringValue(string(rawBytes))
		if err != nil {
			return model.Value{}, false, err
		}
		return sv, true, nil
	default:
		return model.Value{}, false, fmt.Errorf("unsupported decoded agtype value %T", v)
	}
}

// normalizeAgtypeToJSON scans an agtype textual payload, preserves string literals verbatim,
// converts `<number>::numeric` (and `"<number>"::numeric`) outside strings into a sentinel
// JSON object so exact decimal scale is preserved, rejects non-finite float tokens
// (NaN, Infinity, -Infinity), and strips agtype type suffixes such as `::vertex`, `::edge`,
// `::path`, `::agtype`, `::integer`, `::float`, `::boolean`, `::string`.
func normalizeAgtypeToJSON(input string) (string, error) {
	var out bytes.Buffer
	out.Grow(len(input) + 32)

	n := len(input)
	i := 0
	for i < n {
		ch := input[i]

		// Handle JSON string literal
		if ch == '"' {
			endIdx, err := scanJSONString(input, i)
			if err != nil {
				return "", err
			}
			strToken := input[i:endIdx]
			suffixName, nextPos := scanTypeSuffix(input, endIdx)
			if strings.EqualFold(suffixName, "numeric") {
				var unquoted string
				if err := json.Unmarshal([]byte(strToken), &unquoted); err != nil {
					return "", fmt.Errorf("unquote numeric literal %s: %w", strToken, err)
				}
				writeNumericSentinel(&out, unquoted)
				i = nextPos
				continue
			}
			out.WriteString(strToken)
			if suffixName != "" {
				if !isSupportedAgtypeSuffix(suffixName) {
					return "", fmt.Errorf("unsupported agtype suffix ::%s", suffixName)
				}
				i = nextPos
			} else {
				i = endIdx
			}
			continue
		}

		// Handle number literal (or -Infinity)
		if ch == '-' || ch == '+' || (ch >= '0' && ch <= '9') {
			if strings.HasPrefix(input[i:], "-Infinity") || strings.HasPrefix(input[i:], "+Infinity") {
				return "", errors.New("agtype non-finite float Infinity is not allowed")
			}
			endIdx := scanNumberToken(input, i)
			if endIdx > i {
				numToken := input[i:endIdx]
				suffixName, nextPos := scanTypeSuffix(input, endIdx)
				if strings.EqualFold(suffixName, "numeric") {
					writeNumericSentinel(&out, numToken)
					i = nextPos
					continue
				}
				out.WriteString(numToken)
				if suffixName != "" {
					if !isSupportedAgtypeSuffix(suffixName) {
						return "", fmt.Errorf("unsupported agtype suffix ::%s", suffixName)
					}
					i = nextPos
				} else {
					i = endIdx
				}
				continue
			}
		}

		// Handle bare identifiers (true, false, null, NaN, Infinity)
		if isIdentStart(ch) {
			endIdx := i + 1
			for endIdx < n && isIdentPart(input[endIdx]) {
				endIdx++
			}
			ident := input[i:endIdx]
			if ident == "NaN" || ident == "Infinity" || ident == "inf" || ident == "nan" {
				return "", fmt.Errorf("agtype non-finite float %q is not allowed", ident)
			}
			out.WriteString(ident)
			suffixName, nextPos := scanTypeSuffix(input, endIdx)
			if suffixName != "" {
				if !isSupportedAgtypeSuffix(suffixName) {
					return "", fmt.Errorf("unsupported agtype suffix ::%s", suffixName)
				}
				i = nextPos
			} else {
				i = endIdx
			}
			continue
		}

		// Handle closing delimiters `}` or `]` followed by `::vertex`, `::edge`, `::path`, `::agtype`
		if ch == '}' || ch == ']' {
			out.WriteByte(ch)
			suffixName, nextPos := scanTypeSuffix(input, i+1)
			if suffixName != "" {
				if !isSupportedAgtypeSuffix(suffixName) {
					return "", fmt.Errorf("unsupported agtype suffix ::%s", suffixName)
				}
				i = nextPos
			} else {
				i++
			}
			continue
		}

		out.WriteByte(ch)
		i++
	}

	return out.String(), nil
}

func scanJSONString(s string, start int) (int, error) {
	n := len(s)
	i := start + 1
	for i < n {
		c := s[i]
		if c == '\\' {
			i += 2
			continue
		}
		if c == '"' {
			return i + 1, nil
		}
		i++
	}
	return n, errors.New("unterminated string literal in agtype")
}

func scanNumberToken(s string, start int) int {
	n := len(s)
	i := start
	if i < n && (s[i] == '-' || s[i] == '+') {
		i++
	}
	hasDigits := false
	for i < n && s[i] >= '0' && s[i] <= '9' {
		hasDigits = true
		i++
	}
	if i < n && s[i] == '.' {
		i++
		for i < n && s[i] >= '0' && s[i] <= '9' {
			hasDigits = true
			i++
		}
	}
	if !hasDigits {
		return start
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	return i
}

func scanTypeSuffix(s string, pos int) (string, int) {
	n := len(s)
	i := pos
	for i < n && unicode.IsSpace(rune(s[i])) {
		i++
	}
	if i+2 <= n && s[i] == ':' && s[i+1] == ':' {
		i += 2
		for i < n && unicode.IsSpace(rune(s[i])) {
			i++
		}
		startIdent := i
		for i < n && isIdentPart(s[i]) {
			i++
		}
		if i > startIdent {
			return s[startIdent:i], i
		}
	}
	return "", pos
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func isSupportedAgtypeSuffix(name string) bool {
	switch strings.ToLower(name) {
	case "numeric", "vertex", "edge", "path", "agtype", "integer", "int", "float", "boolean", "bool", "string", "text":
		return true
	default:
		return false
	}
}

func writeNumericSentinel(buf *bytes.Buffer, numLiteral string) {
	buf.WriteString(`{"`)
	buf.WriteString(agtypeNumericSentinel)
	buf.WriteString(`":`)
	quoted, _ := json.Marshal(strings.TrimSpace(numLiteral))
	buf.Write(quoted)
	buf.WriteByte('}')
}
