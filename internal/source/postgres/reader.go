package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
)

const defaultFetchRows = 4096

var simpleTableRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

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

type Reader struct {
	cfg               config.PostgresConfig
	dsn               string
	pool              *pgxpool.Pool
	ownsPool          bool
	dataset           string
	snapshot          string
	deduplicateLabels bool
}

var _ source.Reader = (*Reader)(nil)

func NewReader(ctx context.Context, cfg config.PostgresConfig, opts ...Option) (*Reader, error) {
	if cfg.FetchRows <= 0 {
		cfg.FetchRows = defaultFetchRows
	}
	if cfg.ReadMode == "" {
		cfg.ReadMode = "keyset"
	}
	if cfg.ReadMode != "keyset" && cfg.ReadMode != "snapshot" && cfg.ReadMode != "cursor" {
		return nil, fmt.Errorf("unsupported postgres readMode %q", cfg.ReadMode)
	}
	for i, nm := range cfg.Nodes {
		if strings.TrimSpace(nm.Query) == "" {
			return nil, fmt.Errorf("postgres node mapping[%d]: query is required", i)
		}
		if strings.TrimSpace(nm.KeyColumn) == "" {
			return nil, fmt.Errorf("postgres node mapping[%d]: keyColumn is required", i)
		}
	}
	for i, em := range cfg.Edges {
		if strings.TrimSpace(em.Query) == "" {
			return nil, fmt.Errorf("postgres edge mapping[%d]: query is required", i)
		}
		if strings.TrimSpace(em.FromColumn) == "" {
			return nil, fmt.Errorf("postgres edge mapping[%d]: fromColumn is required", i)
		}
		if strings.TrimSpace(em.ToColumn) == "" {
			return nil, fmt.Errorf("postgres edge mapping[%d]: toColumn is required", i)
		}
		if strings.TrimSpace(em.Label) == "" && strings.TrimSpace(em.LabelColumn) == "" {
			return nil, fmt.Errorf("postgres edge mapping[%d]: either label or labelColumn is required", i)
		}
	}

	ro := readerOptions{
		dsn:               resolveDefaultDSN(),
		dataset:           "postgres",
		snapshot:          "postgres",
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
		pool, err := pgxpool.New(ctx, r.dsn)
		if err != nil {
			return nil, fmt.Errorf("create postgres pool: %w", err)
		}
		r.pool = pool
		r.ownsPool = true
	}
	return r, nil
}

func NewReaderWithDSN(ctx context.Context, dsn string, cfg config.PostgresConfig) (*Reader, error) {
	return NewReader(ctx, cfg, WithDSN(dsn))
}

func NewReaderWithPool(pool *pgxpool.Pool, cfg config.PostgresConfig) (*Reader, error) {
	return NewReader(context.Background(), cfg, WithPool(pool))
}

func resolveDefaultDSN() string {
	for _, env := range []string{"POSTGRES_DSN", "PGGQL_SOURCE_DSN", "PG_SOURCE_DSN", "DATABASE_URL"} {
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
		return nil, errors.New("postgres source DSN is not configured")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect postgres source: %w", err)
	}
	r.pool = pool
	r.ownsPool = true
	return r.pool, nil
}

func (r *Reader) Inspect(ctx context.Context) (*source.Inspection, error) {
	pool, err := r.ensurePool(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire postgres connection: %w", err)
	}
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin repeatable read tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	hasher := sha256.New()
	_, _ = fmt.Fprintf(hasher, "postgres-v1:mode=%s:nodes=%d:edges=%d\n",
		r.cfg.ReadMode, len(r.cfg.Nodes), len(r.cfg.Edges))

	var totalNodes int64
	for i, nm := range r.cfg.Nodes {
		baseSQL := normalizeSubquery(nm.Query)
		countSQL := fmt.Sprintf("SELECT count(*)::bigint FROM (%s) AS _pggql_cnt", baseSQL)
		var cnt int64
		if err := tx.QueryRow(ctx, countSQL).Scan(&cnt); err != nil {
			return nil, fmt.Errorf("count postgres node mapping[%d]: %w", i, err)
		}
		totalNodes += cnt
		_, _ = fmt.Fprintf(hasher, "node:%d:scope=%s:key=%s:query=%s:rows=%d\n",
			i, nm.Scope, nm.KeyColumn, baseSQL, cnt)
	}

	var totalEdges int64
	for i, em := range r.cfg.Edges {
		baseSQL := normalizeSubquery(em.Query)
		countSQL := fmt.Sprintf("SELECT count(*)::bigint FROM (%s) AS _pggql_cnt", baseSQL)
		var cnt int64
		if err := tx.QueryRow(ctx, countSQL).Scan(&cnt); err != nil {
			return nil, fmt.Errorf("count postgres edge mapping[%d]: %w", i, err)
		}
		totalEdges += cnt
		_, _ = fmt.Fprintf(hasher, "edge:%d:scope=%s:key=%s:from=%s:to=%s:label=%s:query=%s:rows=%d\n",
			i, em.Scope, em.KeyColumn, em.FromColumn, em.ToColumn, em.Label, baseSQL, cnt)
	}

	return &source.Inspection{
		Kind:                "postgres",
		Dataset:             r.dataset,
		SnapshotFingerprint: hex.EncodeToString(hasher.Sum(nil)),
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
		return nil, fmt.Errorf("acquire postgres connection for nodes: %w", err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("begin postgres node tx: %w", err)
	}

	res := parsePostgresCursor(cursor)
	return &pgNodeIterator{
		reader:      r,
		conn:        conn,
		tx:          tx,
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
		return nil, fmt.Errorf("acquire postgres connection for edges: %w", err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("begin postgres edge tx: %w", err)
	}

	res := parsePostgresCursor(cursor)
	return &pgEdgeIterator{
		reader:      r,
		conn:        conn,
		tx:          tx,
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

type pgResumeState struct {
	hasCursor  bool
	fileIndex  int
	rowOffset  int64
	lastID     string
	hasLastKey bool
	lastKey    int64
}

func parsePostgresCursor(cursor *model.Cursor) pgResumeState {
	if cursor == nil {
		return pgResumeState{}
	}
	st := pgResumeState{
		hasCursor:  true,
		fileIndex:  cursor.MappingIndex,
		hasLastKey: cursor.HasLastKey,
		lastKey:    cursor.LastKey,
	}
	if cursor.Token != nil {
		if st.fileIndex == 0 {
			if v, ok := tokenToFileIndex(cursor.Token, "fileIndex", "mappingIndex"); ok {
				st.fileIndex = v
			}
		}
		if v, ok := tokenToInt64(cursor.Token, "rowOffset", "rowNumber", "row"); ok && v > 0 {
			st.rowOffset = v
		}
		for _, k := range []string{"lastID", "lastId", "last_id", "lastKey"} {
			if raw, exists := cursor.Token[k]; exists && raw != nil {
				st.lastID = fmt.Sprint(raw)
				break
			}
		}
	}
	if st.lastID == "" && st.hasLastKey {
		st.lastID = strconv.FormatInt(st.lastKey, 10)
	}
	return st
}

func (st pgResumeState) shouldSkip(fileIndex int, rowNumber int64, key model.Key, rawKeyStr string) bool {
	if !st.hasCursor {
		return false
	}
	if fileIndex < st.fileIndex {
		return true
	}
	if fileIndex > st.fileIndex {
		return false
	}
	if st.rowOffset > 0 {
		return rowNumber <= st.rowOffset
	}
	if st.hasLastKey && key.Type == model.KeyTypeInt64 {
		return key.Int64 <= st.lastKey
	}
	if st.lastID != "" {
		if iCur, err1 := strconv.ParseInt(rawKeyStr, 10, 64); err1 == nil {
			if iLast, err2 := strconv.ParseInt(st.lastID, 10, 64); err2 == nil {
				return iCur <= iLast
			}
		}
		return rawKeyStr <= st.lastID
	}
	return false
}

type pgNodeIterator struct {
	reader      *Reader
	conn        *pgxpool.Conn
	tx          pgx.Tx
	fileIndex   int
	rowNumber   int64
	resumeState pgResumeState

	rows   pgx.Rows
	fields []pgconn.FieldDescription
	closed bool
}

func (it *pgNodeIterator) Next(ctx context.Context) (model.NodeRecord, bool, error) {
	if it.closed {
		return model.NodeRecord{}, false, errors.New("postgres node iterator is closed")
	}
	for {
		if err := ctx.Err(); err != nil {
			return model.NodeRecord{}, false, err
		}
		if it.rows == nil {
			if it.fileIndex >= len(it.reader.cfg.Nodes) {
				return model.NodeRecord{}, false, nil
			}
			if err := it.openCurrentQuery(ctx); err != nil {
				return model.NodeRecord{}, false, err
			}
		}

		if !it.rows.Next() {
			err := it.rows.Err()
			it.rows.Close()
			it.rows = nil
			if err != nil {
				return model.NodeRecord{}, false, fmt.Errorf("iterate postgres node query[%d]: %w", it.fileIndex, err)
			}
			it.fileIndex++
			it.rowNumber = 0
			continue
		}

		it.rowNumber++
		vals, err := it.rows.Values()
		if err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("read postgres node row[%d]: %w", it.rowNumber, err)
		}

		rec, rawKeyStr, err := it.buildNodeRecord(vals)
		if err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("postgres node mapping[%d] row %d: %w", it.fileIndex, it.rowNumber, err)
		}

		if it.resumeState.shouldSkip(it.fileIndex, it.rowNumber, rec.Key, rawKeyStr) {
			continue
		}
		return rec, true, nil
	}
}

func (it *pgNodeIterator) openCurrentQuery(ctx context.Context) error {
	spec := it.reader.cfg.Nodes[it.fileIndex]
	canSeek := it.resumeState.hasCursor &&
		it.fileIndex == it.resumeState.fileIndex &&
		it.resumeState.hasLastKey &&
		canKeysetSeekQuery(spec.Query, spec.KeyColumn)

	var (
		rows pgx.Rows
		err  error
	)
	if canSeek {
		sqlStr := buildKeysetResumeQuery(spec.Query, spec.KeyColumn)
		rows, err = it.tx.Query(ctx, sqlStr, it.resumeState.lastKey)
	} else {
		sqlStr := buildOrderedQuery(spec.Query, spec.KeyColumn)
		rows, err = it.tx.Query(ctx, sqlStr)
	}
	if err != nil {
		return fmt.Errorf("query postgres node mapping[%d]: %w", it.fileIndex, err)
	}
	it.rows = rows
	it.fields = rows.FieldDescriptions()
	if canSeek {
		it.rowNumber = it.resumeState.rowOffset
	} else {
		it.rowNumber = 0
	}
	return nil
}

func (it *pgNodeIterator) buildNodeRecord(vals []any) (model.NodeRecord, string, error) {
	spec := it.reader.cfg.Nodes[it.fileIndex]
	colMap := make(map[string]int, len(it.fields))
	for i, fd := range it.fields {
		colMap[fd.Name] = i
	}

	keyIdx, ok := colMap[spec.KeyColumn]
	if !ok {
		return model.NodeRecord{}, "", fmt.Errorf("keyColumn %q not found in query result", spec.KeyColumn)
	}
	key, rawKeyStr, err := convertKeyColumn(model.KindNode, spec.Scope, vals[keyIdx], spec.Properties[spec.KeyColumn])
	if err != nil {
		return model.NodeRecord{}, "", fmt.Errorf("keyColumn %q: %w", spec.KeyColumn, err)
	}

	var rawLabels []string
	if len(spec.Labels) > 0 {
		rawLabels = append(rawLabels, spec.Labels...)
	}
	if spec.LabelsColumn != "" {
		lblIdx, ok := colMap[spec.LabelsColumn]
		if !ok {
			return model.NodeRecord{}, "", fmt.Errorf("labelsColumn %q not found in query result", spec.LabelsColumn)
		}
		dynLabels, err := extractDynamicLabels(vals[lblIdx])
		if err != nil {
			return model.NodeRecord{}, "", fmt.Errorf("labelsColumn %q: %w", spec.LabelsColumn, err)
		}
		rawLabels = append(rawLabels, dynLabels...)
	}
	labels, err := model.NormalizeNodeLabels(rawLabels, it.reader.deduplicateLabels)
	if err != nil {
		return model.NodeRecord{}, "", err
	}

	reserved := map[string]bool{
		spec.KeyColumn: true,
	}
	if spec.LabelsColumn != "" {
		reserved[spec.LabelsColumn] = true
	}

	props, err := extractRowProperties(it.fields, vals, colMap, reserved, spec.Properties)
	if err != nil {
		return model.NodeRecord{}, "", err
	}
	if err := model.ValidateProperties(props); err != nil {
		return model.NodeRecord{}, "", err
	}

	cursor := buildPostgresCursor(it.reader.snapshot, model.PhaseNodes, it.fileIndex, it.rowNumber, key, rawKeyStr)
	return model.NodeRecord{
		Key:        key,
		Labels:     labels,
		Properties: props,
		Cursor:     cursor,
	}, rawKeyStr, nil
}

func (it *pgNodeIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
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

type pgEdgeIterator struct {
	reader      *Reader
	conn        *pgxpool.Conn
	tx          pgx.Tx
	fileIndex   int
	rowNumber   int64
	resumeState pgResumeState

	rows   pgx.Rows
	fields []pgconn.FieldDescription
	closed bool
}

func (it *pgEdgeIterator) Next(ctx context.Context) (model.EdgeRecord, bool, error) {
	if it.closed {
		return model.EdgeRecord{}, false, errors.New("postgres edge iterator is closed")
	}
	for {
		if err := ctx.Err(); err != nil {
			return model.EdgeRecord{}, false, err
		}
		if it.rows == nil {
			if it.fileIndex >= len(it.reader.cfg.Edges) {
				return model.EdgeRecord{}, false, nil
			}
			if err := it.openCurrentQuery(ctx); err != nil {
				return model.EdgeRecord{}, false, err
			}
		}

		if !it.rows.Next() {
			err := it.rows.Err()
			it.rows.Close()
			it.rows = nil
			if err != nil {
				return model.EdgeRecord{}, false, fmt.Errorf("iterate postgres edge query[%d]: %w", it.fileIndex, err)
			}
			it.fileIndex++
			it.rowNumber = 0
			continue
		}

		it.rowNumber++
		vals, err := it.rows.Values()
		if err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("read postgres edge row[%d]: %w", it.rowNumber, err)
		}

		rec, rawKeyStr, err := it.buildEdgeRecord(vals)
		if err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("postgres edge mapping[%d] row %d: %w", it.fileIndex, it.rowNumber, err)
		}

		if it.resumeState.shouldSkip(it.fileIndex, it.rowNumber, rec.Key, rawKeyStr) {
			continue
		}
		return rec, true, nil
	}
}

func (it *pgEdgeIterator) openCurrentQuery(ctx context.Context) error {
	spec := it.reader.cfg.Edges[it.fileIndex]
	canSeek := it.resumeState.hasCursor &&
		it.fileIndex == it.resumeState.fileIndex &&
		it.resumeState.hasLastKey &&
		canKeysetSeekQuery(spec.Query, spec.KeyColumn)

	var (
		rows pgx.Rows
		err  error
	)
	if canSeek {
		sqlStr := buildKeysetResumeQuery(spec.Query, spec.KeyColumn)
		rows, err = it.tx.Query(ctx, sqlStr, it.resumeState.lastKey)
	} else {
		sqlStr := buildOrderedQuery(spec.Query, spec.KeyColumn)
		rows, err = it.tx.Query(ctx, sqlStr)
	}
	if err != nil {
		return fmt.Errorf("query postgres edge mapping[%d]: %w", it.fileIndex, err)
	}
	it.rows = rows
	it.fields = rows.FieldDescriptions()
	if canSeek {
		it.rowNumber = it.resumeState.rowOffset
	} else {
		it.rowNumber = 0
	}
	return nil
}

func (it *pgEdgeIterator) buildEdgeRecord(vals []any) (model.EdgeRecord, string, error) {
	spec := it.reader.cfg.Edges[it.fileIndex]
	colMap := make(map[string]int, len(it.fields))
	for i, fd := range it.fields {
		colMap[fd.Name] = i
	}

	fromIdx, ok := colMap[spec.FromColumn]
	if !ok {
		return model.EdgeRecord{}, "", fmt.Errorf("fromColumn %q not found in query result", spec.FromColumn)
	}
	fromScope := spec.FromScope
	if fromScope == "" {
		fromScope = spec.Scope
	}
	fromKey, rawFromStr, err := convertKeyColumn(model.KindNode, fromScope, vals[fromIdx], spec.Properties[spec.FromColumn])
	if err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("fromColumn %q: %w", spec.FromColumn, err)
	}

	toIdx, ok := colMap[spec.ToColumn]
	if !ok {
		return model.EdgeRecord{}, "", fmt.Errorf("toColumn %q not found in query result", spec.ToColumn)
	}
	toScope := spec.ToScope
	if toScope == "" {
		toScope = spec.Scope
	}
	toKey, rawToStr, err := convertKeyColumn(model.KindNode, toScope, vals[toIdx], spec.Properties[spec.ToColumn])
	if err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("toColumn %q: %w", spec.ToColumn, err)
	}

	label := spec.Label
	if spec.LabelColumn != "" {
		lblIdx, ok := colMap[spec.LabelColumn]
		if !ok {
			return model.EdgeRecord{}, "", fmt.Errorf("labelColumn %q not found in query result", spec.LabelColumn)
		}
		if vals[lblIdx] != nil {
			s := strings.TrimSpace(fmt.Sprint(vals[lblIdx]))
			if s != "" {
				label = s
			}
		}
	}
	if err := model.ValidateIdentifier(label); err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("invalid edge label %q: %w", label, err)
	}

	var edgeKey model.Key
	var rawKeyStr string
	if spec.KeyColumn != "" {
		keyIdx, ok := colMap[spec.KeyColumn]
		if !ok {
			return model.EdgeRecord{}, "", fmt.Errorf("keyColumn %q not found in query result", spec.KeyColumn)
		}
		if vals[keyIdx] != nil {
			edgeKey, rawKeyStr, err = convertKeyColumn(model.KindEdge, spec.Scope, vals[keyIdx], spec.Properties[spec.KeyColumn])
			if err != nil {
				return model.EdgeRecord{}, "", fmt.Errorf("keyColumn %q: %w", spec.KeyColumn, err)
			}
		}
	}
	if rawKeyStr == "" {
		rawKeyStr = fmt.Sprintf("%s:%s->%s:%s:%s:%d:%d",
			fromScope, rawFromStr, toScope, rawToStr, label, it.fileIndex, it.rowNumber)
		edgeKey = model.NewUTF8Key(model.KindEdge, spec.Scope, rawKeyStr)
	}

	directed := true
	if spec.Directed != nil {
		directed = *spec.Directed
	}
	if spec.DirectedColumn != "" {
		dirIdx, ok := colMap[spec.DirectedColumn]
		if !ok {
			return model.EdgeRecord{}, "", fmt.Errorf("directedColumn %q not found in query result", spec.DirectedColumn)
		}
		if vals[dirIdx] != nil {
			switch b := vals[dirIdx].(type) {
			case bool:
				directed = b
			case string:
				parsed, err := strconv.ParseBool(strings.TrimSpace(b))
				if err != nil {
					return model.EdgeRecord{}, "", fmt.Errorf("invalid directed boolean %q: %w", b, err)
				}
				directed = parsed
			default:
				return model.EdgeRecord{}, "", fmt.Errorf("unsupported directedColumn type %T", vals[dirIdx])
			}
		}
	}

	reserved := map[string]bool{
		spec.FromColumn: true,
		spec.ToColumn:   true,
	}
	if spec.KeyColumn != "" {
		reserved[spec.KeyColumn] = true
	}
	if spec.LabelColumn != "" {
		reserved[spec.LabelColumn] = true
	}
	if spec.DirectedColumn != "" {
		reserved[spec.DirectedColumn] = true
	}

	props, err := extractRowProperties(it.fields, vals, colMap, reserved, spec.Properties)
	if err != nil {
		return model.EdgeRecord{}, "", err
	}
	if err := model.ValidateProperties(props); err != nil {
		return model.EdgeRecord{}, "", err
	}

	cursor := buildPostgresCursor(it.reader.snapshot, model.PhaseEdges, it.fileIndex, it.rowNumber, edgeKey, rawKeyStr)
	return model.EdgeRecord{
		Key:        edgeKey,
		FromKey:    fromKey,
		ToKey:      toKey,
		Label:      label,
		Directed:   directed,
		Properties: props,
		Cursor:     cursor,
	}, rawKeyStr, nil
}

func (it *pgEdgeIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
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

func normalizeSubquery(q string) string {
	trimmed := strings.TrimSpace(q)
	trimmed = strings.TrimRight(trimmed, "; \t\r\n")
	if simpleTableRe.MatchString(trimmed) &&
		!strings.ContainsAny(trimmed, " \t\r\n()") {
		parts := strings.Split(trimmed, ".")
		for i := range parts {
			parts[i] = quoteIdent(parts[i])
		}
		return "SELECT * FROM " + strings.Join(parts, ".")
	}
	return trimmed
}

func canKeysetSeekQuery(rawQuery, keyCol string) bool {
	base := normalizeSubquery(rawQuery)
	upper := strings.ToUpper(base)
	return !strings.Contains(upper, "ORDER BY") && strings.TrimSpace(keyCol) != ""
}

func buildKeysetResumeQuery(rawQuery, keyCol string) string {
	base := normalizeSubquery(rawQuery)
	colIdent := quoteIdent(keyCol)
	return fmt.Sprintf("SELECT * FROM (%s) AS _pggql_src WHERE _pggql_src.%s > $1 ORDER BY _pggql_src.%s ASC", base, colIdent, colIdent)
}

func buildOrderedQuery(rawQuery, keyCol string) string {
	base := normalizeSubquery(rawQuery)
	upper := strings.ToUpper(base)
	if strings.Contains(upper, "ORDER BY") || strings.TrimSpace(keyCol) == "" {
		return base
	}
	return fmt.Sprintf("SELECT * FROM (%s) AS _pggql_src ORDER BY _pggql_src.%s ASC", base, quoteIdent(keyCol))
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func convertKeyColumn(kind model.ElementKind, scope string, raw any, typeOverride string) (model.Key, string, error) {
	if raw == nil {
		return model.Key{}, "", errors.New("key column value is NULL")
	}
	val, ok, err := ConvertPostgresValue(raw, typeOverride)
	if err != nil {
		return model.Key{}, "", err
	}
	if !ok {
		return model.Key{}, "", errors.New("key column value is empty/NULL")
	}
	switch val.Kind {
	case model.ValInt64:
		s := strconv.FormatInt(val.Int64, 10)
		return model.NewInt64Key(kind, scope, val.Int64), s, nil
	case model.ValString:
		if val.Str == "" {
			return model.Key{}, "", errors.New("key column string is empty")
		}
		return model.NewUTF8Key(kind, scope, val.Str), val.Str, nil
	case model.ValDecimal:
		if val.Decimal.Scale == 0 && val.Decimal.Coefficient != nil && val.Decimal.Coefficient.IsInt64() {
			i := val.Decimal.Coefficient.Int64()
			return model.NewInt64Key(kind, scope, i), strconv.FormatInt(i, 10), nil
		}
		return model.NewUTF8Key(kind, scope, val.Decimal.Text), val.Decimal.Text, nil
	default:
		s := fmt.Sprint(raw)
		return model.NewUTF8Key(kind, scope, s), s, nil
	}
}

func extractDynamicLabels(raw any) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case []string:
		var out []string
		for _, s := range v {
			s = strings.TrimSpace(s)
			if s != "" {
				out = append(out, s)
			}
		}
		return out, nil
	case []any:
		var out []string
		for _, item := range v {
			if item == nil {
				continue
			}
			s := strings.TrimSpace(fmt.Sprint(item))
			if s != "" {
				out = append(out, s)
			}
		}
		return out, nil
	case string:
		var out []string
		for _, part := range strings.Split(v, ";") {
			part = strings.TrimSpace(part)
			if part != "" {
				out = append(out, part)
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported labels column value type %T", raw)
	}
}

func isTypeKeyword(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "bool", "boolean",
		"int", "int64", "bigint", "integer",
		"float", "float64", "float8", "double",
		"decimal", "numeric", "exact",
		"string", "text", "utf8":
		return true
	default:
		return false
	}
}

func extractRowProperties(
	fields []pgconn.FieldDescription,
	vals []any,
	colMap map[string]int,
	reserved map[string]bool,
	configured map[string]string,
) (map[string]model.Value, error) {
	props := make(map[string]model.Value)
	handledCols := make(map[string]bool)

	if len(configured) > 0 {
		keys := make([]string, 0, len(configured))
		for k := range configured {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		for _, key := range keys {
			target := configured[key]
			if reserved[key] && isTypeKeyword(target) {
				continue
			}
			// Determine whether configured[key] is a type override for column `key`
			// or a column mapping `propName (key) -> sourceCol (target)`.
			var propName, colName, typeOverride string
			if idx, keyIsCol := colMap[key]; keyIsCol && isTypeKeyword(target) {
				_ = idx
				propName = key
				colName = key
				typeOverride = target
			} else if _, targetIsCol := colMap[target]; targetIsCol {
				propName = key
				colName = target
			} else if isTypeKeyword(target) {
				return nil, fmt.Errorf("configured column %q not found in query result", key)
			} else {
				return nil, fmt.Errorf("property %q references missing column %q", key, target)
			}

			if err := model.ValidateIdentifier(propName); err != nil {
				return nil, fmt.Errorf("invalid property name %q: %w", propName, err)
			}
			colIdx := colMap[colName]
			handledCols[colName] = true

			val, ok, err := ConvertPostgresValue(vals[colIdx], typeOverride)
			if err != nil {
				return nil, fmt.Errorf("property %q (column %q): %w", propName, colName, err)
			}
			if ok {
				props[propName] = val
			}
		}
	}

	for idx, fd := range fields {
		colName := fd.Name
		if reserved[colName] || handledCols[colName] {
			continue
		}
		if err := model.ValidateIdentifier(colName); err != nil {
			return nil, fmt.Errorf("invalid column identifier %q: %w", colName, err)
		}
		val, ok, err := ConvertPostgresValue(vals[idx], "")
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", colName, err)
		}
		if ok {
			props[colName] = val
		}
	}

	return props, nil
}

// ConvertPostgresValue converts a decoded pgx value into a model.Value.
// Returns (value, true, nil) for non-null values, or (zero, false, nil) when NULL/omitted.
func ConvertPostgresValue(raw any, typeOverride string) (model.Value, bool, error) {
	if raw == nil {
		return model.Value{}, false, nil
	}

	var native model.Value
	switch v := raw.(type) {
	case bool:
		native = model.BoolValue(v)
	case pgtype.Bool:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		native = model.BoolValue(v.Bool)
	case int8:
		native = model.Int64Value(int64(v))
	case int16:
		native = model.Int64Value(int64(v))
	case int32:
		native = model.Int64Value(int64(v))
	case int64:
		native = model.Int64Value(v)
	case int:
		native = model.Int64Value(int64(v))
	case uint8:
		native = model.Int64Value(int64(v))
	case uint16:
		native = model.Int64Value(int64(v))
	case uint32:
		native = model.Int64Value(int64(v))
	case uint64:
		if v > math.MaxInt64 {
			return model.Value{}, false, fmt.Errorf("uint64 value %d overflows int64", v)
		}
		native = model.Int64Value(int64(v))
	case pgtype.Int2:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		native = model.Int64Value(int64(v.Int16))
	case pgtype.Int4:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		native = model.Int64Value(int64(v.Int32))
	case pgtype.Int8:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		native = model.Int64Value(v.Int64)
	case float32:
		fv, err := model.Float64Value(float64(v))
		if err != nil {
			return model.Value{}, false, err
		}
		native = fv
	case float64:
		fv, err := model.Float64Value(v)
		if err != nil {
			return model.Value{}, false, err
		}
		native = fv
	case pgtype.Float4:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		fv, err := model.Float64Value(float64(v.Float32))
		if err != nil {
			return model.Value{}, false, err
		}
		native = fv
	case pgtype.Float8:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		fv, err := model.Float64Value(v.Float64)
		if err != nil {
			return model.Value{}, false, err
		}
		native = fv
	case pgtype.Numeric:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		decStr, err := formatPgNumeric(v)
		if err != nil {
			return model.Value{}, false, err
		}
		dv, err := model.DecimalFromString(decStr)
		if err != nil {
			return model.Value{}, false, err
		}
		native = dv
	case string:
		sv, err := model.StringValue(v)
		if err != nil {
			return model.Value{}, false, err
		}
		native = sv
	case pgtype.Text:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		sv, err := model.StringValue(v.String)
		if err != nil {
			return model.Value{}, false, err
		}
		native = sv
	case time.Time:
		sv, err := model.StringValue(v.UTC().Format(time.RFC3339Nano))
		if err != nil {
			return model.Value{}, false, err
		}
		native = sv
	case pgtype.Timestamptz:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		sv, err := model.StringValue(v.Time.UTC().Format(time.RFC3339Nano))
		if err != nil {
			return model.Value{}, false, err
		}
		native = sv
	case pgtype.Timestamp:
		if !v.Valid {
			return model.Value{}, false, nil
		}
		sv, err := model.StringValue(v.Time.UTC().Format(time.RFC3339Nano))
		if err != nil {
			return model.Value{}, false, err
		}
		native = sv
	case [16]byte:
		u := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", v[0:4], v[4:6], v[6:8], v[8:10], v[10:16])
		sv, err := model.StringValue(u)
		if err != nil {
			return model.Value{}, false, err
		}
		native = sv
	default:
		return model.Value{}, false, fmt.Errorf("unsupported postgres column value type %T", raw)
	}

	if strings.TrimSpace(typeOverride) == "" {
		return native, true, nil
	}
	coerced, err := applyTypeOverride(native, typeOverride)
	if err != nil {
		return model.Value{}, false, err
	}
	return coerced, true, nil
}

func formatPgNumeric(num pgtype.Numeric) (string, error) {
	if num.NaN || num.InfinityModifier != pgtype.Finite {
		return "", errors.New("postgres numeric must be finite")
	}
	coeff := num.Int
	if coeff == nil {
		coeff = big.NewInt(0)
	}
	neg := coeff.Sign() < 0
	absDigits := new(big.Int).Abs(coeff).String()

	if num.Exp >= 0 {
		if coeff.Sign() == 0 {
			return "0", nil
		}
		s := absDigits + strings.Repeat("0", int(num.Exp))
		if neg {
			return "-" + s, nil
		}
		return s, nil
	}

	scale := int(-num.Exp)
	var formatted string
	if len(absDigits) <= scale {
		frac := strings.Repeat("0", scale-len(absDigits)) + absDigits
		formatted = "0." + frac
	} else {
		split := len(absDigits) - scale
		formatted = absDigits[:split] + "." + absDigits[split:]
	}
	if neg && coeff.Sign() != 0 {
		formatted = "-" + formatted
	}
	return formatted, nil
}

func applyTypeOverride(val model.Value, override string) (model.Value, error) {
	target := strings.ToLower(strings.TrimSpace(override))
	switch target {
	case "", "auto":
		return val, nil
	case "bool", "boolean":
		switch val.Kind {
		case model.ValBool:
			return val, nil
		case model.ValString:
			b, err := strconv.ParseBool(strings.TrimSpace(val.Str))
			if err != nil {
				return model.Value{}, err
			}
			return model.BoolValue(b), nil
		default:
			return model.Value{}, fmt.Errorf("cannot convert %v to bool", val.Kind)
		}
	case "int", "int64", "bigint", "integer":
		switch val.Kind {
		case model.ValInt64:
			return val, nil
		case model.ValString:
			i, err := strconv.ParseInt(strings.TrimSpace(val.Str), 10, 64)
			if err != nil {
				return model.Value{}, err
			}
			return model.Int64Value(i), nil
		case model.ValDecimal:
			if val.Decimal.Scale == 0 && val.Decimal.Coefficient != nil && val.Decimal.Coefficient.IsInt64() {
				return model.Int64Value(val.Decimal.Coefficient.Int64()), nil
			}
			return model.Value{}, fmt.Errorf("decimal %q cannot be converted to exact int64", val.Decimal.Text)
		default:
			return model.Value{}, fmt.Errorf("cannot convert %v to int64", val.Kind)
		}
	case "float", "float64", "float8", "double":
		switch val.Kind {
		case model.ValFloat64:
			return val, nil
		case model.ValInt64:
			return model.Float64Value(float64(val.Int64))
		case model.ValDecimal:
			f, err := strconv.ParseFloat(val.Decimal.Text, 64)
			if err != nil {
				return model.Value{}, err
			}
			return model.Float64Value(f)
		case model.ValString:
			f, err := strconv.ParseFloat(strings.TrimSpace(val.Str), 64)
			if err != nil {
				return model.Value{}, err
			}
			return model.Float64Value(f)
		default:
			return model.Value{}, fmt.Errorf("cannot convert %v to float64", val.Kind)
		}
	case "decimal", "numeric", "exact":
		switch val.Kind {
		case model.ValDecimal:
			return val, nil
		case model.ValInt64:
			return model.DecimalFromString(strconv.FormatInt(val.Int64, 10))
		case model.ValString:
			return model.DecimalFromString(val.Str)
		case model.ValFloat64:
			return model.DecimalFromString(strconv.FormatFloat(val.Float64, 'f', -1, 64))
		default:
			return model.Value{}, fmt.Errorf("cannot convert %v to decimal", val.Kind)
		}
	case "string", "text", "utf8":
		switch val.Kind {
		case model.ValString:
			return val, nil
		case model.ValInt64:
			return model.StringValue(strconv.FormatInt(val.Int64, 10))
		case model.ValFloat64:
			return model.StringValue(strconv.FormatFloat(val.Float64, 'g', -1, 64))
		case model.ValDecimal:
			return model.StringValue(val.Decimal.Text)
		case model.ValBool:
			return model.StringValue(strconv.FormatBool(val.Bool))
		default:
			return model.Value{}, fmt.Errorf("cannot convert %v to string", val.Kind)
		}
	default:
		return model.Value{}, fmt.Errorf("unsupported column type override %q", override)
	}
}

func buildPostgresCursor(
	snapshot string,
	phase model.Phase,
	fileIndex int,
	rowNumber int64,
	key model.Key,
	rawKeyStr string,
) model.Cursor {
	c := model.Cursor{
		Snapshot:     snapshot,
		Phase:        phase,
		MappingIndex: fileIndex,
		Token: map[string]any{
			"fileIndex":    fileIndex,
			"mappingIndex": fileIndex,
			"rowOffset":    rowNumber,
			"lastID":       rawKeyStr,
		},
	}
	if key.Type == model.KeyTypeInt64 {
		c.HasLastKey = true
		c.LastKey = key.Int64
	}
	return c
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
