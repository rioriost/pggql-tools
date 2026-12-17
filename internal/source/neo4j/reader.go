package neo4j

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
)

const (
	defaultFetchRows     = 10000
	neo4jParallelMinSpan = 50000
	neo4jParallelStep    = 50000
	neo4jParallelWorkers = 8
	neo4jParallelWindow  = 16
)

var _ source.Reader = (*Reader)(nil)

// Option configures additional connection or key-extraction settings on a Neo4j Reader.
type Option func(*readerOptions)

type readerOptions struct {
	uri               string
	username          string
	password          string
	hasBasicAuth      bool
	database          string
	dataset           string
	snapshot          string
	keyStrategy       string
	nodeKeyProperty   string
	edgeKeyProperty   string
	scope             string
	deduplicateLabels bool
	driver            neo4j.Driver
}

// WithURI overrides the Neo4j Bolt/Neo4j URI.
func WithURI(uri string) Option {
	return func(o *readerOptions) {
		o.uri = strings.TrimSpace(uri)
	}
}

// WithAuth overrides basic authentication credentials.
func WithAuth(username, password string) Option {
	return func(o *readerOptions) {
		o.username = username
		o.password = password
		o.hasBasicAuth = true
	}
}

// WithDatabase sets the target Neo4j database name.
func WithDatabase(database string) Option {
	return func(o *readerOptions) {
		o.database = strings.TrimSpace(database)
	}
}

// WithKeyStrategy configures whether node/edge keys use Neo4j internal IDs ("id") or properties ("property").
func WithKeyStrategy(strategy, nodeKeyProperty, edgeKeyProperty string) Option {
	return func(o *readerOptions) {
		o.keyStrategy = strings.ToLower(strings.TrimSpace(strategy))
		o.nodeKeyProperty = strings.TrimSpace(nodeKeyProperty)
		o.edgeKeyProperty = strings.TrimSpace(edgeKeyProperty)
	}
}

// WithDeduplicateLabels configures whether duplicate node labels are deduplicated during normalization.
func WithDeduplicateLabels(dedup bool) Option {
	return func(o *readerOptions) {
		o.deduplicateLabels = dedup
	}
}

// WithDriver supplies a pre-configured Neo4j driver instance.
func WithDriver(driver neo4j.Driver) Option {
	return func(o *readerOptions) {
		o.driver = driver
	}
}

// WithSourceConfig applies top-level SourceConfig settings (URIEnv, AuthEnv, Database, Dataset, Snapshot, NodeKey, EdgeKey).
func WithSourceConfig(src config.SourceConfig) Option {
	return func(o *readerOptions) {
		if src.URIEnv != "" {
			if v := strings.TrimSpace(os.Getenv(src.URIEnv)); v != "" {
				o.uri = v
			}
		}
		if src.AuthEnv != "" {
			if v := strings.TrimSpace(os.Getenv(src.AuthEnv)); v != "" {
				user, pass, ok := parseNeo4jAuthString(v)
				if ok {
					o.username = user
					o.password = pass
					o.hasBasicAuth = true
				}
			}
		}
		if src.Database != "" {
			o.database = strings.TrimSpace(src.Database)
		}
		if src.Dataset != "" {
			o.dataset = strings.TrimSpace(src.Dataset)
		}
		if src.Snapshot != "" {
			o.snapshot = strings.TrimSpace(src.Snapshot)
		}
		if prop, isProp := parseKeyPropertyExpr(src.NodeKey, "n"); isProp {
			o.keyStrategy = "property"
			o.nodeKeyProperty = prop
		}
		if prop, isProp := parseKeyPropertyExpr(src.EdgeKey, "r"); isProp {
			o.edgeKeyProperty = prop
		}
	}
}

// Reader implements source.Reader for Neo4j via Bolt/Cypher.
type Reader struct {
	cfg               config.Neo4jConfig
	driver            neo4j.Driver
	ownsDriver        bool
	database          string
	dataset           string
	snapshot          string
	scope             string
	keyStrategy       string
	nodeKeyProperty   string
	edgeKeyProperty   string
	deduplicateLabels bool
}

// NewReader creates a Neo4j source Reader from config.Neo4jConfig and optional functional options.
func NewReader(ctx context.Context, cfg config.Neo4jConfig, opts ...Option) (*Reader, error) {
	_ = ctx
	if cfg.FetchRows <= 0 {
		cfg.FetchRows = defaultFetchRows
	}

	ro := readerOptions{
		uri:               strings.TrimSpace(os.Getenv("NEO4J_URI")),
		database:          strings.TrimSpace(os.Getenv("NEO4J_DATABASE")),
		keyStrategy:       strings.ToLower(strings.TrimSpace(os.Getenv("NEO4J_KEY_STRATEGY"))),
		nodeKeyProperty:   strings.TrimSpace(os.Getenv("NEO4J_NODE_KEY_PROPERTY")),
		edgeKeyProperty:   strings.TrimSpace(os.Getenv("NEO4J_EDGE_KEY_PROPERTY")),
		deduplicateLabels: true,
	}
	if authEnv := strings.TrimSpace(os.Getenv("NEO4J_AUTH")); authEnv != "" {
		if u, p, ok := parseNeo4jAuthString(authEnv); ok {
			ro.username = u
			ro.password = p
			ro.hasBasicAuth = true
		}
	} else {
		user := strings.TrimSpace(os.Getenv("NEO4J_USERNAME"))
		if user == "" {
			user = strings.TrimSpace(os.Getenv("NEO4J_USER"))
		}
		pass := os.Getenv("NEO4J_PASSWORD")
		if user != "" || pass != "" {
			ro.username = user
			ro.password = pass
			ro.hasBasicAuth = true
		}
	}

	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}

	if ro.uri == "" {
		ro.uri = "bolt://localhost:7687"
	}
	if ro.database == "" {
		ro.database = "neo4j"
	}
	if ro.dataset == "" {
		ro.dataset = ro.database
	}
	if ro.keyStrategy == "" {
		if ro.nodeKeyProperty != "" {
			ro.keyStrategy = "property"
		} else {
			ro.keyStrategy = "id"
		}
	}

	if ro.keyStrategy == "property" && ro.nodeKeyProperty != "" {
		if err := model.ValidateIdentifier(ro.nodeKeyProperty); err != nil {
			return nil, fmt.Errorf("invalid neo4j node key property %q: %w", ro.nodeKeyProperty, err)
		}
	}
	if ro.edgeKeyProperty != "" {
		if err := model.ValidateIdentifier(ro.edgeKeyProperty); err != nil {
			return nil, fmt.Errorf("invalid neo4j edge key property %q: %w", ro.edgeKeyProperty, err)
		}
	}

	drv := ro.driver
	ownsDriver := false
	if drv == nil {
		var auth neo4j.AuthToken
		if ro.hasBasicAuth {
			auth = neo4j.BasicAuth(ro.username, ro.password, "")
		} else {
			auth = neo4j.NoAuth()
		}
		created, err := neo4j.NewDriver(ro.uri, auth)
		if err != nil {
			return nil, fmt.Errorf("create neo4j driver: %w", err)
		}
		drv = created
		ownsDriver = true
	}

	return &Reader{
		cfg:               cfg,
		driver:            drv,
		ownsDriver:        ownsDriver,
		database:          ro.database,
		dataset:           ro.dataset,
		snapshot:          ro.snapshot,
		scope:             ro.scope,
		keyStrategy:       ro.keyStrategy,
		nodeKeyProperty:   ro.nodeKeyProperty,
		edgeKeyProperty:   ro.edgeKeyProperty,
		deduplicateLabels: ro.deduplicateLabels,
	}, nil
}

// NewFromSource constructs a Neo4j Reader from a top-level config.SourceConfig.
func NewFromSource(ctx context.Context, src config.SourceConfig, deduplicateLabels bool) (*Reader, error) {
	var ncfg config.Neo4jConfig
	if src.Neo4j != nil {
		ncfg = *src.Neo4j
	}
	return NewReader(
		ctx,
		ncfg,
		WithSourceConfig(src),
		WithDeduplicateLabels(deduplicateLabels),
	)
}

// NewReaderFromSource constructs a Neo4j Reader from config.SourceConfig and config.MappingConfig.
func NewReaderFromSource(ctx context.Context, src config.SourceConfig, mapping config.MappingConfig) (*Reader, error) {
	dedup := mapping.Labels == "" || mapping.Labels == "deduplicate"
	return NewFromSource(ctx, src, dedup)
}

// WithMeta sets dataset, snapshot, and label deduplication metadata on the Reader.
func (r *Reader) WithMeta(dataset, snapshot string, deduplicateLabels bool) *Reader {
	if dataset != "" {
		r.dataset = dataset
	}
	if snapshot != "" {
		r.snapshot = snapshot
	}
	r.deduplicateLabels = deduplicateLabels
	return r
}

// Close closes the underlying Neo4j driver if owned by this Reader.
func (r *Reader) Close() error {
	if r.driver != nil && r.ownsDriver {
		return r.driver.Close(context.Background())
	}
	return nil
}

// Inspect queries node and relationship counts and labels/types via Cypher.
func (r *Reader) Inspect(ctx context.Context) (*source.Inspection, error) {
	session := r.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: r.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	var nodeCount int64
	var labelCountParts []string
	if strings.TrimSpace(r.cfg.NodeQuery) == "" && len(r.cfg.NodeLabels) > 0 {
		for _, lbl := range r.cfg.NodeLabels {
			cnt, err := r.queryCount(ctx, session, "MATCH (n:"+cypherBacktickIdent(lbl)+") RETURN count(n) AS cnt")
			if err != nil {
				return nil, fmt.Errorf("inspect neo4j node count for label %q: %w", lbl, err)
			}
			nodeCount += cnt
			labelCountParts = append(labelCountParts, fmt.Sprintf("%s=%d", lbl, cnt))
		}
	} else {
		var err error
		nodeCount, err = r.queryCount(ctx, session, "MATCH (n) RETURN count(n) AS cnt")
		if err != nil {
			return nil, fmt.Errorf("inspect neo4j node count: %w", err)
		}
	}

	var edgeCount int64
	var typeCountParts []string
	if strings.TrimSpace(r.cfg.EdgeQuery) == "" && len(r.cfg.EdgeTypes) > 0 {
		for _, et := range r.cfg.EdgeTypes {
			cnt, err := r.queryCount(ctx, session, "MATCH ()-[r:"+cypherBacktickIdent(et)+"]->() RETURN count(r) AS cnt")
			if err != nil {
				return nil, fmt.Errorf("inspect neo4j edge count for type %q: %w", et, err)
			}
			edgeCount += cnt
			typeCountParts = append(typeCountParts, fmt.Sprintf("%s=%d", et, cnt))
		}
	} else {
		var err error
		edgeCount, err = r.queryCount(ctx, session, "MATCH ()-[rel]->() RETURN count(rel) AS cnt")
		if err != nil {
			return nil, fmt.Errorf("inspect neo4j edge count: %w", err)
		}
	}

	// A strict "key > cursor" seek is exhaustive only for a total, unique key.
	// Validate the exact selection independently of the paginated reader.
	if r.usePropertyNodeKey() && strings.TrimSpace(r.cfg.NodeQuery) == "" {
		if err := r.checkKeys(ctx, session, "n", r.cfg.NodeLabels, r.nodeKeyProperty); err != nil {
			return nil, err
		}
	}
	if r.edgeKeyProperty != "" && strings.TrimSpace(r.cfg.EdgeQuery) == "" {
		if err := r.checkKeys(ctx, session, "r", r.cfg.EdgeTypes, r.edgeKeyProperty); err != nil {
			return nil, err
		}
	}

	labels, err := r.queryStringColumn(
		ctx,
		session,
		"CALL db.labels() YIELD label RETURN label ORDER BY label",
		"MATCH (n) UNWIND labels(n) AS label RETURN DISTINCT label ORDER BY label",
		"label",
	)
	if err != nil {
		if len(r.cfg.NodeLabels) > 0 {
			labels = append([]string(nil), r.cfg.NodeLabels...)
		} else {
			return nil, fmt.Errorf("inspect neo4j labels: %w", err)
		}
	}

	relTypes, err := r.queryStringColumn(
		ctx,
		session,
		"CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType ORDER BY relationshipType",
		"MATCH ()-[rel]->() RETURN DISTINCT type(rel) AS relationshipType ORDER BY relationshipType",
		"relationshipType",
	)
	if err != nil {
		if len(r.cfg.EdgeTypes) > 0 {
			relTypes = append([]string(nil), r.cfg.EdgeTypes...)
		} else {
			return nil, fmt.Errorf("inspect neo4j relationship types: %w", err)
		}
	}

	fingerprint := r.snapshot
	if fingerprint == "" || len(labelCountParts) > 0 || len(typeCountParts) > 0 {
		fpInput := fmt.Sprintf(
			"neo4j:%s:nodes=%d:edges=%d:labels=%s:types=%s",
			r.database,
			nodeCount,
			edgeCount,
			strings.Join(labels, ","),
			strings.Join(relTypes, ","),
		)
		if len(labelCountParts) > 0 || len(typeCountParts) > 0 {
			fpInput += fmt.Sprintf(":labelCounts=%s:typeCounts=%s",
				strings.Join(labelCountParts, ","),
				strings.Join(typeCountParts, ","),
			)
		}
		sum := sha256.Sum256([]byte(fpInput))
		fingerprint = "sha256:" + hex.EncodeToString(sum[:16])
	}

	return &source.Inspection{
		Kind:                "neo4j",
		ExactCounts:         strings.TrimSpace(r.cfg.NodeQuery) == "" && strings.TrimSpace(r.cfg.EdgeQuery) == "",
		Dataset:             r.dataset,
		SnapshotFingerprint: fingerprint,
		EstimatedNodes:      nodeCount,
		EstimatedEdges:      edgeCount,
		SupportsResume:      true,
		Metadata: map[string]any{
			"database":          r.database,
			"labels":            labels,
			"relationshipTypes": relTypes,
		},
	}, nil
}

func (r *Reader) checkKeys(ctx context.Context, session neo4j.Session, variable string, labels []string, property string) error {
	if len(labels) == 0 {
		labels = []string{""}
	}
	for _, label := range labels {
		match := variable
		if label != "" {
			match += ":" + cypherBacktickIdent(label)
		}
		if variable == "n" {
			match = "(" + match + ")"
		} else {
			match = "()-[" + match + "]->()"
		}
		// count(DISTINCT ...) excludes null. Reject heterogeneous keys too:
		// numeric and string values do not share a cursor comparison domain.
		query := "MATCH " + match + " WITH " + variable + "." + cypherBacktickIdent(property) + " AS k " +
			"RETURN count(*) AS total, count(DISTINCT k) AS keys, count(CASE WHEN k = toString(k) THEN 1 END) AS strings"
		result, err := session.Run(ctx, query, nil)
		if err != nil {
			return fmt.Errorf("inspect neo4j keys: %w", err)
		}
		if !result.Next(ctx) {
			return fmt.Errorf("missing key validation result for %s: %v", match, result.Err())
		}
		record := result.Record()
		count := func(name string) int64 {
			v, _ := record.Get(name)
			n, ok := v.(int64)
			if !ok {
				return -1
			}
			return n
		}
		total, keys, text := count("total"), count("keys"), count("strings")
		if result.Next(ctx) || result.Err() != nil {
			return fmt.Errorf("invalid key validation result: %v", result.Err())
		}
		if total < 0 || keys != total || (text != 0 && text != total) {
			return fmt.Errorf("neo4j %s.%s requires a non-null, unique, consistently typed key (%d entities, %d distinct keys)", match, property, total, keys)
		}
	}
	return nil
}

func (r *Reader) queryCount(ctx context.Context, session neo4j.Session, cypher string) (int64, error) {
	res, err := session.Run(ctx, cypher, nil)
	if err != nil {
		return 0, err
	}
	if !res.Next(ctx) {
		if err := res.Err(); err != nil {
			return 0, err
		}
		return 0, nil
	}
	val, ok := res.Record().Get("cnt")
	if !ok || val == nil {
		return 0, nil
	}
	cnt, ok := val.(int64)
	if !ok {
		return 0, fmt.Errorf("unexpected count type %T", val)
	}
	return cnt, res.Err()
}

func (r *Reader) queryStringColumn(ctx context.Context, session neo4j.Session, primaryCypher, fallbackCypher, col string) ([]string, error) {
	out, err := r.runStringQuery(ctx, session, primaryCypher, col)
	if err == nil {
		return out, nil
	}
	return r.runStringQuery(ctx, session, fallbackCypher, col)
}

func (r *Reader) runStringQuery(ctx context.Context, session neo4j.Session, cypher, col string) ([]string, error) {
	res, err := session.Run(ctx, cypher, nil)
	if err != nil {
		return nil, err
	}
	var values []string
	for res.Next(ctx) {
		raw, ok := res.Record().Get(col)
		if !ok || raw == nil {
			continue
		}
		if s, ok := raw.(string); ok {
			values = append(values, s)
		}
	}
	if err := res.Err(); err != nil {
		return nil, err
	}
	return values, nil
}

// OpenNodes opens a deterministic streaming NodeIterator starting after cursor (if provided).
func (r *Reader) OpenNodes(ctx context.Context, cursor *model.Cursor) (source.NodeIterator, error) {
	_ = ctx
	it := &nodeIterator{
		reader:    r,
		batchRows: r.cfg.FetchRows,
		lastInt:   -1,
	}
	if it.batchRows <= 0 {
		it.batchRows = defaultFetchRows
	}
	if cursor != nil {
		it.labelIndex = cursor.MappingIndex
		if cursor.HasLastKey {
			it.hasLastInt = true
			it.lastInt = cursor.LastKey
			if !r.usePropertyNodeKey() {
				it.lastID = cursor.LastKey
			}
		}
		if cursor.Token != nil {
			if rawIdx, ok := cursor.Token["labelIndex"]; ok && rawIdx != nil {
				if idx, ok := asInt(rawIdx); ok {
					it.labelIndex = idx
				}
			}
			if rawID, ok := cursor.Token["lastId"]; ok && rawID != nil {
				if i, ok := asInt64(rawID); ok {
					it.lastPropVal = i
					it.lastID = i
					if !it.hasLastInt {
						it.hasLastInt = true
						it.lastInt = i
					}
				} else {
					it.lastPropVal = rawID
					it.lastID = rawID
				}
			} else if rawKey, ok := cursor.Token["lastKey"]; ok && rawKey != nil {
				if i, ok := asInt64(rawKey); ok {
					it.lastPropVal = i
					it.lastID = i
				} else {
					it.lastPropVal = rawKey
					it.lastID = rawKey
				}
			}
		}
		if it.lastID == nil && cursor.HasLastKey {
			it.lastID = cursor.LastKey
		}
	}
	return it, nil
}

// OpenEdges opens a deterministic streaming EdgeIterator starting after cursor (if provided).
func (r *Reader) OpenEdges(ctx context.Context, cursor *model.Cursor) (source.EdgeIterator, error) {
	_ = ctx
	it := &edgeIterator{
		reader:    r,
		batchRows: r.cfg.FetchRows,
		lastInt:   -1,
	}
	if it.batchRows <= 0 {
		it.batchRows = defaultFetchRows
	}
	if cursor != nil {
		it.typeIndex = cursor.MappingIndex
		if cursor.HasLastKey {
			it.hasLastInt = true
			it.lastInt = cursor.LastKey
			if r.edgeKeyProperty == "" {
				it.lastID = cursor.LastKey
			}
		}
		if cursor.Token != nil {
			if rawIdx, ok := cursor.Token["typeIndex"]; ok && rawIdx != nil {
				if idx, ok := asInt(rawIdx); ok {
					it.typeIndex = idx
				}
			}
			if rawID, ok := cursor.Token["lastId"]; ok && rawID != nil {
				if i, ok := asInt64(rawID); ok {
					it.lastPropVal = i
					it.lastID = i
					if !it.hasLastInt {
						it.hasLastInt = true
						it.lastInt = i
					}
				} else {
					it.lastPropVal = rawID
					it.lastID = rawID
				}
			} else if rawKey, ok := cursor.Token["lastKey"]; ok && rawKey != nil {
				if i, ok := asInt64(rawKey); ok {
					it.lastPropVal = i
					it.lastID = i
				} else {
					it.lastPropVal = rawKey
					it.lastID = rawKey
				}
			}
		}
		if it.lastID == nil && cursor.HasLastKey {
			it.lastID = cursor.LastKey
		}
	}
	return it, nil
}

type neo4jNodeChunkResult struct {
	records    []model.NodeRecord
	lastCursor any
	lastInt    int64
	hasLastInt bool
	err        error
}

type neo4jNodeIterator = nodeIterator

type nodeIterator struct {
	reader             *Reader
	batchRows          int
	labelIndex         int
	lastID             any
	hasLastInt         bool
	lastInt            int64
	lastPropVal        any
	buffer             []model.NodeRecord
	index              int
	exhausted          bool
	customRan          bool
	triedRangeForLabel bool
	orderedCh          <-chan chan neo4jNodeChunkResult
	rangeCancel        context.CancelFunc
	rangeDone          <-chan struct{}
}

func (it *nodeIterator) closeRangeStream() {
	if it.rangeCancel != nil {
		it.rangeCancel()
		it.rangeCancel = nil
	}
	if it.rangeDone != nil {
		<-it.rangeDone
		it.rangeDone = nil
	}
	it.orderedCh = nil
}

func (it *nodeIterator) Next(ctx context.Context) (model.NodeRecord, bool, error) {
	for it.index >= len(it.buffer) {
		if it.exhausted {
			return model.NodeRecord{}, false, nil
		}
		if err := it.fetchNextBatch(ctx); err != nil {
			return model.NodeRecord{}, false, err
		}
		if len(it.buffer) == 0 {
			it.exhausted = true
			return model.NodeRecord{}, false, nil
		}
	}
	rec := it.buffer[it.index]
	it.index++
	return rec, true, nil
}

func (it *nodeIterator) Close() error {
	it.closeRangeStream()
	it.buffer = nil
	it.exhausted = true
	return nil
}

func (it *nodeIterator) advanceLabel() {
	it.closeRangeStream()
	it.labelIndex++
	it.triedRangeForLabel = false
	it.lastID = nil
	it.hasLastInt = false
	it.lastInt = -1
	it.lastPropVal = nil
}

func (it *nodeIterator) fetchNextBatch(ctx context.Context) error {
	it.buffer = nil
	it.index = 0

	if strings.TrimSpace(it.reader.cfg.NodeQuery) == "" && len(it.reader.cfg.NodeLabels) > 0 {
		for it.labelIndex < len(it.reader.cfg.NodeLabels) {
			label := it.reader.cfg.NodeLabels[it.labelIndex]

			if it.orderedCh == nil && !it.triedRangeForLabel {
				it.triedRangeForLabel = true
				started, empty, err := it.tryStartLabelRangeStream(ctx, label)
				if err != nil {
					return err
				}
				if empty {
					it.advanceLabel()
					continue
				}
				_ = started
			}

			if it.orderedCh != nil {
				advanced := false
				for {
					var (
						resCh chan neo4jNodeChunkResult
						ok    bool
					)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case resCh, ok = <-it.orderedCh:
					}
					if !ok {
						it.advanceLabel()
						advanced = true
						break
					}
					var chunk neo4jNodeChunkResult
					select {
					case <-ctx.Done():
						return ctx.Err()
					case chunk = <-resCh:
					}
					if chunk.err != nil {
						it.closeRangeStream()
						return chunk.err
					}
					if len(chunk.records) == 0 {
						continue
					}
					if chunk.hasLastInt {
						it.hasLastInt = true
						it.lastInt = chunk.lastInt
					}
					if chunk.lastCursor != nil {
						it.lastPropVal = chunk.lastCursor
						it.lastID = chunk.lastCursor
					}
					it.buffer = chunk.records
					return nil
				}
				if advanced {
					continue
				}
			}

			cypher, params := it.reader.buildNodeLabelQuery(label, it.lastID, it.batchRows)

			session := it.reader.driver.NewSession(ctx, neo4j.SessionConfig{
				DatabaseName: it.reader.database,
				AccessMode:   neo4j.AccessModeRead,
			})
			res, err := session.Run(ctx, cypher, params)
			if err != nil {
				_ = session.Close(ctx)
				return fmt.Errorf("neo4j node query for label %q failed: %w", label, err)
			}

			batch := make([]model.NodeRecord, 0, it.batchRows)
			for res.Next(ctx) {
				rec := res.Record()
				nodeRec, rawCursorVal, rawIntID, hasIntID, err := it.reader.parseNodeRecordWithLabelIndex(rec, it.labelIndex, true)
				if err != nil {
					_ = session.Close(ctx)
					return err
				}
				if hasIntID {
					it.hasLastInt = true
					it.lastInt = rawIntID
				}
				if rawCursorVal != nil {
					it.lastPropVal = rawCursorVal
					it.lastID = rawCursorVal
				}
				batch = append(batch, nodeRec)
			}
			if err := res.Err(); err != nil {
				_ = session.Close(ctx)
				return fmt.Errorf("neo4j node stream error for label %q: %w", label, err)
			}
			_ = session.Close(ctx)

			if len(batch) == 0 {
				it.advanceLabel()
				continue
			}

			it.buffer = batch
			return nil
		}
		it.exhausted = true
		return nil
	}

	cypher, params, singleShot := it.reader.buildNodeBatchQuery(it.hasLastInt, it.lastInt, it.lastPropVal, it.batchRows)
	if singleShot && it.customRan {
		it.exhausted = true
		return nil
	}

	session := it.reader.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: it.reader.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	res, err := session.Run(ctx, cypher, params)
	if err != nil {
		return fmt.Errorf("neo4j node query failed: %w", err)
	}

	batch := make([]model.NodeRecord, 0, it.batchRows)
	for res.Next(ctx) {
		rec := res.Record()
		nodeRec, rawCursorVal, rawIntID, hasIntID, err := it.reader.parseNodeRecordWithLabelIndex(rec, 0, false)
		if err != nil {
			return err
		}
		if hasIntID {
			it.hasLastInt = true
			it.lastInt = rawIntID
		}
		if rawCursorVal != nil {
			it.lastPropVal = rawCursorVal
			it.lastID = rawCursorVal
		}
		batch = append(batch, nodeRec)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("neo4j node stream error: %w", err)
	}

	it.customRan = true
	if len(batch) < it.batchRows || singleShot {
		it.exhausted = true
	}
	it.buffer = batch
	return nil
}

func (r *Reader) buildNodeLabelQuery(label string, lastID any, batchRows int) (string, map[string]any) {
	params := map[string]any{
		"batch_rows": int64(batchRows),
	}
	lblIdent := cypherBacktickIdent(label)
	if r.usePropertyNodeKey() {
		keyExpr := "n." + cypherBacktickIdent(r.nodeKeyProperty)
		if lastID == nil {
			cypher := "MATCH (n:" + lblIdent + ") WHERE " + keyExpr + " IS NOT NULL RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, " + keyExpr + " AS _key ORDER BY _key ASC LIMIT $batch_rows"
			return cypher, params
		}
		params["last_id"] = lastID
		cypher := "MATCH (n:" + lblIdent + ") WHERE " + keyExpr + " > $last_id RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, " + keyExpr + " AS _key ORDER BY _key ASC LIMIT $batch_rows"
		return cypher, params
	}
	if lastID == nil {
		cypher := "MATCH (n:" + lblIdent + ") RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, id(n) AS _key ORDER BY _key ASC LIMIT $batch_rows"
		return cypher, params
	}
	params["last_id"] = lastID
	cypher := "MATCH (n:" + lblIdent + ") WHERE id(n) > $last_id RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, id(n) AS _key ORDER BY _key ASC LIMIT $batch_rows"
	return cypher, params
}

func (it *nodeIterator) tryStartLabelRangeStream(ctx context.Context, label string) (started bool, empty bool, err error) {
	if it.lastID != nil {
		if _, ok := asInt64(it.lastID); !ok {
			return false, false, nil
		}
	}

	lblIdent := cypherBacktickIdent(label)
	keyExpr := "id(n)"
	if it.reader.usePropertyNodeKey() {
		keyExpr = "n." + cypherBacktickIdent(it.reader.nodeKeyProperty)
	}

	session := it.reader.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: it.reader.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	var labelCount int64
	cntRes, err := session.Run(ctx, "MATCH (n:"+lblIdent+") RETURN count(n) AS c", nil)
	if err != nil {
		return false, false, nil
	}
	if cntRes.Next(ctx) {
		if rawC, ok := cntRes.Record().Get("c"); ok {
			labelCount, _ = asInt64(rawC)
		}
	}
	if cntRes.Err() != nil {
		return false, false, nil
	}
	if labelCount == 0 {
		return false, true, nil
	}
	if labelCount < neo4jParallelMinSpan {
		return false, false, nil
	}

	var minCypher string
	var minParams map[string]any
	if it.lastID != nil {
		minCypher = "MATCH (n:" + lblIdent + ") WHERE " + keyExpr + " > $last_id RETURN " + keyExpr + " AS _k ORDER BY _k ASC LIMIT 1"
		minParams = map[string]any{"last_id": it.lastID}
	} else if it.reader.usePropertyNodeKey() {
		minCypher = "MATCH (n:" + lblIdent + ") WHERE " + keyExpr + " IS NOT NULL RETURN " + keyExpr + " AS _k ORDER BY _k ASC LIMIT 1"
	} else {
		minCypher = "MATCH (n:" + lblIdent + ") RETURN " + keyExpr + " AS _k ORDER BY _k ASC LIMIT 1"
	}
	minRes, err := session.Run(ctx, minCypher, minParams)
	if err != nil {
		return false, false, nil
	}
	if !minRes.Next(ctx) {
		if minRes.Err() == nil {
			return false, true, nil
		}
		return false, false, nil
	}
	rawMin, _ := minRes.Record().Get("_k")
	if minRes.Err() != nil {
		return false, false, nil
	}
	minInt, ok := asInt64(rawMin)
	if !ok {
		return false, false, nil
	}

	var maxCypher string
	if it.reader.usePropertyNodeKey() {
		maxCypher = "MATCH (n:" + lblIdent + ") WHERE " + keyExpr + " IS NOT NULL RETURN " + keyExpr + " AS _k ORDER BY _k DESC LIMIT 1"
	} else {
		maxCypher = "MATCH (n:" + lblIdent + ") RETURN " + keyExpr + " AS _k ORDER BY _k DESC LIMIT 1"
	}
	maxRes, err := session.Run(ctx, maxCypher, nil)
	if err != nil {
		return false, false, nil
	}
	if !maxRes.Next(ctx) {
		return false, false, nil
	}
	rawMax, _ := maxRes.Record().Get("_k")
	if maxRes.Err() != nil {
		return false, false, nil
	}
	maxInt, ok := asInt64(rawMax)
	if !ok || maxInt < minInt {
		return false, false, nil
	}

	span := maxInt - minInt + 1
	if span < neo4jParallelMinSpan || span > labelCount*16 {
		return false, false, nil
	}

	step := int64(neo4jParallelStep)
	if int64(it.batchRows) > step {
		step = int64(it.batchRows)
	}
	if span/step > 8192 {
		step = span/8192 + 1
	}

	rangeCypher := "MATCH (n:" + lblIdent + ") WHERE " + keyExpr + " >= $lo AND " + keyExpr + " <= $hi RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, " + keyExpr + " AS _key ORDER BY _key ASC"
	labelIdx := it.labelIndex
	reader := it.reader

	rangeCtx, rangeCancel := context.WithCancel(context.Background())
	orderedCh := make(chan chan neo4jNodeChunkResult, neo4jParallelWindow)
	doneCh := make(chan struct{})

	go func() {
		defer close(doneCh)
		var wg sync.WaitGroup
		sem := make(chan struct{}, neo4jParallelWorkers)

		for lo := minInt; lo <= maxInt; {
			hi := lo + step - 1
			if hi > maxInt || hi < lo {
				hi = maxInt
			}
			select {
			case <-rangeCtx.Done():
				lo = maxInt + 1
				continue
			case sem <- struct{}{}:
			}

			resCh := make(chan neo4jNodeChunkResult, 1)
			select {
			case <-rangeCtx.Done():
				<-sem
				lo = maxInt + 1
				continue
			case orderedCh <- resCh:
			}

			chunkLo, chunkHi := lo, hi
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()

				resCh <- fetchNeo4jNodeRange(rangeCtx, reader, label, labelIdx, rangeCypher, chunkLo, chunkHi)
			}()

			if hi == maxInt {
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

func fetchNeo4jNodeRange(
	ctx context.Context,
	reader *Reader,
	label string,
	labelIdx int,
	rangeCypher string,
	lo, hi int64,
) neo4jNodeChunkResult {
	session := reader.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: reader.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	res, err := session.Run(ctx, rangeCypher, map[string]any{"lo": lo, "hi": hi})
	if err != nil {
		return neo4jNodeChunkResult{err: fmt.Errorf("neo4j node range query for label %q [%d..%d] failed: %w", label, lo, hi, err)}
	}

	capHint := neo4jParallelStep
	if lo >= 0 && hi >= lo && hi-lo < int64(neo4jParallelStep) {
		capHint = int(hi-lo) + 1
	}
	var out neo4jNodeChunkResult
	out.records = make([]model.NodeRecord, 0, capHint)

	for res.Next(ctx) {
		rec := res.Record()
		nodeRec, rawCursorVal, rawIntID, hasIntID, pErr := reader.parseNodeRecordWithLabelIndex(rec, labelIdx, true)
		if pErr != nil {
			return neo4jNodeChunkResult{err: pErr}
		}
		if hasIntID {
			out.hasLastInt = true
			out.lastInt = rawIntID
		}
		if rawCursorVal != nil {
			out.lastCursor = rawCursorVal
		}
		out.records = append(out.records, nodeRec)
	}
	if err := res.Err(); err != nil {
		return neo4jNodeChunkResult{err: fmt.Errorf("neo4j node range stream error for label %q [%d..%d]: %w", label, lo, hi, err)}
	}
	return out
}

func (r *Reader) buildNodeBatchQuery(hasLastInt bool, lastInt int64, lastPropVal any, batchRows int) (string, map[string]any, bool) {
	lastIDParam := int64(-1)
	if hasLastInt {
		lastIDParam = lastInt
	}
	params := map[string]any{
		"last_id":    lastIDParam,
		"batch_rows": int64(batchRows),
	}

	if q := strings.TrimSpace(r.cfg.NodeQuery); q != "" {
		if r.usePropertyNodeKey() && lastPropVal != nil {
			params["last_id"] = lastPropVal
		}
		singleShot := !strings.Contains(q, "$batch_rows") && !strings.Contains(q, "$last_id")
		return q, params, singleShot
	}

	if r.usePropertyNodeKey() {
		propIdent := escapeCypherIdent(r.nodeKeyProperty)
		params["key_prop"] = r.nodeKeyProperty
		if lastPropVal != nil {
			params["last_id"] = lastPropVal
			cypher := fmt.Sprintf(
				"MATCH (n) WHERE n.%s IS NOT NULL AND n.%s > $last_id RETURN n.%s AS key, id(n) AS internal_id, labels(n) AS labels, properties(n) AS props ORDER BY n.%s ASC, id(n) ASC LIMIT $batch_rows",
				propIdent, propIdent, propIdent, propIdent,
			)
			return cypher, params, false
		}
		cypher := fmt.Sprintf(
			"MATCH (n) WHERE n.%s IS NOT NULL RETURN n.%s AS key, id(n) AS internal_id, labels(n) AS labels, properties(n) AS props ORDER BY n.%s ASC, id(n) ASC LIMIT $batch_rows",
			propIdent, propIdent, propIdent,
		)
		return cypher, params, false
	}

	cypher := "MATCH (n) WHERE id(n) > $last_id RETURN id(n) AS key, labels(n) AS labels, properties(n) AS props ORDER BY id(n) ASC LIMIT $batch_rows"
	return cypher, params, false
}

func (r *Reader) parseNodeRecord(rec *neo4j.Record) (model.NodeRecord, any, int64, bool, error) {
	return r.parseNodeRecordWithLabelIndex(rec, 0, false)
}

func (r *Reader) parseNodeRecordWithLabelIndex(rec *neo4j.Record, labelIndex int, hasLabels bool) (model.NodeRecord, any, int64, bool, error) {
	rawKey, ok := getRecordField(rec, "_key", "key", "id")
	if !ok || rawKey == nil {
		return model.NodeRecord{}, nil, 0, false, fmt.Errorf("neo4j node record missing key column")
	}

	key, err := encodeNeo4jKey(model.KindNode, r.scope, rawKey)
	if err != nil {
		return model.NodeRecord{}, nil, 0, false, fmt.Errorf("encode neo4j node key: %w", err)
	}

	rawLabels, _ := getRecordField(rec, "labels")
	labelsSlice, err := extractStringSlice(rawLabels)
	if err != nil {
		return model.NodeRecord{}, nil, 0, false, fmt.Errorf("decode neo4j node labels: %w", err)
	}
	normLabels, err := model.NormalizeNodeLabels(labelsSlice, r.deduplicateLabels)
	if err != nil {
		return model.NodeRecord{}, nil, 0, false, fmt.Errorf("normalize neo4j node labels: %w", err)
	}

	rawProps, _ := getRecordField(rec, "props", "properties")
	propsMap, err := extractMap(rawProps)
	if err != nil {
		return model.NodeRecord{}, nil, 0, false, fmt.Errorf("decode neo4j node properties: %w", err)
	}
	props, err := ConvertNeo4jProperties(propsMap)
	if err != nil {
		return model.NodeRecord{}, nil, 0, false, fmt.Errorf("convert neo4j node properties: %w", err)
	}

	cur := model.Cursor{
		Snapshot:     r.snapshot,
		Phase:        model.PhaseNodes,
		MappingIndex: labelIndex,
	}
	var intID int64
	var hasIntID bool
	if !r.usePropertyNodeKey() {
		if idVal, ok := asInt64(rawKey); ok {
			intID = idVal
			hasIntID = true
			cur.HasLastKey = true
			cur.LastKey = idVal
		}
		if hasLabels {
			cur.Token = map[string]any{
				"labelIndex": labelIndex,
				"lastId":     rawKey,
			}
		}
	} else {
		if iVal, ok := getRecordField(rec, "_internal_id", "internal_id"); ok {
			if idVal, ok := asInt64(iVal); ok {
				intID = idVal
				hasIntID = true
				cur.HasLastKey = true
				cur.LastKey = idVal
			}
		}
		if idVal, ok := asInt64(rawKey); ok && !hasIntID {
			intID = idVal
			hasIntID = true
			cur.HasLastKey = true
			cur.LastKey = idVal
		}
		cur.Token = map[string]any{"lastId": rawKey}
		if hasLabels {
			cur.Token["labelIndex"] = labelIndex
		}
	}

	return model.NodeRecord{
		Key:        key,
		Labels:     normLabels,
		Properties: props,
		Cursor:     cur,
	}, rawKey, intID, hasIntID, nil
}

type neo4jEdgeIterator = edgeIterator

type neo4jEdgeChunkResult struct {
	records    []model.EdgeRecord
	lastCursor any
	lastInt    int64
	hasLastInt bool
	err        error
}

type edgeIterator struct {
	reader            *Reader
	batchRows         int
	typeIndex         int
	lastID            any
	hasLastInt        bool
	lastInt           int64
	lastPropVal       any
	buffer            []model.EdgeRecord
	index             int
	exhausted         bool
	customRan         bool
	triedRangeForType bool
	orderedCh         <-chan chan neo4jEdgeChunkResult
	rangeCancel       context.CancelFunc
	rangeDone         <-chan struct{}
}

func (it *edgeIterator) closeRangeStream() {
	if it.rangeCancel != nil {
		it.rangeCancel()
		it.rangeCancel = nil
	}
	if it.rangeDone != nil {
		<-it.rangeDone
		it.rangeDone = nil
	}
	it.orderedCh = nil
}

func (it *edgeIterator) Next(ctx context.Context) (model.EdgeRecord, bool, error) {
	for it.index >= len(it.buffer) {
		if it.exhausted {
			return model.EdgeRecord{}, false, nil
		}
		if err := it.fetchNextBatch(ctx); err != nil {
			return model.EdgeRecord{}, false, err
		}
		if len(it.buffer) == 0 {
			it.exhausted = true
			return model.EdgeRecord{}, false, nil
		}
	}
	rec := it.buffer[it.index]
	it.index++
	return rec, true, nil
}

func (it *edgeIterator) Close() error {
	it.closeRangeStream()
	it.buffer = nil
	it.exhausted = true
	return nil
}

func (it *edgeIterator) advanceType() {
	it.closeRangeStream()
	it.typeIndex++
	it.triedRangeForType = false
	it.lastID = nil
	it.hasLastInt = false
	it.lastInt = -1
	it.lastPropVal = nil
}

func (it *edgeIterator) fetchNextBatch(ctx context.Context) error {
	it.buffer = nil
	it.index = 0

	if strings.TrimSpace(it.reader.cfg.EdgeQuery) == "" && len(it.reader.cfg.EdgeTypes) > 0 {
		for it.typeIndex < len(it.reader.cfg.EdgeTypes) {
			edgeType := it.reader.cfg.EdgeTypes[it.typeIndex]

			if it.orderedCh == nil && !it.triedRangeForType {
				it.triedRangeForType = true
				started, empty, err := it.tryStartTypeRangeStream(ctx, edgeType)
				if err != nil {
					return err
				}
				if empty {
					it.advanceType()
					continue
				}
				_ = started
			}

			if it.orderedCh != nil {
				advanced := false
				for {
					var (
						resCh chan neo4jEdgeChunkResult
						ok    bool
					)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case resCh, ok = <-it.orderedCh:
					}
					if !ok {
						it.advanceType()
						advanced = true
						break
					}
					var chunk neo4jEdgeChunkResult
					select {
					case <-ctx.Done():
						return ctx.Err()
					case chunk = <-resCh:
					}
					if chunk.err != nil {
						it.closeRangeStream()
						return chunk.err
					}
					if len(chunk.records) == 0 {
						continue
					}
					if chunk.hasLastInt {
						it.hasLastInt = true
						it.lastInt = chunk.lastInt
					}
					if chunk.lastCursor != nil {
						it.lastPropVal = chunk.lastCursor
						it.lastID = chunk.lastCursor
					}
					it.buffer = chunk.records
					return nil
				}
				if advanced {
					continue
				}
			}

			cypher, params := it.reader.buildEdgeTypeQuery(edgeType, it.lastID, it.batchRows)

			session := it.reader.driver.NewSession(ctx, neo4j.SessionConfig{
				DatabaseName: it.reader.database,
				AccessMode:   neo4j.AccessModeRead,
			})
			res, err := session.Run(ctx, cypher, params)
			if err != nil {
				_ = session.Close(ctx)
				return fmt.Errorf("neo4j edge query for type %q failed: %w", edgeType, err)
			}

			batch := make([]model.EdgeRecord, 0, it.batchRows)
			for res.Next(ctx) {
				rec := res.Record()
				edgeRec, rawCursorVal, rawIntID, hasIntID, err := it.reader.parseEdgeRecordWithTypeIndex(rec, it.typeIndex, true)
				if err != nil {
					_ = session.Close(ctx)
					return err
				}
				if hasIntID {
					it.hasLastInt = true
					it.lastInt = rawIntID
				}
				if rawCursorVal != nil {
					it.lastPropVal = rawCursorVal
					it.lastID = rawCursorVal
				}
				batch = append(batch, edgeRec)
			}
			if err := res.Err(); err != nil {
				_ = session.Close(ctx)
				return fmt.Errorf("neo4j edge stream error for type %q: %w", edgeType, err)
			}
			_ = session.Close(ctx)

			if len(batch) == 0 {
				it.advanceType()
				continue
			}

			it.buffer = batch
			return nil
		}
		it.exhausted = true
		return nil
	}

	cypher, params, singleShot := it.reader.buildEdgeBatchQuery(it.hasLastInt, it.lastInt, it.lastPropVal, it.batchRows)
	if singleShot && it.customRan {
		it.exhausted = true
		return nil
	}

	session := it.reader.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: it.reader.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	res, err := session.Run(ctx, cypher, params)
	if err != nil {
		return fmt.Errorf("neo4j edge query failed: %w", err)
	}

	batch := make([]model.EdgeRecord, 0, it.batchRows)
	for res.Next(ctx) {
		rec := res.Record()
		edgeRec, rawCursorVal, rawIntID, hasIntID, err := it.reader.parseEdgeRecordWithTypeIndex(rec, 0, false)
		if err != nil {
			return err
		}
		if hasIntID {
			it.hasLastInt = true
			it.lastInt = rawIntID
		}
		if rawCursorVal != nil {
			it.lastPropVal = rawCursorVal
			it.lastID = rawCursorVal
		}
		batch = append(batch, edgeRec)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("neo4j edge stream error: %w", err)
	}

	it.customRan = true
	if len(batch) < it.batchRows || singleShot {
		it.exhausted = true
	}
	it.buffer = batch
	return nil
}

func (r *Reader) buildEdgeTypeQuery(edgeType string, lastID any, batchRows int) (string, map[string]any) {
	params := map[string]any{
		"batch_rows": int64(batchRows),
	}
	etIdent := cypherBacktickIdent(edgeType)
	fromKeyExpr := "id(a)"
	toKeyExpr := "id(b)"
	if r.usePropertyNodeKey() {
		propIdent := cypherBacktickIdent(r.nodeKeyProperty)
		fromKeyExpr = "a." + propIdent
		toKeyExpr = "b." + propIdent
	}
	if r.edgeKeyProperty != "" {
		edgeKeyExpr := "r." + cypherBacktickIdent(r.edgeKeyProperty)
		if lastID == nil {
			cypher := "MATCH (a)-[r:" + etIdent + "]->(b) WHERE " + edgeKeyExpr + " IS NOT NULL RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, " + edgeKeyExpr + " AS _key, " + fromKeyExpr + " AS _from_key, " + toKeyExpr + " AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
			return cypher, params
		}
		params["last_id"] = lastID
		cypher := "MATCH (a)-[r:" + etIdent + "]->(b) WHERE " + edgeKeyExpr + " > $last_id RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, " + edgeKeyExpr + " AS _key, " + fromKeyExpr + " AS _from_key, " + toKeyExpr + " AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
		return cypher, params
	}
	if lastID == nil {
		cypher := "MATCH (a)-[r:" + etIdent + "]->(b) RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, id(r) AS _key, " + fromKeyExpr + " AS _from_key, " + toKeyExpr + " AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
		return cypher, params
	}
	params["last_id"] = lastID
	cypher := "MATCH (a)-[r:" + etIdent + "]->(b) WHERE id(r) > $last_id RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, id(r) AS _key, " + fromKeyExpr + " AS _from_key, " + toKeyExpr + " AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
	return cypher, params
}

func (it *edgeIterator) tryStartTypeRangeStream(ctx context.Context, edgeType string) (started bool, empty bool, err error) {
	if it.lastID != nil {
		if _, ok := asInt64(it.lastID); !ok {
			return false, false, nil
		}
	}

	etIdent := cypherBacktickIdent(edgeType)
	edgeKeyExpr := "id(r)"
	if it.reader.edgeKeyProperty != "" {
		edgeKeyExpr = "r." + cypherBacktickIdent(it.reader.edgeKeyProperty)
	}
	fromKeyExpr := "id(a)"
	toKeyExpr := "id(b)"
	if it.reader.usePropertyNodeKey() {
		propIdent := cypherBacktickIdent(it.reader.nodeKeyProperty)
		fromKeyExpr = "a." + propIdent
		toKeyExpr = "b." + propIdent
	}

	session := it.reader.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: it.reader.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	var typeCount int64
	cntRes, err := session.Run(ctx, "MATCH ()-[r:"+etIdent+"]->() RETURN count(r) AS c", nil)
	if err != nil {
		return false, false, nil
	}
	if cntRes.Next(ctx) {
		if rawC, ok := cntRes.Record().Get("c"); ok {
			typeCount, _ = asInt64(rawC)
		}
	}
	if cntRes.Err() != nil {
		return false, false, nil
	}
	if typeCount == 0 {
		return false, true, nil
	}
	if typeCount < neo4jParallelMinSpan {
		return false, false, nil
	}

	var minCypher string
	var minParams map[string]any
	if it.lastID != nil {
		minCypher = "MATCH ()-[r:" + etIdent + "]->() WHERE " + edgeKeyExpr + " > $last_id RETURN " + edgeKeyExpr + " AS _k ORDER BY _k ASC LIMIT 1"
		minParams = map[string]any{"last_id": it.lastID}
	} else if it.reader.edgeKeyProperty != "" {
		minCypher = "MATCH ()-[r:" + etIdent + "]->() WHERE " + edgeKeyExpr + " IS NOT NULL RETURN " + edgeKeyExpr + " AS _k ORDER BY _k ASC LIMIT 1"
	} else {
		minCypher = "MATCH ()-[r:" + etIdent + "]->() RETURN " + edgeKeyExpr + " AS _k ORDER BY _k ASC LIMIT 1"
	}
	minRes, err := session.Run(ctx, minCypher, minParams)
	if err != nil {
		return false, false, nil
	}
	if !minRes.Next(ctx) {
		if minRes.Err() == nil {
			return false, true, nil
		}
		return false, false, nil
	}
	rawMin, _ := minRes.Record().Get("_k")
	if minRes.Err() != nil {
		return false, false, nil
	}
	minInt, ok := asInt64(rawMin)
	if !ok {
		return false, false, nil
	}

	var maxCypher string
	if it.reader.edgeKeyProperty != "" {
		maxCypher = "MATCH ()-[r:" + etIdent + "]->() WHERE " + edgeKeyExpr + " IS NOT NULL RETURN " + edgeKeyExpr + " AS _k ORDER BY _k DESC LIMIT 1"
	} else {
		maxCypher = "MATCH ()-[r:" + etIdent + "]->() RETURN " + edgeKeyExpr + " AS _k ORDER BY _k DESC LIMIT 1"
	}
	maxRes, err := session.Run(ctx, maxCypher, nil)
	if err != nil {
		return false, false, nil
	}
	if !maxRes.Next(ctx) {
		return false, false, nil
	}
	rawMax, _ := maxRes.Record().Get("_k")
	if maxRes.Err() != nil {
		return false, false, nil
	}
	maxInt, ok := asInt64(rawMax)
	if !ok || maxInt < minInt {
		return false, false, nil
	}

	span := maxInt - minInt + 1
	if span < neo4jParallelMinSpan || span > typeCount*16 {
		return false, false, nil
	}

	step := int64(neo4jParallelStep)
	if int64(it.batchRows) > step {
		step = int64(it.batchRows)
	}
	if span/step > 16384 {
		step = span/16384 + 1
	}

	rangeCypher := "MATCH (a)-[r:" + etIdent + "]->(b) WHERE " + edgeKeyExpr + " >= $lo AND " + edgeKeyExpr + " <= $hi RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, " + edgeKeyExpr + " AS _key, " + fromKeyExpr + " AS _from_key, " + toKeyExpr + " AS _to_key ORDER BY _key ASC"
	typeIdx := it.typeIndex
	reader := it.reader

	rangeCtx, rangeCancel := context.WithCancel(context.Background())
	orderedCh := make(chan chan neo4jEdgeChunkResult, neo4jParallelWindow)
	doneCh := make(chan struct{})

	go func() {
		defer close(doneCh)
		var wg sync.WaitGroup
		sem := make(chan struct{}, neo4jParallelWorkers)

		for lo := minInt; lo <= maxInt; {
			hi := lo + step - 1
			if hi > maxInt || hi < lo {
				hi = maxInt
			}
			select {
			case <-rangeCtx.Done():
				lo = maxInt + 1
				continue
			case sem <- struct{}{}:
			}

			resCh := make(chan neo4jEdgeChunkResult, 1)
			select {
			case <-rangeCtx.Done():
				<-sem
				lo = maxInt + 1
				continue
			case orderedCh <- resCh:
			}

			chunkLo, chunkHi := lo, hi
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()

				resCh <- fetchNeo4jEdgeRange(rangeCtx, reader, edgeType, typeIdx, rangeCypher, chunkLo, chunkHi)
			}()

			if hi == maxInt {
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

func fetchNeo4jEdgeRange(
	ctx context.Context,
	reader *Reader,
	edgeType string,
	typeIdx int,
	rangeCypher string,
	lo, hi int64,
) neo4jEdgeChunkResult {
	session := reader.driver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: reader.database,
		AccessMode:   neo4j.AccessModeRead,
	})
	defer session.Close(ctx)

	res, err := session.Run(ctx, rangeCypher, map[string]any{"lo": lo, "hi": hi})
	if err != nil {
		return neo4jEdgeChunkResult{err: fmt.Errorf("neo4j edge range query for type %q [%d..%d] failed: %w", edgeType, lo, hi, err)}
	}

	capHint := neo4jParallelStep
	if lo >= 0 && hi >= lo && hi-lo < int64(neo4jParallelStep) {
		capHint = int(hi-lo) + 1
	}
	var out neo4jEdgeChunkResult
	out.records = make([]model.EdgeRecord, 0, capHint)

	for res.Next(ctx) {
		rec := res.Record()
		edgeRec, rawCursorVal, rawIntID, hasIntID, pErr := reader.parseEdgeRecordWithTypeIndex(rec, typeIdx, true)
		if pErr != nil {
			return neo4jEdgeChunkResult{err: pErr}
		}
		if hasIntID {
			out.hasLastInt = true
			out.lastInt = rawIntID
		}
		if rawCursorVal != nil {
			out.lastCursor = rawCursorVal
		}
		out.records = append(out.records, edgeRec)
	}
	if err := res.Err(); err != nil {
		return neo4jEdgeChunkResult{err: fmt.Errorf("neo4j edge range stream error for type %q [%d..%d]: %w", edgeType, lo, hi, err)}
	}
	return out
}

func (r *Reader) buildEdgeBatchQuery(hasLastInt bool, lastInt int64, lastPropVal any, batchRows int) (string, map[string]any, bool) {
	lastIDParam := int64(-1)
	if hasLastInt {
		lastIDParam = lastInt
	}
	params := map[string]any{
		"last_id":    lastIDParam,
		"batch_rows": int64(batchRows),
	}

	if q := strings.TrimSpace(r.cfg.EdgeQuery); q != "" {
		if lastPropVal != nil && !hasLastInt {
			params["last_id"] = lastPropVal
		}
		singleShot := !strings.Contains(q, "$batch_rows") && !strings.Contains(q, "$last_id")
		return q, params, singleShot
	}

	edgeKeyExpr := "id(r)"
	if r.edgeKeyProperty != "" {
		edgeKeyExpr = "r." + escapeCypherIdent(r.edgeKeyProperty)
	}
	fromKeyExpr := "id(a)"
	toKeyExpr := "id(b)"
	if r.usePropertyNodeKey() {
		propIdent := escapeCypherIdent(r.nodeKeyProperty)
		fromKeyExpr = "a." + propIdent
		toKeyExpr = "b." + propIdent
	}

	cypher := fmt.Sprintf(
		"MATCH (a)-[r]->(b) WHERE id(r) > $last_id RETURN id(r) AS internal_id, %s AS key, %s AS from_key, %s AS to_key, type(r) AS label, properties(r) AS props ORDER BY id(r) ASC LIMIT $batch_rows",
		edgeKeyExpr, fromKeyExpr, toKeyExpr,
	)
	return cypher, params, false
}

func (r *Reader) parseEdgeRecord(rec *neo4j.Record) (model.EdgeRecord, any, int64, bool, error) {
	return r.parseEdgeRecordWithTypeIndex(rec, 0, false)
}

func (r *Reader) parseEdgeRecordWithTypeIndex(rec *neo4j.Record, typeIndex int, hasTypes bool) (model.EdgeRecord, any, int64, bool, error) {
	rawKey, ok := getRecordField(rec, "_key", "key", "id")
	if !ok || rawKey == nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("neo4j edge record missing key column")
	}
	key, err := encodeNeo4jKey(model.KindEdge, r.scope, rawKey)
	if err != nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("encode neo4j edge key: %w", err)
	}

	rawFrom, ok := getRecordField(rec, "_from_key", "from_key", "from", "source")
	if !ok || rawFrom == nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("neo4j edge record missing from_key column")
	}
	fromKey, err := encodeNeo4jKey(model.KindNode, r.scope, rawFrom)
	if err != nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("encode neo4j edge from_key: %w", err)
	}

	rawTo, ok := getRecordField(rec, "_to_key", "to_key", "to", "target")
	if !ok || rawTo == nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("neo4j edge record missing to_key column")
	}
	toKey, err := encodeNeo4jKey(model.KindNode, r.scope, rawTo)
	if err != nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("encode neo4j edge to_key: %w", err)
	}

	rawLabel, ok := getRecordField(rec, "label", "type")
	if !ok || rawLabel == nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("neo4j edge record missing label column")
	}
	label, ok := rawLabel.(string)
	if !ok {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("neo4j edge label has non-string type %T", rawLabel)
	}
	if err := model.ValidateIdentifier(label); err != nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("invalid neo4j edge type %q: %w", label, err)
	}

	rawProps, _ := getRecordField(rec, "props", "properties")
	propsMap, err := extractMap(rawProps)
	if err != nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("decode neo4j edge properties: %w", err)
	}
	props, err := ConvertNeo4jProperties(propsMap)
	if err != nil {
		return model.EdgeRecord{}, nil, 0, false, fmt.Errorf("convert neo4j edge properties: %w", err)
	}

	directed := true
	if r.cfg.DirectedDefault != nil {
		directed = *r.cfg.DirectedDefault
	}

	cur := model.Cursor{
		Snapshot:     r.snapshot,
		Phase:        model.PhaseEdges,
		MappingIndex: typeIndex,
	}
	var intID int64
	var hasIntID bool
	if r.edgeKeyProperty == "" {
		if rawInternal, ok := getRecordField(rec, "_internal_id", "internal_id"); ok {
			if idVal, ok := asInt64(rawInternal); ok {
				intID = idVal
				hasIntID = true
				cur.HasLastKey = true
				cur.LastKey = idVal
			}
		}
		if !hasIntID {
			if idVal, ok := asInt64(rawKey); ok {
				intID = idVal
				hasIntID = true
				cur.HasLastKey = true
				cur.LastKey = idVal
			}
		}
		if hasTypes {
			cur.Token = map[string]any{
				"typeIndex": typeIndex,
				"lastId":    rawKey,
			}
		} else if !hasIntID {
			cur.Token = map[string]any{"lastId": rawKey}
		}
	} else {
		if idVal, ok := asInt64(rawKey); ok {
			intID = idVal
			hasIntID = true
			cur.HasLastKey = true
			cur.LastKey = idVal
		} else if rawInternal, ok := getRecordField(rec, "_internal_id", "internal_id"); ok {
			if idVal, ok := asInt64(rawInternal); ok {
				intID = idVal
				hasIntID = true
				cur.HasLastKey = true
				cur.LastKey = idVal
			}
		}
		cur.Token = map[string]any{"lastId": rawKey}
		if hasTypes {
			cur.Token["typeIndex"] = typeIndex
		}
	}

	return model.EdgeRecord{
		Key:        key,
		FromKey:    fromKey,
		ToKey:      toKey,
		Label:      label,
		Directed:   directed,
		Properties: props,
		Cursor:     cur,
	}, rawKey, intID, hasIntID, nil
}

func (r *Reader) usePropertyNodeKey() bool {
	return r.keyStrategy == "property" && r.nodeKeyProperty != ""
}

// encodeNeo4jKey encodes an int64 or string key into a canonical model.Key.
func encodeNeo4jKey(kind model.ElementKind, scope string, raw any) (model.Key, error) {
	switch v := raw.(type) {
	case int64:
		return model.NewInt64Key(kind, scope, v), nil
	case int:
		return model.NewInt64Key(kind, scope, int64(v)), nil
	case int32:
		return model.NewInt64Key(kind, scope, int64(v)), nil
	case string:
		if v == "" {
			return model.Key{}, fmt.Errorf("empty string key")
		}
		if err := model.ValidateStringScalar(v); err != nil {
			return model.Key{}, fmt.Errorf("invalid string key: %w", err)
		}
		return model.NewUTF8Key(kind, scope, v), nil
	default:
		return model.Key{}, fmt.Errorf("unsupported neo4j key type %T", raw)
	}
}

// ConvertNeo4jProperties converts a Neo4j property map into canonical model.Value entries.
// Nil values are omitted.
func ConvertNeo4jProperties(rawProps map[string]any) (map[string]model.Value, error) {
	if len(rawProps) == 0 {
		return map[string]model.Value{}, nil
	}
	out := make(map[string]model.Value, len(rawProps))
	for k, rawVal := range rawProps {
		if rawVal == nil {
			continue
		}
		if err := model.ValidateIdentifier(k); err != nil {
			return nil, fmt.Errorf("invalid property key %q: %w", k, err)
		}
		val, keep, err := ConvertNeo4jValue(rawVal)
		if err != nil {
			return nil, fmt.Errorf("property %q: %w", k, err)
		}
		if !keep {
			continue
		}
		out[k] = val
	}
	if err := model.ValidateProperties(out); err != nil {
		return nil, err
	}
	return out, nil
}

// ConvertNeo4jValue converts a single Neo4j driver value into a model.Value.
// Returns keep=false when rawVal is nil and should be omitted from the property map.
func ConvertNeo4jValue(rawVal any) (model.Value, bool, error) {
	if rawVal == nil {
		return model.NullValue(), false, nil
	}
	switch v := rawVal.(type) {
	case bool:
		return model.BoolValue(v), true, nil
	case int64:
		return model.Int64Value(v), true, nil
	case int:
		return model.Int64Value(int64(v)), true, nil
	case int32:
		return model.Int64Value(int64(v)), true, nil
	case float64:
		fv, err := model.Float64Value(v)
		if err != nil {
			return model.Value{}, false, err
		}
		return fv, true, nil
	case float32:
		fv, err := model.Float64Value(float64(v))
		if err != nil {
			return model.Value{}, false, err
		}
		return fv, true, nil
	case string:
		sv, err := model.StringValue(v)
		if err != nil {
			return model.Value{}, false, err
		}
		return sv, true, nil
	case neo4j.Date:
		sv, err := model.StringValue(v.String())
		return sv, true, err
	case neo4j.LocalTime:
		sv, err := model.StringValue(v.String())
		return sv, true, err
	case neo4j.LocalDateTime:
		sv, err := model.StringValue(v.String())
		return sv, true, err
	case neo4j.Time: // neo4j.OffsetTime is an alias for neo4j.Time
		sv, err := model.StringValue(v.String())
		return sv, true, err
	case time.Time:
		sv, err := model.StringValue(v.Format(time.RFC3339Nano))
		return sv, true, err
	case neo4j.Duration:
		sv, err := model.StringValue(v.String())
		return sv, true, err
	case neo4j.UUID:
		sv, err := model.StringValue(v.String())
		return sv, true, err
	default:
		return model.UnsupportedValue(fmt.Sprintf("%T", rawVal)), false, fmt.Errorf("unsupported neo4j property type %T", rawVal)
	}
}

func getRecordField(rec *neo4j.Record, names ...string) (any, bool) {
	for _, name := range names {
		if val, ok := rec.Get(name); ok {
			return val, true
		}
	}
	return nil, false
}

func extractStringSlice(raw any) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case []string:
		return v, nil
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("expected string element, got %T", item)
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("expected list of strings, got %T", raw)
	}
}

func extractMap(raw any) (map[string]any, error) {
	if raw == nil {
		return map[string]any{}, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected map[string]any, got %T", raw)
	}
	return m, nil
}

func asInt64(raw any) (int64, bool) {
	switch v := raw.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case float64:
		if float64(int64(v)) == v {
			return int64(v), true
		}
		return 0, false
	case json.Number:
		i, err := v.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func asInt(raw any) (int, bool) {
	i, ok := asInt64(raw)
	if !ok {
		return 0, false
	}
	return int(i), true
}

func cypherBacktickIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func escapeCypherIdent(ident string) string {
	return cypherBacktickIdent(ident)
}

func parseNeo4jAuthString(s string) (string, string, bool) {
	s = strings.TrimSpace(s)
	if s == "" || strings.EqualFold(s, "none") {
		return "", "", false
	}
	if idx := strings.IndexByte(s, '/'); idx > 0 {
		return s[:idx], s[idx+1:], true
	}
	if idx := strings.IndexByte(s, ':'); idx > 0 {
		return s[:idx], s[idx+1:], true
	}
	return "", "", false
}

func parseKeyPropertyExpr(expr, alias string) (string, bool) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return "", false
	}
	lower := strings.ToLower(expr)
	if lower == "id" || lower == "id("+alias+")" || lower == "elementid("+alias+")" {
		return "", false
	}
	prefix := alias + "."
	if strings.HasPrefix(expr, prefix) {
		prop := strings.TrimSpace(strings.TrimPrefix(expr, prefix))
		return prop, prop != ""
	}
	if !strings.ContainsAny(expr, "()[] ") {
		return expr, true
	}
	return "", false
}
