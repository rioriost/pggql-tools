package cosmos

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
	"golang.org/x/sync/errgroup"
)

const (
	defaultPageSize     = 10000
	cosmosPrefetchPages = 6
)

var _ source.Reader = (*Reader)(nil)

var cosmosSystemFields = map[string]struct{}{
	"_rid":         {},
	"_self":        {},
	"_etag":        {},
	"_attachments": {},
	"_ts":          {},
	"partitionKey": {},
}

var gremlinReservedFields = map[string]struct{}{
	"id":             {},
	"label":          {},
	"outV":           {},
	"inV":            {},
	"outVLabel":      {},
	"inVLabel":       {},
	"_isEdge":        {},
	"_vertexId":      {},
	"_vertexLabel":   {},
	"_sink":          {},
	"_sinkLabel":     {},
	"_sinkPartition": {},
	"partitionKey":   {},
	"_rid":           {},
	"_self":          {},
	"_etag":          {},
	"_attachments":   {},
	"_ts":            {},
}

// Option configures optional settings on a Cosmos DB Reader.
type Option func(*readerOptions)

type readerOptions struct {
	endpoint          string
	key               string
	database          string
	dataset           string
	snapshot          string
	container         string
	vertexContainer   string
	edgeContainer     string
	deduplicateLabels bool
	decimalProperties map[string]bool
	client            *azcosmos.Client
}

// WithEndpoint overrides the Cosmos DB account endpoint URL.
func WithEndpoint(endpoint string) Option {
	return func(o *readerOptions) {
		o.endpoint = strings.TrimSpace(endpoint)
	}
}

// WithKey configures shared-key authentication for Cosmos DB.
func WithKey(key string) Option {
	return func(o *readerOptions) {
		o.key = strings.TrimSpace(key)
	}
}

// WithDatabase overrides the Cosmos DB database name.
func WithDatabase(database string) Option {
	return func(o *readerOptions) {
		o.database = strings.TrimSpace(database)
	}
}

// WithContainers sets default container names when mappings are not explicitly specified.
func WithContainers(container, vertexContainer, edgeContainer string) Option {
	return func(o *readerOptions) {
		o.container = strings.TrimSpace(container)
		o.vertexContainer = strings.TrimSpace(vertexContainer)
		o.edgeContainer = strings.TrimSpace(edgeContainer)
	}
}

// WithDeduplicateLabels configures whether duplicate node labels are deduplicated.
func WithDeduplicateLabels(dedup bool) Option {
	return func(o *readerOptions) {
		o.deduplicateLabels = dedup
	}
}

// WithDecimalProperties marks specific property names to be decoded as model.ValDecimal.
func WithDecimalProperties(props []string) Option {
	return func(o *readerOptions) {
		if o.decimalProperties == nil {
			o.decimalProperties = make(map[string]bool, len(props))
		}
		for _, p := range props {
			p = strings.TrimSpace(p)
			if p != "" {
				o.decimalProperties[p] = true
			}
		}
	}
}

// WithClient supplies a pre-configured azcosmos.Client instance.
func WithClient(client *azcosmos.Client) Option {
	return func(o *readerOptions) {
		o.client = client
	}
}

// WithSourceConfig applies top-level config.SourceConfig settings (URIEnv, AuthEnv, Database, Dataset, Snapshot).
func WithSourceConfig(src config.SourceConfig) Option {
	return func(o *readerOptions) {
		if src.URIEnv != "" {
			if v := strings.TrimSpace(os.Getenv(src.URIEnv)); v != "" {
				o.endpoint = v
			}
		}
		if src.AuthEnv != "" {
			if v := strings.TrimSpace(os.Getenv(src.AuthEnv)); v != "" {
				o.key = v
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
	}
}

// PointerNodeSpec defines RFC 6901 JSON Pointer extraction rules for a NoSQL vertex document.
type PointerNodeSpec struct {
	Scope             string
	KeyType           string // "string" (default) or "int64"
	StaticLabels      []string
	NodeIDPointer     string // default "/id"
	NodeLabelPointer  string // default "/label" or "/labels"
	NodePropsPointer  string // default "" (top-level excluding system & ID/label fields)
	PropertySpecs     map[string]config.CosmosPropertySpec
	DecimalProperties map[string]bool
	DeduplicateLabels bool
}

// PointerEdgeSpec defines RFC 6901 JSON Pointer extraction rules for a NoSQL edge document.
type PointerEdgeSpec struct {
	Scope             string
	KeyType           string // "string" (default) or "int64"
	FromScope         string
	FromKeyType       string
	ToScope           string
	ToKeyType         string
	StaticLabel       string
	Directed          *bool
	EdgeIDPointer     string // default "/id"
	EdgeLabelPointer  string // default "/label"
	EdgeFromPointer   string // default "/from", "/outV", or "/source"
	EdgeToPointer     string // default "/to", "/inV", or "/target"
	DirectedPointer   string
	EdgePropsPointer  string // default "" or "/properties"
	PropertySpecs     map[string]config.CosmosPropertySpec
	DecimalProperties map[string]bool
}

// Reader implements source.Reader for Azure Cosmos DB (NoSQL pointer mode and Gremlin mode).
type Reader struct {
	cfg               config.CosmosConfig
	client            *azcosmos.Client
	endpoint          string
	database          string
	dataset           string
	snapshot          string
	mode              string
	pageSize          int
	deduplicateLabels bool
	decimalProperties map[string]bool
	nodeMappings      []config.CosmosNodeMapping
	edgeMappings      []config.CosmosEdgeMapping
}

// NewReader creates a new Cosmos DB source Reader.
func NewReader(ctx context.Context, cfg config.CosmosConfig, opts ...Option) (*Reader, error) {
	_ = ctx
	ro := readerOptions{
		endpoint:          strings.TrimSpace(cfg.Endpoint),
		database:          strings.TrimSpace(cfg.Database),
		key:               strings.TrimSpace(os.Getenv("COSMOS_KEY")),
		deduplicateLabels: true,
		decimalProperties: make(map[string]bool),
	}
	if ro.endpoint == "" && cfg.EndpointEnv != "" {
		ro.endpoint = strings.TrimSpace(os.Getenv(cfg.EndpointEnv))
	}
	if ro.endpoint == "" {
		ro.endpoint = strings.TrimSpace(os.Getenv("COSMOS_ENDPOINT"))
	}
	if ro.key == "" {
		ro.key = strings.TrimSpace(os.Getenv("AZURE_COSMOS_KEY"))
	}
	if ro.database == "" {
		ro.database = strings.TrimSpace(os.Getenv("COSMOS_DATABASE"))
	}

	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}

	if ro.endpoint == "" {
		return nil, fmt.Errorf("cosmos endpoint is required")
	}
	if ro.database == "" {
		return nil, fmt.Errorf("cosmos database is required")
	}
	if ro.dataset == "" {
		ro.dataset = ro.database
	}

	mode := normalizeMode(cfg.Mode)
	if mode != "nosql" && mode != "gremlin" {
		return nil, fmt.Errorf("unsupported cosmos mode %q (expected nosql, nosql_pointer, or gremlin)", cfg.Mode)
	}

	pageSize := cfg.PageSize
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}

	if cfg.Gremlin != nil {
		for k, t := range cfg.Gremlin.PropertyTypes {
			if strings.EqualFold(strings.TrimSpace(t), "decimal") {
				ro.decimalProperties[k] = true
			}
		}
	}

	nodeMappings := append([]config.CosmosNodeMapping(nil), cfg.Nodes...)
	edgeMappings := append([]config.CosmosEdgeMapping(nil), cfg.Edges...)
	if mode == "nosql" {
		vContainer := ro.vertexContainer
		if vContainer == "" {
			vContainer = ro.container
		}
		if len(nodeMappings) == 0 && vContainer != "" {
			nodeMappings = []config.CosmosNodeMapping{
				{
					Container:  vContainer,
					Query:      "SELECT * FROM c ORDER BY c.id ASC",
					KeyPointer: "/id",
				},
			}
		}
		eContainer := ro.edgeContainer
		if eContainer == "" {
			eContainer = ro.container
		}
		if len(edgeMappings) == 0 && eContainer != "" {
			edgeMappings = []config.CosmosEdgeMapping{
				{
					Container:   eContainer,
					Query:       "SELECT * FROM c ORDER BY c.id ASC",
					KeyPointer:  "/id",
					FromPointer: "/from",
					ToPointer:   "/to",
				},
			}
		}
	}

	if mode == "gremlin" {
		if cfg.Gremlin == nil {
			cfg.Gremlin = &config.CosmosGremlinSpec{}
		}
		if cfg.Gremlin.Container == "" && ro.container != "" {
			cfg.Gremlin.Container = ro.container
		}
		if strings.TrimSpace(cfg.Gremlin.Container) == "" {
			return nil, fmt.Errorf("cosmos gremlin.container is required in gremlin mode")
		}
	}

	client := ro.client
	if client == nil {
		baseTransport, ok := http.DefaultTransport.(*http.Transport)
		var tr *http.Transport
		if ok && baseTransport != nil {
			tr = baseTransport.Clone()
		} else {
			tr = &http.Transport{}
		}
		tr.MaxIdleConns = 256
		tr.MaxIdleConnsPerHost = 256
		tr.MaxConnsPerHost = 0
		tr.IdleConnTimeout = 120 * time.Second
		tr.ReadBufferSize = 256 * 1024
		tr.WriteBufferSize = 64 * 1024
		httpClient := &http.Client{
			Transport: tr,
			Timeout:   5 * time.Minute,
		}
		clientOpts := &azcosmos.ClientOptions{
			ClientOptions: azcore.ClientOptions{
				Transport: httpClient,
				Retry: policy.RetryOptions{
					MaxRetries:    10,
					RetryDelay:    200 * time.Millisecond,
					MaxRetryDelay: 10 * time.Second,
				},
			},
		}
		if ro.key != "" {
			cred, err := azcosmos.NewKeyCredential(ro.key)
			if err != nil {
				return nil, fmt.Errorf("create cosmos key credential: %w", err)
			}
			c, err := azcosmos.NewClientWithKey(ro.endpoint, cred, clientOpts)
			if err != nil {
				return nil, fmt.Errorf("create cosmos client with key: %w", err)
			}
			client = c
		} else {
			cred, err := azidentity.NewDefaultAzureCredential(nil)
			if err != nil {
				return nil, fmt.Errorf("create default azure credential: %w", err)
			}
			c, err := azcosmos.NewClient(ro.endpoint, cred, clientOpts)
			if err != nil {
				return nil, fmt.Errorf("create cosmos client with AAD credential: %w", err)
			}
			client = c
		}
	}

	return &Reader{
		cfg:               cfg,
		client:            client,
		endpoint:          ro.endpoint,
		database:          ro.database,
		dataset:           ro.dataset,
		snapshot:          ro.snapshot,
		mode:              mode,
		pageSize:          pageSize,
		deduplicateLabels: ro.deduplicateLabels,
		decimalProperties: ro.decimalProperties,
		nodeMappings:      nodeMappings,
		edgeMappings:      edgeMappings,
	}, nil
}

// NewFromSource constructs a Cosmos DB Reader from a top-level config.SourceConfig.
func NewFromSource(ctx context.Context, src config.SourceConfig, deduplicateLabels bool) (*Reader, error) {
	if src.Cosmos == nil {
		return nil, fmt.Errorf("source.cosmos configuration is required")
	}
	return NewReader(
		ctx,
		*src.Cosmos,
		WithSourceConfig(src),
		WithDeduplicateLabels(deduplicateLabels),
	)
}

// NewReaderFromSource constructs a Cosmos DB Reader from config.SourceConfig and config.MappingConfig.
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

func normalizeMode(mode string) string {
	m := strings.ToLower(strings.TrimSpace(mode))
	switch m {
	case "", "nosql", "nosql_pointer":
		return "nosql"
	case "gremlin":
		return "gremlin"
	default:
		return m
	}
}

// Close releases resources held by the Reader.
func (r *Reader) Close() error {
	return nil
}

var selectStarFromRe = regexp.MustCompile(`(?i)^\s*SELECT\s+(\*|c\.id)\s+FROM\b`)

func toIDProjectionQuery(query string) string {
	q := strings.TrimSpace(query)
	if q == "" {
		return "SELECT VALUE 1 FROM c"
	}
	if selectStarFromRe.MatchString(q) {
		return selectStarFromRe.ReplaceAllString(q, "SELECT VALUE 1 FROM")
	}
	return q
}

// Inspect estimates node and edge counts in Cosmos DB.
func (r *Reader) Inspect(ctx context.Context) (*source.Inspection, error) {
	var totalNodes, totalEdges int64
	containers := make([]string, 0)

	if r.mode == "gremlin" {
		containerName := r.cfg.Gremlin.Container
		containers = append(containers, containerName)
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			nCnt, err := r.queryCountWithParams(gctx, containerName, "SELECT VALUE 1 FROM c WHERE NOT IS_DEFINED(c._isEdge) OR c._isEdge = false", nil)
			if err != nil {
				return fmt.Errorf("inspect cosmos gremlin vertices: %w", err)
			}
			atomic.AddInt64(&totalNodes, nCnt)
			return nil
		})
		g.Go(func() error {
			eCnt, err := r.queryCountWithParams(gctx, containerName, "SELECT VALUE 1 FROM c WHERE c._isEdge = true", nil)
			if err != nil {
				return fmt.Errorf("inspect cosmos gremlin edges: %w", err)
			}
			atomic.AddInt64(&totalEdges, eCnt)
			return nil
		})
		if err := g.Wait(); err != nil {
			return nil, err
		}
	} else {
		for _, nm := range r.nodeMappings {
			containers = append(containers, nm.Container)
		}
		for _, em := range r.edgeMappings {
			containers = append(containers, em.Container)
		}
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(8)
		for _, nm := range r.nodeMappings {
			nm := nm
			g.Go(func() error {
				q := toIDProjectionQuery(stripOrderBy(nm.Query))
				cnt, err := r.queryCountWithParams(gctx, nm.Container, q, nm.Parameters)
				if err != nil {
					return fmt.Errorf("inspect cosmos vertex container %q: %w", nm.Container, err)
				}
				atomic.AddInt64(&totalNodes, cnt)
				return nil
			})
		}
		for _, em := range r.edgeMappings {
			em := em
			g.Go(func() error {
				q := toIDProjectionQuery(stripOrderBy(em.Query))
				cnt, err := r.queryCountWithParams(gctx, em.Container, q, em.Parameters)
				if err != nil {
					return fmt.Errorf("inspect cosmos edge container %q: %w", em.Container, err)
				}
				atomic.AddInt64(&totalEdges, cnt)
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return nil, err
		}
	}

	fingerprint := r.snapshot
	if fingerprint == "" {
		sum := sha256.Sum256([]byte(fmt.Sprintf(
			"cosmos:%s:%s:nodes=%d:edges=%d",
			r.database,
			r.mode,
			totalNodes,
			totalEdges,
		)))
		fingerprint = "sha256:" + hex.EncodeToString(sum[:16])
	}

	return &source.Inspection{
		Kind:                "cosmos",
		Dataset:             r.dataset,
		SnapshotFingerprint: fingerprint,
		EstimatedNodes:      totalNodes,
		EstimatedEdges:      totalEdges,
		SupportsResume:      true,
		Metadata: map[string]any{
			"database":   r.database,
			"mode":       r.mode,
			"containers": containers,
		},
	}, nil
}

func (r *Reader) queryCountWithParams(ctx context.Context, containerName, query string, cfgParams []config.CosmosQueryParam) (int64, error) {
	container, err := r.client.NewContainer(r.database, containerName)
	if err != nil {
		return 0, err
	}
	params := make([]azcosmos.QueryParameter, 0, len(cfgParams))
	for _, p := range cfgParams {
		name := p.Name
		if !strings.HasPrefix(name, "@") {
			name = "@" + name
		}
		params = append(params, azcosmos.QueryParameter{
			Name:  name,
			Value: p.Value,
		})
	}
	isValueOneProjection := strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "SELECT VALUE 1 ")
	pageSizeHint := int32(r.pageSize)
	if isValueOneProjection {
		pageSizeHint = -1
	}
	opts := &azcosmos.QueryOptions{
		PageSizeHint:                       pageSizeHint,
		QueryParameters:                    params,
		ResponseContinuationTokenLimitInKB: 8,
	}
	pager := container.NewQueryItemsPager(query, azcosmos.NewPartitionKey(), opts)
	var total int64
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return 0, err
		}
		if isValueOneProjection {
			total += int64(len(page.Items))
			continue
		}
		for _, raw := range page.Items {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			var v any
			if err := dec.Decode(&v); err != nil {
				return 0, err
			}
			switch n := v.(type) {
			case json.Number:
				iv, err := n.Int64()
				if err != nil {
					return 0, err
				}
				total += iv
			case float64:
				total += int64(n)
			default:
				total++
			}
		}
	}
	return total, nil
}

type cosmosResumeState struct {
	mappingIdx      int
	hasContinuation bool
	continuation    string
	skip            int
}

type cosmosOpenPage struct {
	docs                []map[string]any
	docIdx              int
	openHasContinuation bool
	openContinuation    string
	hasNextContinuation bool
	nextContinuation    string
}

func parseCosmosCursor(cursor *model.Cursor) (mappingIdx int, lastID string, resume *cosmosResumeState) {
	if cursor == nil {
		return 0, "", nil
	}
	if cursor.MappingIndex > 0 {
		mappingIdx = cursor.MappingIndex
	}
	if cursor.Token != nil {
		if s, ok := cursor.Token["lastId"].(string); ok {
			lastID = s
		}
		if idx, ok := tokenInt(cursor.Token["mappingIndex"]); ok {
			mappingIdx = idx
		}
		consumed, hasConsumed := tokenInt(cursor.Token["consumed"])
		pageLen, hasPageLen := tokenInt(cursor.Token["pageLen"])
		if hasConsumed && hasPageLen {
			openHasCont, _ := cursor.Token["openHasContinuation"].(bool)
			openCont, _ := cursor.Token["openContinuation"].(string)
			hasNextCont, _ := cursor.Token["hasNextContinuation"].(bool)
			nextCont, _ := cursor.Token["nextContinuation"].(string)
			if consumed >= pageLen {
				if hasNextCont && nextCont != "" {
					return mappingIdx, "", &cosmosResumeState{
						mappingIdx:      mappingIdx,
						hasContinuation: true,
						continuation:    nextCont,
						skip:            0,
					}
				}
				return mappingIdx + 1, "", nil
			}
			return mappingIdx, "", &cosmosResumeState{
				mappingIdx:      mappingIdx,
				hasContinuation: openHasCont,
				continuation:    openCont,
				skip:            consumed,
			}
		}
	}
	if lastID == "" && cursor.HasLastKey {
		lastID = strconv.FormatInt(cursor.LastKey, 10)
	}
	return mappingIdx, lastID, nil
}

// OpenNodes opens a deterministic NodeIterator over configured Cosmos DB containers.
func (r *Reader) OpenNodes(ctx context.Context, cursor *model.Cursor) (source.NodeIterator, error) {
	_ = ctx
	mappingIdx, lastID, resume := parseCosmosCursor(cursor)
	return &nodeIterator{
		reader:     r,
		mappingIdx: mappingIdx,
		lastID:     lastID,
		resume:     resume,
	}, nil
}

// OpenEdges opens a deterministic EdgeIterator over configured Cosmos DB containers.
func (r *Reader) OpenEdges(ctx context.Context, cursor *model.Cursor) (source.EdgeIterator, error) {
	_ = ctx
	mappingIdx, lastID, resume := parseCosmosCursor(cursor)
	return &edgeIterator{
		reader:     r,
		mappingIdx: mappingIdx,
		lastID:     lastID,
		resume:     resume,
	}, nil
}

type cosmosPrefetchResult struct {
	page *cosmosOpenPage
	err  error
}

type nodeIterator struct {
	reader          *Reader
	mappingIdx      int
	lastID          string
	resume          *cosmosResumeState
	currentPage     *cosmosOpenPage
	prefetchCh      chan cosmosPrefetchResult
	prefetchCancel  context.CancelFunc
	prefetchMapping int
	buffer          []model.NodeRecord
	bufIdx          int
	exhausted       bool
}

func (it *nodeIterator) stopPrefetch() {
	if it.prefetchCancel != nil {
		it.prefetchCancel()
		it.prefetchCancel = nil
	}
	it.prefetchCh = nil
}

func (it *nodeIterator) Next(ctx context.Context) (model.NodeRecord, bool, error) {
	for it.bufIdx >= len(it.buffer) {
		if it.exhausted {
			return model.NodeRecord{}, false, nil
		}
		if err := it.fetchNextPage(ctx); err != nil {
			return model.NodeRecord{}, false, err
		}
	}
	rec := it.buffer[it.bufIdx]
	it.bufIdx++
	return rec, true, nil
}

func (it *nodeIterator) Close() error {
	it.stopPrefetch()
	it.buffer = nil
	it.currentPage = nil
	it.exhausted = true
	return nil
}

func (it *nodeIterator) fetchNextPage(ctx context.Context) error {
	it.buffer = nil
	it.bufIdx = 0

	for {
		if it.reader.mode == "gremlin" {
			if it.mappingIdx > 0 {
				it.exhausted = true
				return nil
			}
			baseQuery := "SELECT * FROM c WHERE NOT IS_DEFINED(c._isEdge) OR c._isEdge = false"
			page, done, err := it.advanceOrOpenPage(ctx, it.reader.cfg.Gremlin.Container, baseQuery, nil)
			if err != nil {
				return err
			}
			if done {
				it.mappingIdx++
				it.exhausted = true
				return nil
			}
			records := make([]model.NodeRecord, 0, len(page.docs)-page.docIdx)
			for page.docIdx < len(page.docs) {
				doc := page.docs[page.docIdx]
				page.docIdx++
				docID, _ := extractDocIDString(doc)
				if IsGremlinEdgeDocument(doc) {
					continue
				}
				rec, err := ParseGremlinVertexDocument(doc, it.reader.cfg.Gremlin, it.reader.deduplicateLabels)
				if err != nil {
					return err
				}
				rec.Cursor = buildCosmosPageCursor(
					it.reader.snapshot,
					model.PhaseNodes,
					0,
					docID,
					rec.Key,
					page.openHasContinuation,
					page.openContinuation,
					page.hasNextContinuation,
					page.nextContinuation,
					page.docIdx,
					len(page.docs),
				)
				records = append(records, rec)
			}
			if len(records) == 0 {
				continue
			}
			it.buffer = records
			return nil
		}

		if it.mappingIdx >= len(it.reader.nodeMappings) {
			it.exhausted = true
			return nil
		}
		mapping := it.reader.nodeMappings[it.mappingIdx]
		baseQuery := strings.TrimSpace(mapping.Query)
		if baseQuery == "" {
			baseQuery = "SELECT * FROM c"
		}
		page, done, err := it.advanceOrOpenPage(ctx, mapping.Container, baseQuery, mapping.Parameters)
		if err != nil {
			return err
		}
		if done {
			it.mappingIdx++
			it.lastID = ""
			continue
		}
		records := make([]model.NodeRecord, 0, len(page.docs)-page.docIdx)
		for page.docIdx < len(page.docs) {
			doc := page.docs[page.docIdx]
			page.docIdx++
			rec, rawIDStr, err := parseNoSQLNodeWithCursor(doc, mapping, it.reader.decimalProperties, it.reader.deduplicateLabels)
			if err != nil {
				return err
			}
			rec.Cursor = buildCosmosPageCursor(
				it.reader.snapshot,
				model.PhaseNodes,
				it.mappingIdx,
				rawIDStr,
				rec.Key,
				page.openHasContinuation,
				page.openContinuation,
				page.hasNextContinuation,
				page.nextContinuation,
				page.docIdx,
				len(page.docs),
			)
			records = append(records, rec)
		}
		if len(records) == 0 {
			continue
		}
		it.buffer = records
		return nil
	}
}

func startCosmosPrefetcher(
	parentCtx context.Context,
	reader *Reader,
	containerName string,
	baseQuery string,
	cfgParams []config.CosmosQueryParam,
	lastID string,
	startHasCont bool,
	startCont string,
	firstSkip int,
) (chan cosmosPrefetchResult, context.CancelFunc) {
	pctx, cancel := context.WithCancel(parentCtx)
	ch := make(chan cosmosPrefetchResult, cosmosPrefetchPages)
	go func() {
		defer close(ch)
		hasCont := startHasCont
		cont := startCont
		skip := firstSkip
		for {
			page, err := reader.fetchCosmosPage(pctx, containerName, baseQuery, cfgParams, lastID, hasCont, cont)
			if err != nil {
				select {
				case ch <- cosmosPrefetchResult{err: err}:
				case <-pctx.Done():
				}
				return
			}
			if skip > 0 {
				if skip > len(page.docs) {
					skip = len(page.docs)
				}
				page.docIdx = skip
				skip = 0
			}
			if page.docIdx < len(page.docs) {
				select {
				case ch <- cosmosPrefetchResult{page: page}:
				case <-pctx.Done():
					return
				}
			}
			if !page.hasNextContinuation || page.nextContinuation == "" {
				return
			}
			hasCont = true
			cont = page.nextContinuation
		}
	}()
	return ch, cancel
}

func (it *nodeIterator) advanceOrOpenPage(
	ctx context.Context,
	containerName string,
	baseQuery string,
	cfgParams []config.CosmosQueryParam,
) (*cosmosOpenPage, bool, error) {
	if it.currentPage != nil && it.currentPage.docIdx < len(it.currentPage.docs) {
		return it.currentPage, false, nil
	}
	if it.prefetchCh == nil || it.prefetchMapping != it.mappingIdx {
		it.stopPrefetch()
		hasCont := false
		cont := ""
		skip := 0
		if it.resume != nil && it.resume.mappingIdx == it.mappingIdx {
			hasCont = it.resume.hasContinuation
			cont = it.resume.continuation
			skip = it.resume.skip
			it.resume = nil
		}
		it.prefetchCh, it.prefetchCancel = startCosmosPrefetcher(
			ctx,
			it.reader,
			containerName,
			baseQuery,
			cfgParams,
			it.lastID,
			hasCont,
			cont,
			skip,
		)
		it.prefetchMapping = it.mappingIdx
	}
	select {
	case res, ok := <-it.prefetchCh:
		if !ok {
			it.stopPrefetch()
			it.currentPage = nil
			return nil, true, nil
		}
		if res.err != nil {
			it.stopPrefetch()
			it.currentPage = nil
			return nil, false, res.err
		}
		it.currentPage = res.page
		return it.currentPage, false, nil
	case <-ctx.Done():
		it.stopPrefetch()
		it.currentPage = nil
		return nil, false, ctx.Err()
	}
}

type edgeIterator struct {
	reader          *Reader
	mappingIdx      int
	lastID          string
	resume          *cosmosResumeState
	currentPage     *cosmosOpenPage
	prefetchCh      chan cosmosPrefetchResult
	prefetchCancel  context.CancelFunc
	prefetchMapping int
	buffer          []model.EdgeRecord
	bufIdx          int
	exhausted       bool
}

func (it *edgeIterator) stopPrefetch() {
	if it.prefetchCancel != nil {
		it.prefetchCancel()
		it.prefetchCancel = nil
	}
	it.prefetchCh = nil
}

func (it *edgeIterator) Next(ctx context.Context) (model.EdgeRecord, bool, error) {
	for it.bufIdx >= len(it.buffer) {
		if it.exhausted {
			return model.EdgeRecord{}, false, nil
		}
		if err := it.fetchNextPage(ctx); err != nil {
			return model.EdgeRecord{}, false, err
		}
	}
	rec := it.buffer[it.bufIdx]
	it.bufIdx++
	return rec, true, nil
}

func (it *edgeIterator) Close() error {
	it.stopPrefetch()
	it.buffer = nil
	it.currentPage = nil
	it.exhausted = true
	return nil
}

func (it *edgeIterator) fetchNextPage(ctx context.Context) error {
	it.buffer = nil
	it.bufIdx = 0

	for {
		if it.reader.mode == "gremlin" {
			if it.mappingIdx > 0 {
				it.exhausted = true
				return nil
			}
			baseQuery := "SELECT * FROM c WHERE c._isEdge = true"
			page, done, err := it.advanceOrOpenPage(ctx, it.reader.cfg.Gremlin.Container, baseQuery, nil)
			if err != nil {
				return err
			}
			if done {
				it.mappingIdx++
				it.exhausted = true
				return nil
			}
			records := make([]model.EdgeRecord, 0, len(page.docs)-page.docIdx)
			for page.docIdx < len(page.docs) {
				doc := page.docs[page.docIdx]
				page.docIdx++
				docID, _ := extractDocIDString(doc)
				if !IsGremlinEdgeDocument(doc) {
					continue
				}
				rec, err := ParseGremlinEdgeDocument(doc, it.reader.cfg.Gremlin)
				if err != nil {
					return err
				}
				rec.Cursor = buildCosmosPageCursor(
					it.reader.snapshot,
					model.PhaseEdges,
					0,
					docID,
					rec.Key,
					page.openHasContinuation,
					page.openContinuation,
					page.hasNextContinuation,
					page.nextContinuation,
					page.docIdx,
					len(page.docs),
				)
				records = append(records, rec)
			}
			if len(records) == 0 {
				continue
			}
			it.buffer = records
			return nil
		}

		if it.mappingIdx >= len(it.reader.edgeMappings) {
			it.exhausted = true
			return nil
		}
		mapping := it.reader.edgeMappings[it.mappingIdx]
		baseQuery := strings.TrimSpace(mapping.Query)
		if baseQuery == "" {
			baseQuery = "SELECT * FROM c"
		}
		page, done, err := it.advanceOrOpenPage(ctx, mapping.Container, baseQuery, mapping.Parameters)
		if err != nil {
			return err
		}
		if done {
			it.mappingIdx++
			it.lastID = ""
			continue
		}
		records := make([]model.EdgeRecord, 0, len(page.docs)-page.docIdx)
		for page.docIdx < len(page.docs) {
			doc := page.docs[page.docIdx]
			page.docIdx++
			rec, rawIDStr, err := parseNoSQLEdgeWithCursor(doc, mapping, it.reader.decimalProperties)
			if err != nil {
				return err
			}
			rec.Cursor = buildCosmosPageCursor(
				it.reader.snapshot,
				model.PhaseEdges,
				it.mappingIdx,
				rawIDStr,
				rec.Key,
				page.openHasContinuation,
				page.openContinuation,
				page.hasNextContinuation,
				page.nextContinuation,
				page.docIdx,
				len(page.docs),
			)
			records = append(records, rec)
		}
		if len(records) == 0 {
			continue
		}
		it.buffer = records
		return nil
	}
}

func (it *edgeIterator) advanceOrOpenPage(
	ctx context.Context,
	containerName string,
	baseQuery string,
	cfgParams []config.CosmosQueryParam,
) (*cosmosOpenPage, bool, error) {
	if it.currentPage != nil && it.currentPage.docIdx < len(it.currentPage.docs) {
		return it.currentPage, false, nil
	}
	if it.prefetchCh == nil || it.prefetchMapping != it.mappingIdx {
		it.stopPrefetch()
		hasCont := false
		cont := ""
		skip := 0
		if it.resume != nil && it.resume.mappingIdx == it.mappingIdx {
			hasCont = it.resume.hasContinuation
			cont = it.resume.continuation
			skip = it.resume.skip
			it.resume = nil
		}
		it.prefetchCh, it.prefetchCancel = startCosmosPrefetcher(
			ctx,
			it.reader,
			containerName,
			baseQuery,
			cfgParams,
			it.lastID,
			hasCont,
			cont,
			skip,
		)
		it.prefetchMapping = it.mappingIdx
	}
	select {
	case res, ok := <-it.prefetchCh:
		if !ok {
			it.stopPrefetch()
			it.currentPage = nil
			return nil, true, nil
		}
		if res.err != nil {
			it.stopPrefetch()
			it.currentPage = nil
			return nil, false, res.err
		}
		it.currentPage = res.page
		return it.currentPage, false, nil
	case <-ctx.Done():
		it.stopPrefetch()
		it.currentPage = nil
		return nil, false, ctx.Err()
	}
}

func stripOrderBy(query string) string {
	q := strings.TrimSpace(query)
	if q == "" {
		return ""
	}
	if loc := orderByRe.FindStringIndex(q); loc != nil {
		return strings.TrimSpace(q[:loc[0]])
	}
	return q
}

func (r *Reader) fetchCosmosPage(
	ctx context.Context,
	containerName string,
	baseQuery string,
	cfgParams []config.CosmosQueryParam,
	lastID string,
	hasContinuation bool,
	continuation string,
) (*cosmosOpenPage, error) {
	container, err := r.client.NewContainer(r.database, containerName)
	if err != nil {
		return nil, fmt.Errorf("open cosmos container %q: %w", containerName, err)
	}

	gatewayQuery := stripOrderBy(baseQuery)
	if gatewayQuery == "" {
		gatewayQuery = "SELECT * FROM c"
	}
	var keysetParams []azcosmos.QueryParameter
	if lastID != "" && !hasContinuation {
		if whereLoc := whereRe.FindStringIndex(gatewayQuery); whereLoc != nil {
			whereBody := strings.TrimSpace(gatewayQuery[whereLoc[1]:])
			gatewayQuery = strings.TrimSpace(gatewayQuery[:whereLoc[0]]) + " WHERE (" + whereBody + ") AND c.id > @last_id"
		} else {
			gatewayQuery = gatewayQuery + " WHERE c.id > @last_id"
		}
		keysetParams = []azcosmos.QueryParameter{
			{Name: "@last_id", Value: lastID},
		}
	}

	params := make([]azcosmos.QueryParameter, 0, len(cfgParams)+len(keysetParams))
	for _, p := range cfgParams {
		name := p.Name
		if !strings.HasPrefix(name, "@") {
			name = "@" + name
		}
		params = append(params, azcosmos.QueryParameter{
			Name:  name,
			Value: p.Value,
		})
	}
	params = append(params, keysetParams...)

	opts := &azcosmos.QueryOptions{
		PageSizeHint:                       int32(r.pageSize),
		QueryParameters:                    params,
		ResponseContinuationTokenLimitInKB: 8,
	}
	if hasContinuation && continuation != "" {
		token := continuation
		opts.ContinuationToken = &token
	}

	pager := container.NewQueryItemsPager(gatewayQuery, azcosmos.NewPartitionKey(), opts)
	if !pager.More() {
		return &cosmosOpenPage{
			openHasContinuation: hasContinuation,
			openContinuation:    continuation,
		}, nil
	}
	resp, err := pager.NextPage(ctx)
	if err != nil {
		return nil, fmt.Errorf("cosmos query %q on %q failed: %w", gatewayQuery, containerName, err)
	}
	docs := make([]map[string]any, len(resp.Items))
	if len(resp.Items) >= 256 {
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if workers < 2 {
			workers = 2
		}
		var wg sync.WaitGroup
		var firstErr error
		var errOnce sync.Once
		chunkSize := (len(resp.Items) + workers - 1) / workers
		for w := 0; w < workers; w++ {
			startIdx := w * chunkSize
			if startIdx >= len(resp.Items) {
				break
			}
			endIdx := startIdx + chunkSize
			if endIdx > len(resp.Items) {
				endIdx = len(resp.Items)
			}
			wg.Add(1)
			go func(s, e int) {
				defer wg.Done()
				for i := s; i < e; i++ {
					doc, err := UnmarshalCosmosDocument(resp.Items[i])
					if err != nil {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("unmarshal cosmos item: %w", err)
						})
						return
					}
					docs[i] = doc
				}
			}(startIdx, endIdx)
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
	} else {
		for i, itemBytes := range resp.Items {
			doc, err := UnmarshalCosmosDocument(itemBytes)
			if err != nil {
				return nil, fmt.Errorf("unmarshal cosmos item: %w", err)
			}
			docs[i] = doc
		}
	}
	page := &cosmosOpenPage{
		docs:                docs,
		openHasContinuation: hasContinuation,
		openContinuation:    continuation,
	}
	if resp.ContinuationToken != nil && *resp.ContinuationToken != "" {
		page.hasNextContinuation = true
		page.nextContinuation = *resp.ContinuationToken
	}
	return page, nil
}

// UnmarshalCosmosDocument decodes a JSON document using json.Decoder with UseNumber()
// so integer literals and floating-point/decimal literals are preserved as json.Number.
func UnmarshalCosmosDocument(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	return doc, nil
}

var orderByRe = regexp.MustCompile(`(?i)\bORDER\s+BY\b`)
var whereRe = regexp.MustCompile(`(?i)\bWHERE\b`)

// BuildKeysetQuery injects deterministic `c.id > @last_id` filtering and `ORDER BY c.id ASC` ordering.
func BuildKeysetQuery(baseQuery string, lastID string) (string, []azcosmos.QueryParameter) {
	q := strings.TrimSpace(baseQuery)
	if q == "" {
		q = "SELECT * FROM c ORDER BY c.id ASC"
	}
	if !orderByRe.MatchString(q) {
		q += " ORDER BY c.id ASC"
	}
	if lastID == "" {
		return q, nil
	}

	loc := orderByRe.FindStringIndex(q)
	prefix := strings.TrimSpace(q[:loc[0]])
	suffix := q[loc[0]:]

	if whereLoc := whereRe.FindStringIndex(prefix); whereLoc != nil {
		whereBody := strings.TrimSpace(prefix[whereLoc[1]:])
		prefix = strings.TrimSpace(prefix[:whereLoc[0]]) + " WHERE (" + whereBody + ") AND c.id > @last_id"
	} else {
		prefix = prefix + " WHERE c.id > @last_id"
	}

	return prefix + " " + suffix, []azcosmos.QueryParameter{
		{Name: "@last_id", Value: lastID},
	}
}

// ExtractJSONPointer evaluates an RFC 6901 JSON Pointer against a decoded JSON object.
func ExtractJSONPointer(doc map[string]any, pointer string) (any, bool) {
	if pointer == "" {
		return doc, true
	}
	if !strings.HasPrefix(pointer, "/") {
		return nil, false
	}

	tokens := strings.Split(pointer[1:], "/")
	var cur any = doc
	for _, rawToken := range tokens {
		token := unescapeJSONPointerToken(rawToken)
		switch node := cur.(type) {
		case map[string]any:
			val, exists := node[token]
			if !exists {
				return nil, false
			}
			cur = val
		case []any:
			idx, ok := parseRFC6901ArrayIndex(token, len(node))
			if !ok {
				return nil, false
			}
			cur = node[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

func unescapeJSONPointerToken(token string) string {
	s := strings.ReplaceAll(token, "~1", "/")
	return strings.ReplaceAll(s, "~0", "~")
}

func parseRFC6901ArrayIndex(token string, length int) (int, bool) {
	if token == "" {
		return 0, false
	}
	if len(token) > 1 && token[0] == '0' {
		return 0, false
	}
	idx, err := strconv.Atoi(token)
	if err != nil || idx < 0 || idx >= length {
		return 0, false
	}
	return idx, true
}

// ParseNoSQLNodeDocument parses a Cosmos DB NoSQL document into a model.NodeRecord using config.CosmosNodeMapping.
func ParseNoSQLNodeDocument(doc map[string]any, mapping config.CosmosNodeMapping, deduplicateLabels bool) (model.NodeRecord, error) {
	rec, _, err := parseNoSQLNodeWithCursor(doc, mapping, nil, deduplicateLabels)
	return rec, err
}

func parseNoSQLNodeWithCursor(
	doc map[string]any,
	mapping config.CosmosNodeMapping,
	decimalProps map[string]bool,
	deduplicateLabels bool,
) (model.NodeRecord, string, error) {
	spec := PointerNodeSpec{
		Scope:             mapping.Scope,
		KeyType:           mapping.KeyType,
		StaticLabels:      mapping.Labels,
		NodeIDPointer:     mapping.KeyPointer,
		NodeLabelPointer:  mapping.LabelsPointer,
		PropertySpecs:     mapping.Properties,
		DecimalProperties: decimalProps,
		DeduplicateLabels: deduplicateLabels,
	}
	if wildcard, ok := mapping.Properties[""]; ok && len(mapping.Properties) == 1 {
		spec.NodePropsPointer = wildcard.Pointer
		spec.PropertySpecs = nil
	} else if wildcard, ok := mapping.Properties["*"]; ok && len(mapping.Properties) == 1 {
		spec.NodePropsPointer = wildcard.Pointer
		spec.PropertySpecs = nil
	}
	return parsePointerNodeWithID(doc, spec)
}

// ParsePointerNodeDocument parses a Cosmos DB NoSQL vertex document using PointerNodeSpec.
func ParsePointerNodeDocument(doc map[string]any, spec PointerNodeSpec) (model.NodeRecord, error) {
	rec, _, err := parsePointerNodeWithID(doc, spec)
	return rec, err
}

func parsePointerNodeWithID(doc map[string]any, spec PointerNodeSpec) (model.NodeRecord, string, error) {
	idPtr := strings.TrimSpace(spec.NodeIDPointer)
	if idPtr == "" {
		idPtr = "/id"
	}

	rawID, ok := ExtractJSONPointer(doc, idPtr)
	if !ok || rawID == nil {
		return model.NodeRecord{}, "", fmt.Errorf("cosmos vertex missing key at pointer %q", idPtr)
	}

	key, idStr, err := encodeCosmosKey(model.KindNode, spec.Scope, rawID, spec.KeyType)
	if err != nil {
		return model.NodeRecord{}, "", fmt.Errorf("encode cosmos vertex key at %q: %w", idPtr, err)
	}

	rawLabels := append([]string(nil), spec.StaticLabels...)
	labelPtr := strings.TrimSpace(spec.NodeLabelPointer)
	usedLabelPtr := labelPtr
	if labelPtr != "" {
		val, ok := ExtractJSONPointer(doc, labelPtr)
		if ok && val != nil {
			extracted, err := extractLabelStrings(val)
			if err != nil {
				return model.NodeRecord{}, "", fmt.Errorf("cosmos vertex labels at %q: %w", labelPtr, err)
			}
			rawLabels = append(rawLabels, extracted...)
		}
	} else if len(rawLabels) == 0 {
		for _, candidate := range []string{"/label", "/labels"} {
			if val, ok := ExtractJSONPointer(doc, candidate); ok && val != nil {
				extracted, err := extractLabelStrings(val)
				if err != nil {
					return model.NodeRecord{}, "", fmt.Errorf("cosmos vertex labels at %q: %w", candidate, err)
				}
				rawLabels = append(rawLabels, extracted...)
				usedLabelPtr = candidate
				break
			}
		}
	}

	normLabels, err := model.NormalizeNodeLabels(rawLabels, spec.DeduplicateLabels)
	if err != nil {
		return model.NodeRecord{}, "", fmt.Errorf("normalize cosmos vertex labels: %w", err)
	}

	props, err := extractNoSQLProperties(
		doc,
		spec.NodePropsPointer,
		spec.PropertySpecs,
		spec.DecimalProperties,
		[]string{idPtr, usedLabelPtr},
		nil,
	)
	if err != nil {
		return model.NodeRecord{}, "", fmt.Errorf("extract cosmos vertex properties: %w", err)
	}

	if docID, ok := extractDocIDString(doc); ok {
		idStr = docID
	}

	return model.NodeRecord{
		Key:        key,
		Labels:     normLabels,
		Properties: props,
	}, idStr, nil
}

// ParseNoSQLEdgeDocument parses a Cosmos DB NoSQL document into a model.EdgeRecord using config.CosmosEdgeMapping.
func ParseNoSQLEdgeDocument(doc map[string]any, mapping config.CosmosEdgeMapping) (model.EdgeRecord, error) {
	rec, _, err := parseNoSQLEdgeWithCursor(doc, mapping, nil)
	return rec, err
}

func parseNoSQLEdgeWithCursor(
	doc map[string]any,
	mapping config.CosmosEdgeMapping,
	decimalProps map[string]bool,
) (model.EdgeRecord, string, error) {
	spec := PointerEdgeSpec{
		Scope:             mapping.Scope,
		KeyType:           mapping.KeyType,
		FromScope:         mapping.FromScope,
		FromKeyType:       mapping.FromKeyType,
		ToScope:           mapping.ToScope,
		ToKeyType:         mapping.ToKeyType,
		StaticLabel:       mapping.Label,
		Directed:          mapping.Directed,
		EdgeIDPointer:     mapping.KeyPointer,
		EdgeLabelPointer:  mapping.LabelPointer,
		EdgeFromPointer:   mapping.FromPointer,
		EdgeToPointer:     mapping.ToPointer,
		DirectedPointer:   mapping.DirectedPointer,
		PropertySpecs:     mapping.Properties,
		DecimalProperties: decimalProps,
	}
	if wildcard, ok := mapping.Properties[""]; ok && len(mapping.Properties) == 1 {
		spec.EdgePropsPointer = wildcard.Pointer
		spec.PropertySpecs = nil
	} else if wildcard, ok := mapping.Properties["*"]; ok && len(mapping.Properties) == 1 {
		spec.EdgePropsPointer = wildcard.Pointer
		spec.PropertySpecs = nil
	}
	return parsePointerEdgeWithID(doc, spec)
}

// ParsePointerEdgeDocument parses a Cosmos DB NoSQL edge document using PointerEdgeSpec.
func ParsePointerEdgeDocument(doc map[string]any, spec PointerEdgeSpec) (model.EdgeRecord, error) {
	rec, _, err := parsePointerEdgeWithID(doc, spec)
	return rec, err
}

func parsePointerEdgeWithID(doc map[string]any, spec PointerEdgeSpec) (model.EdgeRecord, string, error) {
	idPtr := strings.TrimSpace(spec.EdgeIDPointer)
	if idPtr == "" {
		idPtr = "/id"
	}
	rawID, ok := ExtractJSONPointer(doc, idPtr)
	if !ok || rawID == nil {
		return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge missing key at pointer %q", idPtr)
	}
	key, idStr, err := encodeCosmosKey(model.KindEdge, spec.Scope, rawID, spec.KeyType)
	if err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("encode cosmos edge key at %q: %w", idPtr, err)
	}

	fromPtr := strings.TrimSpace(spec.EdgeFromPointer)
	rawFrom, usedFromPtr, ok := extractPointerWithFallbacks(doc, fromPtr, "/from", "/outV", "/source")
	if !ok || rawFrom == nil {
		return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge missing from key (pointer %q)", fromPtr)
	}
	fromKey, _, err := encodeCosmosKey(model.KindNode, spec.FromScope, rawFrom, spec.FromKeyType)
	if err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("encode cosmos edge fromKey at %q: %w", usedFromPtr, err)
	}

	toPtr := strings.TrimSpace(spec.EdgeToPointer)
	rawTo, usedToPtr, ok := extractPointerWithFallbacks(doc, toPtr, "/to", "/inV", "/target")
	if !ok || rawTo == nil {
		return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge missing to key (pointer %q)", toPtr)
	}
	toKey, _, err := encodeCosmosKey(model.KindNode, spec.ToScope, rawTo, spec.ToKeyType)
	if err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("encode cosmos edge toKey at %q: %w", usedToPtr, err)
	}

	label := strings.TrimSpace(spec.StaticLabel)
	usedLabelPtr := strings.TrimSpace(spec.EdgeLabelPointer)
	if usedLabelPtr != "" {
		rawLabel, ok := ExtractJSONPointer(doc, usedLabelPtr)
		if !ok || rawLabel == nil {
			return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge missing label at pointer %q", usedLabelPtr)
		}
		s, ok := rawLabel.(string)
		if !ok {
			return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge label at %q must be string, got %T", usedLabelPtr, rawLabel)
		}
		label = s
	} else if label == "" {
		rawLabel, ptr, ok := extractPointerWithFallbacks(doc, "", "/label", "/type")
		if !ok || rawLabel == nil {
			return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge missing label")
		}
		s, ok := rawLabel.(string)
		if !ok {
			return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge label at %q must be string, got %T", ptr, rawLabel)
		}
		label = s
		usedLabelPtr = ptr
	}
	if err := model.ValidateIdentifier(label); err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("invalid cosmos edge label %q: %w", label, err)
	}

	directed := true
	if spec.Directed != nil {
		directed = *spec.Directed
	}
	dirPtr := strings.TrimSpace(spec.DirectedPointer)
	if dirPtr != "" {
		if rawDir, ok := ExtractJSONPointer(doc, dirPtr); ok && rawDir != nil {
			b, ok := rawDir.(bool)
			if !ok {
				return model.EdgeRecord{}, "", fmt.Errorf("cosmos edge directed at %q must be bool, got %T", dirPtr, rawDir)
			}
			directed = b
		}
	}

	defaultExcluded := map[string]struct{}{
		"id":     {},
		"label":  {},
		"type":   {},
		"from":   {},
		"outV":   {},
		"source": {},
		"to":     {},
		"inV":    {},
		"target": {},
	}
	props, err := extractNoSQLProperties(
		doc,
		spec.EdgePropsPointer,
		spec.PropertySpecs,
		spec.DecimalProperties,
		[]string{idPtr, usedFromPtr, usedToPtr, usedLabelPtr, dirPtr},
		defaultExcluded,
	)
	if err != nil {
		return model.EdgeRecord{}, "", fmt.Errorf("extract cosmos edge properties: %w", err)
	}

	if docID, ok := extractDocIDString(doc); ok {
		idStr = docID
	}

	return model.EdgeRecord{
		Key:        key,
		FromKey:    fromKey,
		ToKey:      toKey,
		Label:      label,
		Directed:   directed,
		Properties: props,
	}, idStr, nil
}

func extractPointerWithFallbacks(doc map[string]any, explicit string, fallbacks ...string) (any, string, bool) {
	if explicit != "" {
		v, ok := ExtractJSONPointer(doc, explicit)
		return v, explicit, ok
	}
	for _, fb := range fallbacks {
		if v, ok := ExtractJSONPointer(doc, fb); ok && v != nil {
			return v, fb, true
		}
	}
	return nil, "", false
}

func extractNoSQLProperties(
	doc map[string]any,
	propsPointer string,
	propSpecs map[string]config.CosmosPropertySpec,
	decimalProps map[string]bool,
	usedPointers []string,
	extraTopExcluded map[string]struct{},
) (map[string]model.Value, error) {
	if len(propSpecs) > 0 {
		out := make(map[string]model.Value, len(propSpecs))
		for propName, spec := range propSpecs {
			ptr := strings.TrimSpace(spec.Pointer)
			if ptr == "" {
				ptr = "/" + propName
			}
			rawVal, ok := ExtractJSONPointer(doc, ptr)
			if !ok || rawVal == nil {
				continue
			}
			if (propName == "" || propName == "*") && isMap(rawVal) {
				nestedMap := rawVal.(map[string]any)
				for k, v := range nestedMap {
					if v == nil {
						continue
					}
					if err := model.ValidateIdentifier(k); err != nil {
						return nil, fmt.Errorf("invalid property key %q: %w", k, err)
					}
					tHint := spec.Type
					if tHint == "" && decimalProps[k] {
						tHint = "decimal"
					}
					mv, keep, err := ConvertCosmosValue(v, tHint)
					if err != nil {
						return nil, fmt.Errorf("property %q: %w", k, err)
					}
					if keep {
						out[k] = mv
					}
				}
				continue
			}
			if err := model.ValidateIdentifier(propName); err != nil {
				return nil, fmt.Errorf("invalid property key %q: %w", propName, err)
			}
			tHint := spec.Type
			if tHint == "" && decimalProps[propName] {
				tHint = "decimal"
			}
			mv, keep, err := ConvertCosmosValue(rawVal, tHint)
			if err != nil {
				return nil, fmt.Errorf("property %q at %q: %w", propName, ptr, err)
			}
			if keep {
				out[propName] = mv
			}
		}
		if err := model.ValidateProperties(out); err != nil {
			return nil, err
		}
		return out, nil
	}

	propsPtr := strings.TrimSpace(propsPointer)
	var sourceMap map[string]any
	topLevel := false
	if propsPtr == "" {
		sourceMap = doc
		topLevel = true
	} else {
		rawProps, ok := ExtractJSONPointer(doc, propsPtr)
		if !ok || rawProps == nil {
			return map[string]model.Value{}, nil
		}
		m, ok := rawProps.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("properties pointer %q did not resolve to an object (got %T)", propsPtr, rawProps)
		}
		sourceMap = m
	}

	excludedTopFields := make(map[string]struct{})
	if topLevel {
		for k := range cosmosSystemFields {
			excludedTopFields[k] = struct{}{}
		}
		excludedTopFields["id"] = struct{}{}
		excludedTopFields["label"] = struct{}{}
		excludedTopFields["labels"] = struct{}{}
		for k := range extraTopExcluded {
			excludedTopFields[k] = struct{}{}
		}
		for _, ptr := range usedPointers {
			if topKey, ok := singleSegmentPointerKey(ptr); ok {
				excludedTopFields[topKey] = struct{}{}
			}
		}
	}

	out := make(map[string]model.Value, len(sourceMap))
	for k, rawVal := range sourceMap {
		if rawVal == nil {
			continue
		}
		if topLevel {
			if _, skip := excludedTopFields[k]; skip {
				continue
			}
		}
		if err := model.ValidateIdentifier(k); err != nil {
			return nil, fmt.Errorf("invalid property key %q: %w", k, err)
		}
		tHint := ""
		if decimalProps[k] {
			tHint = "decimal"
		}
		mv, keep, err := ConvertCosmosValue(rawVal, tHint)
		if err != nil {
			return nil, fmt.Errorf("property %q: %w", k, err)
		}
		if keep {
			out[k] = mv
		}
	}
	if err := model.ValidateProperties(out); err != nil {
		return nil, err
	}
	return out, nil
}

func singleSegmentPointerKey(ptr string) (string, bool) {
	if !strings.HasPrefix(ptr, "/") {
		return "", false
	}
	rest := ptr[1:]
	if rest == "" || strings.Contains(rest, "/") {
		return "", false
	}
	return unescapeJSONPointerToken(rest), true
}

func isMap(v any) bool {
	_, ok := v.(map[string]any)
	return ok
}

// IsGremlinEdgeDocument reports whether a Cosmos DB Gremlin document represents an edge.
func IsGremlinEdgeDocument(doc map[string]any) bool {
	if isEdge, ok := doc["_isEdge"].(bool); ok && isEdge {
		return true
	}
	_, hasSink := doc["_sink"]
	_, hasVertexID := doc["_vertexId"]
	if hasSink && hasVertexID {
		return true
	}
	return false
}

// ParseGremlinVertexDocument parses a Cosmos DB Gremlin vertex document into a model.NodeRecord.
func ParseGremlinVertexDocument(doc map[string]any, gremlinSpec *config.CosmosGremlinSpec, deduplicateLabels bool) (model.NodeRecord, error) {
	rawID, exists := doc["id"]
	if !exists || rawID == nil {
		return model.NodeRecord{}, fmt.Errorf("gremlin vertex missing id")
	}
	key, _, err := encodeCosmosKey(model.KindNode, "", rawID, "")
	if err != nil {
		return model.NodeRecord{}, fmt.Errorf("encode gremlin vertex id: %w", err)
	}

	var rawLabels []string
	if rawLabel, ok := doc["label"]; ok && rawLabel != nil {
		extracted, err := extractLabelStrings(rawLabel)
		if err != nil {
			return model.NodeRecord{}, fmt.Errorf("gremlin vertex label: %w", err)
		}
		rawLabels = append(rawLabels, extracted...)
	}
	normLabels, err := model.NormalizeNodeLabels(rawLabels, deduplicateLabels)
	if err != nil {
		return model.NodeRecord{}, fmt.Errorf("normalize gremlin vertex labels: %w", err)
	}

	var propTypes map[string]string
	var pkProp string
	if gremlinSpec != nil {
		propTypes = gremlinSpec.PropertyTypes
		pkProp = strings.TrimSpace(gremlinSpec.PartitionKeyProperty)
	}

	props := make(map[string]model.Value)
	keys := make([]string, 0, len(doc))
	for k := range doc {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		if _, reserved := gremlinReservedFields[k]; reserved {
			continue
		}
		if pkProp != "" && k == pkProp {
			// Include partitionKeyProperty if it is a normal scalar or unwrap it below
			_ = pkProp
		}
		rawVal := doc[k]
		if rawVal == nil {
			continue
		}
		unwrapped, hasVal := unwrapGremlinVertexProperty(rawVal)
		if !hasVal || unwrapped == nil {
			continue
		}
		if err := model.ValidateIdentifier(k); err != nil {
			return model.NodeRecord{}, fmt.Errorf("invalid gremlin vertex property key %q: %w", k, err)
		}
		mv, keep, err := ConvertCosmosValue(unwrapped, propTypes[k])
		if err != nil {
			return model.NodeRecord{}, fmt.Errorf("gremlin vertex property %q: %w", k, err)
		}
		if keep {
			props[k] = mv
		}
	}

	if err := model.ValidateProperties(props); err != nil {
		return model.NodeRecord{}, err
	}

	return model.NodeRecord{
		Key:        key,
		Labels:     normLabels,
		Properties: props,
	}, nil
}

// ParseGremlinEdgeDocument parses a Cosmos DB Gremlin edge document into a model.EdgeRecord.
func ParseGremlinEdgeDocument(doc map[string]any, gremlinSpec *config.CosmosGremlinSpec) (model.EdgeRecord, error) {
	rawID, exists := doc["id"]
	if !exists || rawID == nil {
		return model.EdgeRecord{}, fmt.Errorf("gremlin edge missing id")
	}
	key, _, err := encodeCosmosKey(model.KindEdge, "", rawID, "")
	if err != nil {
		return model.EdgeRecord{}, fmt.Errorf("encode gremlin edge id: %w", err)
	}

	rawFrom := doc["_vertexId"]
	if rawFrom == nil {
		rawFrom = doc["outV"]
	}
	if rawFrom == nil {
		return model.EdgeRecord{}, fmt.Errorf("gremlin edge missing _vertexId/outV")
	}
	fromKey, _, err := encodeCosmosKey(model.KindNode, "", rawFrom, "")
	if err != nil {
		return model.EdgeRecord{}, fmt.Errorf("encode gremlin edge _vertexId: %w", err)
	}

	rawTo := doc["_sink"]
	if rawTo == nil {
		rawTo = doc["inV"]
	}
	if rawTo == nil {
		return model.EdgeRecord{}, fmt.Errorf("gremlin edge missing _sink/inV")
	}
	toKey, _, err := encodeCosmosKey(model.KindNode, "", rawTo, "")
	if err != nil {
		return model.EdgeRecord{}, fmt.Errorf("encode gremlin edge _sink: %w", err)
	}

	rawLabel, exists := doc["label"]
	if !exists || rawLabel == nil {
		return model.EdgeRecord{}, fmt.Errorf("gremlin edge missing label")
	}
	label, ok := rawLabel.(string)
	if !ok {
		return model.EdgeRecord{}, fmt.Errorf("gremlin edge label must be string, got %T", rawLabel)
	}
	if err := model.ValidateIdentifier(label); err != nil {
		return model.EdgeRecord{}, fmt.Errorf("invalid gremlin edge label %q: %w", label, err)
	}

	var propTypes map[string]string
	if gremlinSpec != nil {
		propTypes = gremlinSpec.PropertyTypes
	}

	props := make(map[string]model.Value)
	for k, rawVal := range doc {
		if _, reserved := gremlinReservedFields[k]; reserved {
			continue
		}
		if rawVal == nil {
			continue
		}
		unwrapped, hasVal := unwrapGremlinEdgeProperty(rawVal)
		if !hasVal || unwrapped == nil {
			continue
		}
		if err := model.ValidateIdentifier(k); err != nil {
			return model.EdgeRecord{}, fmt.Errorf("invalid gremlin edge property key %q: %w", k, err)
		}
		mv, keep, err := ConvertCosmosValue(unwrapped, propTypes[k])
		if err != nil {
			return model.EdgeRecord{}, fmt.Errorf("gremlin edge property %q: %w", k, err)
		}
		if keep {
			props[k] = mv
		}
	}

	if err := model.ValidateProperties(props); err != nil {
		return model.EdgeRecord{}, err
	}

	return model.EdgeRecord{
		Key:        key,
		FromKey:    fromKey,
		ToKey:      toKey,
		Label:      label,
		Directed:   true,
		Properties: props,
	}, nil
}

func unwrapGremlinVertexProperty(raw any) (any, bool) {
	if raw == nil {
		return nil, false
	}
	arr, ok := raw.([]any)
	if !ok {
		return raw, true
	}
	if len(arr) == 0 {
		return nil, false
	}
	if firstMap, ok := arr[0].(map[string]any); ok {
		if val, exists := firstMap["value"]; exists {
			return val, true
		}
		if val, exists := firstMap["_value"]; exists {
			return val, true
		}
	}
	return raw, true
}

func unwrapGremlinEdgeProperty(raw any) (any, bool) {
	if raw == nil {
		return nil, false
	}
	if m, ok := raw.(map[string]any); ok {
		if val, exists := m["value"]; exists && len(m) <= 2 {
			return val, true
		}
	}
	return raw, true
}

// ConvertCosmosValue converts a decoded JSON scalar (preserving json.Number) into a model.Value.
func ConvertCosmosValue(raw any, typeHint string) (model.Value, bool, error) {
	if raw == nil {
		return model.NullValue(), false, nil
	}
	hint := strings.ToLower(strings.TrimSpace(typeHint))

	switch v := raw.(type) {
	case bool:
		return model.BoolValue(v), true, nil
	case json.Number:
		s := v.String()
		switch hint {
		case "decimal":
			dv, err := model.DecimalFromString(s)
			return dv, true, err
		case "int64":
			iv, err := v.Int64()
			if err != nil {
				return model.Value{}, false, fmt.Errorf("parse int64 %q: %w", s, err)
			}
			return model.Int64Value(iv), true, nil
		case "float64":
			fv, err := v.Float64()
			if err != nil {
				return model.Value{}, false, fmt.Errorf("parse float64 %q: %w", s, err)
			}
			mv, err := model.Float64Value(fv)
			return mv, true, err
		case "string":
			mv, err := model.StringValue(s)
			return mv, true, err
		default:
			if !strings.ContainsAny(s, ".eE") {
				if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
					return model.Int64Value(iv), true, nil
				}
				if dv, err := model.DecimalFromString(s); err == nil {
					return dv, true, nil
				}
			}
			fv, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return model.Value{}, false, fmt.Errorf("parse number %q: %w", s, err)
			}
			mv, err := model.Float64Value(fv)
			return mv, true, err
		}
	case int64:
		if hint == "decimal" {
			dv, err := model.DecimalFromString(strconv.FormatInt(v, 10))
			return dv, true, err
		}
		if hint == "float64" {
			mv, err := model.Float64Value(float64(v))
			return mv, true, err
		}
		return model.Int64Value(v), true, nil
	case int:
		return ConvertCosmosValue(int64(v), hint)
	case float64:
		if hint == "decimal" {
			dv, err := model.DecimalFromString(strconv.FormatFloat(v, 'f', -1, 64))
			return dv, true, err
		}
		if hint == "int64" {
			return model.Int64Value(int64(v)), true, nil
		}
		mv, err := model.Float64Value(v)
		return mv, true, err
	case string:
		if hint == "decimal" {
			dv, err := model.DecimalFromString(v)
			return dv, true, err
		}
		if hint == "int64" {
			iv, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return model.Value{}, false, err
			}
			return model.Int64Value(iv), true, nil
		}
		if hint == "float64" {
			fv, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				return model.Value{}, false, err
			}
			mv, err := model.Float64Value(fv)
			return mv, true, err
		}
		mv, err := model.StringValue(v)
		return mv, true, err
	default:
		return model.UnsupportedValue(fmt.Sprintf("%T", raw)), false, fmt.Errorf("unsupported cosmos property value type %T", raw)
	}
}

func encodeCosmosKey(kind model.ElementKind, scope string, raw any, keyType string) (model.Key, string, error) {
	kt := strings.ToLower(strings.TrimSpace(keyType))
	switch v := raw.(type) {
	case string:
		if v == "" {
			return model.Key{}, "", fmt.Errorf("empty string key")
		}
		if kt == "int64" {
			iv, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return model.Key{}, "", fmt.Errorf("parse int64 key %q: %w", v, err)
			}
			return model.NewInt64Key(kind, scope, iv), v, nil
		}
		if err := model.ValidateStringScalar(v); err != nil {
			return model.Key{}, "", err
		}
		return model.NewUTF8Key(kind, scope, v), v, nil
	case json.Number:
		s := v.String()
		if kt == "string" {
			return model.NewUTF8Key(kind, scope, s), s, nil
		}
		iv, err := v.Int64()
		if err != nil {
			return model.Key{}, "", fmt.Errorf("parse int64 key %q: %w", s, err)
		}
		return model.NewInt64Key(kind, scope, iv), s, nil
	case int64:
		s := strconv.FormatInt(v, 10)
		if kt == "string" {
			return model.NewUTF8Key(kind, scope, s), s, nil
		}
		return model.NewInt64Key(kind, scope, v), s, nil
	case int:
		return encodeCosmosKey(kind, scope, int64(v), keyType)
	case float64:
		iv := int64(v)
		if float64(iv) != v {
			return model.Key{}, "", fmt.Errorf("non-integer key %v", v)
		}
		return encodeCosmosKey(kind, scope, iv, keyType)
	default:
		return model.Key{}, "", fmt.Errorf("unsupported cosmos key type %T", raw)
	}
}

func extractLabelStrings(raw any) ([]string, error) {
	switch v := raw.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return nil, nil
		}
		return []string{v}, nil
	case []string:
		return v, nil
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("expected string label in array, got %T", item)
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported label value type %T", raw)
	}
}

func extractDocIDString(doc map[string]any) (string, bool) {
	raw, ok := doc["id"]
	if !ok || raw == nil {
		return "", false
	}
	switch v := raw.(type) {
	case string:
		return v, v != ""
	case json.Number:
		return v.String(), true
	case int64:
		return strconv.FormatInt(v, 10), true
	default:
		return fmt.Sprintf("%v", v), true
	}
}

func buildCosmosCursor(snapshot string, phase model.Phase, mappingIdx int, lastID string, key model.Key) model.Cursor {
	cur := model.Cursor{
		Snapshot:     snapshot,
		Phase:        phase,
		MappingIndex: mappingIdx,
		Token: map[string]any{
			"lastId":       lastID,
			"mappingIndex": mappingIdx,
		},
	}
	if key.Type == model.KeyTypeInt64 || key.Type == model.KeyTypeGraphID {
		cur.HasLastKey = true
		cur.LastKey = key.Int64
	}
	return cur
}

func buildCosmosPageCursor(
	snapshot string,
	phase model.Phase,
	mappingIdx int,
	lastID string,
	key model.Key,
	openHasContinuation bool,
	openContinuation string,
	hasNextContinuation bool,
	nextContinuation string,
	consumed int,
	pageLen int,
) model.Cursor {
	cur := model.Cursor{
		Snapshot:     snapshot,
		Phase:        phase,
		MappingIndex: mappingIdx,
		Token: map[string]any{
			"lastId":              lastID,
			"mappingIndex":        mappingIdx,
			"openHasContinuation": openHasContinuation,
			"openContinuation":    openContinuation,
			"hasNextContinuation": hasNextContinuation,
			"nextContinuation":    nextContinuation,
			"consumed":            consumed,
			"pageLen":             pageLen,
		},
	}
	if key.Type == model.KeyTypeInt64 || key.Type == model.KeyTypeGraphID {
		cur.HasLastKey = true
		cur.LastKey = key.Int64
	}
	return cur
}

func tokenInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		if n < math.MinInt32 || n > math.MaxInt32 {
			return 0, false
		}
		return int(n), true
	case float64:
		if n < math.MinInt32 || n > math.MaxInt32 {
			return 0, false
		}
		return int(n), true
	case json.Number:
		iv, err := strconv.ParseInt(n.String(), 10, 32)
		if err != nil {
			return 0, false
		}
		return int(iv), true
	default:
		return 0, false
	}
}
