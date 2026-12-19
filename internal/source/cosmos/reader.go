package cosmos

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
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
	"github.com/rioriost/pggql-tools/internal/simfault"
	"github.com/rioriost/pggql-tools/internal/source"
	"golang.org/x/sync/errgroup"
)

const (
	defaultPageSize           = 10000
	cosmosMaxRESTPageItems    = 5000
	cosmosPrefetchPages       = 6
	cosmosSlidingWindowUnits  = 96
	cosmosPagesPerUnitWindow  = 2
	cosmosHTTPTransportShards = 32
	cosmosRESTAPIVersion      = "2018-12-31"
)

type shardedCosmosRoundTripper struct {
	shards []*http.Transport
	seq    atomic.Uint64
}

func newShardedCosmosRoundTripper(n int) http.RoundTripper {
	if n <= 1 {
		n = 1
	}
	baseTransport, ok := http.DefaultTransport.(*http.Transport)
	shards := make([]*http.Transport, n)
	for i := 0; i < n; i++ {
		var tr *http.Transport
		if ok && baseTransport != nil {
			tr = baseTransport.Clone()
		} else {
			tr = &http.Transport{}
		}
		tr.MaxIdleConns = 64
		tr.MaxIdleConnsPerHost = 64
		tr.MaxConnsPerHost = 0
		tr.IdleConnTimeout = 120 * time.Second
		tr.ReadBufferSize = 256 * 1024
		tr.WriteBufferSize = 64 * 1024
		shards[i] = tr
	}
	return &shardedCosmosRoundTripper{shards: shards}
}

func (s *shardedCosmosRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := simfault.Check(); err != nil {
		return nil, err
	}
	idx := (s.seq.Add(1) - 1) % uint64(len(s.shards))
	resp, err := s.shards[idx].RoundTrip(req)
	if err == nil {
		if path := os.Getenv("PGGQL_COSMOS_RU_LOG"); path != "" {
			if err := recordCharge(path, req.URL.Path, resp); err != nil {
				resp.Body.Close()
				return nil, fmt.Errorf("record Cosmos charge: %w", err)
			}
		}
	}
	return resp, err
}

// Keep the observed charge only. A route may use the SDK and the REST
// transport concurrently, so each response gets one atomic append.
func recordCharge(path, urlPath string, resp *http.Response) error {
	raw := resp.Header.Get("x-ms-request-charge")
	if raw == "" {
		if resp.StatusCode/100 == 2 && strings.HasSuffix(urlPath, "/docs") {
			return errors.New("missing request charge for successful document query")
		}
		return nil
	}
	ru, err := strconv.ParseFloat(raw, 64)
	if err != nil || ru < 0 || math.IsNaN(ru) || math.IsInf(ru, 0) {
		return errors.New("invalid request charge")
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(raw + "\n"); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (s *shardedCosmosRoundTripper) CloseIdleConnections() {
	for _, tr := range s.shards {
		tr.CloseIdleConnections()
	}
}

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

type cosmosScanUnit struct {
	container    string
	partitionKey string
	pkRangeID    string
	mappingIdx   int
	query        string
	params       []config.CosmosQueryParam
}

// SplitContainers splits a comma-separated container specification into trimmed non-empty container names.
func SplitContainers(spec string) []string {
	var out []string
	for _, part := range strings.Split(spec, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ContainerIndexForPartitionKey deterministically maps a partition key (such as "Supplier-0" .. "Supplier-63")
// to a shard index in [0, numContainers).
func ContainerIndexForPartitionKey(pk string, numContainers int) int {
	if numContainers <= 1 {
		return 0
	}
	if dash := strings.LastIndexByte(pk, '-'); dash >= 0 && dash+1 < len(pk) {
		if bucket, err := strconv.Atoi(pk[dash+1:]); err == nil && bucket >= 0 {
			var h uint32
			for i := 0; i < dash; i++ {
				h = h*31 + uint32(pk[i])
			}
			return (int(h%uint32(numContainers)) + bucket) % numContainers
		}
	}
	var h uint32
	for i := 0; i < len(pk); i++ {
		h = h*31 + uint32(pk[i])
	}
	return int(h % uint32(numContainers))
}

func expandNodeMappings(in []config.CosmosNodeMapping) []config.CosmosNodeMapping {
	out := make([]config.CosmosNodeMapping, 0, len(in))
	for _, nm := range in {
		containers := SplitContainers(nm.Container)
		if len(containers) == 0 {
			containers = []string{strings.TrimSpace(nm.Container)}
		}
		if len(nm.PartitionKeys) > 0 {
			for _, rawPK := range nm.PartitionKeys {
				pk := strings.TrimSpace(rawPK)
				if pk == "" {
					continue
				}
				cp := nm
				cp.Container = containers[ContainerIndexForPartitionKey(pk, len(containers))]
				cp.PartitionKey = pk
				cp.PartitionKeys = nil
				out = append(out, cp)
			}
			continue
		}
		if strings.TrimSpace(nm.PartitionKey) != "" {
			cp := nm
			pk := strings.TrimSpace(nm.PartitionKey)
			cp.Container = containers[ContainerIndexForPartitionKey(pk, len(containers))]
			cp.PartitionKey = pk
			out = append(out, cp)
			continue
		}
		for _, c := range containers {
			cp := nm
			cp.Container = c
			out = append(out, cp)
		}
	}
	return out
}

func expandEdgeMappings(in []config.CosmosEdgeMapping) []config.CosmosEdgeMapping {
	out := make([]config.CosmosEdgeMapping, 0, len(in))
	for _, em := range in {
		containers := SplitContainers(em.Container)
		if len(containers) == 0 {
			containers = []string{strings.TrimSpace(em.Container)}
		}
		if len(em.PartitionKeys) > 0 {
			for _, rawPK := range em.PartitionKeys {
				pk := strings.TrimSpace(rawPK)
				if pk == "" {
					continue
				}
				cp := em
				cp.Container = containers[ContainerIndexForPartitionKey(pk, len(containers))]
				cp.PartitionKey = pk
				cp.PartitionKeys = nil
				out = append(out, cp)
			}
			continue
		}
		if strings.TrimSpace(em.PartitionKey) != "" {
			cp := em
			pk := strings.TrimSpace(em.PartitionKey)
			cp.Container = containers[ContainerIndexForPartitionKey(pk, len(containers))]
			cp.PartitionKey = pk
			out = append(out, cp)
			continue
		}
		for _, c := range containers {
			cp := em
			cp.Container = c
			out = append(out, cp)
		}
	}
	return out
}

// Reader implements source.Reader for Azure Cosmos DB (NoSQL pointer mode and Gremlin mode).
type Reader struct {
	injectRemaining   atomic.Int64
	injectLog         string
	cfg               config.CosmosConfig
	client            *azcosmos.Client
	rawHTTPClient     *http.Client
	key               string
	cred              azcore.TokenCredential
	tokenMu           sync.Mutex
	cachedAuthHeader  string
	tokenExpires      time.Time
	expandMu          sync.Mutex
	unitsExpanded     bool
	pkRangesCache     map[string][]string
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
	nodeUnits         []cosmosScanUnit
	edgeUnits         []cosmosScanUnit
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
	var nodeUnits []cosmosScanUnit
	var edgeUnits []cosmosScanUnit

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
		nodeMappings = expandNodeMappings(nodeMappings)
		edgeMappings = expandEdgeMappings(edgeMappings)
		nodeUnits = make([]cosmosScanUnit, len(nodeMappings))
		for i, nm := range nodeMappings {
			q := strings.TrimSpace(nm.Query)
			if q == "" {
				q = "SELECT * FROM c"
			}
			nodeUnits[i] = cosmosScanUnit{
				container:    nm.Container,
				partitionKey: nm.PartitionKey,
				mappingIdx:   i,
				query:        q,
				params:       nm.Parameters,
			}
		}
		edgeUnits = make([]cosmosScanUnit, len(edgeMappings))
		for i, em := range edgeMappings {
			q := strings.TrimSpace(em.Query)
			if q == "" {
				q = "SELECT * FROM c"
			}
			edgeUnits[i] = cosmosScanUnit{
				container:    em.Container,
				partitionKey: em.PartitionKey,
				mappingIdx:   i,
				query:        q,
				params:       em.Parameters,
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
		var gContainers []string
		for _, c := range cfg.Gremlin.Containers {
			gContainers = append(gContainers, SplitContainers(c)...)
		}
		if len(gContainers) == 0 {
			gContainers = SplitContainers(cfg.Gremlin.Container)
		}
		if len(gContainers) == 0 {
			return nil, fmt.Errorf("cosmos gremlin.container is required in gremlin mode")
		}
		cfg.Gremlin.Container = gContainers[0]
		cfg.Gremlin.Containers = gContainers

		const gremlinNodeQuery = "SELECT * FROM c WHERE NOT IS_DEFINED(c._isEdge) OR c._isEdge = false"
		const gremlinEdgeQuery = "SELECT * FROM c WHERE c._isEdge = true"
		if len(cfg.Gremlin.PartitionKeys) > 0 {
			for _, rawPK := range cfg.Gremlin.PartitionKeys {
				pk := strings.TrimSpace(rawPK)
				if pk == "" {
					continue
				}
				cName := gContainers[ContainerIndexForPartitionKey(pk, len(gContainers))]
				nodeUnits = append(nodeUnits, cosmosScanUnit{
					container:    cName,
					partitionKey: pk,
					query:        gremlinNodeQuery,
				})
				edgeUnits = append(edgeUnits, cosmosScanUnit{
					container:    cName,
					partitionKey: pk,
					query:        gremlinEdgeQuery,
				})
			}
		} else {
			for _, cName := range gContainers {
				nodeUnits = append(nodeUnits, cosmosScanUnit{
					container: cName,
					query:     gremlinNodeQuery,
				})
				edgeUnits = append(edgeUnits, cosmosScanUnit{
					container: cName,
					query:     gremlinEdgeQuery,
				})
			}
		}
	}

	client := ro.client
	var rawHTTPClient *http.Client
	var aadCred azcore.TokenCredential
	if client == nil {
		httpClient := &http.Client{
			Transport: newShardedCosmosRoundTripper(cosmosHTTPTransportShards),
			Timeout:   5 * time.Minute,
		}
		rawHTTPClient = httpClient
		clientOpts := &azcosmos.ClientOptions{
			ClientOptions: azcore.ClientOptions{
				Transport: httpClient,
				Retry: policy.RetryOptions{
					MaxRetries:    15,
					RetryDelay:    250 * time.Millisecond,
					MaxRetryDelay: 15 * time.Second,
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
			aadCred = cred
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
		rawHTTPClient:     rawHTTPClient,
		key:               ro.key,
		cred:              aadCred,
		pkRangesCache:     make(map[string][]string),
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
		nodeUnits:         nodeUnits,
		edgeUnits:         edgeUnits,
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

func toCountAggregateQuery(query string) string {
	q := strings.TrimSpace(query)
	if q == "" {
		return "SELECT VALUE COUNT(1) FROM c"
	}
	if selectStarFromRe.MatchString(q) {
		return selectStarFromRe.ReplaceAllString(q, "SELECT VALUE COUNT(1) FROM")
	}
	return q
}

func uniqueUnitContainers(units ...[]cosmosScanUnit) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, list := range units {
		for _, u := range list {
			if u.container == "" {
				continue
			}
			if _, ok := seen[u.container]; !ok {
				seen[u.container] = struct{}{}
				out = append(out, u.container)
			}
		}
	}
	sort.Strings(out)
	return out
}

// The HTTP client has a per-request deadline. Its timeout can wrap
// context.DeadlineExceeded even while the job is healthy. Every retry loop
// separately checks the caller's context before sleeping or retrying.
func requestTimedOut(err error) bool {
	var timeout net.Error
	return errors.As(err, &timeout) && timeout.Timeout()
}

// A timed-out HTTP/2 stream may leave an unusable connection in its
// transport shard. A successful retry on a different shard would only
// postpone the next timeout until the first shard is selected again.
func (r *Reader) waitForPageRetry(ctx context.Context, delay time.Duration, cause error) error {
	if err := sleepWithContext(ctx, delay); err != nil {
		return err
	}
	if requestTimedOut(cause) && r.rawHTTPClient != nil {
		r.rawHTTPClient.CloseIdleConnections()
	}
	return nil
}

func cosmosRetryDelay(err error, attempt int) (time.Duration, bool) {
	if err == nil || simfault.IsReaderOffline(err) || errors.Is(err, context.Canceled) {
		return 0, false
	}
	var retryAfter time.Duration
	retryable := requestTimedOut(err)
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) && respErr != nil {
		switch respErr.StatusCode {
		case http.StatusTooManyRequests, 449, http.StatusRequestTimeout,
			http.StatusInternalServerError, http.StatusBadGateway,
			http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			retryable = true
		}
		if respErr.RawResponse != nil && respErr.RawResponse.Header != nil {
			if msStr := strings.TrimSpace(respErr.RawResponse.Header.Get("x-ms-retry-after-ms")); msStr != "" {
				if ms, pErr := strconv.ParseInt(msStr, 10, 64); pErr == nil && ms > 0 {
					retryAfter = time.Duration(ms) * time.Millisecond
				}
			} else if secStr := strings.TrimSpace(respErr.RawResponse.Header.Get("Retry-After")); secStr != "" {
				if sec, pErr := strconv.ParseInt(secStr, 10, 64); pErr == nil && sec > 0 {
					retryAfter = time.Duration(sec) * time.Second
				}
			}
		}
	}
	if !retryable {
		msg := err.Error()
		if strings.Contains(msg, "TooManyRequests") ||
			strings.Contains(msg, "RESPONSE 429") ||
			strings.Contains(msg, "RESPONSE 449") ||
			strings.Contains(msg, "RESPONSE 503") ||
			strings.Contains(msg, "connection reset") ||
			strings.Contains(msg, "broken pipe") ||
			strings.Contains(msg, "unexpected EOF") {
			retryable = true
		}
	}
	if !retryable {
		return 0, false
	}
	shift := attempt
	if shift > 6 {
		shift = 6
	}
	exp := time.Duration(250*(1<<shift)) * time.Millisecond
	if exp > 15*time.Second {
		exp = 15 * time.Second
	}
	if retryAfter > exp {
		exp = retryAfter
	}
	jitter := time.Duration(time.Now().UnixNano()%250) * time.Millisecond
	return exp + jitter, true
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Inspect estimates node and edge counts in Cosmos DB.
func (r *Reader) Inspect(ctx context.Context) (*source.Inspection, error) {
	if err := r.ensureUnitsExpanded(ctx); err != nil {
		return nil, err
	}
	var totalNodes, totalEdges int64
	containers := uniqueUnitContainers(r.nodeUnits, r.edgeUnits)

	if r.mode == "gremlin" {
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(24)
		for _, u := range r.edgeUnits {
			u := u
			if u.pkRangeID != "" || u.partitionKey != "" {
				g.Go(func() error {
					totCnt, err := r.queryUnitCount(gctx, u, "SELECT VALUE COUNT(1) FROM c", nil)
					if err != nil {
						return fmt.Errorf("inspect cosmos gremlin total (%s/%s%s): %w", u.container, u.partitionKey, u.pkRangeID, err)
					}
					eCnt, err := r.queryUnitCount(gctx, u, "SELECT VALUE COUNT(1) FROM c WHERE c._isEdge = true", nil)
					if err != nil {
						return fmt.Errorf("inspect cosmos gremlin edges (%s/%s%s): %w", u.container, u.partitionKey, u.pkRangeID, err)
					}
					atomic.AddInt64(&totalNodes, totCnt-eCnt)
					atomic.AddInt64(&totalEdges, eCnt)
					return nil
				})
			} else {
				g.Go(func() error {
					nCnt, err := r.queryUnitCount(gctx, u, "SELECT VALUE 1 FROM c WHERE NOT IS_DEFINED(c._isEdge) OR c._isEdge = false", nil)
					if err != nil {
						return fmt.Errorf("inspect cosmos gremlin vertices (%s): %w", u.container, err)
					}
					atomic.AddInt64(&totalNodes, nCnt)
					return nil
				})
				g.Go(func() error {
					eCnt, err := r.queryUnitCount(gctx, u, "SELECT VALUE 1 FROM c WHERE c._isEdge = true", nil)
					if err != nil {
						return fmt.Errorf("inspect cosmos gremlin edges (%s): %w", u.container, err)
					}
					atomic.AddInt64(&totalEdges, eCnt)
					return nil
				})
			}
		}
		if err := g.Wait(); err != nil {
			return nil, err
		}
	} else {
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(24)
		for _, u := range r.nodeUnits {
			u := u
			g.Go(func() error {
				q := toIDProjectionQuery(stripOrderBy(u.query))
				if u.pkRangeID != "" || u.partitionKey != "" {
					q = toCountAggregateQuery(stripOrderBy(u.query))
				}
				cnt, err := r.queryUnitCount(gctx, u, q, u.params)
				if err != nil {
					return fmt.Errorf("inspect cosmos vertex container %q: %w", u.container, err)
				}
				atomic.AddInt64(&totalNodes, cnt)
				return nil
			})
		}
		for _, u := range r.edgeUnits {
			u := u
			g.Go(func() error {
				q := toIDProjectionQuery(stripOrderBy(u.query))
				if u.pkRangeID != "" || u.partitionKey != "" {
					q = toCountAggregateQuery(stripOrderBy(u.query))
				}
				cnt, err := r.queryUnitCount(gctx, u, q, u.params)
				if err != nil {
					return fmt.Errorf("inspect cosmos edge container %q: %w", u.container, err)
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

	// Arm only after the independent counts. Both settings are required so a
	// synthetic throttle cannot be mistaken for a production response.
	if err := r.armThrottleTest(); err != nil {
		return nil, err
	}
	return &source.Inspection{
		ExactCounts:         true,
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

func (r *Reader) queryCountWithParams(ctx context.Context, containerName, partitionKey, query string, cfgParams []config.CosmosQueryParam) (int64, error) {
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
	upperQuery := strings.ToUpper(strings.TrimSpace(query))
	isValueOneProjection := strings.HasPrefix(upperQuery, "SELECT VALUE 1 ")
	isCountAggregate := strings.HasPrefix(upperQuery, "SELECT VALUE COUNT(")
	pageSizeHint := int32(r.pageSize)
	if isValueOneProjection || isCountAggregate {
		pageSizeHint = -1
	}
	opts := &azcosmos.QueryOptions{
		PageSizeHint:                       pageSizeHint,
		QueryParameters:                    params,
		ResponseContinuationTokenLimitInKB: 8,
	}
	pk := azcosmos.NewPartitionKey()
	if partitionKey != "" {
		pk = azcosmos.NewPartitionKeyString(partitionKey)
	}
	const maxPageRetries = 32
	var contToken *string
	pager := container.NewQueryItemsPager(query, pk, opts)
	var total int64
	for pager.More() {
		var (
			page azcosmos.QueryItemsResponse
			err  error
		)
		for attempt := 0; ; attempt++ {
			page, err = pager.NextPage(ctx)
			if err == nil {
				break
			}
			delay, retryable := cosmosRetryDelay(err, attempt)
			if !retryable || attempt >= maxPageRetries || ctx.Err() != nil {
				return 0, err
			}
			if sErr := r.waitForPageRetry(ctx, delay, err); sErr != nil {
				return 0, sErr
			}
			retryOpts := *opts
			retryOpts.ContinuationToken = contToken
			pager = container.NewQueryItemsPager(query, pk, &retryOpts)
		}
		if page.ContinuationToken != nil && *page.ContinuationToken != "" {
			tok := *page.ContinuationToken
			contToken = &tok
		} else {
			contToken = nil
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

type cosmosUnitTrack struct {
	done            bool
	hasContinuation bool
	continuation    string
	skip            int
	lastID          string
}

type cosmosRRUnitToken struct {
	Unit int    `json:"u"`
	Done bool   `json:"done,omitempty"`
	Cont string `json:"cont,omitempty"`
}

type cosmosOpenPage struct {
	docs                []map[string]any
	parsedNodes         []model.NodeRecord
	parsedEdges         []model.EdgeRecord
	docIdx              int
	consumedAll         bool
	openHasContinuation bool
	openContinuation    string
	hasNextContinuation bool
	nextContinuation    string
	rrSnapshot          []cosmosRRUnitToken
}

func parseCosmosCursorWindow(cursor *model.Cursor, numUnits int) (startUnit int, tracks []cosmosUnitTrack) {
	if numUnits <= 0 {
		return 0, nil
	}
	tracks = make([]cosmosUnitTrack, numUnits)
	if cursor == nil {
		return 0, tracks
	}
	mappingIdx := 0
	if cursor.MappingIndex > 0 {
		mappingIdx = cursor.MappingIndex
	}
	lastID := ""
	if cursor.Token != nil {
		if s, ok := cursor.Token["lastId"].(string); ok {
			lastID = s
		}
		if idx, ok := tokenInt(cursor.Token["mappingIndex"]); ok {
			mappingIdx = idx
		}
	}
	if lastID == "" && cursor.HasLastKey {
		lastID = strconv.FormatInt(cursor.LastKey, 10)
	}

	if cursor.Token != nil {
		if rawRR, hasRR := cursor.Token["rrUnits"]; hasRR && rawRR != nil {
			switch rr := rawRR.(type) {
			case []cosmosRRUnitToken:
				for _, entry := range rr {
					if entry.Unit < 0 || entry.Unit >= numUnits {
						continue
					}
					if entry.Done {
						tracks[entry.Unit] = cosmosUnitTrack{done: true}
					} else if entry.Cont != "" {
						tracks[entry.Unit] = cosmosUnitTrack{hasContinuation: true, continuation: entry.Cont}
					}
				}
			case []any:
				for _, item := range rr {
					m, ok := item.(map[string]any)
					if !ok {
						continue
					}
					u, ok := tokenInt(m["u"])
					if !ok || u < 0 || u >= numUnits {
						continue
					}
					done, _ := m["done"].(bool)
					cont, _ := m["cont"].(string)
					if done {
						tracks[u] = cosmosUnitTrack{done: true}
					} else if cont != "" {
						tracks[u] = cosmosUnitTrack{hasContinuation: true, continuation: cont}
					}
				}
			}

			consumed, hasConsumed := tokenInt(cursor.Token["consumed"])
			pageLen, hasPageLen := tokenInt(cursor.Token["pageLen"])
			if hasConsumed && hasPageLen && mappingIdx >= 0 && mappingIdx < numUnits {
				openHasCont, _ := cursor.Token["openHasContinuation"].(bool)
				openCont, _ := cursor.Token["openContinuation"].(string)
				hasNextCont, _ := cursor.Token["hasNextContinuation"].(bool)
				nextCont, _ := cursor.Token["nextContinuation"].(string)
				if consumed >= pageLen {
					if hasNextCont && nextCont != "" {
						tracks[mappingIdx] = cosmosUnitTrack{
							hasContinuation: true,
							continuation:    nextCont,
						}
					} else {
						tracks[mappingIdx] = cosmosUnitTrack{done: true}
					}
					return (mappingIdx + 1) % numUnits, tracks
				}
				tracks[mappingIdx] = cosmosUnitTrack{
					hasContinuation: openHasCont,
					continuation:    openCont,
					skip:            consumed,
				}
				return mappingIdx, tracks
			}
			if mappingIdx >= 0 && mappingIdx < numUnits {
				tracks[mappingIdx] = cosmosUnitTrack{lastID: lastID}
				return mappingIdx, tracks
			}
			return 0, tracks
		}
	}

	if mappingIdx >= numUnits {
		for i := range tracks {
			tracks[i] = cosmosUnitTrack{done: true}
		}
		return 0, tracks
	}
	for i := 0; i < mappingIdx; i++ {
		tracks[i] = cosmosUnitTrack{done: true}
	}
	if cursor.Token != nil {
		consumed, hasConsumed := tokenInt(cursor.Token["consumed"])
		pageLen, hasPageLen := tokenInt(cursor.Token["pageLen"])
		if hasConsumed && hasPageLen {
			openHasCont, _ := cursor.Token["openHasContinuation"].(bool)
			openCont, _ := cursor.Token["openContinuation"].(string)
			hasNextCont, _ := cursor.Token["hasNextContinuation"].(bool)
			nextCont, _ := cursor.Token["nextContinuation"].(string)
			if consumed >= pageLen {
				if hasNextCont && nextCont != "" {
					tracks[mappingIdx] = cosmosUnitTrack{
						hasContinuation: true,
						continuation:    nextCont,
					}
					return mappingIdx, tracks
				}
				tracks[mappingIdx] = cosmosUnitTrack{done: true}
				return (mappingIdx + 1) % numUnits, tracks
			}
			tracks[mappingIdx] = cosmosUnitTrack{
				hasContinuation: openHasCont,
				continuation:    openCont,
				skip:            consumed,
			}
			return mappingIdx, tracks
		}
	}
	tracks[mappingIdx] = cosmosUnitTrack{lastID: lastID}
	return mappingIdx, tracks
}

// OpenNodes opens a deterministic NodeIterator over configured Cosmos DB containers.
func (r *Reader) OpenNodes(ctx context.Context, cursor *model.Cursor) (source.NodeIterator, error) {
	if err := r.ensureUnitsExpanded(ctx); err != nil {
		return nil, err
	}
	startUnit, tracks := parseCosmosCursorWindow(cursor, len(r.nodeUnits))
	return &nodeIterator{
		reader: r,
		win: cosmosUnitWindow{
			reader:  r,
			phase:   model.PhaseNodes,
			units:   r.nodeUnits,
			unitIdx: startUnit,
			tracks:  tracks,
			active:  make(map[int]*cosmosActiveUnit),
		},
	}, nil
}

// OpenEdges opens a deterministic EdgeIterator over configured Cosmos DB containers.
func (r *Reader) OpenEdges(ctx context.Context, cursor *model.Cursor) (source.EdgeIterator, error) {
	if err := r.ensureUnitsExpanded(ctx); err != nil {
		return nil, err
	}
	startUnit, tracks := parseCosmosCursorWindow(cursor, len(r.edgeUnits))
	return &edgeIterator{
		reader: r,
		win: cosmosUnitWindow{
			reader:  r,
			phase:   model.PhaseEdges,
			units:   r.edgeUnits,
			unitIdx: startUnit,
			tracks:  tracks,
			active:  make(map[int]*cosmosActiveUnit),
		},
	}, nil
}

type cosmosPrefetchResult struct {
	page *cosmosOpenPage
	err  error
}

type cosmosActiveUnit struct {
	ch     chan cosmosPrefetchResult
	cancel context.CancelFunc
}

type cosmosUnitWindow struct {
	reader      *Reader
	phase       model.Phase
	units       []cosmosScanUnit
	unitIdx     int
	tracks      []cosmosUnitTrack
	currentPage *cosmosOpenPage
	active      map[int]*cosmosActiveUnit
}

func (w *cosmosUnitWindow) closeAll() {
	for idx, act := range w.active {
		if act != nil && act.cancel != nil {
			act.cancel()
		}
		delete(w.active, idx)
	}
	w.currentPage = nil
}

func (w *cosmosUnitWindow) buildRRSnapshot(excludeUnit int) []cosmosRRUnitToken {
	if len(w.units) <= 1 {
		return nil
	}
	out := make([]cosmosRRUnitToken, 0, len(w.tracks))
	for idx, tr := range w.tracks {
		if idx == excludeUnit {
			continue
		}
		if tr.done {
			out = append(out, cosmosRRUnitToken{Unit: idx, Done: true})
		} else if tr.hasContinuation && tr.continuation != "" {
			out = append(out, cosmosRRUnitToken{Unit: idx, Cont: tr.continuation})
		}
	}
	if out == nil {
		out = []cosmosRRUnitToken{}
	}
	return out
}

func (w *cosmosUnitWindow) ensureWindow(ctx context.Context) {
	n := len(w.units)
	if n == 0 {
		return
	}
	windowWidth := cosmosSlidingWindowUnits
	bufCap := cosmosPagesPerUnitWindow
	if n <= 1 {
		windowWidth = 1
		bufCap = cosmosPrefetchPages
	}
	desired := make(map[int]struct{}, windowWidth)
	for off := 0; off < n && len(desired) < windowWidth; off++ {
		idx := (w.unitIdx + off) % n
		if w.tracks[idx].done {
			continue
		}
		desired[idx] = struct{}{}
	}
	for idx, act := range w.active {
		if _, keep := desired[idx]; !keep {
			if act != nil && act.cancel != nil {
				act.cancel()
			}
			delete(w.active, idx)
		}
	}
	for off := 0; off < n; off++ {
		idx := (w.unitIdx + off) % n
		if _, keep := desired[idx]; !keep {
			continue
		}
		if _, exists := w.active[idx]; exists {
			continue
		}
		tr := w.tracks[idx]
		ch, cancel := startCosmosPrefetcher(ctx, w.reader, w.phase, idx, w.units[idx], tr.lastID, tr.hasContinuation, tr.continuation, tr.skip, bufCap)
		w.active[idx] = &cosmosActiveUnit{
			ch:     ch,
			cancel: cancel,
		}
	}
}

func (w *cosmosUnitWindow) nextPage(ctx context.Context) (int, *cosmosOpenPage, bool, error) {
	n := len(w.units)
	if n == 0 {
		w.closeAll()
		return 0, nil, true, nil
	}
	for {
		if w.currentPage != nil {
			if !w.currentPage.consumedAll {
				return w.unitIdx, w.currentPage, false, nil
			}
			if w.currentPage.hasNextContinuation && w.currentPage.nextContinuation != "" {
				w.tracks[w.unitIdx] = cosmosUnitTrack{
					hasContinuation: true,
					continuation:    w.currentPage.nextContinuation,
				}
			} else {
				w.tracks[w.unitIdx] = cosmosUnitTrack{done: true}
				if act, ok := w.active[w.unitIdx]; ok {
					if act != nil && act.cancel != nil {
						act.cancel()
					}
					delete(w.active, w.unitIdx)
				}
			}
			w.currentPage = nil
			if n > 1 {
				w.unitIdx = (w.unitIdx + 1) % n
			}
		}

		foundIdx := -1
		for off := 0; off < n; off++ {
			cand := (w.unitIdx + off) % n
			if !w.tracks[cand].done {
				foundIdx = cand
				break
			}
		}
		if foundIdx < 0 {
			w.closeAll()
			return 0, nil, true, nil
		}
		w.unitIdx = foundIdx
		w.ensureWindow(ctx)
		act := w.active[w.unitIdx]
		select {
		case res, ok := <-act.ch:
			// Closing the prefetch channel can race with cancellation.
			// Do not report that race as a successfully exhausted scan.
			if err := ctx.Err(); err != nil {
				w.closeAll()
				return w.unitIdx, nil, false, err
			}
			if !ok {
				if act.cancel != nil {
					act.cancel()
				}
				delete(w.active, w.unitIdx)
				w.tracks[w.unitIdx] = cosmosUnitTrack{done: true}
				w.currentPage = nil
				if n > 1 {
					w.unitIdx = (w.unitIdx + 1) % n
				}
				continue
			}
			if res.err != nil {
				w.closeAll()
				return w.unitIdx, nil, false, res.err
			}
			if n > 1 {
				res.page.rrSnapshot = w.buildRRSnapshot(w.unitIdx)
			}
			w.currentPage = res.page
			return w.unitIdx, w.currentPage, false, nil
		case <-ctx.Done():
			w.closeAll()
			return w.unitIdx, nil, false, ctx.Err()
		}
	}
}

type nodeIterator struct {
	reader        *Reader
	win           cosmosUnitWindow
	buffer        []model.NodeRecord
	curRRSnapshot []cosmosRRUnitToken
	bufIdx        int
	exhausted     bool
}

func (it *nodeIterator) Next(ctx context.Context) (model.NodeRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		it.win.closeAll()
		return model.NodeRecord{}, false, err
	}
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
	if it.curRRSnapshot != nil && rec.Cursor.Token != nil {
		rec.Cursor.Token["rrUnits"] = it.curRRSnapshot
	}
	return rec, true, nil
}

func (it *nodeIterator) Close() error {
	it.win.closeAll()
	it.buffer = nil
	it.curRRSnapshot = nil
	it.exhausted = true
	return nil
}

func (it *nodeIterator) fetchNextPage(ctx context.Context) error {
	it.buffer = nil
	it.curRRSnapshot = nil
	it.bufIdx = 0

	for {
		_, page, done, err := it.win.nextPage(ctx)
		if err != nil {
			return err
		}
		if done {
			it.exhausted = true
			return nil
		}
		records := page.parsedNodes
		page.parsedNodes = nil
		page.consumedAll = true
		if len(records) == 0 {
			continue
		}
		it.buffer = records
		it.curRRSnapshot = page.rrSnapshot
		return nil
	}
}

func parsePageNodes(reader *Reader, unitIdx int, unit cosmosScanUnit, page *cosmosOpenPage) error {
	totalDocs := len(page.docs)
	records := make([]model.NodeRecord, 0, totalDocs-page.docIdx)
	if reader.mode == "gremlin" {
		for page.docIdx < totalDocs {
			doc := page.docs[page.docIdx]
			page.docIdx++
			docID, _ := extractDocIDString(doc)
			if IsGremlinEdgeDocument(doc) {
				continue
			}
			rec, err := ParseGremlinVertexDocument(doc, reader.cfg.Gremlin, reader.deduplicateLabels)
			if err != nil {
				return err
			}
			rec.Cursor = buildCosmosPageCursor(
				reader.snapshot,
				model.PhaseNodes,
				unitIdx,
				docID,
				rec.Key,
				page.openHasContinuation,
				page.openContinuation,
				page.hasNextContinuation,
				page.nextContinuation,
				page.docIdx,
				totalDocs,
				nil,
			)
			records = append(records, rec)
		}
	} else {
		mapping := reader.nodeMappings[unit.mappingIdx]
		for page.docIdx < totalDocs {
			doc := page.docs[page.docIdx]
			page.docIdx++
			rec, rawIDStr, err := parseNoSQLNodeWithCursor(doc, mapping, reader.decimalProperties, reader.deduplicateLabels)
			if err != nil {
				return err
			}
			rec.Cursor = buildCosmosPageCursor(
				reader.snapshot,
				model.PhaseNodes,
				unitIdx,
				rawIDStr,
				rec.Key,
				page.openHasContinuation,
				page.openContinuation,
				page.hasNextContinuation,
				page.nextContinuation,
				page.docIdx,
				totalDocs,
				nil,
			)
			records = append(records, rec)
		}
	}
	page.docs = nil
	page.parsedNodes = records
	return nil
}

func parsePageEdges(reader *Reader, unitIdx int, unit cosmosScanUnit, page *cosmosOpenPage) error {
	totalDocs := len(page.docs)
	records := make([]model.EdgeRecord, 0, totalDocs-page.docIdx)
	if reader.mode == "gremlin" {
		for page.docIdx < totalDocs {
			doc := page.docs[page.docIdx]
			page.docIdx++
			docID, _ := extractDocIDString(doc)
			if !IsGremlinEdgeDocument(doc) {
				continue
			}
			rec, err := ParseGremlinEdgeDocument(doc, reader.cfg.Gremlin)
			if err != nil {
				return err
			}
			rec.Cursor = buildCosmosPageCursor(
				reader.snapshot,
				model.PhaseEdges,
				unitIdx,
				docID,
				rec.Key,
				page.openHasContinuation,
				page.openContinuation,
				page.hasNextContinuation,
				page.nextContinuation,
				page.docIdx,
				totalDocs,
				nil,
			)
			records = append(records, rec)
		}
	} else {
		mapping := reader.edgeMappings[unit.mappingIdx]
		for page.docIdx < totalDocs {
			doc := page.docs[page.docIdx]
			page.docIdx++
			rec, rawIDStr, err := parseNoSQLEdgeWithCursor(doc, mapping, reader.decimalProperties)
			if err != nil {
				return err
			}
			rec.Cursor = buildCosmosPageCursor(
				reader.snapshot,
				model.PhaseEdges,
				unitIdx,
				rawIDStr,
				rec.Key,
				page.openHasContinuation,
				page.openContinuation,
				page.hasNextContinuation,
				page.nextContinuation,
				page.docIdx,
				totalDocs,
				nil,
			)
			records = append(records, rec)
		}
	}
	page.docs = nil
	page.parsedEdges = records
	return nil
}

func startCosmosPrefetcher(
	parentCtx context.Context,
	reader *Reader,
	phase model.Phase,
	unitIdx int,
	unit cosmosScanUnit,
	lastID string,
	startHasCont bool,
	startCont string,
	firstSkip int,
	bufCap int,
) (chan cosmosPrefetchResult, context.CancelFunc) {
	if bufCap < 1 {
		bufCap = 1
	}
	pctx, cancel := context.WithCancel(parentCtx)
	ch := make(chan cosmosPrefetchResult, bufCap)
	go func() {
		defer close(ch)
		hasCont := startHasCont
		cont := startCont
		skip := firstSkip
		resuming := firstSkip > 0
		for {
			page, err := reader.fetchCosmosUnitPage(pctx, unit, lastID, hasCont, cont)
			if err != nil {
				select {
				case ch <- cosmosPrefetchResult{err: err}:
				case <-pctx.Done():
				}
				return
			}
			origLen := len(page.docs)
			if resuming {
				// Replaying the continuation may yield shorter or even empty
				// pages. The cursor's consumed count spans all such responses.
				// A partial-page cursor also guarantees an unread document.
				if skip >= origLen && !page.hasNextContinuation {
					select {
					case ch <- cosmosPrefetchResult{err: fmt.Errorf("cosmos unit %d ended before the first unread document at resume", unitIdx)}:
					case <-pctx.Done():
					}
					return
				}
				page.docIdx = min(skip, origLen)
				skip -= page.docIdx
				resuming = page.docIdx == origLen
			}
			if page.docIdx < origLen {
				var pErr error
				if phase == model.PhaseNodes {
					pErr = parsePageNodes(reader, unitIdx, unit, page)
				} else {
					pErr = parsePageEdges(reader, unitIdx, unit, page)
				}
				if pErr != nil {
					select {
					case ch <- cosmosPrefetchResult{err: pErr}:
					case <-pctx.Done():
					}
					return
				}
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

type edgeIterator struct {
	reader        *Reader
	win           cosmosUnitWindow
	buffer        []model.EdgeRecord
	curRRSnapshot []cosmosRRUnitToken
	bufIdx        int
	exhausted     bool
}

func (it *edgeIterator) Next(ctx context.Context) (model.EdgeRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		it.win.closeAll()
		return model.EdgeRecord{}, false, err
	}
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
	if it.curRRSnapshot != nil && rec.Cursor.Token != nil {
		rec.Cursor.Token["rrUnits"] = it.curRRSnapshot
	}
	return rec, true, nil
}

func (it *edgeIterator) Close() error {
	it.win.closeAll()
	it.buffer = nil
	it.curRRSnapshot = nil
	it.exhausted = true
	return nil
}

func (it *edgeIterator) fetchNextPage(ctx context.Context) error {
	it.buffer = nil
	it.curRRSnapshot = nil
	it.bufIdx = 0

	for {
		_, page, done, err := it.win.nextPage(ctx)
		if err != nil {
			return err
		}
		if done {
			it.exhausted = true
			return nil
		}
		records := page.parsedEdges
		page.parsedEdges = nil
		page.consumedAll = true
		if len(records) == 0 {
			continue
		}
		it.buffer = records
		it.curRRSnapshot = page.rrSnapshot
		return nil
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
	partitionKey string,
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

	pageSizeHint := int32(r.pageSize)
	if partitionKey != "" && pageSizeHint > 5000 {
		pageSizeHint = 5000
	}
	opts := &azcosmos.QueryOptions{
		PageSizeHint:                       pageSizeHint,
		QueryParameters:                    params,
		ResponseContinuationTokenLimitInKB: 8,
	}
	if hasContinuation && continuation != "" {
		token := continuation
		opts.ContinuationToken = &token
	}

	pk := azcosmos.NewPartitionKey()
	if partitionKey != "" {
		pk = azcosmos.NewPartitionKeyString(partitionKey)
	}
	const maxPageRetries = 32
	var (
		resp azcosmos.QueryItemsResponse
	)
	for attempt := 0; ; attempt++ {
		pager := container.NewQueryItemsPager(gatewayQuery, pk, opts)
		if !pager.More() {
			return &cosmosOpenPage{
				openHasContinuation: hasContinuation,
				openContinuation:    continuation,
			}, nil
		}
		resp, err = pager.NextPage(ctx)
		if err == nil {
			break
		}
		delay, retryable := cosmosRetryDelay(err, attempt)
		if !retryable || attempt >= maxPageRetries || ctx.Err() != nil {
			return nil, fmt.Errorf("cosmos query %q on %q failed: %w", gatewayQuery, containerName, err)
		}
		if sErr := r.waitForPageRetry(ctx, delay, err); sErr != nil {
			return nil, sErr
		}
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

type cosmosRESTQueryParam struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

type cosmosRESTQueryRequest struct {
	Query      string                 `json:"query"`
	Parameters []cosmosRESTQueryParam `json:"parameters,omitempty"`
}

func sortPKRangeIDs(ids []string) {
	sort.Slice(ids, func(i, j int) bool {
		ai, aErr := strconv.Atoi(ids[i])
		bi, bErr := strconv.Atoi(ids[j])
		if aErr == nil && bErr == nil && ai != bi {
			return ai < bi
		}
		return ids[i] < ids[j]
	})
}

func expandScanUnitsInterleaved(units []cosmosScanUnit, rangesByContainer map[string][]string) []cosmosScanUnit {
	if len(units) == 0 {
		return nil
	}
	buckets := make([][]cosmosScanUnit, len(units))
	maxLen := 0
	total := 0
	for i, u := range units {
		if u.partitionKey == "" && u.pkRangeID == "" {
			if rids := rangesByContainer[u.container]; len(rids) > 0 {
				b := make([]cosmosScanUnit, len(rids))
				for j, rid := range rids {
					cp := u
					cp.pkRangeID = rid
					b[j] = cp
				}
				buckets[i] = b
				if len(b) > maxLen {
					maxLen = len(b)
				}
				total += len(b)
				continue
			}
		}
		buckets[i] = []cosmosScanUnit{u}
		if 1 > maxLen {
			maxLen = 1
		}
		total++
	}
	out := make([]cosmosScanUnit, 0, total)
	for round := 0; round < maxLen; round++ {
		for i := range buckets {
			if round < len(buckets[i]) {
				out = append(out, buckets[i][round])
			}
		}
	}
	return out
}

func (r *Reader) ensureUnitsExpanded(ctx context.Context) error {
	r.expandMu.Lock()
	defer r.expandMu.Unlock()
	if r.unitsExpanded || r.rawHTTPClient == nil {
		return nil
	}
	needContainers := make(map[string]struct{})
	for _, u := range r.nodeUnits {
		if u.partitionKey == "" && u.pkRangeID == "" && u.container != "" {
			needContainers[u.container] = struct{}{}
		}
	}
	for _, u := range r.edgeUnits {
		if u.partitionKey == "" && u.pkRangeID == "" && u.container != "" {
			needContainers[u.container] = struct{}{}
		}
	}
	if len(needContainers) == 0 {
		r.unitsExpanded = true
		return nil
	}
	containers := make([]string, 0, len(needContainers))
	for c := range needContainers {
		if _, cached := r.pkRangesCache[c]; !cached {
			containers = append(containers, c)
		}
	}
	sort.Strings(containers)
	if len(containers) > 0 {
		var cacheMu sync.Mutex
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(16)
		for _, cName := range containers {
			cName := cName
			g.Go(func() error {
				rids, err := r.fetchContainerPKRanges(gctx, cName)
				if err != nil {
					return err
				}
				cacheMu.Lock()
				r.pkRangesCache[cName] = rids
				cacheMu.Unlock()
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
	}
	r.nodeUnits = expandScanUnitsInterleaved(r.nodeUnits, r.pkRangesCache)
	r.edgeUnits = expandScanUnitsInterleaved(r.edgeUnits, r.pkRangesCache)
	r.unitsExpanded = true
	return nil
}

func (r *Reader) cosmosRESTAuthHeader(ctx context.Context, verb, resourceType, resourceLink, xMsDate string) (string, error) {
	if r.key != "" {
		keyBytes, err := base64.StdEncoding.DecodeString(r.key)
		if err != nil {
			return "", fmt.Errorf("decode cosmos master key: %w", err)
		}
		payload := fmt.Sprintf("%s\n%s\n%s\n%s\n\n",
			strings.ToLower(verb),
			strings.ToLower(resourceType),
			resourceLink,
			strings.ToLower(xMsDate),
		)
		mac := hmac.New(sha256.New, keyBytes)
		_, _ = mac.Write([]byte(payload))
		sig := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		return url.QueryEscape("type=master&ver=1.0&sig=" + sig), nil
	}
	if r.cred == nil {
		return "", fmt.Errorf("cosmos credential is not configured")
	}
	r.tokenMu.Lock()
	if r.cachedAuthHeader == "" || time.Until(r.tokenExpires) < 2*time.Minute {
		tok, err := r.cred.GetToken(ctx, policy.TokenRequestOptions{
			Scopes: []string{"https://cosmos.azure.com/.default"},
		})
		if err != nil {
			r.tokenMu.Unlock()
			return "", fmt.Errorf("acquire cosmos AAD token: %w", err)
		}
		r.cachedAuthHeader = url.QueryEscape("type=aad&ver=1.0&sig=" + tok.Token)
		r.tokenExpires = tok.ExpiresOn
	}
	hdr := r.cachedAuthHeader
	r.tokenMu.Unlock()
	return hdr, nil
}

func cosmosRESTRetryDelay(statusCode int, hdr http.Header, reqErr error, attempt int) (time.Duration, bool) {
	if simfault.IsReaderOffline(reqErr) || errors.Is(reqErr, context.Canceled) {
		return 0, false
	}
	var retryAfter time.Duration
	if hdr != nil {
		if msStr := strings.TrimSpace(hdr.Get("x-ms-retry-after-ms")); msStr != "" {
			if ms, err := strconv.ParseInt(msStr, 10, 64); err == nil && ms > 0 {
				retryAfter = time.Duration(ms) * time.Millisecond
			}
		} else if secStr := strings.TrimSpace(hdr.Get("Retry-After")); secStr != "" {
			if sec, err := strconv.ParseInt(secStr, 10, 64); err == nil && sec > 0 {
				retryAfter = time.Duration(sec) * time.Second
			}
		}
	}
	retryable := reqErr != nil
	if !retryable {
		switch statusCode {
		case http.StatusRequestTimeout, http.StatusTooManyRequests, 449,
			http.StatusInternalServerError, http.StatusBadGateway,
			http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			retryable = true
		}
	}
	if !retryable {
		return 0, false
	}
	jitter := time.Duration(25+(time.Now().UnixNano()%150)) * time.Millisecond
	if retryAfter > 0 {
		floor := time.Duration(0)
		if attempt >= 8 {
			floor = time.Duration(attempt-6) * 250 * time.Millisecond
			if floor > 15*time.Second {
				floor = 15 * time.Second
			}
		}
		if retryAfter < floor {
			retryAfter = floor
		}
		return retryAfter + jitter, true
	}
	shift := attempt
	if shift > 6 {
		shift = 6
	}
	exp := time.Duration(250*(1<<shift)) * time.Millisecond
	if exp > 15*time.Second {
		exp = 15 * time.Second
	}
	return exp + jitter, true
}

func (r *Reader) armThrottleTest() error {
	v := os.Getenv("PGGQL_COSMOS_INJECT_429_COUNT")
	if v == "" {
		return nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	path := os.Getenv("PGGQL_COSMOS_429_LOG")
	if err != nil || n < 1 || n > 32 || path == "" {
		return errors.New("429 simulation requires count 1..32 and PGGQL_COSMOS_429_LOG")
	}
	r.injectLog = path
	r.injectRemaining.Store(n)
	return nil
}

func (r *Reader) doCosmosREST(
	ctx context.Context,
	verb string,
	resourceType string,
	resourceLink string,
	targetURL string,
	bodyBytes []byte,
	setHeaders func(h http.Header),
) ([]byte, http.Header, error) {
	const maxRetries = 32
	trace := newPageTrace(resourceType)
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		xMsDate := time.Now().UTC().Format(http.TimeFormat)
		authHdr, err := r.cosmosRESTAuthHeader(ctx, verb, resourceType, resourceLink, xMsDate)
		if err != nil {
			return nil, nil, err
		}
		var bodyReader io.Reader
		if len(bodyBytes) > 0 {
			bodyReader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(ctx, verb, targetURL, bodyReader)
		if err != nil {
			return nil, nil, err
		}
		req.Header.Set("Authorization", authHdr)
		req.Header.Set("x-ms-date", xMsDate)
		req.Header.Set("x-ms-version", cosmosRESTAPIVersion)
		if setHeaders != nil {
			setHeaders(req.Header)
		}

		var resp *http.Response
		var reqErr error
		synthetic := resourceType == "docs" && r.injectRemaining.Load() > 0 && r.injectRemaining.Add(-1) >= 0
		if synthetic {
			h := http.Header{}
			h.Set("x-ms-retry-after-ms", "10")
			resp = &http.Response{StatusCode: http.StatusTooManyRequests, Header: h, Body: http.NoBody}
		} else {
			req = trace.start(req)
			resp, reqErr = r.rawHTTPClient.Do(req)
		}
		var respBody []byte
		var respHdr http.Header
		statusCode := 0
		if resp != nil {
			statusCode = resp.StatusCode
			respHdr = resp.Header
			var bodyErr error
			respBody, bodyErr = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			// Never hand a partial page or its next cursor to the caller.
			// Keep HTTP error statuses authoritative, even with a broken error body.
			if bodyErr != nil && reqErr == nil && statusCode/100 == 2 {
				reqErr = fmt.Errorf("read Cosmos page: %w", bodyErr)
			}
		}
		if reqErr == nil && statusCode >= 200 && statusCode < 300 {
			if err := trace.record(req, bodyBytes, respHdr, statusCode, attempt, nil, time.Time{}, synthetic); err != nil {
				return nil, nil, err
			}
			return respBody, respHdr, nil
		}
		if reqErr == nil && statusCode == http.StatusUnauthorized && r.key == "" && attempt < 2 {
			r.tokenMu.Lock()
			r.cachedAuthHeader = ""
			r.tokenMu.Unlock()
			continue
		}
		delay, retryable := cosmosRESTRetryDelay(statusCode, respHdr, reqErr, attempt)
		if !retryable || attempt >= maxRetries || ctx.Err() != nil {
			if reqErr != nil {
				return nil, nil, reqErr
			}
			snippet := string(respBody)
			if len(snippet) > 512 {
				snippet = snippet[:512]
			}
			return nil, nil, fmt.Errorf("cosmos REST %s %s failed (status=%d): %s", verb, resourceLink, statusCode, snippet)
		}
		waitStart := time.Now()
		if sErr := r.waitForPageRetry(ctx, delay, reqErr); sErr != nil {
			return nil, nil, sErr
		}
		if err := trace.record(req, bodyBytes, respHdr, statusCode, attempt, reqErr, waitStart, synthetic); err != nil {
			return nil, nil, err
		}
		if synthetic {
			f, err := os.OpenFile(r.injectLog, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				return nil, nil, err
			}
			// Hash the continuation and partition instead of disclosing either.
			request := sha256.Sum256([]byte(resourceLink + "\x00" + req.Header.Get("x-ms-continuation") + "\x00" + req.Header.Get("x-ms-documentdb-partitionkeyrangeid") + "\x00" + string(bodyBytes)))
			err = json.NewEncoder(f).Encode(map[string]any{"synthetic": true, "status": statusCode, "request": hex.EncodeToString(request[:]), "attempt": attempt + 1, "retryAfterMs": 10, "waitMs": time.Since(waitStart).Milliseconds()})
			closeErr := f.Close()
			if err != nil || closeErr != nil {
				return nil, nil, errors.Join(err, closeErr)
			}
		}
	}
}

func (r *Reader) fetchContainerPKRanges(ctx context.Context, containerName string) ([]string, error) {
	base := strings.TrimRight(r.endpoint, "/")
	resourceLink := fmt.Sprintf("dbs/%s/colls/%s", r.database, containerName)
	targetURL := fmt.Sprintf("%s/dbs/%s/colls/%s/pkranges", base, url.PathEscape(r.database), url.PathEscape(containerName))

	var allIDs []string
	seen := make(map[string]struct{})
	cont := ""
	for {
		curCont := cont
		respBody, respHdr, err := r.doCosmosREST(ctx, http.MethodGet, "pkranges", resourceLink, targetURL, nil, func(h http.Header) {
			if curCont != "" {
				h.Set("x-ms-continuation", curCont)
			}
		})
		if err != nil {
			return nil, fmt.Errorf("list pkranges for container %q: %w", containerName, err)
		}
		var parsed struct {
			PartitionKeyRanges []struct {
				ID string `json:"id"`
			} `json:"PartitionKeyRanges"`
		}
		if err := json.Unmarshal(respBody, &parsed); err != nil {
			return nil, fmt.Errorf("decode pkranges for container %q: %w", containerName, err)
		}
		for _, pkr := range parsed.PartitionKeyRanges {
			id := strings.TrimSpace(pkr.ID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				allIDs = append(allIDs, id)
			}
		}
		nextCont := strings.TrimSpace(respHdr.Get("x-ms-continuation"))
		if nextCont == "" {
			break
		}
		cont = nextCont
	}
	sortPKRangeIDs(allIDs)
	return allIDs, nil
}

func (r *Reader) queryUnitCount(ctx context.Context, u cosmosScanUnit, query string, cfgParams []config.CosmosQueryParam) (int64, error) {
	if u.pkRangeID != "" && r.rawHTTPClient != nil {
		return r.queryPKRangeCount(ctx, u.container, u.pkRangeID, query, cfgParams)
	}
	return r.queryCountWithParams(ctx, u.container, u.partitionKey, query, cfgParams)
}

func decodeCosmosDocuments(body []byte) ([]json.RawMessage, error) {
	var page struct {
		Documents []json.RawMessage `json:"Documents"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, err
	}
	// An empty array is a valid result (even mid-stream). A missing or null
	// result set must not silently count as zero or terminate a scan.
	if page.Documents == nil {
		return nil, errors.New("missing Cosmos Documents array")
	}
	return page.Documents, nil
}

func (r *Reader) queryPKRangeCount(ctx context.Context, containerName, pkRangeID, query string, cfgParams []config.CosmosQueryParam) (int64, error) {
	base := strings.TrimRight(r.endpoint, "/")
	resourceLink := fmt.Sprintf("dbs/%s/colls/%s", r.database, containerName)
	targetURL := fmt.Sprintf("%s/dbs/%s/colls/%s/docs", base, url.PathEscape(r.database), url.PathEscape(containerName))

	restParams := make([]cosmosRESTQueryParam, 0, len(cfgParams))
	for _, p := range cfgParams {
		name := p.Name
		if !strings.HasPrefix(name, "@") {
			name = "@" + name
		}
		restParams = append(restParams, cosmosRESTQueryParam{Name: name, Value: p.Value})
	}
	bodyBytes, err := json.Marshal(cosmosRESTQueryRequest{
		Query:      query,
		Parameters: restParams,
	})
	if err != nil {
		return 0, err
	}
	isValueOneProjection := strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "SELECT VALUE 1 ")

	var total int64
	cont := ""
	for {
		curCont := cont
		respBody, respHdr, err := r.doCosmosREST(ctx, http.MethodPost, "docs", resourceLink, targetURL, bodyBytes, func(h http.Header) {
			h.Set("Content-Type", "application/query+json")
			h.Set("x-ms-documentdb-isquery", "True")
			h.Set("x-ms-documentdb-partitionkeyrangeid", pkRangeID)
			h.Set("x-ms-max-item-count", "-1")
			if curCont != "" {
				h.Set("x-ms-continuation", curCont)
			}
		})
		if err != nil {
			return 0, err
		}
		documents, err := decodeCosmosDocuments(respBody)
		if err != nil {
			return 0, fmt.Errorf("decode cosmos count response: %w", err)
		}
		if isValueOneProjection {
			total += int64(len(documents))
		} else {
			for _, raw := range documents {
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
		nextCont := strings.TrimSpace(respHdr.Get("x-ms-continuation"))
		if nextCont == "" {
			break
		}
		cont = nextCont
	}
	return total, nil
}

func (r *Reader) fetchCosmosUnitPage(
	ctx context.Context,
	unit cosmosScanUnit,
	lastID string,
	hasContinuation bool,
	continuation string,
) (*cosmosOpenPage, error) {
	if unit.pkRangeID != "" && r.rawHTTPClient != nil {
		return r.fetchCosmosPKRangePage(ctx, unit.container, unit.pkRangeID, unit.query, unit.params, lastID, hasContinuation, continuation)
	}
	return r.fetchCosmosPage(ctx, unit.container, unit.partitionKey, unit.query, unit.params, lastID, hasContinuation, continuation)
}

func (r *Reader) fetchCosmosPKRangePage(
	ctx context.Context,
	containerName string,
	pkRangeID string,
	baseQuery string,
	cfgParams []config.CosmosQueryParam,
	lastID string,
	hasContinuation bool,
	continuation string,
) (*cosmosOpenPage, error) {
	base := strings.TrimRight(r.endpoint, "/")
	resourceLink := fmt.Sprintf("dbs/%s/colls/%s", r.database, containerName)
	targetURL := fmt.Sprintf("%s/dbs/%s/colls/%s/docs", base, url.PathEscape(r.database), url.PathEscape(containerName))

	gatewayQuery := stripOrderBy(baseQuery)
	if gatewayQuery == "" {
		gatewayQuery = "SELECT * FROM c"
	}
	restParams := make([]cosmosRESTQueryParam, 0, len(cfgParams)+1)
	for _, p := range cfgParams {
		name := p.Name
		if !strings.HasPrefix(name, "@") {
			name = "@" + name
		}
		restParams = append(restParams, cosmosRESTQueryParam{Name: name, Value: p.Value})
	}
	if lastID != "" && !hasContinuation {
		if whereLoc := whereRe.FindStringIndex(gatewayQuery); whereLoc != nil {
			whereBody := strings.TrimSpace(gatewayQuery[whereLoc[1]:])
			gatewayQuery = strings.TrimSpace(gatewayQuery[:whereLoc[0]]) + " WHERE (" + whereBody + ") AND c.id > @last_id"
		} else {
			gatewayQuery = gatewayQuery + " WHERE c.id > @last_id"
		}
		restParams = append(restParams, cosmosRESTQueryParam{Name: "@last_id", Value: lastID})
	}
	bodyBytes, err := json.Marshal(cosmosRESTQueryRequest{
		Query:      gatewayQuery,
		Parameters: restParams,
	})
	if err != nil {
		return nil, err
	}
	maxItems := r.pageSize
	if maxItems <= 0 || maxItems > cosmosMaxRESTPageItems {
		maxItems = cosmosMaxRESTPageItems
	}
	maxItemsStr := strconv.Itoa(maxItems)

	respBody, respHdr, err := r.doCosmosREST(ctx, http.MethodPost, "docs", resourceLink, targetURL, bodyBytes, func(h http.Header) {
		h.Set("Content-Type", "application/query+json")
		h.Set("x-ms-documentdb-isquery", "True")
		h.Set("x-ms-documentdb-partitionkeyrangeid", pkRangeID)
		h.Set("x-ms-max-item-count", maxItemsStr)
		if hasContinuation && continuation != "" {
			h.Set("x-ms-continuation", continuation)
		}
	})
	if err != nil {
		return nil, err
	}

	documents, err := decodeCosmosDocuments(respBody)
	if err != nil {
		return nil, fmt.Errorf("decode cosmos query response: %w", err)
	}

	docs := make([]map[string]any, len(documents))
	if len(documents) >= 256 {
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
		chunkSize := (len(documents) + workers - 1) / workers
		for w := 0; w < workers; w++ {
			startIdx := w * chunkSize
			if startIdx >= len(documents) {
				break
			}
			endIdx := startIdx + chunkSize
			if endIdx > len(documents) {
				endIdx = len(documents)
			}
			wg.Add(1)
			go func(s, e int) {
				defer wg.Done()
				for i := s; i < e; i++ {
					doc, err := UnmarshalCosmosDocument(documents[i])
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
		for i, raw := range documents {
			doc, err := UnmarshalCosmosDocument(raw)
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
	if nextCont := strings.TrimSpace(respHdr.Get("x-ms-continuation")); nextCont != "" {
		page.hasNextContinuation = true
		page.nextContinuation = nextCont
	}
	return page, nil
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

// A document id is unique only within its logical partition. The configured
// partition field binds both the edge id and the outgoing endpoint.
func gremlinScope(doc map[string]any, spec *config.CosmosGremlinSpec, sink bool) (string, error) {
	if spec == nil || spec.PartitionKeyProperty == "" {
		return "", nil
	}
	prop := spec.PartitionKeyProperty
	if sink {
		prop = "_sinkPartition"
	}
	value, ok := doc[prop]
	if !ok || value == nil {
		return "", fmt.Errorf("gremlin document missing %s", prop)
	}
	switch value.(type) {
	case string, json.Number, bool, float64, int64, int:
	default:
		return "", fmt.Errorf("invalid gremlin partition %s", prop)
	}
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > 65535 {
		return "", fmt.Errorf("invalid gremlin partition %s", prop)
	}
	return string(raw), nil
}

// ParseGremlinVertexDocument parses a Cosmos DB Gremlin vertex document into a model.NodeRecord.
func ParseGremlinVertexDocument(doc map[string]any, gremlinSpec *config.CosmosGremlinSpec, deduplicateLabels bool) (model.NodeRecord, error) {
	rawID, exists := doc["id"]
	if !exists || rawID == nil {
		return model.NodeRecord{}, fmt.Errorf("gremlin vertex missing id")
	}
	scope, err := gremlinScope(doc, gremlinSpec, false)
	if err != nil {
		return model.NodeRecord{}, err
	}
	key, _, err := encodeCosmosKey(model.KindNode, scope, rawID, "")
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
			continue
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
	scope, err := gremlinScope(doc, gremlinSpec, false)
	if err != nil {
		return model.EdgeRecord{}, err
	}
	sink, err := gremlinScope(doc, gremlinSpec, true)
	if err != nil {
		return model.EdgeRecord{}, err
	}
	key, _, err := encodeCosmosKey(model.KindEdge, scope, rawID, "")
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
	fromKey, _, err := encodeCosmosKey(model.KindNode, scope, rawFrom, "")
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
	toKey, _, err := encodeCosmosKey(model.KindNode, sink, rawTo, "")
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
	rrSnapshot []cosmosRRUnitToken,
) model.Cursor {
	tok := map[string]any{
		"lastId":              lastID,
		"mappingIndex":        mappingIdx,
		"openHasContinuation": openHasContinuation,
		"openContinuation":    openContinuation,
		"hasNextContinuation": hasNextContinuation,
		"nextContinuation":    nextContinuation,
		"consumed":            consumed,
		"pageLen":             pageLen,
	}
	if rrSnapshot != nil {
		tok["rrUnits"] = rrSnapshot
	}
	cur := model.Cursor{
		Snapshot:     snapshot,
		Phase:        phase,
		MappingIndex: mappingIdx,
		Token:        tok,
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
