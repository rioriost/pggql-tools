package verify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
	"github.com/rioriost/pggql-tools/internal/target/pggql"
)

const (
	StatusPass       = "PASS"
	StatusFail       = "FAIL"
	StatusIncomplete = "INCOMPLETE"

	sampleSize     = 20
	targetPageSize = 50000
	bucketFlushCap = 16 * 1024
)

type GQLCheck struct {
	Name     string `json:"name"`
	Expected int64  `json:"expected"`
	Actual   int64  `json:"actual"`
	Passed   bool   `json:"passed"`
}

type SampleCheck struct {
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

type Tier1Result struct {
	Passed               bool             `json:"passed"`
	SourceNodes          int64            `json:"sourceNodes"`
	TargetNodes          int64            `json:"targetNodes"`
	MappedNodes          int64            `json:"mappedNodes"`
	SourceEdges          int64            `json:"sourceEdges"`
	TargetEdges          int64            `json:"targetEdges"`
	SourceNodeProps      int64            `json:"sourceNodeProps"`
	TargetNodeProps      int64            `json:"targetNodeProps"`
	SourceEdgeProps      int64            `json:"sourceEdgeProps"`
	TargetEdgeProps      int64            `json:"targetEdgeProps"`
	UncompactedDeltaRows int64            `json:"uncompactedDeltaRows"`
	SourceNodeLabelsHist map[string]int64 `json:"sourceNodeLabelsHist"`
	TargetNodeLabelsHist map[string]int64 `json:"targetNodeLabelsHist"`
	SourceEdgeLabelsHist map[string]int64 `json:"sourceEdgeLabelsHist"`
	TargetEdgeLabelsHist map[string]int64 `json:"targetEdgeLabelsHist"`
	DegreeMismatches     int64            `json:"degreeMismatches"`
}

type Tier2Result struct {
	Passed           bool          `json:"passed"`
	SourceNodeDigest string        `json:"sourceNodeDigest"`
	TargetNodeDigest string        `json:"targetNodeDigest"`
	SourceEdgeDigest string        `json:"sourceEdgeDigest"`
	TargetEdgeDigest string        `json:"targetEdgeDigest"`
	NodeMismatches   int64         `json:"nodeMismatches"`
	EdgeMismatches   int64         `json:"edgeMismatches"`
	SampleChecks     []SampleCheck `json:"sampleChecks,omitempty"`
}

type Tier3Result struct {
	Passed       bool       `json:"passed"`
	GQLNodeCount int64      `json:"gqlNodeCount"`
	GQLEdgeCount int64      `json:"gqlEdgeCount"`
	GQLChecks    []GQLCheck `json:"gqlChecks,omitempty"`
}

type Result struct {
	JobID         string        `json:"jobId"`
	TargetGraph   string        `json:"targetGraph"`
	ShadowGraph   string        `json:"shadowGraph"`
	StorageSchema string        `json:"storageSchema"`
	Status        string        `json:"status"`
	Passed        bool          `json:"passed"`
	Tier1         Tier1Result   `json:"tier1"`
	Tier2         Tier2Result   `json:"tier2"`
	Tier3         Tier3Result   `json:"tier3"`
	GQLChecks     []GQLCheck    `json:"gqlChecks,omitempty"`
	SampleChecks  []SampleCheck `json:"sampleChecks,omitempty"`
	Mismatches    []string      `json:"mismatches,omitempty"`
	Duration      time.Duration `json:"duration"`
}

type Report = Result

// canonicalScalar represents a property scalar normalized to its exact pggql storage representation:
//   - tag 0: SQL NULL
//   - tag 17 (0x11): boolean
//   - tag 18 (0x12): 32-bit signed int in [-2147483647, 2147483647]
//   - tag 19 (0x13): float64 IEEE-754 bits (preserving -0.0 vs +0.0)
//   - tag 20 (0x14): UTF-8 bytes (preserving embedded U+0000)
//   - tag 21 (0x15): exact numeric text + scale (used for numeric AND int64 outside [-2147483647, 2147483647])
type canonicalScalar struct {
	Tag        int
	Bool       bool
	Int64      int64
	FloatBits  uint64
	UTF8Bytes  []byte
	ExactText  string
	ExactScale int32
}

func canonicalScalarFromSource(v model.Value) canonicalScalar {
	switch v.Kind {
	case model.ValNull:
		return canonicalScalar{Tag: 0}
	case model.ValBool:
		return canonicalScalar{Tag: 17, Bool: v.Bool}
	case model.ValInt64:
		if v.Int64 >= -2147483647 && v.Int64 <= 2147483647 {
			return canonicalScalar{Tag: 18, Int64: v.Int64}
		}
		return canonicalScalar{
			Tag:        21,
			ExactText:  strconv.FormatInt(v.Int64, 10),
			ExactScale: 0,
		}
	case model.ValFloat64:
		return canonicalScalar{
			Tag:       19,
			FloatBits: math.Float64bits(v.Float64),
		}
	case model.ValString:
		return canonicalScalar{
			Tag:       20,
			UTF8Bytes: []byte(v.Str),
		}
	case model.ValDecimal:
		return canonicalScalar{
			Tag:        21,
			ExactText:  pggql.DecimalNormalizedText(v.Decimal),
			ExactScale: v.Decimal.Scale,
		}
	default:
		return canonicalScalar{Tag: -1}
	}
}

func (c canonicalScalar) Equal(o canonicalScalar) bool {
	if c.Tag != o.Tag {
		return false
	}
	switch c.Tag {
	case 0:
		return true
	case 17:
		return c.Bool == o.Bool
	case 18:
		return c.Int64 == o.Int64
	case 19:
		return c.FloatBits == o.FloatBits
	case 20:
		return bytes.Equal(c.UTF8Bytes, o.UTF8Bytes)
	case 21:
		return c.ExactScale == o.ExactScale && c.ExactText == o.ExactText
	default:
		return false
	}
}

func (c canonicalScalar) WriteDigest(buf *bytes.Buffer) {
	buf.WriteByte(byte(c.Tag))
	switch c.Tag {
	case 0:
	case 17:
		if c.Bool {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	case 18:
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(c.Int64))
		buf.Write(b[:])
	case 19:
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], c.FloatBits)
		buf.Write(b[:])
	case 20:
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(c.UTF8Bytes)))
		buf.Write(l[:])
		buf.Write(c.UTF8Bytes)
	case 21:
		var s [4]byte
		binary.BigEndian.PutUint32(s[:], uint32(c.ExactScale))
		buf.Write(s[:])
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(c.ExactText)))
		buf.Write(l[:])
		buf.WriteString(c.ExactText)
	}
}

func writeCanonicalPropsDigest(buf *bytes.Buffer, props map[string]canonicalScalar) {
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], uint32(len(keys)))
	buf.Write(count[:])
	for _, k := range keys {
		var kl [2]byte
		binary.BigEndian.PutUint16(kl[:], uint16(len(k)))
		buf.Write(kl[:])
		buf.WriteString(k)
		props[k].WriteDigest(buf)
	}
}

func canonicalNodeSignature(srcKeyBytes []byte, labels []string, props map[string]canonicalScalar) string {
	var buf bytes.Buffer
	var kl [4]byte
	binary.BigEndian.PutUint32(kl[:], uint32(len(srcKeyBytes)))
	buf.Write(kl[:])
	buf.Write(srcKeyBytes)
	var lc [2]byte
	binary.BigEndian.PutUint16(lc[:], uint16(len(labels)))
	buf.Write(lc[:])
	for _, l := range labels {
		var ll [2]byte
		binary.BigEndian.PutUint16(ll[:], uint16(len(l)))
		buf.Write(ll[:])
		buf.WriteString(l)
	}
	writeCanonicalPropsDigest(&buf, props)
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func canonicalEdgeSignature(fromKeyBytes, toKeyBytes []byte, label string, directed bool, props map[string]canonicalScalar) string {
	var buf bytes.Buffer
	for _, kb := range [][]byte{fromKeyBytes, toKeyBytes} {
		var kl [4]byte
		binary.BigEndian.PutUint32(kl[:], uint32(len(kb)))
		buf.Write(kl[:])
		buf.Write(kb)
	}
	var ll [2]byte
	binary.BigEndian.PutUint16(ll[:], uint16(len(label)))
	buf.Write(ll[:])
	buf.WriteString(label)
	if directed {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
	writeCanonicalPropsDigest(&buf, props)
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func computeMultisetDigest(sigs []string) string {
	hashes := make([]string, len(sigs))
	for i, s := range sigs {
		sum := sha256.Sum256([]byte(s))
		hashes[i] = hex.EncodeToString(sum[:])
	}
	sort.Strings(hashes)
	master := sha256.New()
	for _, h := range hashes {
		master.Write([]byte(h))
		master.Write([]byte("\n"))
	}
	return hex.EncodeToString(master.Sum(nil))
}

// diskMultisetDigest computes an order-independent SHA-256 multiset digest over an arbitrary number
// of element signatures using 256 disk-backed radix buckets (0x00..0xff) so Go heap usage stays bounded.
type diskMultisetDigest struct {
	dir     string
	buffers [256][]byte
	touched [256]bool
	err     error
}

func newDiskMultisetDigest() (*diskMultisetDigest, error) {
	dir, err := os.MkdirTemp("", "pggql-verify-*")
	if err != nil {
		return nil, fmt.Errorf("create temp multiset digest dir: %w", err)
	}
	return &diskMultisetDigest{dir: dir}, nil
}

func (d *diskMultisetDigest) bucketPath(b int) string {
	return filepath.Join(d.dir, fmt.Sprintf("%02x.bin", b))
}

func (d *diskMultisetDigest) flushBucket(b int) error {
	if len(d.buffers[b]) == 0 {
		return nil
	}
	f, err := os.OpenFile(d.bucketPath(b), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open digest bucket %02x: %w", b, err)
	}
	_, writeErr := f.Write(d.buffers[b])
	closeErr := f.Close()
	d.buffers[b] = d.buffers[b][:0]
	d.touched[b] = true
	if writeErr != nil {
		return fmt.Errorf("write digest bucket %02x: %w", b, writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close digest bucket %02x: %w", b, closeErr)
	}
	return nil
}

func (d *diskMultisetDigest) Add(sig string) {
	if d.err != nil {
		return
	}
	sum := sha256.Sum256([]byte(sig))
	b := int(sum[0])
	d.buffers[b] = append(d.buffers[b], sum[:]...)
	if len(d.buffers[b]) >= bucketFlushCap {
		if err := d.flushBucket(b); err != nil {
			d.err = err
		}
	}
}

func (d *diskMultisetDigest) Finalize() (string, error) {
	if d.err != nil {
		return "", d.err
	}
	for b := 0; b < 256; b++ {
		if err := d.flushBucket(b); err != nil {
			return "", err
		}
	}

	master := sha256.New()
	var hexBuf [65]byte
	hexBuf[64] = '\n'

	for b := 0; b < 256; b++ {
		if !d.touched[b] {
			continue
		}
		raw, err := os.ReadFile(d.bucketPath(b))
		if err != nil {
			return "", fmt.Errorf("read digest bucket %02x: %w", b, err)
		}
		if len(raw)%sha256.Size != 0 {
			return "", fmt.Errorf("corrupt digest bucket %02x size %d", b, len(raw))
		}
		n := len(raw) / sha256.Size
		chunks := make([][]byte, n)
		for i := 0; i < n; i++ {
			chunks[i] = raw[i*sha256.Size : (i+1)*sha256.Size]
		}
		sort.Slice(chunks, func(i, j int) bool {
			return bytes.Compare(chunks[i], chunks[j]) < 0
		})
		for _, c := range chunks {
			hex.Encode(hexBuf[:64], c)
			master.Write(hexBuf[:])
		}
	}

	return hex.EncodeToString(master.Sum(nil)), nil
}

func (d *diskMultisetDigest) Close() error {
	if d == nil || d.dir == "" {
		return nil
	}
	err := os.RemoveAll(d.dir)
	d.dir = ""
	return err
}

type sampledNode struct {
	Key        model.Key
	KeyBytes   []byte
	KeyStr     string
	Labels     []string
	Properties map[string]canonicalScalar
}

type sampledTargetNode struct {
	Labels     []string
	Properties map[string]canonicalScalar
}

type sampledEdge struct {
	Key        model.Key
	FromKey    model.Key
	ToKey      model.Key
	FromKeyStr string
	ToKeyStr   string
	Label      string
	Directed   bool
	Properties map[string]canonicalScalar
}

type sampledEdgeKey struct {
	FromKeyStr string
	ToKeyStr   string
	Label      string
	Directed   bool
}

// RunVerify is an alias for Verify.
func RunVerify(ctx context.Context, pool *pgxpool.Pool, reader source.Reader, cfg *config.JobConfig, jobID string) (*Result, error) {
	return Verify(ctx, pool, reader, cfg, jobID)
}

// Verify runs Tier 1, Tier 2, and Tier 3 verification comparing source.Reader against the target pggql graph.
func Verify(ctx context.Context, pool *pgxpool.Pool, reader source.Reader, cfg *config.JobConfig, jobID string) (*Result, error) {
	start := time.Now()
	if cfg != nil {
		cfg.ApplyDefaults()
	}

	var job *ledger.JobRecord
	var err error
	if strings.TrimSpace(jobID) != "" {
		job, err = ledger.GetJob(ctx, pool, jobID)
	} else if cfg != nil && cfg.Target.Graph != "" {
		job, err = ledger.GetJobByTargetGraph(ctx, pool, cfg.Target.Graph)
	} else {
		return nil, fmt.Errorf("jobID or target.graph is required for verification")
	}
	if err != nil {
		return nil, err
	}

	res := &Result{
		JobID:         job.JobID,
		TargetGraph:   job.TargetGraph,
		ShadowGraph:   job.ShadowGraph,
		StorageSchema: job.StorageSchema,
		Status:        StatusIncomplete,
		Tier1: Tier1Result{
			SourceNodeLabelsHist: make(map[string]int64),
			TargetNodeLabelsHist: make(map[string]int64),
			SourceEdgeLabelsHist: make(map[string]int64),
			TargetEdgeLabelsHist: make(map[string]int64),
		},
	}

	addMismatch := func(format string, args ...any) {
		if len(res.Mismatches) < 50 {
			res.Mismatches = append(res.Mismatches, fmt.Sprintf(format, args...))
		}
	}

	deduplicateLabels := cfg != nil && cfg.Mapping.Labels == "deduplicate"

	// Check graph catalog integrity and compacted _adj_delta state.
	var checkOK bool
	if err := pool.QueryRow(ctx, `SELECT gql._check_graph($1, false)`, job.StorageSchema).Scan(&checkOK); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("gql._check_graph(%q): %w", job.StorageSchema, err)
	}
	if !checkOK {
		addMismatch("gql._check_graph(%q, false) returned false", job.StorageSchema)
	}

	schemaIdent := pgx.Identifier{job.StorageSchema}.Sanitize()
	if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s._adj_delta`, schemaIdent)).Scan(&res.Tier1.UncompactedDeltaRows); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("count %s._adj_delta: %w", job.StorageSchema, err)
	}
	if res.Tier1.UncompactedDeltaRows != 0 {
		addMismatch("expected 0 uncompacted rows in %s._adj_delta, got %d", job.StorageSchema, res.Tier1.UncompactedDeltaRows)
	}

	srcNodeHasher, err := newDiskMultisetDigest()
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	defer func() { _ = srcNodeHasher.Close() }()

	dstNodeHasher, err := newDiskMultisetDigest()
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	defer func() { _ = dstNodeHasher.Close() }()

	srcEdgeHasher, err := newDiskMultisetDigest()
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	defer func() { _ = srcEdgeHasher.Close() }()

	dstEdgeHasher, err := newDiskMultisetDigest()
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	defer func() { _ = dstEdgeHasher.Close() }()

	// Stream source nodes from reader (nil cursor) with bounded memory.
	nodeIter, err := reader.OpenNodes(ctx, nil)
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("open source nodes for verification: %w", err)
	}
	defer func() {
		_ = nodeIter.Close()
	}()

	nodeRng := rand.New(rand.NewSource(1))
	sampledNodes := make([]sampledNode, 0, sampleSize)

	for {
		n, ok, err := nodeIter.Next(ctx)
		if err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("read source node for verification: %w", err)
		}
		if !ok {
			break
		}
		normLabels, err := model.NormalizeNodeLabels(n.Labels, deduplicateLabels)
		if err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("normalize source node %s labels: %w", n.Key, err)
		}
		if err := model.ValidateProperties(n.Properties); err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("validate source node %s properties: %w", n.Key, err)
		}
		kb := n.Key.CanonicalBytes()
		cProps := make(map[string]canonicalScalar, len(n.Properties))
		for pk, pv := range n.Properties {
			cProps[pk] = canonicalScalarFromSource(pv)
		}

		idx := res.Tier1.SourceNodes
		res.Tier1.SourceNodes++
		res.Tier1.SourceNodeProps += int64(len(cProps))
		res.Tier1.SourceNodeLabelsHist[formatLabelsHistKey(normLabels)]++
		srcNodeHasher.Add(canonicalNodeSignature(kb, normLabels, cProps))

		if idx < sampleSize {
			sampledNodes = append(sampledNodes, sampledNode{
				Key:        n.Key,
				KeyBytes:   kb,
				KeyStr:     string(kb),
				Labels:     normLabels,
				Properties: cProps,
			})
		} else if j := nodeRng.Int63n(idx + 1); j < int64(sampleSize) {
			sampledNodes[j] = sampledNode{
				Key:        n.Key,
				KeyBytes:   kb,
				KeyStr:     string(kb),
				Labels:     normLabels,
				Properties: cProps,
			}
		}
	}

	// Initialize degreeSampleIDs from the reservoir sample after node streaming finishes, before edge streaming starts.
	degreeSampleIDs := make(map[string]int64, len(sampledNodes))
	dstSampleDegrees := make(map[string]int64, len(sampledNodes))
	sampledSourceNodes := make(map[string]sampledNode, len(sampledNodes))
	for _, sn := range sampledNodes {
		degreeSampleIDs[sn.KeyStr] = 0
		dstSampleDegrees[sn.KeyStr] = 0
		sampledSourceNodes[sn.KeyStr] = sn
	}

	// Stream source edges from reader (nil cursor) with bounded memory.
	edgeIter, err := reader.OpenEdges(ctx, nil)
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("open source edges for verification: %w", err)
	}
	defer func() {
		_ = edgeIter.Close()
	}()

	edgeRng := rand.New(rand.NewSource(2))
	sampledEdges := make([]sampledEdge, 0, sampleSize)
	var srcDirectedEdges int64

	for {
		e, ok, err := edgeIter.Next(ctx)
		if err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("read source edge for verification: %w", err)
		}
		if !ok {
			break
		}
		if err := model.ValidateIdentifier(e.Label); err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("validate source edge %s label: %w", e.Key, err)
		}
		if err := model.ValidateProperties(e.Properties); err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("validate source edge %s properties: %w", e.Key, err)
		}
		fromBytes := e.FromKey.CanonicalBytes()
		toBytes := e.ToKey.CanonicalBytes()
		fromStr := string(fromBytes)
		toStr := string(toBytes)

		if _, ok := degreeSampleIDs[fromStr]; ok {
			degreeSampleIDs[fromStr]++
		}
		if _, ok := degreeSampleIDs[toStr]; ok {
			degreeSampleIDs[toStr]++
		}

		idx := res.Tier1.SourceEdges
		res.Tier1.SourceEdges++
		if e.Directed {
			srcDirectedEdges++
		}
		res.Tier1.SourceEdgeLabelsHist[e.Label]++
		cProps := make(map[string]canonicalScalar, len(e.Properties))
		for pk, pv := range e.Properties {
			cProps[pk] = canonicalScalarFromSource(pv)
		}
		res.Tier1.SourceEdgeProps += int64(len(cProps))
		srcEdgeHasher.Add(canonicalEdgeSignature(fromBytes, toBytes, e.Label, e.Directed, cProps))

		if idx < sampleSize {
			sampledEdges = append(sampledEdges, sampledEdge{
				Key:        e.Key,
				FromKey:    e.FromKey,
				ToKey:      e.ToKey,
				FromKeyStr: fromStr,
				ToKeyStr:   toStr,
				Label:      e.Label,
				Directed:   e.Directed,
				Properties: cProps,
			})
		} else if j := edgeRng.Int63n(idx + 1); j < int64(sampleSize) {
			sampledEdges[j] = sampledEdge{
				Key:        e.Key,
				FromKey:    e.FromKey,
				ToKey:      e.ToKey,
				FromKeyStr: fromStr,
				ToKeyStr:   toStr,
				Label:      e.Label,
				Directed:   e.Directed,
				Properties: cProps,
			}
		}
	}

	sampledEdgeLookup := make(map[sampledEdgeKey]bool, len(sampledEdges))
	for _, se := range sampledEdges {
		sampledEdgeLookup[sampledEdgeKey{
			FromKeyStr: se.FromKeyStr,
			ToKeyStr:   se.ToKeyStr,
			Label:      se.Label,
			Directed:   se.Directed,
		}] = true
	}

	// Count target nodes, edges, and pgt_meta.id_map rows without loading tables into memory.
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pgt_meta.id_map WHERE job_id = $1::uuid`, job.JobID).Scan(&res.Tier1.MappedNodes); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("count pgt_meta.id_map: %w", err)
	}
	if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s.nodes`, schemaIdent)).Scan(&res.Tier1.TargetNodes); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("count %s.nodes: %w", job.StorageSchema, err)
	}
	if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s.edges`, schemaIdent)).Scan(&res.Tier1.TargetEdges); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("count %s.edges: %w", job.StorageSchema, err)
	}

	if res.Tier1.MappedNodes != res.Tier1.TargetNodes {
		addMismatch("pgt_meta.id_map count %d != %s.nodes count %d", res.Tier1.MappedNodes, job.StorageSchema, res.Tier1.TargetNodes)
		res.Tier2.NodeMismatches += absInt64(res.Tier1.MappedNodes - res.Tier1.TargetNodes)
	}

	// Stream target nodes in keyset pages of 50,000 rows joined with pgt_meta.id_map and lateral property unpacker.
	sampledTargetNodes := make(map[string]sampledTargetNode, len(sampledNodes))
	processedTargetNodes, err := streamTargetNodes(
		ctx,
		pool,
		schemaIdent,
		job.JobID,
		dstNodeHasher,
		&res.Tier1,
		sampledSourceNodes,
		sampledTargetNodes,
	)
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	if processedTargetNodes != res.Tier1.TargetNodes {
		diff := absInt64(res.Tier1.TargetNodes - processedTargetNodes)
		res.Tier2.NodeMismatches += diff
		addMismatch("target nodes joined with pgt_meta.id_map matched %d rows, expected %d", processedTargetNodes, res.Tier1.TargetNodes)
	}

	// Stream target edges in keyset pages of 50,000 rows joined with pgt_meta.id_map and lateral property unpacker.
	sampledTargetEdgeCandidates := make(map[sampledEdgeKey][]map[string]canonicalScalar, len(sampledEdges))
	processedTargetEdges, err := streamTargetEdges(
		ctx,
		pool,
		schemaIdent,
		job.JobID,
		dstEdgeHasher,
		&res.Tier1,
		degreeSampleIDs,
		dstSampleDegrees,
		sampledEdgeLookup,
		sampledTargetEdgeCandidates,
	)
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	if processedTargetEdges != res.Tier1.TargetEdges {
		diff := absInt64(res.Tier1.TargetEdges - processedTargetEdges)
		res.Tier2.EdgeMismatches += diff
		addMismatch("target edges joined with pgt_meta.id_map matched %d rows, expected %d", processedTargetEdges, res.Tier1.TargetEdges)
	}

	// Verify reservoir-sampled nodes and their incident degrees.
	for _, sn := range sampledNodes {
		tn, ok := sampledTargetNodes[sn.KeyStr]
		switch {
		case !ok:
			res.Tier2.NodeMismatches++
			addMismatch("sampled source node %s is missing in target nodes", sn.Key)
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "node",
				Key:    sn.Key.String(),
				Passed: false,
				Detail: "missing in target nodes",
			})
		case !equalStringSlices(sn.Labels, tn.Labels):
			res.Tier2.NodeMismatches++
			addMismatch("sampled node %s labels mismatch: source=%v target=%v", sn.Key, sn.Labels, tn.Labels)
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "node",
				Key:    sn.Key.String(),
				Passed: false,
				Detail: "labels mismatch",
			})
		case !equalCanonicalProps(sn.Properties, tn.Properties):
			res.Tier2.NodeMismatches++
			addMismatch("sampled node %s property map mismatch", sn.Key)
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "node",
				Key:    sn.Key.String(),
				Passed: false,
				Detail: "property map mismatch",
			})
		default:
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "node",
				Key:    sn.Key.String(),
				Passed: true,
			})
		}

		srcDeg := degreeSampleIDs[sn.KeyStr]
		dstDeg := dstSampleDegrees[sn.KeyStr]
		if srcDeg != dstDeg {
			res.Tier1.DegreeMismatches++
			addMismatch("sampled node %s degree mismatch: source=%d != target=%d", sn.Key, srcDeg, dstDeg)
		}
	}

	// Verify reservoir-sampled edges.
	for _, se := range sampledEdges {
		ek := sampledEdgeKey{
			FromKeyStr: se.FromKeyStr,
			ToKeyStr:   se.ToKeyStr,
			Label:      se.Label,
			Directed:   se.Directed,
		}
		candidates := sampledTargetEdgeCandidates[ek]
		matchedProps := false
		for _, cand := range candidates {
			if equalCanonicalProps(se.Properties, cand) {
				matchedProps = true
				break
			}
		}
		switch {
		case len(candidates) == 0:
			res.Tier2.EdgeMismatches++
			addMismatch("sampled source edge %s (%s -> %s :%s) is missing in target edges", se.Key, se.FromKey, se.ToKey, se.Label)
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "edge",
				Key:    se.Key.String(),
				Passed: false,
				Detail: "missing in target edges",
			})
		case !matchedProps:
			res.Tier2.EdgeMismatches++
			addMismatch("sampled edge %s (%s -> %s :%s) property map mismatch", se.Key, se.FromKey, se.ToKey, se.Label)
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "edge",
				Key:    se.Key.String(),
				Passed: false,
				Detail: "property map mismatch",
			})
		default:
			res.SampleChecks = append(res.SampleChecks, SampleCheck{
				Kind:   "edge",
				Key:    se.Key.String(),
				Passed: true,
			})
		}
	}
	res.Tier2.SampleChecks = res.SampleChecks

	if res.Tier1.SourceNodeProps != res.Tier1.TargetNodeProps {
		diff := absInt64(res.Tier1.SourceNodeProps - res.Tier1.TargetNodeProps)
		res.Tier2.NodeMismatches += diff
		addMismatch("node property count mismatch: source=%d target=%d", res.Tier1.SourceNodeProps, res.Tier1.TargetNodeProps)
	}
	if res.Tier1.SourceEdgeProps != res.Tier1.TargetEdgeProps {
		diff := absInt64(res.Tier1.SourceEdgeProps - res.Tier1.TargetEdgeProps)
		res.Tier2.EdgeMismatches += diff
		addMismatch("edge property count mismatch: source=%d target=%d", res.Tier1.SourceEdgeProps, res.Tier1.TargetEdgeProps)
	}

	res.Tier2.SourceNodeDigest, err = srcNodeHasher.Finalize()
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("finalize source node multiset digest: %w", err)
	}
	res.Tier2.TargetNodeDigest, err = dstNodeHasher.Finalize()
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("finalize target node multiset digest: %w", err)
	}
	res.Tier2.SourceEdgeDigest, err = srcEdgeHasher.Finalize()
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("finalize source edge multiset digest: %w", err)
	}
	res.Tier2.TargetEdgeDigest, err = dstEdgeHasher.Finalize()
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("finalize target edge multiset digest: %w", err)
	}

	if res.Tier2.SourceNodeDigest != res.Tier2.TargetNodeDigest {
		addMismatch("node multiset digest mismatch: source=%s target=%s", res.Tier2.SourceNodeDigest[:16], res.Tier2.TargetNodeDigest[:16])
		if res.Tier2.NodeMismatches == 0 {
			res.Tier2.NodeMismatches++
		}
	}
	if res.Tier2.SourceEdgeDigest != res.Tier2.TargetEdgeDigest {
		addMismatch("edge multiset digest mismatch: source=%s target=%s", res.Tier2.SourceEdgeDigest[:16], res.Tier2.TargetEdgeDigest[:16])
		if res.Tier2.EdgeMismatches == 0 {
			res.Tier2.EdgeMismatches++
		}
	}

	res.Tier1.Passed = checkOK &&
		res.Tier1.UncompactedDeltaRows == 0 &&
		res.Tier1.SourceNodes == res.Tier1.TargetNodes &&
		res.Tier1.SourceNodes == res.Tier1.MappedNodes &&
		res.Tier1.SourceEdges == res.Tier1.TargetEdges &&
		res.Tier1.DegreeMismatches == 0 &&
		equalHistograms(res.Tier1.SourceNodeLabelsHist, res.Tier1.TargetNodeLabelsHist) &&
		equalHistograms(res.Tier1.SourceEdgeLabelsHist, res.Tier1.TargetEdgeLabelsHist)

	res.Tier2.Passed = res.Tier2.NodeMismatches == 0 &&
		res.Tier2.EdgeMismatches == 0 &&
		res.Tier2.SourceNodeDigest == res.Tier2.TargetNodeDigest &&
		res.Tier2.SourceEdgeDigest == res.Tier2.TargetEdgeDigest

	// Tier 3: Execute GQL COUNT(*) pushdown and bounded materialization smoke checks via gql.query against shadowGraph.
	gqlGraph := job.ShadowGraph
	if gqlGraph == "" {
		gqlGraph = job.TargetGraph
	}
	const gqlNodesSQL = `SELECT COALESCE((SELECT cnt FROM gql.query($1, 'MATCH (n) RETURN COUNT(*) AS cnt GROUP BY ()', '{}'::jsonb, 10, 600000) AS q(cnt bigint)), 0)`
	if err := pool.QueryRow(ctx, gqlNodesSQL, gqlGraph).Scan(&res.Tier3.GQLNodeCount); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("tier3 gql.query node count on %q: %w", gqlGraph, err)
	}
	nodeCountOK := res.Tier3.GQLNodeCount == res.Tier1.TargetNodes
	if !nodeCountOK {
		addMismatch("tier3 GQL node count %d != target node count %d", res.Tier3.GQLNodeCount, res.Tier1.TargetNodes)
	}
	res.GQLChecks = append(res.GQLChecks, GQLCheck{
		Name:     "gql_node_count",
		Expected: res.Tier1.TargetNodes,
		Actual:   res.Tier3.GQLNodeCount,
		Passed:   nodeCountOK,
	})

	const gqlEdgesSQL = `SELECT COALESCE((SELECT cnt FROM gql.query($1, 'MATCH ()-[e]->() RETURN COUNT(*) AS cnt GROUP BY ()', '{}'::jsonb, 10, 600000) AS q(cnt bigint)), 0)`
	if err := pool.QueryRow(ctx, gqlEdgesSQL, gqlGraph).Scan(&res.Tier3.GQLEdgeCount); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("tier3 gql.query edge count on %q: %w", gqlGraph, err)
	}
	edgeCountOK := res.Tier3.GQLEdgeCount == srcDirectedEdges
	if !edgeCountOK {
		addMismatch("tier3 GQL directed edge count %d != expected directed edge count %d", res.Tier3.GQLEdgeCount, srcDirectedEdges)
	}
	res.GQLChecks = append(res.GQLChecks, GQLCheck{
		Name:     "gql_edge_count",
		Expected: srcDirectedEdges,
		Actual:   res.Tier3.GQLEdgeCount,
		Passed:   edgeCountOK,
	})

	sampleMatOK := true
	if res.Tier1.TargetNodes > 0 {
		const gqlNodeSampleSQL = `SELECT count(*) FROM gql.query($1, 'MATCH (n) RETURN n LIMIT 100', '{}'::jsonb, 100, 60000) AS q(n gql.typed_node_value)`
		var actualNodeSample int64
		if err := pool.QueryRow(ctx, gqlNodeSampleSQL, gqlGraph).Scan(&actualNodeSample); err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("tier3 gql.query node sample materialize on %q: %w", gqlGraph, err)
		}
		expectedNodeSample := minInt64(res.Tier1.TargetNodes, 100)
		ok := actualNodeSample == expectedNodeSample
		if !ok {
			sampleMatOK = false
			addMismatch("tier3 GQL node sample materialize count %d != expected %d", actualNodeSample, expectedNodeSample)
		}
		res.GQLChecks = append(res.GQLChecks, GQLCheck{
			Name:     "gql_node_sample_materialize",
			Expected: expectedNodeSample,
			Actual:   actualNodeSample,
			Passed:   ok,
		})
	}
	if res.Tier1.TargetEdges > 0 {
		const gqlEdgeSampleSQL = `SELECT count(*) FROM gql.query($1, 'MATCH ()-[e]->() RETURN e LIMIT 100', '{}'::jsonb, 100, 60000) AS q(e gql.typed_edge_value)`
		var actualEdgeSample int64
		if err := pool.QueryRow(ctx, gqlEdgeSampleSQL, gqlGraph).Scan(&actualEdgeSample); err != nil {
			res.Duration = time.Since(start)
			return res, fmt.Errorf("tier3 gql.query edge sample materialize on %q: %w", gqlGraph, err)
		}
		expectedEdgeSample := minInt64(res.Tier1.TargetEdges, 100)
		if srcDirectedEdges < res.Tier1.TargetEdges {
			expectedEdgeSample = minInt64(srcDirectedEdges, 100)
		}
		ok := actualEdgeSample == expectedEdgeSample
		if !ok {
			sampleMatOK = false
			addMismatch("tier3 GQL edge sample materialize count %d != expected %d", actualEdgeSample, expectedEdgeSample)
		}
		res.GQLChecks = append(res.GQLChecks, GQLCheck{
			Name:     "gql_edge_sample_materialize",
			Expected: expectedEdgeSample,
			Actual:   actualEdgeSample,
			Passed:   ok,
		})
	}

	res.Tier3.GQLChecks = res.GQLChecks
	res.Tier3.Passed = nodeCountOK && edgeCountOK && sampleMatOK

	res.Passed = res.Tier1.Passed && res.Tier2.Passed && res.Tier3.Passed
	if res.Passed {
		res.Status = StatusPass
		if err := ledger.UpdateJobState(ctx, pool, job.JobID, ledger.StateVerified); err != nil {
			res.Duration = time.Since(start)
			return res, err
		}
	} else {
		res.Status = StatusFail
	}

	res.Duration = time.Since(start)
	return res, nil
}

const lateralUnpackPropsSQL = `
LEFT JOIN LATERAL (
    SELECT
        k.prop_key,
        CASE WHEN u.val IS NULL THEN 0
             ELSE get_byte(gql.property_scalar_send(u.val), 0)
        END AS tag,
        CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 17
             THEN (gql.unpack_property_scalar(u.val)).truth
        END AS bool_val,
        CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 18
             THEN (gql.unpack_numeric_scalar(u.val)).exact::bigint
        END AS i64_val,
        CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 19
             THEN float8send((gql.unpack_numeric_scalar(u.val)).approximate)
        END AS f64_bytes,
        CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 20
             THEN (gql.unpack_property_scalar(u.val)).utf8
        END AS utf8_bytes,
        CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 21
             THEN (gql.unpack_numeric_scalar(u.val)).exact::text
        END AS exact_text,
        CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 21
             THEN scale((gql.unpack_numeric_scalar(u.val)).exact)
        END AS exact_scale
    FROM (SELECT gql.property_map_send(page.properties) AS raw) m,
         LATERAL generate_series(0, gql._property_map_cardinality(page.properties) - 1) AS gs(idx),
         LATERAL (
             SELECT (get_byte(m.raw, 5 + gs.idx * 4) << 24)
                  | (get_byte(m.raw, 6 + gs.idx * 4) << 16)
                  | (get_byte(m.raw, 7 + gs.idx * 4) << 8)
                  | get_byte(m.raw, 8 + gs.idx * 4) AS entry_off
         ) off,
         LATERAL (
             SELECT (get_byte(m.raw, off.entry_off) << 24)
                  | (get_byte(m.raw, off.entry_off + 1) << 16)
                  | (get_byte(m.raw, off.entry_off + 2) << 8)
                  | get_byte(m.raw, off.entry_off + 3) AS name_len
         ) len,
         LATERAL (
             SELECT convert_from(substring(m.raw FROM (off.entry_off + 5) FOR len.name_len), 'UTF8') AS prop_key
         ) k,
         LATERAL (
             SELECT gql.get_property_scalar(page.properties, k.prop_key) AS val
         ) u
) p ON TRUE
`

func decodeUnpackedScalar(
	schemaIdent, tableName string,
	entityID int64,
	propKey string,
	tag int,
	boolVal *bool,
	i64Val *int64,
	f64Bytes []byte,
	utf8Bytes []byte,
	exactText *string,
	exactScale *int32,
) (canonicalScalar, error) {
	var cs canonicalScalar
	cs.Tag = tag
	switch tag {
	case 0:
	case 17:
		if boolVal != nil {
			cs.Bool = *boolVal
		}
	case 18:
		if i64Val != nil {
			cs.Int64 = *i64Val
		}
	case 19:
		if len(f64Bytes) == 8 {
			cs.FloatBits = binary.BigEndian.Uint64(f64Bytes)
		}
	case 20:
		cs.UTF8Bytes = append([]byte(nil), utf8Bytes...)
	case 21:
		if exactText != nil {
			cs.ExactText = *exactText
		}
		if exactScale != nil {
			cs.ExactScale = *exactScale
		}
	default:
		return canonicalScalar{}, fmt.Errorf("unexpected property scalar tag %d on %s.%s id=%d key=%q", tag, schemaIdent, tableName, entityID, propKey)
	}
	return cs, nil
}

func streamTargetNodes(
	ctx context.Context,
	pool *pgxpool.Pool,
	schemaIdent string,
	jobID string,
	dstNodeHasher *diskMultisetDigest,
	tier1 *Tier1Result,
	sampledSourceNodes map[string]sampledNode,
	sampledTargetNodes map[string]sampledTargetNode,
) (int64, error) {
	query := fmt.Sprintf(`
WITH page AS (
    SELECT n.id::bigint AS dst_id,
           m.src_namespace,
           m.src_key,
           COALESCE(n.labels, ARRAY[]::text[]) AS labels,
           n.properties
    FROM %s.nodes n
    JOIN pgt_meta.id_map m ON m.job_id = $1::uuid AND m.dst_node_id = n.id::bigint
    WHERE n.id::bigint > $2
    ORDER BY n.id::bigint ASC
    LIMIT %d
)
SELECT
    page.dst_id,
    page.src_namespace,
    page.src_key,
    page.labels,
    p.prop_key,
    p.tag,
    p.bool_val,
    p.i64_val,
    p.f64_bytes,
    p.utf8_bytes,
    p.exact_text,
    p.exact_scale
FROM page
%s
ORDER BY page.dst_id ASC, p.prop_key COLLATE "C" ASC
`, schemaIdent, targetPageSize, lateralUnpackPropsSQL)

	var lastDstID int64
	var totalNodes int64

	for {
		rows, err := pool.Query(ctx, query, jobID, lastDstID)
		if err != nil {
			return totalNodes, fmt.Errorf("stream target nodes from %s.nodes: %w", schemaIdent, err)
		}

		var pageNodes int64
		var hasCur bool
		var curDstID int64
		var curSrcKey []byte
		var curLabels []string
		var curProps map[string]canonicalScalar

		flushNode := func() {
			if !hasCur {
				return
			}
			pageNodes++
			totalNodes++
			lastDstID = curDstID
			tier1.TargetNodeProps += int64(len(curProps))
			tier1.TargetNodeLabelsHist[formatLabelsHistKey(curLabels)]++
			dstNodeHasher.Add(canonicalNodeSignature(curSrcKey, curLabels, curProps))
			kStr := string(curSrcKey)
			if _, ok := sampledSourceNodes[kStr]; ok {
				sampledTargetNodes[kStr] = sampledTargetNode{
					Labels:     curLabels,
					Properties: curProps,
				}
			}
		}

		for rows.Next() {
			var dstID int64
			var srcNS int16
			var srcKey []byte
			var labels []string
			var propKey *string
			var tag *int
			var boolVal *bool
			var i64Val *int64
			var f64Bytes []byte
			var utf8Bytes []byte
			var exactText *string
			var exactScale *int32

			if err := rows.Scan(
				&dstID,
				&srcNS,
				&srcKey,
				&labels,
				&propKey,
				&tag,
				&boolVal,
				&i64Val,
				&f64Bytes,
				&utf8Bytes,
				&exactText,
				&exactScale,
			); err != nil {
				rows.Close()
				return totalNodes, fmt.Errorf("scan streamed target node from %s.nodes: %w", schemaIdent, err)
			}

			if !hasCur || dstID != curDstID {
				flushNode()
				hasCur = true
				curDstID = dstID
				curSrcKey = append([]byte(nil), srcKey...)
				if labels == nil {
					curLabels = []string{}
				} else {
					curLabels = append([]string(nil), labels...)
				}
				curProps = make(map[string]canonicalScalar)
			}

			if propKey != nil && tag != nil {
				cs, err := decodeUnpackedScalar(
					schemaIdent,
					"nodes",
					dstID,
					*propKey,
					*tag,
					boolVal,
					i64Val,
					f64Bytes,
					utf8Bytes,
					exactText,
					exactScale,
				)
				if err != nil {
					rows.Close()
					return totalNodes, err
				}
				curProps[*propKey] = cs
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return totalNodes, fmt.Errorf("iterate streamed target nodes from %s.nodes: %w", schemaIdent, err)
		}
		rows.Close()
		flushNode()

		if pageNodes < targetPageSize {
			break
		}
	}

	return totalNodes, nil
}

func streamTargetEdges(
	ctx context.Context,
	pool *pgxpool.Pool,
	schemaIdent string,
	jobID string,
	dstEdgeHasher *diskMultisetDigest,
	tier1 *Tier1Result,
	degreeSampleIDs map[string]int64,
	dstSampleDegrees map[string]int64,
	sampledEdgeLookup map[sampledEdgeKey]bool,
	sampledTargetEdgeCandidates map[sampledEdgeKey][]map[string]canonicalScalar,
) (int64, error) {
	query := fmt.Sprintf(`
WITH page AS (
    SELECT e.id::bigint AS dst_id,
           e.source::bigint AS src_dst_id,
           e.target::bigint AS tgt_dst_id,
           ms.src_namespace AS from_ns,
           ms.src_key AS from_key,
           mt.src_namespace AS to_ns,
           mt.src_key AS to_key,
           e.label,
           e.directed,
           e.properties
    FROM %s.edges e
    JOIN pgt_meta.id_map ms ON ms.job_id = $1::uuid AND ms.dst_node_id = e.source::bigint
    JOIN pgt_meta.id_map mt ON mt.job_id = $1::uuid AND mt.dst_node_id = e.target::bigint
    WHERE e.id::bigint > $2
    ORDER BY e.id::bigint ASC
    LIMIT %d
)
SELECT
    page.dst_id,
    page.src_dst_id,
    page.tgt_dst_id,
    page.from_ns,
    page.from_key,
    page.to_ns,
    page.to_key,
    page.label,
    page.directed,
    p.prop_key,
    p.tag,
    p.bool_val,
    p.i64_val,
    p.f64_bytes,
    p.utf8_bytes,
    p.exact_text,
    p.exact_scale
FROM page
%s
ORDER BY page.dst_id ASC, p.prop_key COLLATE "C" ASC
`, schemaIdent, targetPageSize, lateralUnpackPropsSQL)

	var lastDstID int64
	var totalEdges int64

	for {
		rows, err := pool.Query(ctx, query, jobID, lastDstID)
		if err != nil {
			return totalEdges, fmt.Errorf("stream target edges from %s.edges: %w", schemaIdent, err)
		}

		var pageEdges int64
		var hasCur bool
		var curDstID int64
		var curFromKey []byte
		var curToKey []byte
		var curLabel string
		var curDirected bool
		var curProps map[string]canonicalScalar

		flushEdge := func() {
			if !hasCur {
				return
			}
			pageEdges++
			totalEdges++
			lastDstID = curDstID
			tier1.TargetEdgeProps += int64(len(curProps))
			tier1.TargetEdgeLabelsHist[curLabel]++
			dstEdgeHasher.Add(canonicalEdgeSignature(curFromKey, curToKey, curLabel, curDirected, curProps))

			fromStr := string(curFromKey)
			toStr := string(curToKey)
			if _, ok := degreeSampleIDs[fromStr]; ok {
				dstSampleDegrees[fromStr]++
			}
			if _, ok := degreeSampleIDs[toStr]; ok {
				dstSampleDegrees[toStr]++
			}

			ek := sampledEdgeKey{
				FromKeyStr: fromStr,
				ToKeyStr:   toStr,
				Label:      curLabel,
				Directed:   curDirected,
			}
			if sampledEdgeLookup[ek] {
				sampledTargetEdgeCandidates[ek] = append(sampledTargetEdgeCandidates[ek], curProps)
			}
		}

		for rows.Next() {
			var dstID, srcDstID, tgtDstID int64
			var fromNS, toNS int16
			var fromKey, toKey []byte
			var label string
			var directed bool
			var propKey *string
			var tag *int
			var boolVal *bool
			var i64Val *int64
			var f64Bytes []byte
			var utf8Bytes []byte
			var exactText *string
			var exactScale *int32

			if err := rows.Scan(
				&dstID,
				&srcDstID,
				&tgtDstID,
				&fromNS,
				&fromKey,
				&toNS,
				&toKey,
				&label,
				&directed,
				&propKey,
				&tag,
				&boolVal,
				&i64Val,
				&f64Bytes,
				&utf8Bytes,
				&exactText,
				&exactScale,
			); err != nil {
				rows.Close()
				return totalEdges, fmt.Errorf("scan streamed target edge from %s.edges: %w", schemaIdent, err)
			}

			if !hasCur || dstID != curDstID {
				flushEdge()
				hasCur = true
				curDstID = dstID
				curFromKey = append([]byte(nil), fromKey...)
				curToKey = append([]byte(nil), toKey...)
				curLabel = label
				curDirected = directed
				curProps = make(map[string]canonicalScalar)
			}

			if propKey != nil && tag != nil {
				cs, err := decodeUnpackedScalar(
					schemaIdent,
					"edges",
					dstID,
					*propKey,
					*tag,
					boolVal,
					i64Val,
					f64Bytes,
					utf8Bytes,
					exactText,
					exactScale,
				)
				if err != nil {
					rows.Close()
					return totalEdges, err
				}
				curProps[*propKey] = cs
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return totalEdges, fmt.Errorf("iterate streamed target edges from %s.edges: %w", schemaIdent, err)
		}
		rows.Close()
		flushEdge()

		if pageEdges < targetPageSize {
			break
		}
	}

	return totalEdges, nil
}

func formatLabelsHistKey(labels []string) string {
	if len(labels) == 0 {
		return "<none>"
	}
	return strings.Join(labels, ":")
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalCanonicalProps(a, b map[string]canonicalScalar) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !va.Equal(vb) {
			return false
		}
	}
	return true
}

func equalHistograms(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		if b[k] != va {
			return false
		}
	}
	return true
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
