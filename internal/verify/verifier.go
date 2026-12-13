package verify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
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
)

type Tier1Result struct {
	Passed               bool             `json:"passed"`
	SourceNodes          int64            `json:"sourceNodes"`
	TargetNodes          int64            `json:"targetNodes"`
	MappedNodes          int64            `json:"mappedNodes"`
	SourceEdges          int64            `json:"sourceEdges"`
	TargetEdges          int64            `json:"targetEdges"`
	UncompactedDeltaRows int64            `json:"uncompactedDeltaRows"`
	SourceNodeLabelsHist map[string]int64 `json:"sourceNodeLabelsHist"`
	TargetNodeLabelsHist map[string]int64 `json:"targetNodeLabelsHist"`
	SourceEdgeLabelsHist map[string]int64 `json:"sourceEdgeLabelsHist"`
	TargetEdgeLabelsHist map[string]int64 `json:"targetEdgeLabelsHist"`
	DegreeMismatches     int64            `json:"degreeMismatches"`
}

type Tier2Result struct {
	Passed             bool   `json:"passed"`
	SourceNodeDigest   string `json:"sourceNodeDigest"`
	TargetNodeDigest   string `json:"targetNodeDigest"`
	SourceEdgeDigest   string `json:"sourceEdgeDigest"`
	TargetEdgeDigest   string `json:"targetEdgeDigest"`
	NodeMismatches     int64  `json:"nodeMismatches"`
	EdgeMismatches     int64  `json:"edgeMismatches"`
}

type Tier3Result struct {
	Passed       bool  `json:"passed"`
	GQLNodeCount int64 `json:"gqlNodeCount"`
	GQLEdgeCount int64 `json:"gqlEdgeCount"`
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
	Mismatches    []string      `json:"mismatches,omitempty"`
	Duration      time.Duration `json:"duration"`
}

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
	sorted := make([]string, len(sigs))
	copy(sorted, sigs)
	sort.Strings(sorted)
	h := sha256.New()
	var count [8]byte
	binary.BigEndian.PutUint64(count[:], uint64(len(sorted)))
	h.Write(count[:])
	for _, s := range sorted {
		h.Write([]byte(s))
	}
	return hex.EncodeToString(h.Sum(nil))
}

type sourceNodeEntry struct {
	Key        model.Key
	Labels     []string
	Properties map[string]canonicalScalar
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

	// Read all source nodes from reader (nil cursor).
	nodeIter, err := reader.OpenNodes(ctx, nil)
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("open source nodes for verification: %w", err)
	}
	defer func() {
		_ = nodeIter.Close()
	}()

	srcNodes := make(map[string]sourceNodeEntry)
	srcOutDeg := make(map[string]int64)
	srcInDeg := make(map[string]int64)
	var srcNodeSigs []string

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
		kStr := string(kb)
		if _, exists := srcNodes[kStr]; exists {
			addMismatch("duplicate source node key %s", n.Key)
			res.Tier2.NodeMismatches++
		}
		cProps := make(map[string]canonicalScalar, len(n.Properties))
		for pk, pv := range n.Properties {
			cProps[pk] = canonicalScalarFromSource(pv)
		}
		srcNodes[kStr] = sourceNodeEntry{
			Key:        n.Key,
			Labels:     normLabels,
			Properties: cProps,
		}
		res.Tier1.SourceNodes++
		res.Tier1.SourceNodeLabelsHist[formatLabelsHistKey(normLabels)]++
		srcNodeSigs = append(srcNodeSigs, canonicalNodeSignature(kb, normLabels, cProps))
	}

	// Read all source edges from reader (nil cursor).
	edgeIter, err := reader.OpenEdges(ctx, nil)
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("open source edges for verification: %w", err)
	}
	defer func() {
		_ = edgeIter.Close()
	}()

	srcEdgeCounts := make(map[string]int64)
	var srcEdgeSigs []string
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
		if _, ok := srcNodes[fromStr]; !ok {
			addMismatch("source edge %s references missing source node %s", e.Key, e.FromKey)
			res.Tier2.EdgeMismatches++
		}
		if _, ok := srcNodes[toStr]; !ok {
			addMismatch("source edge %s references missing target node %s", e.Key, e.ToKey)
			res.Tier2.EdgeMismatches++
		}
		srcOutDeg[fromStr]++
		srcInDeg[toStr]++
		res.Tier1.SourceEdges++
		if e.Directed {
			srcDirectedEdges++
		}
		res.Tier1.SourceEdgeLabelsHist[e.Label]++
		cProps := make(map[string]canonicalScalar, len(e.Properties))
		for pk, pv := range e.Properties {
			cProps[pk] = canonicalScalarFromSource(pv)
		}
		sig := canonicalEdgeSignature(fromBytes, toBytes, e.Label, e.Directed, cProps)
		srcEdgeCounts[sig]++
		srcEdgeSigs = append(srcEdgeSigs, sig)
	}

	// Load pgt_meta.id_map for this job.
	dstToSrcKey := make(map[int64][]byte, len(srcNodes))
	srcKeyToDst := make(map[string]int64, len(srcNodes))
	idMapRows, err := pool.Query(ctx, `SELECT src_key, dst_node_id FROM pgt_meta.id_map WHERE job_id = $1::uuid`, job.JobID)
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("query pgt_meta.id_map: %w", err)
	}
	for idMapRows.Next() {
		var srcKey []byte
		var dstID int64
		if err := idMapRows.Scan(&srcKey, &dstID); err != nil {
			idMapRows.Close()
			res.Duration = time.Since(start)
			return res, fmt.Errorf("scan pgt_meta.id_map: %w", err)
		}
		keyCopy := append([]byte(nil), srcKey...)
		dstToSrcKey[dstID] = keyCopy
		srcKeyToDst[string(keyCopy)] = dstID
		res.Tier1.MappedNodes++
	}
	if err := idMapRows.Err(); err != nil {
		idMapRows.Close()
		res.Duration = time.Since(start)
		return res, fmt.Errorf("iterate pgt_meta.id_map: %w", err)
	}
	idMapRows.Close()

	// Unpack all target node properties via tag-byte SQL query.
	targetNodeProps, err := queryTargetEntityProperties(ctx, pool, schemaIdent, "nodes")
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}

	// Read target <storage_schema>.nodes and compare with sourceNodes.
	nodeRows, err := pool.Query(ctx, fmt.Sprintf(`SELECT id::bigint, labels FROM %s.nodes ORDER BY id::bigint`, schemaIdent))
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("query %s.nodes: %w", job.StorageSchema, err)
	}
	seenTargetSrcKeys := make(map[string]bool, len(srcNodes))
	var dstNodeSigs []string

	for nodeRows.Next() {
		var dstID int64
		var labels []string
		if err := nodeRows.Scan(&dstID, &labels); err != nil {
			nodeRows.Close()
			res.Duration = time.Since(start)
			return res, fmt.Errorf("scan %s.nodes: %w", job.StorageSchema, err)
		}
		if labels == nil {
			labels = []string{}
		}
		res.Tier1.TargetNodes++
		res.Tier1.TargetNodeLabelsHist[formatLabelsHistKey(labels)]++

		tProps := targetNodeProps[dstID]
		srcKeyBytes, mapped := dstToSrcKey[dstID]
		if !mapped {
			addMismatch("target node id=%d is missing from pgt_meta.id_map", dstID)
			res.Tier2.NodeMismatches++
			continue
		}
		kStr := string(srcKeyBytes)
		seenTargetSrcKeys[kStr] = true
		dstNodeSigs = append(dstNodeSigs, canonicalNodeSignature(srcKeyBytes, labels, tProps))

		srcEntry, exists := srcNodes[kStr]
		if !exists {
			decKey, _ := model.DecodeKey(srcKeyBytes)
			addMismatch("target node id=%d mapped to unknown source key %s", dstID, decKey)
			res.Tier2.NodeMismatches++
			continue
		}
		if !equalStringSlices(srcEntry.Labels, labels) {
			addMismatch("node %s labels mismatch: source=%v target=%v", srcEntry.Key, srcEntry.Labels, labels)
			res.Tier2.NodeMismatches++
		}
		if !equalCanonicalProps(srcEntry.Properties, tProps) {
			addMismatch("node %s property map mismatch", srcEntry.Key)
			res.Tier2.NodeMismatches++
		}
	}
	if err := nodeRows.Err(); err != nil {
		nodeRows.Close()
		res.Duration = time.Since(start)
		return res, fmt.Errorf("iterate %s.nodes: %w", job.StorageSchema, err)
	}
	nodeRows.Close()

	for kStr, srcEntry := range srcNodes {
		if !seenTargetSrcKeys[kStr] {
			addMismatch("source node %s is missing in target nodes", srcEntry.Key)
			res.Tier2.NodeMismatches++
		}
	}

	// Unpack all target edge properties via tag-byte SQL query.
	targetEdgeProps, err := queryTargetEntityProperties(ctx, pool, schemaIdent, "edges")
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}

	// Read target <storage_schema>.edges and compare with source edges & degrees.
	edgeRows, err := pool.Query(
		ctx,
		fmt.Sprintf(`SELECT id::bigint, source::bigint, target::bigint, label, directed FROM %s.edges ORDER BY id::bigint`, schemaIdent),
	)
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("query %s.edges: %w", job.StorageSchema, err)
	}
	dstOutDeg := make(map[string]int64, len(srcNodes))
	dstInDeg := make(map[string]int64, len(srcNodes))
	dstEdgeCounts := make(map[string]int64)
	var dstEdgeSigs []string

	for edgeRows.Next() {
		var edgeID, srcNodeID, dstNodeID int64
		var label string
		var directed bool
		if err := edgeRows.Scan(&edgeID, &srcNodeID, &dstNodeID, &label, &directed); err != nil {
			edgeRows.Close()
			res.Duration = time.Since(start)
			return res, fmt.Errorf("scan %s.edges: %w", job.StorageSchema, err)
		}
		res.Tier1.TargetEdges++
		res.Tier1.TargetEdgeLabelsHist[label]++

		fromKeyBytes, okFrom := dstToSrcKey[srcNodeID]
		toKeyBytes, okTo := dstToSrcKey[dstNodeID]
		if !okFrom || !okTo {
			addMismatch("target edge id=%d has unmapped endpoint (source=%d mapped=%v, target=%d mapped=%v)", edgeID, srcNodeID, okFrom, dstNodeID, okTo)
			res.Tier2.EdgeMismatches++
			continue
		}
		dstOutDeg[string(fromKeyBytes)]++
		dstInDeg[string(toKeyBytes)]++

		tProps := targetEdgeProps[edgeID]
		sig := canonicalEdgeSignature(fromKeyBytes, toKeyBytes, label, directed, tProps)
		dstEdgeCounts[sig]++
		dstEdgeSigs = append(dstEdgeSigs, sig)
	}
	if err := edgeRows.Err(); err != nil {
		edgeRows.Close()
		res.Duration = time.Since(start)
		return res, fmt.Errorf("iterate %s.edges: %w", job.StorageSchema, err)
	}
	edgeRows.Close()

	// Check degree distributions per mapped node.
	for kStr, srcEntry := range srcNodes {
		if srcOutDeg[kStr] != dstOutDeg[kStr] || srcInDeg[kStr] != dstInDeg[kStr] {
			res.Tier1.DegreeMismatches++
			addMismatch(
				"node %s degree mismatch: source(out=%d, in=%d) != target(out=%d, in=%d)",
				srcEntry.Key,
				srcOutDeg[kStr],
				srcInDeg[kStr],
				dstOutDeg[kStr],
				dstInDeg[kStr],
			)
		}
	}

	// Check edge multiset equivalence.
	for sig, srcCount := range srcEdgeCounts {
		dstCount := dstEdgeCounts[sig]
		if srcCount != dstCount {
			diff := absInt64(srcCount - dstCount)
			res.Tier2.EdgeMismatches += diff
			addMismatch("edge multiset signature %s count mismatch: source=%d target=%d", sig[:16], srcCount, dstCount)
		}
	}
	for sig, dstCount := range dstEdgeCounts {
		if _, exists := srcEdgeCounts[sig]; !exists {
			res.Tier2.EdgeMismatches += dstCount
			addMismatch("unexpected target edge multiset signature %s count=%d", sig[:16], dstCount)
		}
	}

	res.Tier2.SourceNodeDigest = computeMultisetDigest(srcNodeSigs)
	res.Tier2.TargetNodeDigest = computeMultisetDigest(dstNodeSigs)
	res.Tier2.SourceEdgeDigest = computeMultisetDigest(srcEdgeSigs)
	res.Tier2.TargetEdgeDigest = computeMultisetDigest(dstEdgeSigs)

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

	// Tier 3: Execute GQL pattern queries via gql.query against shadowGraph.
	gqlGraph := job.ShadowGraph
	if gqlGraph == "" {
		gqlGraph = job.TargetGraph
	}
	const gqlNodesSQL = `SELECT count(*) FROM gql.query($1, 'MATCH (n) RETURN n', '{}'::jsonb, 1000000, 60000) AS q(n gql.typed_node_value)`
	if err := pool.QueryRow(ctx, gqlNodesSQL, gqlGraph).Scan(&res.Tier3.GQLNodeCount); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("tier3 gql.query node count on %q: %w", gqlGraph, err)
	}
	const gqlEdgesSQL = `SELECT count(*) FROM gql.query($1, 'MATCH ()-[e]->() RETURN e', '{}'::jsonb, 1000000, 60000) AS q(e gql.typed_edge_value)`
	if err := pool.QueryRow(ctx, gqlEdgesSQL, gqlGraph).Scan(&res.Tier3.GQLEdgeCount); err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("tier3 gql.query edge count on %q: %w", gqlGraph, err)
	}
	if res.Tier3.GQLNodeCount != res.Tier1.TargetNodes {
		addMismatch("tier3 GQL node count %d != target node count %d", res.Tier3.GQLNodeCount, res.Tier1.TargetNodes)
	}
	if res.Tier3.GQLEdgeCount != srcDirectedEdges {
		addMismatch("tier3 GQL directed edge count %d != expected directed edge count %d", res.Tier3.GQLEdgeCount, srcDirectedEdges)
	}
	res.Tier3.Passed = res.Tier3.GQLNodeCount == res.Tier1.TargetNodes &&
		res.Tier3.GQLEdgeCount == srcDirectedEdges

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

// queryTargetEntityProperties unpacks all properties of <schema>.<table> (nodes or edges) in SQL
// using get_byte(gql.property_scalar_send(u.val), 0), gql.unpack_property_scalar, and gql.unpack_numeric_scalar.
func queryTargetEntityProperties(ctx context.Context, pool *pgxpool.Pool, schemaIdent string, tableName string) (map[int64]map[string]canonicalScalar, error) {
	query := fmt.Sprintf(`
SELECT
    t.id::bigint AS entity_id,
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
FROM %s.%s t
CROSS JOIN LATERAL (SELECT gql.property_map_send(t.properties) AS raw) m
CROSS JOIN LATERAL generate_series(0, gql._property_map_cardinality(t.properties) - 1) AS gs(idx)
CROSS JOIN LATERAL (
    SELECT (get_byte(m.raw, 5 + gs.idx * 4) << 24)
         | (get_byte(m.raw, 6 + gs.idx * 4) << 16)
         | (get_byte(m.raw, 7 + gs.idx * 4) << 8)
         | get_byte(m.raw, 8 + gs.idx * 4) AS entry_off
) off
CROSS JOIN LATERAL (
    SELECT (get_byte(m.raw, off.entry_off) << 24)
         | (get_byte(m.raw, off.entry_off + 1) << 16)
         | (get_byte(m.raw, off.entry_off + 2) << 8)
         | get_byte(m.raw, off.entry_off + 3) AS name_len
) len
CROSS JOIN LATERAL (
    SELECT convert_from(substring(m.raw FROM (off.entry_off + 5) FOR len.name_len), 'UTF8') AS prop_key
) k
CROSS JOIN LATERAL (
    SELECT gql.get_property_scalar(t.properties, k.prop_key) AS val
) u
ORDER BY t.id::bigint, k.prop_key COLLATE "C"
`, schemaIdent, tableName)

	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("unpack properties from %s.%s: %w", schemaIdent, tableName, err)
	}
	defer rows.Close()

	out := make(map[int64]map[string]canonicalScalar)
	for rows.Next() {
		var entityID int64
		var propKey string
		var tag int
		var boolVal *bool
		var i64Val *int64
		var f64Bytes []byte
		var utf8Bytes []byte
		var exactText *string
		var exactScale *int32

		if err := rows.Scan(
			&entityID,
			&propKey,
			&tag,
			&boolVal,
			&i64Val,
			&f64Bytes,
			&utf8Bytes,
			&exactText,
			&exactScale,
		); err != nil {
			return nil, fmt.Errorf("scan unpacked property from %s.%s: %w", schemaIdent, tableName, err)
		}

		m := out[entityID]
		if m == nil {
			m = make(map[string]canonicalScalar)
			out[entityID] = m
		}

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
			return nil, fmt.Errorf("unexpected property scalar tag %d on %s.%s id=%d key=%q", tag, schemaIdent, tableName, entityID, propKey)
		}
		m[propKey] = cs
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate unpacked properties from %s.%s: %w", schemaIdent, tableName, err)
	}
	return out, nil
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
