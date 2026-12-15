package verify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
	"github.com/rioriost/pggql-tools/internal/target/pggql"
	"golang.org/x/sync/errgroup"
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
	mu      sync.Mutex
	dir     string
	buffers [256][]byte
	touched [256]bool
	err     error
}

type digestWorkerBuf struct {
	sigBuf  bytes.Buffer
	keys    []string
	buckets [256][]byte
}

func (w *digestWorkerBuf) writeProps(props map[string]canonicalScalar) {
	w.keys = w.keys[:0]
	for k := range props {
		w.keys = append(w.keys, k)
	}
	sort.Strings(w.keys)
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], uint32(len(w.keys)))
	w.sigBuf.Write(count[:])
	for _, k := range w.keys {
		var kl [2]byte
		binary.BigEndian.PutUint16(kl[:], uint16(len(k)))
		w.sigBuf.Write(kl[:])
		w.sigBuf.WriteString(k)
		props[k].WriteDigest(&w.sigBuf)
	}
}

func (w *digestWorkerBuf) finishIntoBucket(d *diskMultisetDigest) error {
	sum1 := sha256.Sum256(w.sigBuf.Bytes())
	var hex64 [64]byte
	hex.Encode(hex64[:], sum1[:])
	sum2 := sha256.Sum256(hex64[:])
	b := int(sum2[0])
	w.buckets[b] = append(w.buckets[b], sum2[:]...)
	if len(w.buckets[b]) >= 32*1024 {
		if err := d.AddBucketChunk(b, w.buckets[b]); err != nil {
			return err
		}
		w.buckets[b] = w.buckets[b][:0]
	}
	return nil
}

func (w *digestWorkerBuf) addNode(srcKeyBytes []byte, labels []string, props map[string]canonicalScalar, d *diskMultisetDigest) error {
	w.sigBuf.Reset()
	var kl [4]byte
	binary.BigEndian.PutUint32(kl[:], uint32(len(srcKeyBytes)))
	w.sigBuf.Write(kl[:])
	w.sigBuf.Write(srcKeyBytes)
	var lc [2]byte
	binary.BigEndian.PutUint16(lc[:], uint16(len(labels)))
	w.sigBuf.Write(lc[:])
	for _, l := range labels {
		var ll [2]byte
		binary.BigEndian.PutUint16(ll[:], uint16(len(l)))
		w.sigBuf.Write(ll[:])
		w.sigBuf.WriteString(l)
	}
	w.writeProps(props)
	return w.finishIntoBucket(d)
}

func (w *digestWorkerBuf) addEdge(fromKeyBytes, toKeyBytes []byte, label string, directed bool, props map[string]canonicalScalar, d *diskMultisetDigest) error {
	w.sigBuf.Reset()
	for _, kb := range [2][]byte{fromKeyBytes, toKeyBytes} {
		var kl [4]byte
		binary.BigEndian.PutUint32(kl[:], uint32(len(kb)))
		w.sigBuf.Write(kl[:])
		w.sigBuf.Write(kb)
	}
	var ll [2]byte
	binary.BigEndian.PutUint16(ll[:], uint16(len(label)))
	w.sigBuf.Write(ll[:])
	w.sigBuf.WriteString(label)
	if directed {
		w.sigBuf.WriteByte(1)
	} else {
		w.sigBuf.WriteByte(0)
	}
	w.writeProps(props)
	return w.finishIntoBucket(d)
}

func (w *digestWorkerBuf) flushAll(d *diskMultisetDigest) error {
	for b := 0; b < 256; b++ {
		if len(w.buckets[b]) == 0 {
			continue
		}
		if err := d.AddBucketChunk(b, w.buckets[b]); err != nil {
			return err
		}
		w.buckets[b] = w.buckets[b][:0]
	}
	return nil
}

func verifyTempBaseDir() string {
	if custom := strings.TrimSpace(os.Getenv("PGGQL_TEMP_DIR")); custom != "" {
		if err := os.MkdirAll(custom, 0o777); err == nil {
			return custom
		}
	}
	if st, err := os.Stat("/data"); err == nil && st.IsDir() {
		if err := os.MkdirAll("/data/tmp", 0o777); err == nil {
			return "/data/tmp"
		}
	}
	return ""
}

func newDiskMultisetDigest() (*diskMultisetDigest, error) {
	dir, err := os.MkdirTemp(verifyTempBaseDir(), "pggql-verify-*")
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

func (d *diskMultisetDigest) AddBucketChunk(b int, chunk []byte) error {
	if len(chunk) == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.buffers[b] = append(d.buffers[b], chunk...)
	if len(d.buffers[b]) >= bucketFlushCap {
		if err := d.flushBucket(b); err != nil {
			d.err = err
			return err
		}
	}
	return nil
}

func (d *diskMultisetDigest) Add(sig string) {
	d.mu.Lock()
	defer d.mu.Unlock()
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
	d.mu.Lock()
	defer d.mu.Unlock()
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

	type sortedBucketResult struct {
		chunks [][]byte
		err    error
	}
	const sortWindow = 8
	for base := 0; base < 256; base += sortWindow {
		limit := sortWindow
		if base+limit > 256 {
			limit = 256 - base
		}
		results := make([]sortedBucketResult, limit)
		var wg sync.WaitGroup
		for off := 0; off < limit; off++ {
			b := base + off
			if !d.touched[b] {
				continue
			}
			wg.Add(1)
			go func(slot, bucketIdx int) {
				defer wg.Done()
				path := d.bucketPath(bucketIdx)
				raw, err := os.ReadFile(path)
				if err != nil {
					results[slot] = sortedBucketResult{err: fmt.Errorf("read digest bucket %02x: %w", bucketIdx, err)}
					return
				}
				_ = os.Remove(path)
				if len(raw)%sha256.Size != 0 {
					results[slot] = sortedBucketResult{err: fmt.Errorf("corrupt digest bucket %02x size %d", bucketIdx, len(raw))}
					return
				}
				n := len(raw) / sha256.Size
				chunks := make([][]byte, n)
				for i := 0; i < n; i++ {
					chunks[i] = raw[i*sha256.Size : (i+1)*sha256.Size]
				}
				sort.Slice(chunks, func(i, j int) bool {
					return bytes.Compare(chunks[i], chunks[j]) < 0
				})
				results[slot] = sortedBucketResult{chunks: chunks}
			}(off, b)
		}
		wg.Wait()
		for off := 0; off < limit; off++ {
			if results[off].err != nil {
				return "", results[off].err
			}
			for _, c := range results[off].chunks {
				hex.Encode(hexBuf[:64], c)
				master.Write(hexBuf[:])
			}
			results[off].chunks = nil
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
	Key        model.Key                  `json:"key"`
	KeyBytes   []byte                     `json:"key_bytes"`
	KeyStr     string                     `json:"-"`
	Labels     []string                   `json:"labels"`
	Properties map[string]canonicalScalar `json:"properties"`
}

type sampledTargetNode struct {
	Labels     []string
	Properties map[string]canonicalScalar
}

type sampledEdge struct {
	Key        model.Key                  `json:"key"`
	FromKey    model.Key                  `json:"from_key"`
	ToKey      model.Key                  `json:"to_key"`
	FromKeyStr string                     `json:"-"`
	ToKeyStr   string                     `json:"-"`
	Label      string                     `json:"label"`
	Directed   bool                       `json:"directed"`
	Properties map[string]canonicalScalar `json:"properties"`
}

type sampledEdgeKey struct {
	FromKeyStr string
	ToKeyStr   string
	Label      string
	Directed   bool
}

type sourceVerifySnapshot struct {
	SourceNodes          int64            `json:"source_nodes"`
	SourceEdges          int64            `json:"source_edges"`
	SourceNodeProps      int64            `json:"source_node_props"`
	SourceEdgeProps      int64            `json:"source_edge_props"`
	SourceDirectedEdges  int64            `json:"source_directed_edges"`
	SourceNodeLabelsHist map[string]int64 `json:"source_node_labels_hist"`
	SourceEdgeLabelsHist map[string]int64 `json:"source_edge_labels_hist"`
	SourceNodeDigest     string           `json:"source_node_digest"`
	SourceEdgeDigest     string           `json:"source_edge_digest"`
	SampledNodes         []sampledNode    `json:"sampled_nodes"`
	SampledNodeDegrees   []int64          `json:"sampled_node_degrees"`
	SampledEdges         []sampledEdge    `json:"sampled_edges"`
}

func computeSourceVerifySnapshot(ctx context.Context, reader source.Reader, deduplicateLabels bool) (*sourceVerifySnapshot, error) {
	srcNodeHasher, err := newDiskMultisetDigest()
	if err != nil {
		return nil, err
	}
	defer func() { _ = srcNodeHasher.Close() }()

	srcEdgeHasher, err := newDiskMultisetDigest()
	if err != nil {
		return nil, err
	}
	defer func() { _ = srcEdgeHasher.Close() }()

	snap := &sourceVerifySnapshot{
		SourceNodeLabelsHist: make(map[string]int64),
		SourceEdgeLabelsHist: make(map[string]int64),
		SampledNodes:         make([]sampledNode, 0, sampleSize),
		SampledEdges:         make([]sampledEdge, 0, sampleSize),
	}

	const (
		verifyWorkers   = 8
		verifyBatchSize = 2048
	)

	nodeIter, err := reader.OpenNodes(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("open source nodes for verification: %w", err)
	}
	defer func() { _ = nodeIter.Close() }()

	type nodeWorkerAcc struct {
		nodes      int64
		props      int64
		labelsHist map[string]int64
	}
	nodeAccs := make([]nodeWorkerAcc, verifyWorkers)
	nodeBatchCh := make(chan []model.NodeRecord, verifyWorkers*2)
	nodeGroup, nodeCtx := errgroup.WithContext(ctx)

	for wIdx := 0; wIdx < verifyWorkers; wIdx++ {
		wIdx := wIdx
		nodeAccs[wIdx].labelsHist = make(map[string]int64)
		nodeGroup.Go(func() error {
			var wBuf digestWorkerBuf
			acc := &nodeAccs[wIdx]
			for batch := range nodeBatchCh {
				for i := range batch {
					n := &batch[i]
					normLabels, err := model.NormalizeNodeLabels(n.Labels, deduplicateLabels)
					if err != nil {
						return fmt.Errorf("normalize source node %s labels: %w", n.Key, err)
					}
					if err := model.ValidateProperties(n.Properties); err != nil {
						return fmt.Errorf("validate source node %s properties: %w", n.Key, err)
					}
					kb := n.Key.CanonicalBytes()
					cProps := make(map[string]canonicalScalar, len(n.Properties))
					for pk, pv := range n.Properties {
						cProps[pk] = canonicalScalarFromSource(pv)
					}
					acc.nodes++
					acc.props += int64(len(cProps))
					acc.labelsHist[formatLabelsHistKey(normLabels)]++
					if err := wBuf.addNode(kb, normLabels, cProps, srcNodeHasher); err != nil {
						return err
					}
				}
			}
			return wBuf.flushAll(srcNodeHasher)
		})
	}

	nodeGroup.Go(func() error {
		defer close(nodeBatchCh)
		nodeRng := rand.New(rand.NewSource(1))
		batch := make([]model.NodeRecord, 0, verifyBatchSize)
		var streamIdx int64
		for {
			n, ok, err := nodeIter.Next(nodeCtx)
			if err != nil {
				return fmt.Errorf("read source node for verification: %w", err)
			}
			if !ok {
				break
			}
			idx := streamIdx
			streamIdx++
			sampleSlot := -1
			if idx < sampleSize {
				sampleSlot = int(idx)
			} else if j := nodeRng.Int63n(idx + 1); j < int64(sampleSize) {
				sampleSlot = int(j)
			}
			if sampleSlot >= 0 {
				normLabels, err := model.NormalizeNodeLabels(n.Labels, deduplicateLabels)
				if err != nil {
					return fmt.Errorf("normalize source node %s labels: %w", n.Key, err)
				}
				if err := model.ValidateProperties(n.Properties); err != nil {
					return fmt.Errorf("validate source node %s properties: %w", n.Key, err)
				}
				kb := n.Key.CanonicalBytes()
				cProps := make(map[string]canonicalScalar, len(n.Properties))
				for pk, pv := range n.Properties {
					cProps[pk] = canonicalScalarFromSource(pv)
				}
				sn := sampledNode{
					Key:        n.Key,
					KeyBytes:   kb,
					KeyStr:     string(kb),
					Labels:     normLabels,
					Properties: cProps,
				}
				if sampleSlot == len(snap.SampledNodes) {
					snap.SampledNodes = append(snap.SampledNodes, sn)
				} else {
					snap.SampledNodes[sampleSlot] = sn
				}
			}
			batch = append(batch, n)
			if len(batch) >= verifyBatchSize {
				select {
				case nodeBatchCh <- batch:
					batch = make([]model.NodeRecord, 0, verifyBatchSize)
				case <-nodeCtx.Done():
					return nodeCtx.Err()
				}
			}
		}
		if len(batch) > 0 {
			select {
			case nodeBatchCh <- batch:
			case <-nodeCtx.Done():
				return nodeCtx.Err()
			}
		}
		return nil
	})

	if err := nodeGroup.Wait(); err != nil {
		return nil, err
	}
	for wIdx := range nodeAccs {
		snap.SourceNodes += nodeAccs[wIdx].nodes
		snap.SourceNodeProps += nodeAccs[wIdx].props
		for k, v := range nodeAccs[wIdx].labelsHist {
			snap.SourceNodeLabelsHist[k] += v
		}
	}

	degreeSampleIDs := make(map[string]int64, len(snap.SampledNodes))
	for _, sn := range snap.SampledNodes {
		degreeSampleIDs[sn.KeyStr] = 0
	}

	edgeIter, err := reader.OpenEdges(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("open source edges for verification: %w", err)
	}
	defer func() { _ = edgeIter.Close() }()

	type edgeWorkerAcc struct {
		edges      int64
		directed   int64
		props      int64
		labelsHist map[string]int64
		degrees    map[string]int64
	}
	edgeAccs := make([]edgeWorkerAcc, verifyWorkers)
	edgeBatchCh := make(chan []model.EdgeRecord, verifyWorkers*2)
	edgeGroup, edgeCtx := errgroup.WithContext(ctx)

	for wIdx := 0; wIdx < verifyWorkers; wIdx++ {
		wIdx := wIdx
		edgeAccs[wIdx].labelsHist = make(map[string]int64)
		edgeAccs[wIdx].degrees = make(map[string]int64, len(degreeSampleIDs))
		edgeGroup.Go(func() error {
			var wBuf digestWorkerBuf
			acc := &edgeAccs[wIdx]
			for batch := range edgeBatchCh {
				for i := range batch {
					e := &batch[i]
					if err := model.ValidateIdentifier(e.Label); err != nil {
						return fmt.Errorf("validate source edge %s label: %w", e.Key, err)
					}
					if err := model.ValidateProperties(e.Properties); err != nil {
						return fmt.Errorf("validate source edge %s properties: %w", e.Key, err)
					}
					fromBytes := e.FromKey.CanonicalBytes()
					toBytes := e.ToKey.CanonicalBytes()
					if len(degreeSampleIDs) > 0 {
						if _, ok := degreeSampleIDs[string(fromBytes)]; ok {
							acc.degrees[string(fromBytes)]++
						}
						if _, ok := degreeSampleIDs[string(toBytes)]; ok {
							acc.degrees[string(toBytes)]++
						}
					}
					acc.edges++
					if e.Directed {
						acc.directed++
					}
					acc.labelsHist[e.Label]++
					cProps := make(map[string]canonicalScalar, len(e.Properties))
					for pk, pv := range e.Properties {
						cProps[pk] = canonicalScalarFromSource(pv)
					}
					acc.props += int64(len(cProps))
					if err := wBuf.addEdge(fromBytes, toBytes, e.Label, e.Directed, cProps, srcEdgeHasher); err != nil {
						return err
					}
				}
			}
			return wBuf.flushAll(srcEdgeHasher)
		})
	}

	edgeGroup.Go(func() error {
		defer close(edgeBatchCh)
		edgeRng := rand.New(rand.NewSource(2))
		batch := make([]model.EdgeRecord, 0, verifyBatchSize)
		var streamIdx int64
		for {
			e, ok, err := edgeIter.Next(edgeCtx)
			if err != nil {
				return fmt.Errorf("read source edge for verification: %w", err)
			}
			if !ok {
				break
			}
			idx := streamIdx
			streamIdx++
			sampleSlot := -1
			if idx < sampleSize {
				sampleSlot = int(idx)
			} else if j := edgeRng.Int63n(idx + 1); j < int64(sampleSize) {
				sampleSlot = int(j)
			}
			if sampleSlot >= 0 {
				if err := model.ValidateIdentifier(e.Label); err != nil {
					return fmt.Errorf("validate source edge %s label: %w", e.Key, err)
				}
				if err := model.ValidateProperties(e.Properties); err != nil {
					return fmt.Errorf("validate source edge %s properties: %w", e.Key, err)
				}
				fromStr := string(e.FromKey.CanonicalBytes())
				toStr := string(e.ToKey.CanonicalBytes())
				cProps := make(map[string]canonicalScalar, len(e.Properties))
				for pk, pv := range e.Properties {
					cProps[pk] = canonicalScalarFromSource(pv)
				}
				se := sampledEdge{
					Key:        e.Key,
					FromKey:    e.FromKey,
					ToKey:      e.ToKey,
					FromKeyStr: fromStr,
					ToKeyStr:   toStr,
					Label:      e.Label,
					Directed:   e.Directed,
					Properties: cProps,
				}
				if sampleSlot == len(snap.SampledEdges) {
					snap.SampledEdges = append(snap.SampledEdges, se)
				} else {
					snap.SampledEdges[sampleSlot] = se
				}
			}
			batch = append(batch, e)
			if len(batch) >= verifyBatchSize {
				select {
				case edgeBatchCh <- batch:
					batch = make([]model.EdgeRecord, 0, verifyBatchSize)
				case <-edgeCtx.Done():
					return edgeCtx.Err()
				}
			}
		}
		if len(batch) > 0 {
			select {
			case edgeBatchCh <- batch:
			case <-edgeCtx.Done():
				return edgeCtx.Err()
			}
		}
		return nil
	})

	if err := edgeGroup.Wait(); err != nil {
		return nil, err
	}
	for wIdx := range edgeAccs {
		snap.SourceEdges += edgeAccs[wIdx].edges
		snap.SourceDirectedEdges += edgeAccs[wIdx].directed
		snap.SourceEdgeProps += edgeAccs[wIdx].props
		for k, v := range edgeAccs[wIdx].labelsHist {
			snap.SourceEdgeLabelsHist[k] += v
		}
		for k, v := range edgeAccs[wIdx].degrees {
			degreeSampleIDs[k] += v
		}
	}

	snap.SampledNodeDegrees = make([]int64, len(snap.SampledNodes))
	for i, sn := range snap.SampledNodes {
		snap.SampledNodeDegrees[i] = degreeSampleIDs[sn.KeyStr]
	}

	snap.SourceNodeDigest, err = srcNodeHasher.Finalize()
	if err != nil {
		return nil, fmt.Errorf("finalize source node multiset digest: %w", err)
	}
	snap.SourceEdgeDigest, err = srcEdgeHasher.Finalize()
	if err != nil {
		return nil, fmt.Errorf("finalize source edge multiset digest: %w", err)
	}
	return snap, nil
}

func collectOrLoadSourceVerifySnapshot(ctx context.Context, reader source.Reader, cfg *config.JobConfig, deduplicateLabels bool) (*sourceVerifySnapshot, error) {
	if cfg == nil || cfg.Source.Consistency != "frozen" || strings.TrimSpace(cfg.Source.Snapshot) == "" {
		return computeSourceVerifySnapshot(ctx, reader, deduplicateLabels)
	}
	keyPayload := struct {
		Source  config.SourceConfig  `json:"source"`
		Mapping config.MappingConfig `json:"mapping"`
		DSN     string               `json:"dsn"`
		URI     string               `json:"uri"`
	}{
		Source:  cfg.Source,
		Mapping: cfg.Mapping,
		DSN:     os.Getenv(cfg.Source.DSNEnv),
		URI:     os.Getenv(cfg.Source.URIEnv),
	}
	rawKey, err := json.Marshal(keyPayload)
	if err != nil {
		return computeSourceVerifySnapshot(ctx, reader, deduplicateLabels)
	}
	sum := sha256.Sum256(rawKey)
	snapTmpDir := verifyTempBaseDir()
	if snapTmpDir == "" {
		snapTmpDir = os.TempDir()
	}
	basePath := filepath.Join(snapTmpDir, fmt.Sprintf("pggql-verify-source-v1-%x", sum[:16]))
	lockPath := basePath + ".lock"
	jsonPath := basePath + ".json"

	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return computeSourceVerifySnapshot(ctx, reader, deduplicateLabels)
	}
	defer func() { _ = lockFile.Close() }()

	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return computeSourceVerifySnapshot(ctx, reader, deduplicateLabels)
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	if cachedBytes, rErr := os.ReadFile(jsonPath); rErr == nil {
		var cached sourceVerifySnapshot
		if uErr := json.Unmarshal(cachedBytes, &cached); uErr == nil && cached.SourceNodes >= 10000 {
			for i := range cached.SampledNodes {
				cached.SampledNodes[i].KeyStr = string(cached.SampledNodes[i].KeyBytes)
			}
			for i := range cached.SampledEdges {
				cached.SampledEdges[i].FromKeyStr = string(cached.SampledEdges[i].FromKey.CanonicalBytes())
				cached.SampledEdges[i].ToKeyStr = string(cached.SampledEdges[i].ToKey.CanonicalBytes())
			}
			return &cached, nil
		}
	}

	snap, err := computeSourceVerifySnapshot(ctx, reader, deduplicateLabels)
	if err != nil {
		return nil, err
	}
	if snap.SourceNodes >= 10000 {
		if encoded, mErr := json.Marshal(snap); mErr == nil {
			tmpPath := fmt.Sprintf("%s.tmp.%d", jsonPath, os.Getpid())
			if wErr := os.WriteFile(tmpPath, encoded, 0o600); wErr == nil {
				_ = os.Rename(tmpPath, jsonPath)
			}
		}
	}
	return snap, nil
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

	dstNodeHasher, err := newDiskMultisetDigest()
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	defer func() { _ = dstNodeHasher.Close() }()

	dstEdgeHasher, err := newDiskMultisetDigest()
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}
	defer func() { _ = dstEdgeHasher.Close() }()

	srcSnap, err := collectOrLoadSourceVerifySnapshot(ctx, reader, cfg, deduplicateLabels)
	if err != nil {
		res.Duration = time.Since(start)
		return res, err
	}

	res.Tier1.SourceNodes = srcSnap.SourceNodes
	res.Tier1.SourceEdges = srcSnap.SourceEdges
	res.Tier1.SourceNodeProps = srcSnap.SourceNodeProps
	res.Tier1.SourceEdgeProps = srcSnap.SourceEdgeProps
	res.Tier1.SourceNodeLabelsHist = srcSnap.SourceNodeLabelsHist
	res.Tier1.SourceEdgeLabelsHist = srcSnap.SourceEdgeLabelsHist
	res.Tier2.SourceNodeDigest = srcSnap.SourceNodeDigest
	res.Tier2.SourceEdgeDigest = srcSnap.SourceEdgeDigest

	sampledNodes := srcSnap.SampledNodes
	sampledEdges := srcSnap.SampledEdges
	srcDirectedEdges := srcSnap.SourceDirectedEdges

	degreeSampleIDs := make(map[string]int64, len(sampledNodes))
	dstSampleDegrees := make(map[string]int64, len(sampledNodes))
	sampledSourceNodes := make(map[string]sampledNode, len(sampledNodes))
	for i, sn := range sampledNodes {
		deg := int64(0)
		if i < len(srcSnap.SampledNodeDegrees) {
			deg = srcSnap.SampledNodeDegrees[i]
		}
		degreeSampleIDs[sn.KeyStr] = deg
		dstSampleDegrees[sn.KeyStr] = 0
		sampledSourceNodes[sn.KeyStr] = sn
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

	// Stream target nodes joined with pgt_meta.id_map and build compact in-memory dst_node_id -> src_key lookup.
	sampledTargetNodes := make(map[string]sampledTargetNode, len(sampledNodes))
	nodeKeys := newDstNodeKeyTable(res.Tier1.TargetNodes)
	processedTargetNodes, err := streamTargetNodes(
		ctx,
		pool,
		schemaIdent,
		job.JobID,
		dstNodeHasher,
		&res.Tier1,
		sampledSourceNodes,
		sampledTargetNodes,
		nodeKeys,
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

	var edgeKeyLookup *dstNodeKeyTable
	if res.Tier1.MappedNodes == res.Tier1.TargetNodes && processedTargetNodes == res.Tier1.TargetNodes {
		edgeKeyLookup = nodeKeys
	}

	// Stream target edges (using in-memory dstNodeKeyTable when complete to eliminate 2x id_map SQL joins).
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
		edgeKeyLookup,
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

	res.Tier2.TargetNodeDigest, err = dstNodeHasher.Finalize()
	if err != nil {
		res.Duration = time.Since(start)
		return res, fmt.Errorf("finalize target node multiset digest: %w", err)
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
	const gqlNodesSQL = `SELECT COALESCE((SELECT cnt FROM gql.query($1, 'MATCH (n) RETURN COUNT(*) AS cnt GROUP BY ()', '{}'::jsonb, 10, 1000000) AS q(cnt bigint)), 0)`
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

	const gqlEdgesSQL = `SELECT COALESCE((SELECT cnt FROM gql.query($1, 'MATCH ()-[e]->() RETURN COUNT(*) AS cnt GROUP BY ()', '{}'::jsonb, 10, 1000000) AS q(cnt bigint)), 0)`
	if err := func() error {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if res.Tier1.TargetNodes >= 1_000_000 {
			if _, err := tx.Exec(ctx, `SET LOCAL work_mem = '8GB'; SET LOCAL enable_memoize = off`); err != nil {
				return err
			}
		}
		if err := tx.QueryRow(ctx, gqlEdgesSQL, gqlGraph).Scan(&res.Tier3.GQLEdgeCount); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}(); err != nil {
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
		gqlNodeSampleSQL := fmt.Sprintf(`
SELECT count(*) FROM (
	SELECT t.id::bigint AS gid FROM %s.nodes t LIMIT 100
) s
CROSS JOIN LATERAL gql.query(
	$1,
	format('MATCH (n) WHERE GRAPH_ID(n) = %%s RETURN n', s.gid),
	'{}'::jsonb, 10, 1000
) AS q(n gql.typed_node_value)`, schemaIdent)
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
		gqlEdgeSampleSQL := fmt.Sprintf(`
SELECT count(*) FROM (
	SELECT t.id::bigint AS gid FROM %s.edges t WHERE t.directed LIMIT 100
) s
CROSS JOIN LATERAL gql.query(
	$1,
	format('MATCH ()-[e]->() WHERE GRAPH_ID(e) = %%s RETURN e', s.gid),
	'{}'::jsonb, 10, 1000
) AS q(e gql.typed_edge_value)`, schemaIdent)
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

func unpackPropertyMapSendBytes(schemaIdent, tableName string, entityID int64, raw []byte) (map[string]canonicalScalar, error) {
	if len(raw) == 0 {
		return map[string]canonicalScalar{}, nil
	}
	if len(raw) < 5 {
		return nil, fmt.Errorf("corrupt property_map header on %s.%s id=%d (len=%d)", schemaIdent, tableName, entityID, len(raw))
	}
	count := int(binary.BigEndian.Uint32(raw[1:5]))
	if count == 0 {
		return map[string]canonicalScalar{}, nil
	}
	offsetsEnd := 5 + 4*count
	if len(raw) < offsetsEnd {
		return nil, fmt.Errorf("corrupt property_map offset table on %s.%s id=%d (count=%d len=%d)", schemaIdent, tableName, entityID, count, len(raw))
	}
	props := make(map[string]canonicalScalar, count)
	for i := 0; i < count; i++ {
		startOff := int(binary.BigEndian.Uint32(raw[5+4*i : 9+4*i]))
		endOff := len(raw)
		if i+1 < count {
			endOff = int(binary.BigEndian.Uint32(raw[5+4*(i+1) : 9+4*(i+1)]))
		}
		if startOff < offsetsEnd || endOff < startOff || endOff > len(raw) || endOff-startOff < 4 {
			return nil, fmt.Errorf("corrupt property_map entry[%d] bounds [%d:%d] on %s.%s id=%d", i, startOff, endOff, schemaIdent, tableName, entityID)
		}
		entry := raw[startOff:endOff]
		nameLen := int(binary.BigEndian.Uint32(entry[0:4]))
		if nameLen < 0 || 4+nameLen > len(entry) {
			return nil, fmt.Errorf("corrupt property_map entry[%d] nameLen=%d on %s.%s id=%d", i, nameLen, schemaIdent, tableName, entityID)
		}
		propKey := string(entry[4 : 4+nameLen])
		scalarBytes := entry[4+nameLen:]
		if len(scalarBytes) == 0 || scalarBytes[0] == 0 {
			props[propKey] = canonicalScalar{Tag: 0}
			continue
		}
		tag := int(scalarBytes[0])
		payload := scalarBytes[1:]
		var cs canonicalScalar
		cs.Tag = tag
		switch tag {
		case 17:
			if len(payload) < 1 {
				return nil, fmt.Errorf("short bool property %q on %s.%s id=%d", propKey, schemaIdent, tableName, entityID)
			}
			cs.Bool = payload[0] != 0
		case 18:
			if len(payload) < 4 {
				return nil, fmt.Errorf("short int32 property %q on %s.%s id=%d", propKey, schemaIdent, tableName, entityID)
			}
			cs.Int64 = int64(int32(binary.BigEndian.Uint32(payload[:4])))
		case 19:
			if len(payload) < 8 {
				return nil, fmt.Errorf("short float64 property %q on %s.%s id=%d", propKey, schemaIdent, tableName, entityID)
			}
			cs.FloatBits = binary.BigEndian.Uint64(payload[:8])
		case 20:
			cs.UTF8Bytes = append([]byte(nil), payload...)
		case 21:
			txt := string(payload)
			var scale int32
			if dot := strings.IndexByte(txt, '.'); dot >= 0 {
				scale = int32(len(txt) - dot - 1)
			}
			cs.ExactText = txt
			cs.ExactScale = scale
		default:
			return nil, fmt.Errorf("unexpected property scalar tag %d on %s.%s id=%d key=%q", tag, schemaIdent, tableName, entityID, propKey)
		}
		props[propKey] = cs
	}
	return props, nil
}

const dstNodeKeyPresentBit = uint64(1) << 63

type dstNodeKeyTable struct {
	mu     sync.Mutex
	arena  []byte
	dense  []uint64
	sparse map[int64][]byte
}

type dstNodeKeyEntry struct {
	dstID int64
	off   int
	kLen  int
}

func newDstNodeKeyTable(expectedNodes int64) *dstNodeKeyTable {
	if expectedNodes < 0 {
		expectedNodes = 0
	}
	return &dstNodeKeyTable{
		arena: make([]byte, 0, expectedNodes*12),
		dense: make([]uint64, expectedNodes+1),
	}
}

func (t *dstNodeKeyTable) ensureDenseMaxID(maxID int64) {
	if t == nil || maxID < int64(len(t.dense)) {
		return
	}
	maxReasonable := int64(len(t.dense))*2 + 1_000_000
	if maxID > maxReasonable {
		return
	}
	grown := make([]uint64, maxID+1)
	copy(grown, t.dense)
	t.dense = grown
}

func (t *dstNodeKeyTable) put(dstID int64, srcKey []byte) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	off := len(t.arena)
	kLen := len(srcKey)
	if dstID >= 0 && dstID < int64(len(t.dense)) && kLen <= 0xFFFF && uint64(off) <= ((uint64(1)<<47)-1) {
		t.arena = append(t.arena, srcKey...)
		t.dense[dstID] = dstNodeKeyPresentBit | (uint64(off) << 16) | uint64(kLen)
		return
	}
	if t.sparse == nil {
		t.sparse = make(map[int64][]byte)
	}
	t.sparse[dstID] = append([]byte(nil), srcKey...)
}

func (t *dstNodeKeyTable) putSlab(slab []byte, entries []dstNodeKeyEntry) {
	if t == nil || len(entries) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	baseOff := len(t.arena)
	t.arena = append(t.arena, slab...)
	for _, e := range entries {
		srcKey := slab[e.off : e.off+e.kLen]
		off := baseOff + e.off
		if e.dstID >= 0 && e.dstID < int64(len(t.dense)) && e.kLen <= 0xFFFF && uint64(off) <= ((uint64(1)<<47)-1) {
			t.dense[e.dstID] = dstNodeKeyPresentBit | (uint64(off) << 16) | uint64(e.kLen)
			continue
		}
		if t.sparse == nil {
			t.sparse = make(map[int64][]byte)
		}
		t.sparse[e.dstID] = append([]byte(nil), srcKey...)
	}
}

func (t *dstNodeKeyTable) get(dstID int64) ([]byte, bool) {
	if t == nil {
		return nil, false
	}
	if dstID >= 0 && dstID < int64(len(t.dense)) {
		packed := t.dense[dstID]
		if packed&dstNodeKeyPresentBit != 0 {
			off := int((packed &^ dstNodeKeyPresentBit) >> 16)
			kLen := int(packed & 0xFFFF)
			return t.arena[off : off+kLen], true
		}
	}
	if t.sparse != nil {
		b, ok := t.sparse[dstID]
		return b, ok
	}
	return nil, false
}

type verifyIDRange struct {
	lo int64
	hi int64
}

func queryTableGraphIDBounds(ctx context.Context, pool *pgxpool.Pool, schemaIdent, tableIdent string) (int64, int64, bool, error) {
	boundsSQL := fmt.Sprintf(`
SELECT
    (SELECT t.id::bigint FROM %[1]s.%[2]s t ORDER BY t.id USING OPERATOR(gql.<) LIMIT 1),
    (SELECT t.id::bigint FROM %[1]s.%[2]s t ORDER BY t.id USING OPERATOR(gql.>) LIMIT 1)
`, schemaIdent, tableIdent)
	var minID, maxID *int64
	if err := pool.QueryRow(ctx, boundsSQL).Scan(&minID, &maxID); err != nil {
		return 0, 0, false, fmt.Errorf("query %s.%s id bounds: %w", schemaIdent, tableIdent, err)
	}
	if minID == nil || maxID == nil || *maxID < *minID {
		return 0, 0, false, nil
	}
	return *minID, *maxID, true, nil
}

func splitVerifyIDRanges(minID, maxID int64, targetParts int) []verifyIDRange {
	if maxID < minID {
		return nil
	}
	if targetParts <= 1 || maxID-minID < 65536 {
		return []verifyIDRange{{lo: minID, hi: maxID}}
	}
	span := maxID - minID + 1
	if span < int64(targetParts) {
		targetParts = int(span)
	}
	step := span / int64(targetParts)
	rem := span % int64(targetParts)
	ranges := make([]verifyIDRange, 0, targetParts)
	cur := minID
	for i := 0; i < targetParts; i++ {
		width := step
		if int64(i) < rem {
			width++
		}
		hi := cur + width - 1
		ranges = append(ranges, verifyIDRange{lo: cur, hi: hi})
		cur = hi + 1
	}
	return ranges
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
	nodeKeys *dstNodeKeyTable,
) (int64, error) {
	minID, maxID, hasRows, err := queryTableGraphIDBounds(ctx, pool, schemaIdent, "nodes")
	if err != nil {
		return 0, err
	}
	if !hasRows {
		return 0, nil
	}
	nodeKeys.ensureDenseMaxID(maxID)
	ranges := splitVerifyIDRanges(minID, maxID, 256)
	workers := 8
	if len(ranges) < workers {
		workers = len(ranges)
	}

	query := fmt.Sprintf(`
SELECT
    n.id::bigint AS dst_id,
    m.src_namespace,
    m.src_key,
    COALESCE(n.labels, ARRAY[]::text[]) AS labels,
    gql.property_map_send(n.properties) AS raw_props
FROM %s.nodes n
JOIN pgt_meta.id_map m
  ON m.job_id = $1::uuid
 AND m.dst_node_id = n.id::bigint
WHERE n.id OPERATOR(gql.>=) $2::bigint::gql.graphid
  AND n.id OPERATOR(gql.<=) $3::bigint::gql.graphid
  AND m.dst_node_id >= $2::bigint
  AND m.dst_node_id <= $3::bigint
`, schemaIdent)

	type targetNodeWorkerAcc struct {
		nodes      int64
		props      int64
		labelsHist map[string]int64
		sampled    map[string]sampledTargetNode
	}
	accs := make([]targetNodeWorkerAcc, workers)
	rangeCh := make(chan verifyIDRange, len(ranges))
	for _, r := range ranges {
		rangeCh <- r
	}
	close(rangeCh)

	g, gctx := errgroup.WithContext(ctx)
	for wIdx := 0; wIdx < workers; wIdx++ {
		wIdx := wIdx
		accs[wIdx].labelsHist = make(map[string]int64)
		accs[wIdx].sampled = make(map[string]sampledTargetNode)
		g.Go(func() error {
			conn, err := pool.Acquire(gctx)
			if err != nil {
				return fmt.Errorf("acquire conn for target nodes %s.nodes: %w", schemaIdent, err)
			}
			defer conn.Release()

			var wBuf digestWorkerBuf
			acc := &accs[wIdx]
			slab := make([]byte, 0, 64*1024)
			entries := make([]dstNodeKeyEntry, 0, 2048)

			for r := range rangeCh {
				tx, err := conn.BeginTx(gctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
				if err != nil {
					return fmt.Errorf("begin read-only tx for target nodes %s.nodes: %w", schemaIdent, err)
				}
				if _, err := tx.Exec(gctx, `SET LOCAL max_parallel_workers_per_gather = 0; SET LOCAL work_mem = '384MB'; SET LOCAL jit = off;`); err != nil {
					_ = tx.Rollback(gctx)
					return fmt.Errorf("configure work_mem for target nodes %s.nodes: %w", schemaIdent, err)
				}
				rows, err := tx.Query(gctx, query, jobID, r.lo, r.hi)
				if err != nil {
					_ = tx.Rollback(gctx)
					return fmt.Errorf("stream target nodes from %s.nodes [%d..%d]: %w", schemaIdent, r.lo, r.hi, err)
				}
				for rows.Next() {
					var dstID int64
					var srcNS int16
					var srcKey []byte
					var labels []string
					var rawProps []byte

					if err := rows.Scan(&dstID, &srcNS, &srcKey, &labels, &rawProps); err != nil {
						rows.Close()
						_ = tx.Rollback(gctx)
						return fmt.Errorf("scan streamed target node from %s.nodes: %w", schemaIdent, err)
					}
					curProps, err := unpackPropertyMapSendBytes(schemaIdent, "nodes", dstID, rawProps)
					if err != nil {
						rows.Close()
						_ = tx.Rollback(gctx)
						return err
					}
					var curLabels []string
					if labels == nil {
						curLabels = []string{}
					} else {
						curLabels = append([]string(nil), labels...)
					}
					if nodeKeys != nil {
						off := len(slab)
						slab = append(slab, srcKey...)
						entries = append(entries, dstNodeKeyEntry{dstID: dstID, off: off, kLen: len(srcKey)})
						if len(entries) >= 2048 || len(slab) >= 64*1024 {
							nodeKeys.putSlab(slab, entries)
							slab = slab[:0]
							entries = entries[:0]
						}
					}
					acc.nodes++
					acc.props += int64(len(curProps))
					acc.labelsHist[formatLabelsHistKey(curLabels)]++
					if err := wBuf.addNode(srcKey, curLabels, curProps, dstNodeHasher); err != nil {
						rows.Close()
						_ = tx.Rollback(gctx)
						return err
					}
					if len(sampledSourceNodes) > 0 {
						if _, ok := sampledSourceNodes[string(srcKey)]; ok {
							acc.sampled[string(srcKey)] = sampledTargetNode{
								Labels:     curLabels,
								Properties: curProps,
							}
						}
					}
				}
				rowErr := rows.Err()
				rows.Close()
				_ = tx.Rollback(gctx)
				if rowErr != nil {
					return fmt.Errorf("iterate streamed target nodes from %s.nodes [%d..%d]: %w", schemaIdent, r.lo, r.hi, rowErr)
				}
			}

			if nodeKeys != nil && len(entries) > 0 {
				nodeKeys.putSlab(slab, entries)
			}
			return wBuf.flushAll(dstNodeHasher)
		})
	}

	if err := g.Wait(); err != nil {
		return 0, err
	}

	var totalNodes int64
	for wIdx := range accs {
		totalNodes += accs[wIdx].nodes
		tier1.TargetNodeProps += accs[wIdx].props
		for k, v := range accs[wIdx].labelsHist {
			tier1.TargetNodeLabelsHist[k] += v
		}
		for k, v := range accs[wIdx].sampled {
			sampledTargetNodes[k] = v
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
	nodeKeys *dstNodeKeyTable,
) (int64, error) {
	if nodeKeys != nil {
		minID, maxID, hasRows, err := queryTableGraphIDBounds(ctx, pool, schemaIdent, "edges")
		if err != nil {
			return 0, err
		}
		if !hasRows {
			return 0, nil
		}
		ranges := splitVerifyIDRanges(minID, maxID, 256)
		workers := 8
		if len(ranges) < workers {
			workers = len(ranges)
		}

		query := fmt.Sprintf(`
SELECT
    e.id::bigint AS dst_id,
    e.source::bigint AS src_dst_id,
    e.target::bigint AS tgt_dst_id,
    e.label,
    e.directed,
    gql.property_map_send(e.properties) AS raw_props
FROM %s.edges e
WHERE e.id OPERATOR(gql.>=) $1::bigint::gql.graphid
  AND e.id OPERATOR(gql.<=) $2::bigint::gql.graphid
`, schemaIdent)

		type targetEdgeWorkerAcc struct {
			edges      int64
			props      int64
			labelsHist map[string]int64
			degrees    map[string]int64
			sampled    map[sampledEdgeKey][]map[string]canonicalScalar
		}
		accs := make([]targetEdgeWorkerAcc, workers)
		rangeCh := make(chan verifyIDRange, len(ranges))
		for _, r := range ranges {
			rangeCh <- r
		}
		close(rangeCh)

		g, gctx := errgroup.WithContext(ctx)
		for wIdx := 0; wIdx < workers; wIdx++ {
			wIdx := wIdx
			accs[wIdx].labelsHist = make(map[string]int64)
			accs[wIdx].degrees = make(map[string]int64, len(degreeSampleIDs))
			accs[wIdx].sampled = make(map[sampledEdgeKey][]map[string]canonicalScalar)
			g.Go(func() error {
				conn, err := pool.Acquire(gctx)
				if err != nil {
					return fmt.Errorf("acquire conn for target edges %s.edges: %w", schemaIdent, err)
				}
				defer conn.Release()

				var wBuf digestWorkerBuf
				acc := &accs[wIdx]
				for r := range rangeCh {
					tx, err := conn.BeginTx(gctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
					if err != nil {
						return fmt.Errorf("begin read-only tx for target edges %s.edges: %w", schemaIdent, err)
					}
					if _, err := tx.Exec(gctx, `SET LOCAL max_parallel_workers_per_gather = 0; SET LOCAL jit = off;`); err != nil {
						_ = tx.Rollback(gctx)
						return fmt.Errorf("configure session for target edges %s.edges: %w", schemaIdent, err)
					}
					rows, err := tx.Query(gctx, query, r.lo, r.hi)
					if err != nil {
						_ = tx.Rollback(gctx)
						return fmt.Errorf("stream target edges from %s.edges [%d..%d]: %w", schemaIdent, r.lo, r.hi, err)
					}
					for rows.Next() {
						var dstID, srcDstID, tgtDstID int64
						var label string
						var directed bool
						var rawProps []byte

						if err := rows.Scan(&dstID, &srcDstID, &tgtDstID, &label, &directed, &rawProps); err != nil {
							rows.Close()
							_ = tx.Rollback(gctx)
							return fmt.Errorf("scan streamed target edge from %s.edges: %w", schemaIdent, err)
						}
						fromKey, ok1 := nodeKeys.get(srcDstID)
						toKey, ok2 := nodeKeys.get(tgtDstID)
						if !ok1 || !ok2 {
							continue
						}
						curProps, err := unpackPropertyMapSendBytes(schemaIdent, "edges", dstID, rawProps)
						if err != nil {
							rows.Close()
							_ = tx.Rollback(gctx)
							return err
						}
						acc.edges++
						acc.props += int64(len(curProps))
						acc.labelsHist[label]++
						if err := wBuf.addEdge(fromKey, toKey, label, directed, curProps, dstEdgeHasher); err != nil {
							rows.Close()
							_ = tx.Rollback(gctx)
							return err
						}
						if len(degreeSampleIDs) > 0 {
							if _, ok := degreeSampleIDs[string(fromKey)]; ok {
								acc.degrees[string(fromKey)]++
							}
							if _, ok := degreeSampleIDs[string(toKey)]; ok {
								acc.degrees[string(toKey)]++
							}
						}
						if len(sampledEdgeLookup) > 0 {
							ek := sampledEdgeKey{
								FromKeyStr: string(fromKey),
								ToKeyStr:   string(toKey),
								Label:      label,
								Directed:   directed,
							}
							if sampledEdgeLookup[ek] {
								acc.sampled[ek] = append(acc.sampled[ek], curProps)
							}
						}
					}
					rowErr := rows.Err()
					rows.Close()
					_ = tx.Rollback(gctx)
					if rowErr != nil {
						return fmt.Errorf("iterate streamed target edges from %s.edges [%d..%d]: %w", schemaIdent, r.lo, r.hi, rowErr)
					}
				}
				return wBuf.flushAll(dstEdgeHasher)
			})
		}

		if err := g.Wait(); err != nil {
			return 0, err
		}

		var totalEdges int64
		for wIdx := range accs {
			totalEdges += accs[wIdx].edges
			tier1.TargetEdgeProps += accs[wIdx].props
			for k, v := range accs[wIdx].labelsHist {
				tier1.TargetEdgeLabelsHist[k] += v
			}
			for k, v := range accs[wIdx].degrees {
				dstSampleDegrees[k] += v
			}
			for ek, list := range accs[wIdx].sampled {
				sampledTargetEdgeCandidates[ek] = append(sampledTargetEdgeCandidates[ek], list...)
			}
		}
		return totalEdges, nil
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return 0, fmt.Errorf("acquire conn for target edges %s.edges: %w", schemaIdent, err)
	}
	defer conn.Release()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, fmt.Errorf("begin read-only tx for target edges %s.edges: %w", schemaIdent, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if _, err := tx.Exec(ctx, `SET LOCAL work_mem = '2GB'; SET LOCAL jit = off;`); err != nil {
		return 0, fmt.Errorf("configure work_mem for target edges %s.edges: %w", schemaIdent, err)
	}

	query := fmt.Sprintf(`
SELECT
    e.id::bigint AS dst_id,
    e.source::bigint AS src_dst_id,
    e.target::bigint AS tgt_dst_id,
    ms.src_namespace AS from_ns,
    ms.src_key AS from_key,
    mt.src_namespace AS to_ns,
    mt.src_key AS to_key,
    e.label,
    e.directed,
    gql.property_map_send(e.properties) AS raw_props
FROM %s.edges e
JOIN pgt_meta.id_map ms ON ms.job_id = $1::uuid AND ms.dst_node_id = e.source::bigint
JOIN pgt_meta.id_map mt ON mt.job_id = $1::uuid AND mt.dst_node_id = e.target::bigint
`, schemaIdent)

	rows, err := tx.Query(ctx, query, jobID)
	if err != nil {
		return 0, fmt.Errorf("stream target edges from %s.edges: %w", schemaIdent, err)
	}
	defer rows.Close()

	var totalEdges int64
	for rows.Next() {
		var dstID, srcDstID, tgtDstID int64
		var fromNS, toNS int16
		var fromKey, toKey []byte
		var label string
		var directed bool
		var rawProps []byte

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
			&rawProps,
		); err != nil {
			return totalEdges, fmt.Errorf("scan streamed target edge from %s.edges: %w", schemaIdent, err)
		}

		curProps, err := unpackPropertyMapSendBytes(schemaIdent, "edges", dstID, rawProps)
		if err != nil {
			return totalEdges, err
		}
		curFromKey := append([]byte(nil), fromKey...)
		curToKey := append([]byte(nil), toKey...)

		totalEdges++
		tier1.TargetEdgeProps += int64(len(curProps))
		tier1.TargetEdgeLabelsHist[label]++
		dstEdgeHasher.Add(canonicalEdgeSignature(curFromKey, curToKey, label, directed, curProps))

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
			Label:      label,
			Directed:   directed,
		}
		if sampledEdgeLookup[ek] {
			sampledTargetEdgeCandidates[ek] = append(sampledTargetEdgeCandidates[ek], curProps)
		}
	}
	if err := rows.Err(); err != nil {
		return totalEdges, fmt.Errorf("iterate streamed target edges from %s.edges: %w", schemaIdent, err)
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
