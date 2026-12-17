package neo4j

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

type recordedCall struct {
	cypher string
	params map[string]any
}

type fakeDriver struct {
	neo4j.Driver
	mu      sync.Mutex
	handler func(cypher string, params map[string]any) ([]*neo4j.Record, error)
	calls   []recordedCall
}

func (d *fakeDriver) NewSession(_ context.Context, _ neo4j.SessionConfig) neo4j.Session {
	return &fakeSession{driver: d}
}

func (d *fakeDriver) Close(_ context.Context) error {
	return nil
}

type fakeSession struct {
	neo4j.Session
	driver *fakeDriver
}

func (s *fakeSession) Run(_ context.Context, cypher string, params map[string]any, _ ...func(*neo4j.TransactionConfig)) (neo4j.Result, error) {
	copied := make(map[string]any, len(params))
	for k, v := range params {
		copied[k] = v
	}
	s.driver.mu.Lock()
	s.driver.calls = append(s.driver.calls, recordedCall{
		cypher: cypher,
		params: copied,
	})
	s.driver.mu.Unlock()
	records, err := s.driver.handler(cypher, params)
	if err != nil {
		return nil, err
	}
	return &fakeResult{records: records, idx: -1}, nil
}

func (s *fakeSession) Close(_ context.Context) error {
	return nil
}

type fakeResult struct {
	neo4j.Result
	records []*neo4j.Record
	idx     int
	err     error
}

func (r *fakeResult) Next(_ context.Context) bool {
	if r.err != nil {
		return false
	}
	r.idx++
	return r.idx < len(r.records)
}

func (r *fakeResult) Record() *neo4j.Record {
	if r.idx < 0 || r.idx >= len(r.records) {
		return nil
	}
	return r.records[r.idx]
}

func (r *fakeResult) Err() error {
	return r.err
}

func makeRecord(fields map[string]any) *neo4j.Record {
	keys := make([]string, 0, len(fields))
	vals := make([]any, 0, len(fields))
	for k, v := range fields {
		keys = append(keys, k)
		vals = append(vals, v)
	}
	return &neo4j.Record{
		Keys:   keys,
		Values: vals,
	}
}

func TestPerLabelNodeSeekAndResumeWithPropertyKey(t *testing.T) {
	ctx := context.Background()

	qSupplierFirst := "MATCH (n:`Supplier`) WHERE n.`source_key` IS NOT NULL RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, n.`source_key` AS _key ORDER BY _key ASC LIMIT $batch_rows"
	qSupplierNext := "MATCH (n:`Supplier`) WHERE n.`source_key` > $last_id RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, n.`source_key` AS _key ORDER BY _key ASC LIMIT $batch_rows"
	qProductFirst := "MATCH (n:`Product`) WHERE n.`source_key` IS NOT NULL RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, n.`source_key` AS _key ORDER BY _key ASC LIMIT $batch_rows"
	qProductNext := "MATCH (n:`Product`) WHERE n.`source_key` > $last_id RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, n.`source_key` AS _key ORDER BY _key ASC LIMIT $batch_rows"

	newDriver := func() *fakeDriver {
		return &fakeDriver{
			handler: func(cypher string, params map[string]any) ([]*neo4j.Record, error) {
				switch cypher {
				case qSupplierFirst:
					return []*neo4j.Record{
						makeRecord(map[string]any{
							"_internal_id": int64(101),
							"labels":       []any{"Supplier"},
							"props":        map[string]any{"name": "S1"},
							"_key":         int64(1),
						}),
						makeRecord(map[string]any{
							"_internal_id": int64(102),
							"labels":       []any{"Supplier"},
							"props":        map[string]any{"name": "S2"},
							"_key":         int64(2),
						}),
					}, nil
				case qSupplierNext:
					lastID, _ := asInt64(params["last_id"])
					if lastID == 1 {
						return []*neo4j.Record{
							makeRecord(map[string]any{
								"_internal_id": int64(102),
								"labels":       []any{"Supplier"},
								"props":        map[string]any{"name": "S2"},
								"_key":         int64(2),
							}),
							makeRecord(map[string]any{
								"_internal_id": int64(103),
								"labels":       []any{"Supplier"},
								"props":        map[string]any{"name": "S3"},
								"_key":         int64(3),
							}),
						}, nil
					}
					if lastID == 2 {
						return []*neo4j.Record{
							makeRecord(map[string]any{
								"_internal_id": int64(103),
								"labels":       []any{"Supplier"},
								"props":        map[string]any{"name": "S3"},
								"_key":         int64(3),
							}),
						}, nil
					}
					return nil, nil
				case qProductFirst:
					return []*neo4j.Record{
						makeRecord(map[string]any{
							"_internal_id": int64(201),
							"labels":       []any{"Product"},
							"props":        map[string]any{"name": "P1"},
							"_key":         int64(10),
						}),
					}, nil
				case qProductNext:
					return nil, nil
				default:
					return nil, fmt.Errorf("unexpected cypher: %s", cypher)
				}
			},
		}
	}

	drv := newDriver()
	srcCfg := config.SourceConfig{
		Kind:     "neo4j",
		Dataset:  "supply",
		Snapshot: "snap-1",
		NodeKey:  "n.source_key",
		Neo4j: &config.Neo4jConfig{
			FetchRows:  2,
			NodeLabels: []string{"Supplier", "Product"},
			SeekMode:   "label-index",
		},
	}
	reader, err := NewReader(
		ctx,
		*srcCfg.Neo4j,
		WithSourceConfig(srcCfg),
		WithDriver(drv),
	)
	if err != nil {
		t.Fatalf("NewReader failed: %v", err)
	}

	it, err := reader.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes failed: %v", err)
	}
	defer func() { _ = it.Close() }()

	var all []model.NodeRecord
	for {
		rec, ok, err := it.Next(ctx)
		if err != nil {
			t.Fatalf("Next failed: %v", err)
		}
		if !ok {
			break
		}
		all = append(all, rec)
	}

	if len(all) != 4 {
		t.Fatalf("expected 4 nodes across 2 labels, got %d", len(all))
	}
	wantKeys := []int64{1, 2, 3, 10}
	wantLabelIdx := []int{0, 0, 0, 1}
	for i, rec := range all {
		if rec.Key.Int64 != wantKeys[i] {
			t.Fatalf("node[%d] key = %d, want %d", i, rec.Key.Int64, wantKeys[i])
		}
		if rec.Cursor.MappingIndex != wantLabelIdx[i] {
			t.Fatalf("node[%d] cursor.MappingIndex = %d, want %d", i, rec.Cursor.MappingIndex, wantLabelIdx[i])
		}
		if gotIdx, ok := asInt(rec.Cursor.Token["labelIndex"]); !ok || gotIdx != wantLabelIdx[i] {
			t.Fatalf("node[%d] cursor.Token[labelIndex] = %v, want %d", i, rec.Cursor.Token["labelIndex"], wantLabelIdx[i])
		}
	}

	// Resume from node[1] (key=2 in label 0 "Supplier") after JSON round-trip of cursor.
	rawCursor, err := json.Marshal(all[1].Cursor)
	if err != nil {
		t.Fatalf("marshal cursor: %v", err)
	}
	var resumedCursor model.Cursor
	if err := json.Unmarshal(rawCursor, &resumedCursor); err != nil {
		t.Fatalf("unmarshal cursor: %v", err)
	}

	drvResume := newDriver()
	readerResume, err := NewReader(
		ctx,
		*srcCfg.Neo4j,
		WithSourceConfig(srcCfg),
		WithDriver(drvResume),
	)
	if err != nil {
		t.Fatalf("NewReader for resume failed: %v", err)
	}
	itResume, err := readerResume.OpenNodes(ctx, &resumedCursor)
	if err != nil {
		t.Fatalf("OpenNodes with cursor failed: %v", err)
	}
	defer func() { _ = itResume.Close() }()

	var resumed []model.NodeRecord
	for {
		rec, ok, err := itResume.Next(ctx)
		if err != nil {
			t.Fatalf("resumed Next failed: %v", err)
		}
		if !ok {
			break
		}
		resumed = append(resumed, rec)
	}
	if len(resumed) != 2 || resumed[0].Key.Int64 != 3 || resumed[1].Key.Int64 != 10 {
		t.Fatalf("unexpected resumed nodes after key=2: %+v", resumed)
	}
}

func TestPerLabelNodeSeekInternalID(t *testing.T) {
	ctx := context.Background()

	qFirst := "MATCH (n:`Carrier`) RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, id(n) AS _key ORDER BY _key ASC LIMIT $batch_rows"
	qNext := "MATCH (n:`Carrier`) WHERE id(n) > $last_id RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, id(n) AS _key ORDER BY _key ASC LIMIT $batch_rows"

	drv := &fakeDriver{
		handler: func(cypher string, params map[string]any) ([]*neo4j.Record, error) {
			switch cypher {
			case qFirst:
				return []*neo4j.Record{
					makeRecord(map[string]any{
						"_internal_id": int64(7),
						"labels":       []any{"Carrier"},
						"props":        map[string]any{"code": "C7"},
						"_key":         int64(7),
					}),
				}, nil
			case qNext:
				return nil, nil
			default:
				return nil, fmt.Errorf("unexpected cypher: %s", cypher)
			}
		},
	}

	reader, err := NewReader(
		ctx,
		config.Neo4jConfig{
			FetchRows:  5,
			NodeLabels: []string{"Carrier"},
		},
		WithDriver(drv),
	)
	if err != nil {
		t.Fatalf("NewReader failed: %v", err)
	}
	it, err := reader.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes failed: %v", err)
	}
	defer func() { _ = it.Close() }()

	rec, ok, err := it.Next(ctx)
	if err != nil || !ok {
		t.Fatalf("expected 1 node, got ok=%v err=%v", ok, err)
	}
	if rec.Key.Int64 != 7 {
		t.Fatalf("expected node key 7, got %d", rec.Key.Int64)
	}
	if _, ok, err := it.Next(ctx); err != nil || ok {
		t.Fatalf("expected iterator exhaustion, got ok=%v err=%v", ok, err)
	}
}

func TestPerTypeEdgeSeekAndResumeWithPropertyKeys(t *testing.T) {
	ctx := context.Background()

	qSuppliesFirst := "MATCH (a)-[r:`SUPPLIES`]->(b) WHERE r.`source_key` IS NOT NULL RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, r.`source_key` AS _key, a.`source_key` AS _from_key, b.`source_key` AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
	qSuppliesNext := "MATCH (a)-[r:`SUPPLIES`]->(b) WHERE r.`source_key` > $last_id RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, r.`source_key` AS _key, a.`source_key` AS _from_key, b.`source_key` AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
	qContainsFirst := "MATCH (a)-[r:`CONTAINS`]->(b) WHERE r.`source_key` IS NOT NULL RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, r.`source_key` AS _key, a.`source_key` AS _from_key, b.`source_key` AS _to_key ORDER BY _key ASC LIMIT $batch_rows"
	qContainsNext := "MATCH (a)-[r:`CONTAINS`]->(b) WHERE r.`source_key` > $last_id RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, r.`source_key` AS _key, a.`source_key` AS _from_key, b.`source_key` AS _to_key ORDER BY _key ASC LIMIT $batch_rows"

	newDriver := func() *fakeDriver {
		return &fakeDriver{
			handler: func(cypher string, params map[string]any) ([]*neo4j.Record, error) {
				switch cypher {
				case qSuppliesFirst:
					return []*neo4j.Record{
						makeRecord(map[string]any{
							"_internal_id": int64(501),
							"label":        "SUPPLIES",
							"props":        map[string]any{"quantity": int64(10)},
							"_key":         int64(1001),
							"_from_key":    int64(1),
							"_to_key":      int64(10),
						}),
					}, nil
				case qSuppliesNext:
					lastID, _ := asInt64(params["last_id"])
					if lastID == 1001 {
						return []*neo4j.Record{
							makeRecord(map[string]any{
								"_internal_id": int64(502),
								"label":        "SUPPLIES",
								"props":        map[string]any{"quantity": int64(20)},
								"_key":         int64(1002),
								"_from_key":    int64(2),
								"_to_key":      int64(10),
							}),
						}, nil
					}
					return nil, nil
				case qContainsFirst:
					return []*neo4j.Record{
						makeRecord(map[string]any{
							"_internal_id": int64(601),
							"label":        "CONTAINS",
							"props":        map[string]any{"quantity": int64(5)},
							"_key":         int64(2001),
							"_from_key":    int64(100),
							"_to_key":      int64(10),
						}),
					}, nil
				case qContainsNext:
					return nil, nil
				default:
					return nil, fmt.Errorf("unexpected edge cypher: %s", cypher)
				}
			},
		}
	}

	srcCfg := config.SourceConfig{
		Kind:     "neo4j",
		Dataset:  "supply",
		Snapshot: "snap-1",
		NodeKey:  "n.source_key",
		EdgeKey:  "r.source_key",
		Neo4j: &config.Neo4jConfig{
			FetchRows: 1,
			EdgeTypes: []string{"SUPPLIES", "CONTAINS"},
			SeekMode:  "label-index",
		},
	}

	drv := newDriver()
	reader, err := NewReader(
		ctx,
		*srcCfg.Neo4j,
		WithSourceConfig(srcCfg),
		WithDriver(drv),
	)
	if err != nil {
		t.Fatalf("NewReader failed: %v", err)
	}

	it, err := reader.OpenEdges(ctx, nil)
	if err != nil {
		t.Fatalf("OpenEdges failed: %v", err)
	}
	defer func() { _ = it.Close() }()

	var all []model.EdgeRecord
	for {
		rec, ok, err := it.Next(ctx)
		if err != nil {
			t.Fatalf("edge Next failed: %v", err)
		}
		if !ok {
			break
		}
		all = append(all, rec)
	}

	if len(all) != 3 {
		t.Fatalf("expected 3 edges across 2 types, got %d", len(all))
	}
	wantKeys := []int64{1001, 1002, 2001}
	wantTypeIdx := []int{0, 0, 1}
	for i, rec := range all {
		if rec.Key.Int64 != wantKeys[i] {
			t.Fatalf("edge[%d] key = %d, want %d", i, rec.Key.Int64, wantKeys[i])
		}
		if rec.Cursor.MappingIndex != wantTypeIdx[i] {
			t.Fatalf("edge[%d] cursor.MappingIndex = %d, want %d", i, rec.Cursor.MappingIndex, wantTypeIdx[i])
		}
		if gotIdx, ok := asInt(rec.Cursor.Token["typeIndex"]); !ok || gotIdx != wantTypeIdx[i] {
			t.Fatalf("edge[%d] cursor.Token[typeIndex] = %v, want %d", i, rec.Cursor.Token["typeIndex"], wantTypeIdx[i])
		}
	}

	// Resume from edge[0] (key=1001 in typeIndex=0 "SUPPLIES") and verify edge[1] and edge[2] are returned.
	rawCursor, err := json.Marshal(all[0].Cursor)
	if err != nil {
		t.Fatalf("marshal edge cursor: %v", err)
	}
	var resumedCursor model.Cursor
	if err := json.Unmarshal(rawCursor, &resumedCursor); err != nil {
		t.Fatalf("unmarshal edge cursor: %v", err)
	}

	readerResume, err := NewReader(
		ctx,
		*srcCfg.Neo4j,
		WithSourceConfig(srcCfg),
		WithDriver(newDriver()),
	)
	if err != nil {
		t.Fatalf("NewReader for edge resume failed: %v", err)
	}
	itResume, err := readerResume.OpenEdges(ctx, &resumedCursor)
	if err != nil {
		t.Fatalf("OpenEdges with cursor failed: %v", err)
	}
	defer func() { _ = itResume.Close() }()

	var resumed []model.EdgeRecord
	for {
		rec, ok, err := itResume.Next(ctx)
		if err != nil {
			t.Fatalf("resumed edge Next failed: %v", err)
		}
		if !ok {
			break
		}
		resumed = append(resumed, rec)
	}
	if len(resumed) != 2 || resumed[0].Key.Int64 != 1002 || resumed[1].Key.Int64 != 2001 {
		t.Fatalf("unexpected resumed edges after key=1001: %+v", resumed)
	}
}

func TestInspectCountsPerLabelAndType(t *testing.T) {
	ctx := context.Background()

	makeDriver := func(supplierCnt int64) *fakeDriver {
		return &fakeDriver{
			handler: func(cypher string, _ map[string]any) ([]*neo4j.Record, error) {
				switch cypher {
				case "MATCH (n:`Supplier`) RETURN count(n) AS cnt":
					return []*neo4j.Record{makeRecord(map[string]any{"cnt": supplierCnt})}, nil
				case "MATCH (n:`Product`) RETURN count(n) AS cnt":
					return []*neo4j.Record{makeRecord(map[string]any{"cnt": int64(30)})}, nil
				case "MATCH ()-[r:`SUPPLIES`]->() RETURN count(r) AS cnt":
					return []*neo4j.Record{makeRecord(map[string]any{"cnt": int64(50)})}, nil
				case "MATCH ()-[r:`CONTAINS`]->() RETURN count(r) AS cnt":
					return []*neo4j.Record{makeRecord(map[string]any{"cnt": int64(70)})}, nil
				case "CALL db.labels() YIELD label RETURN label ORDER BY label":
					return []*neo4j.Record{
						makeRecord(map[string]any{"label": "Product"}),
						makeRecord(map[string]any{"label": "Supplier"}),
					}, nil
				case "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType ORDER BY relationshipType":
					return []*neo4j.Record{
						makeRecord(map[string]any{"relationshipType": "CONTAINS"}),
						makeRecord(map[string]any{"relationshipType": "SUPPLIES"}),
					}, nil
				default:
					return nil, fmt.Errorf("unexpected inspect cypher: %s", cypher)
				}
			},
		}
	}

	cfg := config.Neo4jConfig{
		NodeLabels: []string{"Supplier", "Product"},
		EdgeTypes:  []string{"SUPPLIES", "CONTAINS"},
	}

	r1, err := NewReader(ctx, cfg, WithDriver(makeDriver(20)))
	if err != nil {
		t.Fatalf("NewReader r1: %v", err)
	}
	ins1, err := r1.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect r1: %v", err)
	}
	if ins1.EstimatedNodes != 50 || ins1.EstimatedEdges != 120 {
		t.Fatalf("unexpected counts: nodes=%d edges=%d", ins1.EstimatedNodes, ins1.EstimatedEdges)
	}

	r2, err := NewReader(ctx, cfg, WithDriver(makeDriver(21)))
	if err != nil {
		t.Fatalf("NewReader r2: %v", err)
	}
	ins2, err := r2.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect r2: %v", err)
	}
	if ins1.SnapshotFingerprint == ins2.SnapshotFingerprint {
		t.Fatalf("expected fingerprint to change when per-label count changes, got %s", ins1.SnapshotFingerprint)
	}
}

func TestParallelLabelAndTypeRangePrefetchPreservesStrictOrder(t *testing.T) {
	ctx := context.Background()

	qNodeCnt := "MATCH (n:`Shipment`) RETURN count(n) AS c"
	qNodeMin := "MATCH (n:`Shipment`) WHERE n.`source_key` IS NOT NULL RETURN n.`source_key` AS _k ORDER BY _k ASC LIMIT 1"
	qNodeMax := "MATCH (n:`Shipment`) WHERE n.`source_key` IS NOT NULL RETURN n.`source_key` AS _k ORDER BY _k DESC LIMIT 1"
	qNodeRange := "MATCH (n:`Shipment`) WHERE n.`source_key` >= $lo AND n.`source_key` <= $hi RETURN id(n) AS _internal_id, labels(n) AS labels, properties(n) AS props, n.`source_key` AS _key ORDER BY _key ASC"

	qEdgeCnt := "MATCH ()-[r:`CONTAINS`]->() RETURN count(r) AS c"
	qEdgeMin := "MATCH ()-[r:`CONTAINS`]->() WHERE r.`source_key` IS NOT NULL RETURN r.`source_key` AS _k ORDER BY _k ASC LIMIT 1"
	qEdgeMax := "MATCH ()-[r:`CONTAINS`]->() WHERE r.`source_key` IS NOT NULL RETURN r.`source_key` AS _k ORDER BY _k DESC LIMIT 1"
	qEdgeRange := "MATCH (a)-[r:`CONTAINS`]->(b) WHERE r.`source_key` >= $lo AND r.`source_key` <= $hi RETURN id(r) AS _internal_id, type(r) AS label, properties(r) AS props, r.`source_key` AS _key, a.`source_key` AS _from_key, b.`source_key` AS _to_key ORDER BY _key ASC"

	sampleNodeKeys := []int64{1, 2, 50000, 50001, 100001, 150002, 200000}
	sampleEdgeKeys := []int64{10, 50010, 100010, 150010, 200000}

	drv := &fakeDriver{
		handler: func(cypher string, params map[string]any) ([]*neo4j.Record, error) {
			switch cypher {
			case qNodeCnt:
				return []*neo4j.Record{makeRecord(map[string]any{"c": int64(60000)})}, nil
			case qNodeMin:
				return []*neo4j.Record{makeRecord(map[string]any{"_k": int64(1)})}, nil
			case qNodeMax:
				return []*neo4j.Record{makeRecord(map[string]any{"_k": int64(200000)})}, nil
			case qNodeRange:
				lo, _ := asInt64(params["lo"])
				hi, _ := asInt64(params["hi"])
				if lo == 1 {
					// Delay chunk 0 so later chunks finish first, proving ordered sliding window.
					time.Sleep(15 * time.Millisecond)
				}
				var out []*neo4j.Record
				for _, k := range sampleNodeKeys {
					if k >= lo && k <= hi {
						out = append(out, makeRecord(map[string]any{
							"_internal_id": k + 1000,
							"labels":       []any{"Shipment"},
							"props":        map[string]any{"seq": k},
							"_key":         k,
						}))
					}
				}
				return out, nil
			case qEdgeCnt:
				return []*neo4j.Record{makeRecord(map[string]any{"c": int64(60000)})}, nil
			case qEdgeMin:
				return []*neo4j.Record{makeRecord(map[string]any{"_k": int64(10)})}, nil
			case qEdgeMax:
				return []*neo4j.Record{makeRecord(map[string]any{"_k": int64(200000)})}, nil
			case qEdgeRange:
				lo, _ := asInt64(params["lo"])
				hi, _ := asInt64(params["hi"])
				if lo == 10 {
					time.Sleep(15 * time.Millisecond)
				}
				var out []*neo4j.Record
				for _, k := range sampleEdgeKeys {
					if k >= lo && k <= hi {
						out = append(out, makeRecord(map[string]any{
							"_internal_id": k + 5000,
							"label":        "CONTAINS",
							"props":        map[string]any{"quantity": k},
							"_key":         k,
							"_from_key":    int64(1),
							"_to_key":      int64(2),
						}))
					}
				}
				return out, nil
			default:
				return nil, fmt.Errorf("unexpected cypher: %s", cypher)
			}
		},
	}

	srcCfg := config.SourceConfig{
		Kind:     "neo4j",
		Dataset:  "supply",
		Snapshot: "snap-par",
		NodeKey:  "n.source_key",
		EdgeKey:  "r.source_key",
		Neo4j: &config.Neo4jConfig{
			NodeLabels: []string{"Shipment"},
			EdgeTypes:  []string{"CONTAINS"},
			SeekMode:   "label-index",
		},
	}
	reader, err := NewReader(ctx, *srcCfg.Neo4j, WithSourceConfig(srcCfg), WithDriver(drv))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	nodeIt, err := reader.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes: %v", err)
	}
	defer func() { _ = nodeIt.Close() }()

	var gotNodeKeys []int64
	for {
		rec, ok, err := nodeIt.Next(ctx)
		if err != nil {
			t.Fatalf("node Next: %v", err)
		}
		if !ok {
			break
		}
		gotNodeKeys = append(gotNodeKeys, rec.Key.Int64)
	}
	if len(gotNodeKeys) != len(sampleNodeKeys) {
		t.Fatalf("got %d nodes, want %d (%v)", len(gotNodeKeys), len(sampleNodeKeys), gotNodeKeys)
	}
	for i := range sampleNodeKeys {
		if gotNodeKeys[i] != sampleNodeKeys[i] {
			t.Fatalf("node[%d] = %d, want %d (full=%v)", i, gotNodeKeys[i], sampleNodeKeys[i], gotNodeKeys)
		}
	}

	edgeIt, err := reader.OpenEdges(ctx, nil)
	if err != nil {
		t.Fatalf("OpenEdges: %v", err)
	}
	defer func() { _ = edgeIt.Close() }()

	var gotEdgeKeys []int64
	for {
		rec, ok, err := edgeIt.Next(ctx)
		if err != nil {
			t.Fatalf("edge Next: %v", err)
		}
		if !ok {
			break
		}
		gotEdgeKeys = append(gotEdgeKeys, rec.Key.Int64)
	}
	if len(gotEdgeKeys) != len(sampleEdgeKeys) {
		t.Fatalf("got %d edges, want %d (%v)", len(gotEdgeKeys), len(sampleEdgeKeys), gotEdgeKeys)
	}
	for i := range sampleEdgeKeys {
		if gotEdgeKeys[i] != sampleEdgeKeys[i] {
			t.Fatalf("edge[%d] = %d, want %d (full=%v)", i, gotEdgeKeys[i], sampleEdgeKeys[i], gotEdgeKeys)
		}
	}
}

func TestInspectRejectsMissingAndBoundaryKeys(t *testing.T) {
	for _, tc := range []struct {
		name            string
		total, distinct int64
		edge            bool
	}{
		{"missing", 3, 2, false}, {"duplicate across two-row pages", 4, 3, false}, {"duplicate relationship", 4, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			driver := &fakeDriver{handler: func(query string, _ map[string]any) ([]*neo4j.Record, error) {
				if strings.Contains(query, "count(DISTINCT k)") {
					return []*neo4j.Record{makeRecord(map[string]any{"total": tc.total, "keys": tc.distinct, "strings": int64(0)})}, nil
				}
				return []*neo4j.Record{makeRecord(map[string]any{"cnt": tc.total})}, nil
			}}
			cfg := config.SourceConfig{NodeKey: "n.k"}
			if tc.edge {
				cfg.NodeKey = ""
				cfg.EdgeKey = "r.k"
			}
			r, err := NewReader(context.Background(), config.Neo4jConfig{FetchRows: 2, NodeLabels: []string{"Person"}, EdgeTypes: []string{"R"}}, WithDriver(driver), WithSourceConfig(cfg))
			if err != nil {
				t.Fatal(err)
			}
			_, err = r.Inspect(context.Background())
			if err == nil || !strings.Contains(err.Error(), "non-null, unique") {
				t.Fatalf("expected key failure, got %v", err)
			}
		})
	}
}
