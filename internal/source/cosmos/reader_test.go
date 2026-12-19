package cosmos

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

func TestExtractJSONPointer(t *testing.T) {
	raw := []byte(`{
		"meta": {
			"id": "cust-101",
			"labels": ["Customer", "VIP"]
		},
		"payload": {
			"props": {
				"tier": "gold",
				"score": 98
			}
		},
		"a/b": "slash-val",
		"m~n": "tilde-val",
		"items": [
			{"code": "first"},
			{"code": "second"}
		]
	}`)

	doc, err := UnmarshalCosmosDocument(raw)
	if err != nil {
		t.Fatalf("UnmarshalCosmosDocument failed: %v", err)
	}

	if v, ok := ExtractJSONPointer(doc, ""); !ok || v == nil {
		t.Fatalf("expected root document for empty pointer, got ok=%v", ok)
	}
	if v, ok := ExtractJSONPointer(doc, "/meta/id"); !ok || v != "cust-101" {
		t.Fatalf("expected cust-101 at /meta/id, got %v (ok=%v)", v, ok)
	}
	if v, ok := ExtractJSONPointer(doc, "/a~1b"); !ok || v != "slash-val" {
		t.Fatalf("expected slash-val at /a~1b, got %v (ok=%v)", v, ok)
	}
	if v, ok := ExtractJSONPointer(doc, "/m~0n"); !ok || v != "tilde-val" {
		t.Fatalf("expected tilde-val at /m~0n, got %v (ok=%v)", v, ok)
	}
	if v, ok := ExtractJSONPointer(doc, "/items/1/code"); !ok || v != "second" {
		t.Fatalf("expected second at /items/1/code, got %v (ok=%v)", v, ok)
	}
	if _, ok := ExtractJSONPointer(doc, "meta/id"); ok {
		t.Fatalf("expected pointer without leading slash to fail")
	}
	if _, ok := ExtractJSONPointer(doc, "/meta/missing"); ok {
		t.Fatalf("expected missing pointer to return ok=false")
	}
}

func TestParseNoSQLPointerNodeAndEdge(t *testing.T) {
	vertexJSON := []byte(`{
		"id": "cosmos-doc-1",
		"meta": {
			"id": "user_42",
			"labels": ["VipUser", "Person", "Person"]
		},
		"payload": {
			"props": {
				"age": 34,
				"ratio": 0.875,
				"balance": "12345.67",
				"active": true,
				"nickname": "alice",
				"ignored_null": null
			}
		},
		"_rid": "rid-1",
		"_self": "self-1",
		"_etag": "etag-1",
		"_attachments": "att-1",
		"_ts": 1710000000
	}`)

	doc, err := UnmarshalCosmosDocument(vertexJSON)
	if err != nil {
		t.Fatalf("UnmarshalCosmosDocument failed: %v", err)
	}

	nodeRec, err := ParsePointerNodeDocument(doc, PointerNodeSpec{
		Scope:             "users",
		NodeIDPointer:     "/meta/id",
		NodeLabelPointer:  "/meta/labels",
		NodePropsPointer:  "/payload/props",
		DecimalProperties: map[string]bool{"balance": true},
		DeduplicateLabels: true,
	})
	if err != nil {
		t.Fatalf("ParsePointerNodeDocument failed: %v", err)
	}

	wantKey := model.NewUTF8Key(model.KindNode, "users", "user_42")
	if nodeRec.Key.String() != wantKey.String() {
		t.Fatalf("node key = %q, want %q", nodeRec.Key.String(), wantKey.String())
	}
	wantLabels := []string{"Person", "VipUser"}
	if !reflect.DeepEqual(nodeRec.Labels, wantLabels) {
		t.Fatalf("node labels = %v, want %v", nodeRec.Labels, wantLabels)
	}

	if got := nodeRec.Properties["age"]; got.Kind != model.ValInt64 || got.Int64 != 34 {
		t.Fatalf("age property = %+v, want Int64(34)", got)
	}
	if got := nodeRec.Properties["ratio"]; got.Kind != model.ValFloat64 || got.Float64 != 0.875 {
		t.Fatalf("ratio property = %+v, want Float64(0.875)", got)
	}
	if got := nodeRec.Properties["balance"]; got.Kind != model.ValDecimal || got.Decimal.Text != "12345.67" {
		t.Fatalf("balance property = %+v, want Decimal(12345.67)", got)
	}
	if got := nodeRec.Properties["active"]; got.Kind != model.ValBool || !got.Bool {
		t.Fatalf("active property = %+v, want Bool(true)", got)
	}
	if got := nodeRec.Properties["nickname"]; got.Kind != model.ValString || got.Str != "alice" {
		t.Fatalf("nickname property = %+v, want String(alice)", got)
	}
	if _, exists := nodeRec.Properties["ignored_null"]; exists {
		t.Fatalf("expected null property to be omitted")
	}

	// Also verify ParseNoSQLNodeDocument with config.CosmosNodeMapping
	mappingNode, err := ParseNoSQLNodeDocument(doc, config.CosmosNodeMapping{
		Scope:         "users",
		KeyPointer:    "/meta/id",
		LabelsPointer: "/meta/labels",
		Properties: map[string]config.CosmosPropertySpec{
			"age":      {Pointer: "/payload/props/age", Type: "int64"},
			"balance":  {Pointer: "/payload/props/balance", Type: "decimal"},
			"nickname": {Pointer: "/payload/props/nickname", Type: "string"},
		},
	}, true)
	if err != nil {
		t.Fatalf("ParseNoSQLNodeDocument failed: %v", err)
	}
	if mappingNode.Key.String() != wantKey.String() {
		t.Fatalf("mappingNode key = %q, want %q", mappingNode.Key.String(), wantKey.String())
	}
	if len(mappingNode.Properties) != 3 {
		t.Fatalf("expected 3 mapped properties, got %d", len(mappingNode.Properties))
	}

	edgeJSON := []byte(`{
		"id": "edge_900",
		"label": "PURCHASED",
		"from": "user_42",
		"to": "item_7",
		"properties": {
			"quantity": 3,
			"amount": "99.95"
		},
		"_rid": "rid-e1",
		"_ts": 1710000001
	}`)
	edgeDoc, err := UnmarshalCosmosDocument(edgeJSON)
	if err != nil {
		t.Fatalf("UnmarshalCosmosDocument edge failed: %v", err)
	}

	edgeRec, err := ParsePointerEdgeDocument(edgeDoc, PointerEdgeSpec{
		Scope:             "orders",
		FromScope:         "users",
		ToScope:           "items",
		EdgeIDPointer:     "/id",
		EdgeLabelPointer:  "/label",
		EdgeFromPointer:   "/from",
		EdgeToPointer:     "/to",
		EdgePropsPointer:  "/properties",
		DecimalProperties: map[string]bool{"amount": true},
	})
	if err != nil {
		t.Fatalf("ParsePointerEdgeDocument failed: %v", err)
	}

	if edgeRec.Label != "PURCHASED" || !edgeRec.Directed {
		t.Fatalf("unexpected edge label/directed: %+v", edgeRec)
	}
	if edgeRec.FromKey.String() != model.NewUTF8Key(model.KindNode, "users", "user_42").String() {
		t.Fatalf("unexpected fromKey: %q", edgeRec.FromKey.String())
	}
	if edgeRec.ToKey.String() != model.NewUTF8Key(model.KindNode, "items", "item_7").String() {
		t.Fatalf("unexpected toKey: %q", edgeRec.ToKey.String())
	}
	if got := edgeRec.Properties["quantity"]; got.Kind != model.ValInt64 || got.Int64 != 3 {
		t.Fatalf("quantity = %+v, want Int64(3)", got)
	}
	if got := edgeRec.Properties["amount"]; got.Kind != model.ValDecimal || got.Decimal.Text != "99.95" {
		t.Fatalf("amount = %+v, want Decimal(99.95)", got)
	}
}

func TestParseGremlinVertexAndEdgeDocuments(t *testing.T) {
	gremlinVertexJSON := []byte(`{
		"id": "v-100",
		"label": "Account",
		"partitionKey": "p1",
		"holder": [
			{"id": "prop-1", "value": "Bob"}
		],
		"tx_count": [
			{"id": "prop-2", "value": 15}
		],
		"credit_limit": [
			{"id": "prop-3", "value": 5000.50}
		],
		"verified": [
			{"id": "prop-4", "value": true}
		],
		"_rid": "r-v100",
		"_self": "s-v100",
		"_etag": "e-v100",
		"_attachments": "a-v100",
		"_ts": 1710000100
	}`)

	vDoc, err := UnmarshalCosmosDocument(gremlinVertexJSON)
	if err != nil {
		t.Fatalf("UnmarshalCosmosDocument failed: %v", err)
	}
	if IsGremlinEdgeDocument(vDoc) {
		t.Fatalf("expected vertex document not to be detected as edge")
	}

	gSpec := &config.CosmosGremlinSpec{
		Container: "graph",
		PropertyTypes: map[string]string{
			"credit_limit": "decimal",
		},
	}

	vRec, err := ParseGremlinVertexDocument(vDoc, gSpec, true)
	if err != nil {
		t.Fatalf("ParseGremlinVertexDocument failed: %v", err)
	}
	if vRec.Key.String() != model.NewUTF8Key(model.KindNode, "", "v-100").String() {
		t.Fatalf("unexpected vertex key %q", vRec.Key.String())
	}
	if !reflect.DeepEqual(vRec.Labels, []string{"Account"}) {
		t.Fatalf("unexpected vertex labels %v", vRec.Labels)
	}
	if got := vRec.Properties["holder"]; got.Kind != model.ValString || got.Str != "Bob" {
		t.Fatalf("holder = %+v, want String(Bob)", got)
	}
	if got := vRec.Properties["tx_count"]; got.Kind != model.ValInt64 || got.Int64 != 15 {
		t.Fatalf("tx_count = %+v, want Int64(15)", got)
	}
	if got := vRec.Properties["credit_limit"]; got.Kind != model.ValDecimal || got.Decimal.Text != "5000.50" {
		t.Fatalf("credit_limit = %+v, want Decimal(5000.50)", got)
	}
	if got := vRec.Properties["verified"]; got.Kind != model.ValBool || !got.Bool {
		t.Fatalf("verified = %+v, want Bool(true)", got)
	}
	if _, hasRid := vRec.Properties["_rid"]; hasRid {
		t.Fatalf("system field _rid should be excluded")
	}

	gremlinEdgeJSON := []byte(`{
		"id": "e-500",
		"label": "TRANSFERRED",
		"_isEdge": true,
		"_vertexId": "v-100",
		"_vertexLabel": "Account",
		"_sink": "v-200",
		"_sinkLabel": "Account",
		"_sinkPartition": "p2",
		"partitionKey": "p1",
		"weight": 1.25,
		"hops": 2,
		"channel": "wire",
		"_rid": "r-e500",
		"_ts": 1710000200
	}`)

	eDoc, err := UnmarshalCosmosDocument(gremlinEdgeJSON)
	if err != nil {
		t.Fatalf("UnmarshalCosmosDocument failed: %v", err)
	}
	if !IsGremlinEdgeDocument(eDoc) {
		t.Fatalf("expected edge document to be detected as edge")
	}

	eRec, err := ParseGremlinEdgeDocument(eDoc, gSpec)
	if err != nil {
		t.Fatalf("ParseGremlinEdgeDocument failed: %v", err)
	}
	if eRec.Key.String() != model.NewUTF8Key(model.KindEdge, "", "e-500").String() {
		t.Fatalf("unexpected edge key %q", eRec.Key.String())
	}
	if eRec.FromKey.String() != model.NewUTF8Key(model.KindNode, "", "v-100").String() {
		t.Fatalf("unexpected fromKey %q", eRec.FromKey.String())
	}
	if eRec.ToKey.String() != model.NewUTF8Key(model.KindNode, "", "v-200").String() {
		t.Fatalf("unexpected toKey %q", eRec.ToKey.String())
	}
	if eRec.Label != "TRANSFERRED" || !eRec.Directed {
		t.Fatalf("unexpected label/directed: %+v", eRec)
	}
	if got := eRec.Properties["weight"]; got.Kind != model.ValFloat64 || got.Float64 != 1.25 {
		t.Fatalf("weight = %+v, want Float64(1.25)", got)
	}
	if got := eRec.Properties["hops"]; got.Kind != model.ValInt64 || got.Int64 != 2 {
		t.Fatalf("hops = %+v, want Int64(2)", got)
	}
	if got := eRec.Properties["channel"]; got.Kind != model.ValString || got.Str != "wire" {
		t.Fatalf("channel = %+v, want String(wire)", got)
	}
	for _, sysKey := range []string{"_isEdge", "_vertexId", "_sink", "_rid", "_ts", "partitionKey"} {
		if _, exists := eRec.Properties[sysKey]; exists {
			t.Fatalf("expected reserved field %q to be excluded from edge properties", sysKey)
		}
	}
}

func TestBuildKeysetQuery(t *testing.T) {
	q1, p1 := BuildKeysetQuery("SELECT * FROM c ORDER BY c.id ASC", "")
	if q1 != "SELECT * FROM c ORDER BY c.id ASC" || len(p1) != 0 {
		t.Fatalf("unexpected initial query: %q (%v)", q1, p1)
	}

	q2, p2 := BuildKeysetQuery("SELECT * FROM c ORDER BY c.id ASC", "v-100")
	wantQ2 := "SELECT * FROM c WHERE c.id > @last_id ORDER BY c.id ASC"
	if q2 != wantQ2 || len(p2) != 1 || p2[0].Name != "@last_id" || p2[0].Value != "v-100" {
		t.Fatalf("unexpected keyset query without WHERE: %q (%v)", q2, p2)
	}

	q3, p3 := BuildKeysetQuery("SELECT * FROM c WHERE c.docType = 'vertex' ORDER BY c.id ASC", "v-100")
	wantQ3 := "SELECT * FROM c WHERE (c.docType = 'vertex') AND c.id > @last_id ORDER BY c.id ASC"
	if q3 != wantQ3 || len(p3) != 1 {
		t.Fatalf("unexpected keyset query with WHERE: %q", q3)
	}
}

func TestCosmosRetryDelay(t *testing.T) {
	timeout := &url.Error{Op: "Post", Err: context.DeadlineExceeded}
	if delay, ok := cosmosRetryDelay(timeout, 0); !ok || delay <= 0 {
		t.Fatal("SDK request timeout must allow a delayed page retry")
	}
	hdr := make(http.Header)
	hdr.Set("x-ms-retry-after-ms", "1500")
	err429 := &azcore.ResponseError{
		StatusCode:  http.StatusTooManyRequests,
		ErrorCode:   "TooManyRequests",
		RawResponse: &http.Response{StatusCode: http.StatusTooManyRequests, Header: hdr},
	}
	d, ok := cosmosRetryDelay(err429, 0)
	if !ok || d < 1500*time.Millisecond {
		t.Fatalf("expected retryable 429 with >=1500ms delay, got ok=%v delay=%v", ok, d)
	}

	err404 := &azcore.ResponseError{
		StatusCode: http.StatusNotFound,
		ErrorCode:  "NotFound",
	}
	if _, ok := cosmosRetryDelay(err404, 0); ok {
		t.Fatalf("expected 404 not to be retryable")
	}
	if _, ok := cosmosRetryDelay(context.Canceled, 0); ok {
		t.Fatalf("expected context.Canceled not to be retryable")
	}
}

func TestReaderPKRangeExpansionAndResume(t *testing.T) {
	var throttledOnce atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pkranges") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"PartitionKeyRanges":[{"id":"1"},{"id":"0"}]}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/docs") {
			if !throttledOnce.Swap(true) {
				w.Header().Set("x-ms-retry-after-ms", "10")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"code":"429"}`))
				return
			}
			pkRangeID := r.Header.Get("x-ms-documentdb-partitionkeyrangeid")
			if pkRangeID == "" {
				t.Errorf("expected x-ms-documentdb-partitionkeyrangeid header")
			}
			var body struct {
				Query string `json:"query"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(body.Query, "COUNT(1)") {
				if strings.Contains(body.Query, "kind = 'node'") {
					_, _ = w.Write([]byte(`{"Documents":[2]}`))
				} else {
					_, _ = w.Write([]byte(`{"Documents":[1]}`))
				}
				return
			}
			isC0 := strings.Contains(r.URL.Path, "/colls/c0/")
			prefix := "c1"
			if isC0 {
				prefix = "c0"
			}
			if strings.Contains(body.Query, "kind = 'node'") {
				cont := r.Header.Get("x-ms-continuation")
				if cont == "" {
					w.Header().Set("x-ms-continuation", "page2")
					_, _ = w.Write([]byte(`{"Documents":[{"id":"` + prefix + `-` + pkRangeID + `-n1","kind":"node","label":"Supplier","name":"A"}]}`))
				} else {
					_, _ = w.Write([]byte(`{"Documents":[{"id":"` + prefix + `-` + pkRangeID + `-n2","kind":"node","label":"Supplier","name":"B"}]}`))
				}
				return
			}
			_, _ = w.Write([]byte(`{"Documents":[{"id":"` + prefix + `-` + pkRangeID + `-e1","kind":"edge","label":"SUPPLIES","from":"c0-0-n1","to":"c0-0-n2"}]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	testKey := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	directed := true
	cfg := config.CosmosConfig{
		Endpoint: srv.URL,
		Database: "testdb",
		Mode:     "nosql",
		PageSize: 1,
		Nodes: []config.CosmosNodeMapping{
			{
				Container:     "c0,c1",
				Query:         "SELECT * FROM c WHERE c.kind = 'node'",
				KeyPointer:    "/id",
				LabelsPointer: "/label",
			},
		},
		Edges: []config.CosmosEdgeMapping{
			{
				Container:    "c0,c1",
				Query:        "SELECT * FROM c WHERE c.kind = 'edge'",
				KeyPointer:   "/id",
				FromPointer:  "/from",
				ToPointer:    "/to",
				LabelPointer: "/label",
				Directed:     &directed,
			},
		},
	}

	ctx := context.Background()
	rd, err := NewReader(ctx, cfg, WithKey(testKey))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer rd.Close()

	insp, err := rd.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if insp.EstimatedNodes != 8 || insp.EstimatedEdges != 4 {
		t.Fatalf("unexpected counts: nodes=%d edges=%d, want 8 and 4", insp.EstimatedNodes, insp.EstimatedEdges)
	}

	it, err := rd.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes: %v", err)
	}
	var ids []string
	var cursors []model.Cursor
	for {
		rec, ok, err := it.Next(ctx)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			break
		}
		ids = append(ids, rec.Key.String())
		cursors = append(cursors, rec.Cursor)
	}
	_ = it.Close()
	rawWant := []string{
		"c0-0-n1", "c1-0-n1", "c0-1-n1", "c1-1-n1",
		"c0-0-n2", "c1-0-n2", "c0-1-n2", "c1-1-n2",
	}
	wantIDs := make([]string, len(rawWant))
	for i, w := range rawWant {
		wantIDs[i] = model.NewUTF8Key(model.KindNode, "", w).String()
	}
	if !reflect.DeepEqual(ids, wantIDs) {
		t.Fatalf("round-robin node IDs = %v, want %v", ids, wantIDs)
	}

	for cut := 0; cut < len(cursors); cut++ {
		rawCur, err := json.Marshal(cursors[cut])
		if err != nil {
			t.Fatalf("marshal cursor[%d]: %v", cut, err)
		}
		var persisted model.Cursor
		if err := json.Unmarshal(rawCur, &persisted); err != nil {
			t.Fatalf("unmarshal cursor[%d]: %v", cut, err)
		}
		resumedIt, err := rd.OpenNodes(ctx, &persisted)
		if err != nil {
			t.Fatalf("OpenNodes(resume=%d): %v", cut, err)
		}
		var resumedIDs []string
		for {
			rec, ok, err := resumedIt.Next(ctx)
			if err != nil {
				t.Fatalf("resumed Next(cut=%d): %v", cut, err)
			}
			if !ok {
				break
			}
			resumedIDs = append(resumedIDs, rec.Key.String())
		}
		_ = resumedIt.Close()
		wantTail := wantIDs[cut+1:]
		if len(wantTail) == 0 {
			wantTail = nil
		}
		if !reflect.DeepEqual(resumedIDs, wantTail) {
			t.Fatalf("resumed node IDs at cut=%d: got %v, want %v", cut, resumedIDs, wantTail)
		}
	}
}

func TestReaderGremlinRoundRobinMidPageAndUnevenPKRangesResume(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pkranges") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"PartitionKeyRanges":[{"id":"0"},{"id":"1"}]}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/docs") {
			pkRangeID := r.Header.Get("x-ms-documentdb-partitionkeyrangeid")
			cont := r.Header.Get("x-ms-continuation")
			isG0 := strings.Contains(r.URL.Path, "/colls/g0/")
			unitKey := "g1-" + pkRangeID
			if isG0 {
				unitKey = "g0-" + pkRangeID
			}
			w.Header().Set("Content-Type", "application/json")

			switch unitKey {
			case "g0-0":
				if cont == "" {
					w.Header().Set("x-ms-continuation", "g00-p2")
					_, _ = w.Write([]byte(`{"Documents":[
						{"id":"v-g00-1","label":"Product","partitionKey":"p"},
						{"id":"e-g00-1","label":"CONTAINS","_isEdge":true,"_vertexId":"v-g00-1","_sink":"v-g00-2","partitionKey":"p"},
						{"id":"v-g00-2","label":"Product","partitionKey":"p"}
					]}`))
					return
				}
				_, _ = w.Write([]byte(`{"Documents":[
					{"id":"v-g00-3","label":"Product","partitionKey":"p"},
					{"id":"e-g00-2","label":"CONTAINS","_isEdge":true,"_vertexId":"v-g00-2","_sink":"v-g00-3","partitionKey":"p"}
				]}`))
				return
			case "g1-0":
				// Empty PK range
				_, _ = w.Write([]byte(`{"Documents":[]}`))
				return
			case "g0-1":
				// Single page
				_, _ = w.Write([]byte(`{"Documents":[
					{"id":"e-g01-1","label":"CONTAINS","_isEdge":true,"_vertexId":"v-g00-1","_sink":"v-g01-1","partitionKey":"p"},
					{"id":"v-g01-1","label":"Product","partitionKey":"p"}
				]}`))
				return
			case "g1-1":
				// Three pages, middle page has only edges for vertex scan
				switch cont {
				case "":
					w.Header().Set("x-ms-continuation", "g11-p2")
					_, _ = w.Write([]byte(`{"Documents":[
						{"id":"v-g11-1","label":"Product","partitionKey":"p"},
						{"id":"v-g11-2","label":"Product","partitionKey":"p"}
					]}`))
				case "g11-p2":
					w.Header().Set("x-ms-continuation", "g11-p3")
					_, _ = w.Write([]byte(`{"Documents":[
						{"id":"e-g11-1","label":"CONTAINS","_isEdge":true,"_vertexId":"v-g11-1","_sink":"v-g11-2","partitionKey":"p"}
					]}`))
				default:
					_, _ = w.Write([]byte(`{"Documents":[
						{"id":"v-g11-3","label":"Product","partitionKey":"p"}
					]}`))
				}
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	testKey := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	cfg := config.CosmosConfig{
		Endpoint: srv.URL,
		Database: "testdb",
		Mode:     "gremlin",
		PageSize: 3,
		Gremlin: &config.CosmosGremlinSpec{
			Containers: []string{"g0", "g1"},
		},
	}

	ctx := context.Background()
	rd, err := NewReader(ctx, cfg, WithKey(testKey))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer rd.Close()

	// Full node scan + resume from every record index.
	nit, err := rd.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes: %v", err)
	}
	var nodeIDs []string
	var nodeCursors []model.Cursor
	for {
		rec, ok, err := nit.Next(ctx)
		if err != nil {
			t.Fatalf("node Next: %v", err)
		}
		if !ok {
			break
		}
		nodeIDs = append(nodeIDs, rec.Key.String())
		nodeCursors = append(nodeCursors, rec.Cursor)
	}
	_ = nit.Close()
	if len(nodeIDs) != 7 {
		t.Fatalf("got %d nodes (%v), want 7", len(nodeIDs), nodeIDs)
	}
	for cut := 0; cut < len(nodeCursors); cut++ {
		raw, err := json.Marshal(nodeCursors[cut])
		if err != nil {
			t.Fatalf("marshal node cursor[%d]: %v", cut, err)
		}
		var persisted model.Cursor
		if err := json.Unmarshal(raw, &persisted); err != nil {
			t.Fatalf("unmarshal node cursor[%d]: %v", cut, err)
		}
		rit, err := rd.OpenNodes(ctx, &persisted)
		if err != nil {
			t.Fatalf("OpenNodes(cut=%d): %v", cut, err)
		}
		var tail []string
		for {
			rec, ok, err := rit.Next(ctx)
			if err != nil {
				t.Fatalf("resumed node Next(cut=%d): %v", cut, err)
			}
			if !ok {
				break
			}
			tail = append(tail, rec.Key.String())
		}
		_ = rit.Close()
		want := nodeIDs[cut+1:]
		if len(want) == 0 {
			want = nil
		}
		if !reflect.DeepEqual(tail, want) {
			t.Fatalf("resumed nodes at cut=%d: got %v, want %v", cut, tail, want)
		}
	}

	// Full edge scan + resume from every record index.
	eit, err := rd.OpenEdges(ctx, nil)
	if err != nil {
		t.Fatalf("OpenEdges: %v", err)
	}
	var edgeIDs []string
	var edgeCursors []model.Cursor
	for {
		rec, ok, err := eit.Next(ctx)
		if err != nil {
			t.Fatalf("edge Next: %v", err)
		}
		if !ok {
			break
		}
		edgeIDs = append(edgeIDs, rec.Key.String())
		edgeCursors = append(edgeCursors, rec.Cursor)
	}
	_ = eit.Close()
	if len(edgeIDs) != 4 {
		t.Fatalf("got %d edges (%v), want 4", len(edgeIDs), edgeIDs)
	}
	for cut := 0; cut < len(edgeCursors); cut++ {
		raw, err := json.Marshal(edgeCursors[cut])
		if err != nil {
			t.Fatalf("marshal edge cursor[%d]: %v", cut, err)
		}
		var persisted model.Cursor
		if err := json.Unmarshal(raw, &persisted); err != nil {
			t.Fatalf("unmarshal edge cursor[%d]: %v", cut, err)
		}
		rit, err := rd.OpenEdges(ctx, &persisted)
		if err != nil {
			t.Fatalf("OpenEdges(cut=%d): %v", cut, err)
		}
		var tail []string
		for {
			rec, ok, err := rit.Next(ctx)
			if err != nil {
				t.Fatalf("resumed edge Next(cut=%d): %v", cut, err)
			}
			if !ok {
				break
			}
			tail = append(tail, rec.Key.String())
		}
		_ = rit.Close()
		want := edgeIDs[cut+1:]
		if len(want) == 0 {
			want = nil
		}
		if !reflect.DeepEqual(tail, want) {
			t.Fatalf("resumed edges at cut=%d: got %v, want %v", cut, tail, want)
		}
	}
}

func TestGremlinDuplicateIDsAcrossPartitions(t *testing.T) {
	spec := &config.CosmosGremlinSpec{PartitionKeyProperty: "partitionKey"}
	vertex := func(pk string) model.Key {
		n, err := ParseGremlinVertexDocument(map[string]any{"id": "same", "label": "Node", "partitionKey": pk}, spec, false)
		if err != nil {
			t.Fatal(err)
		}
		return n.Key
	}
	doc := map[string]any{"id": "link", "label": "R", "partitionKey": "one", "_vertexId": "same", "_sink": "same", "_sinkPartition": "two"}
	e, err := ParseGremlinEdgeDocument(doc, spec)
	if err != nil {
		t.Fatal(err)
	}
	if e.FromKey == e.ToKey || e.FromKey != vertex("one") || e.ToKey != vertex("two") {
		t.Fatal("incorrect partition binding")
	}
	delete(doc, "_sinkPartition")
	if _, err = ParseGremlinEdgeDocument(doc, spec); err == nil {
		t.Fatal("missing sink partition")
	}
}

func TestInjected429RetriesSameContinuation(t *testing.T) {
	log := filepath.Join(t.TempDir(), "events")
	t.Setenv("PGGQL_COSMOS_INJECT_429_COUNT", "2")
	t.Setenv("PGGQL_COSMOS_429_LOG", log)
	var received atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("x-ms-continuation") != "private-page" {
			t.Error("lost cursor")
		}
		received.Add(1)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	r := &Reader{rawHTTPClient: srv.Client(), key: "dGVzdA=="}
	if err := r.armThrottleTest(); err != nil {
		t.Fatal(err)
	}
	body, _, err := r.doCosmosREST(context.Background(), "POST", "docs", "test", srv.URL, nil, func(h http.Header) { h.Set("x-ms-continuation", "private-page") })
	if err != nil || string(body) != "ok" || received.Load() != 1 {
		t.Fatal(err, string(body))
	}
	b, err := os.ReadFile(log)
	if err != nil || strings.Contains(string(b), "private-page") || strings.Count(string(b), `"status":429`) != 2 {
		t.Fatal(string(b), err)
	}
}

func TestRecordCharge(t *testing.T) {
	path := filepath.Join(t.TempDir(), "charges.txt")
	resp := &http.Response{StatusCode: 200, Header: http.Header{}}
	for _, raw := range []string{"", "-1", "NaN", "Inf", "missing"} {
		resp.Header.Set("x-ms-request-charge", raw)
		if err := recordCharge(path, "/dbs/x/colls/y/docs", resp); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
	for _, raw := range []string{"1.20", "0", "3.54"} {
		resp.Header.Set("x-ms-request-charge", raw)
		if err := recordCharge(path, "/docs", resp); err != nil {
			t.Fatal(err)
		}
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "1.20\n0\n3.54\n" {
		t.Fatalf("%q %v", data, err)
	}
}

func TestRESTTruncatedPageRetriesSameCursor(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("x-ms-continuation") != "cursor-secret" {
			t.Error("changed cursor")
		}
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Length", "100")
			w.Header().Set("x-ms-continuation", "untrusted")
			w.Write([]byte("partial"))
			return
		}
		w.Header().Set("x-ms-continuation", "next")
		w.Write([]byte("complete"))
	}))
	defer srv.Close()
	r := &Reader{rawHTTPClient: srv.Client(), key: "dGVzdA=="}
	body, hdr, err := r.doCosmosREST(context.Background(), "POST", "docs", "test", srv.URL, nil,
		func(h http.Header) { h.Set("x-ms-continuation", "cursor-secret") })
	if err != nil || string(body) != "complete" || hdr.Get("x-ms-continuation") != "next" || calls.Load() != 2 {
		t.Fatalf("body=%q calls=%d err=%v", body, calls.Load(), err)
	}
}

func TestHTTPThrottleTrace(t *testing.T) {
	log := filepath.Join(t.TempDir(), "trace")
	t.Setenv("PGGQL_COSMOS_RETRY_LOG", log)
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("x-ms-activity-id", "secret-id")
		if calls.Add(1) == 1 {
			w.Header().Set("x-ms-retry-after-ms", "50")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	r := &Reader{rawHTTPClient: srv.Client(), key: "dGVzdA=="}
	_, _, err := r.doCosmosREST(context.Background(), "POST", "docs", "test", srv.URL+"/secret-container", []byte("secret-query"),
		func(h http.Header) { h.Set("x-ms-continuation", "secret-cursor") })
	if err != nil {
		t.Fatal(err)
	}
	trace, err := os.ReadFile(log)
	if err != nil || strings.Contains(string(trace), "secret") {
		t.Fatal("invalid trace", err)
	}
	var first, last struct {
		Call, Attempt, Status, WaitNs, RetryAfterMs int64
		Request, Activity                           string
		Synthetic                                   bool
	}
	d := json.NewDecoder(strings.NewReader(string(trace)))
	if d.Decode(&first) != nil || d.Decode(&last) != nil || first.Status != 429 || first.Synthetic ||
		first.Attempt != 1 || first.RetryAfterMs != 50 || first.WaitNs < 50000000 || first.Activity == "" ||
		last.Call != first.Call || first.Request == "" || first.Request != last.Request || last.Attempt != 2 || last.Status != 200 {
		t.Fatalf("wrong trace %s", trace)
	}
}

func TestPageTimeoutDoesNotCancelJob(t *testing.T) {
	for _, kind := range []string{"headers", "body", "job"} {
		t.Run(kind, func(t *testing.T) {
			log := filepath.Join(t.TempDir(), "trace")
			t.Setenv("PGGQL_COSMOS_RETRY_LOG", log)
			var n atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Header.Get("x-ms-continuation") != "original" {
					t.Error("changed cursor")
				}
				if n.Add(1) == 1 {
					if kind == "body" {
						w.Header().Set("Content-Length", "999")
						w.Header().Set("x-ms-continuation", "partial")
						w.Write([]byte("truncated"))
						w.(http.Flusher).Flush()
					}
					<-req.Context().Done()
					return
				}
				w.Write([]byte("page"))
			}))
			defer srv.Close()
			client := srv.Client()
			// Leave room for the loopback connection under -race and parallel
			// builds. The first handler waits for cancellation, so only the
			// request or job deadline can release it.
			deadline := 10 * time.Second
			client.Timeout = time.Second
			if kind == "job" {
				deadline, client.Timeout = client.Timeout, deadline
			}
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			r := &Reader{rawHTTPClient: client, key: "dGVzdA=="}
			body, _, err := r.doCosmosREST(ctx, "GET", "docs", "container", srv.URL, nil, func(h http.Header) { h.Set("x-ms-continuation", "original") })
			if kind == "job" {
				if ctx.Err() != context.DeadlineExceeded || err == nil || n.Load() != 1 {
					t.Fatalf("retry past job deadline: calls=%d err=%v", n.Load(), err)
				}
			} else if err != nil || n.Load() != 2 || string(body) != "page" {
				t.Fatalf("failed to retry page: calls=%d body=%q err=%v", n.Load(), body, err)
			} else {
				var first, last struct {
					Timeout                bool
					Peer, Request, Failure string
					StartedNs, ObservedNs  int64
				}
				trace, err := os.ReadFile(log)
				d := json.NewDecoder(strings.NewReader(string(trace)))
				if err != nil || d.Decode(&first) != nil || d.Decode(&last) != nil ||
					!first.Timeout || last.Timeout || first.StartedNs >= first.ObservedNs ||
					first.ObservedNs >= last.StartedNs || first.Request != last.Request ||
					len(first.Peer) != 64 || first.Peer != last.Peer || strings.Contains(string(trace), "127.0.0.1") ||
					(kind == "body") != (first.Failure == "body") {
					t.Fatalf("invalid timeout observations: %s", trace)
				}
			}
		})
	}
}

// HTTP/2 can keep a connection available after an individual stream times out.
// Model a stale gateway that will never answer another request on that socket.
func TestTimedOutGatewayIsNotReused(t *testing.T) {
	var first atomic.Pointer[string]
	var calls atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.ProtoMajor != 2 {
			t.Error("test requires HTTP/2")
		}
		calls.Add(1)
		first.CompareAndSwap(nil, &req.RemoteAddr)
		if *first.Load() == req.RemoteAddr {
			w.Write([]byte("part"))
			w.(http.Flusher).Flush()
			<-req.Context().Done()
			return
		}
		w.Write([]byte("page"))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	tr := newShardedCosmosRoundTripper(2).(*shardedCosmosRoundTripper)
	for _, shard := range tr.shards {
		shard.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
		shard.ForceAttemptHTTP2 = true
	}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: time.Second}
	r := &Reader{rawHTTPClient: client, key: "dGVzdA=="}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The first retry uses the other shard. The next page cycles back.
	for range 2 {
		body, _, err := r.doCosmosREST(ctx, "GET", "docs", "container", srv.URL, nil, nil)
		if err != nil || string(body) != "page" {
			t.Fatalf("body=%q err=%v", body, err)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("stale connection caused another timeout: %d requests, want 3", calls.Load())
	}
}
