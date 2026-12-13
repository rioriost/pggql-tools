package cosmos

import (
	"reflect"
	"testing"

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
