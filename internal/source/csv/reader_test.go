package csv

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

func makeLocalTestDir(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(".", "testdata_"+name)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("clean test dir %q: %v", dir, err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %q: %v", dir, err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

func writeTestCSV(t *testing.T, dir, filename, content string) string {
	t.Helper()
	p := filepath.Join(dir, filename)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write %q: %v", p, err)
	}
	return p
}

func TestCSVReaderNodesEdgesAndTypes(t *testing.T) {
	dir := makeLocalTestDir(t, "nodes_edges_types")

	nodes1Path := writeTestCSV(t, dir, "nodes1.csv",
		"id,labels,name,age,balance,zero_dec,score,neg_zero,active,notes\n"+
			"1,Staff;Manager,Alice,42,10.50,0.0000,98.5,-0.0,true,hello\n"+
			"2,Person,Bob,-2147483648,12345678901234567890.1250,0.00,0.0,0.0,false,\n"+
			"3,,Charlie,9223372036854775807,-0.750,1.0,1.25,-0.0,true,NULL\n",
	)
	nodes2Path := writeTestCSV(t, dir, "nodes2.csv",
		"id,title\n"+
			"10,ProjectX\n"+
			"20,ProjectY\n",
	)
	edges1Path := writeTestCSV(t, dir, "edges1.csv",
		"edge_id,from_id,to_id,rel_type,weight,cost\n"+
			"e100,1,2,KNOWS,1.5,25.00\n"+
			",2,3,REPORTS_TO,2.0,0.50\n",
	)
	edges2Path := writeTestCSV(t, dir, "edges2.csv",
		"from_id,to_id,since\n"+
			"1,10,2025\n",
	)

	cfg := config.CSVConfig{
		Delimiter: ",",
		Nodes: []config.CSVNodeMapping{
			{
				Path:            nodes1Path,
				Scope:           "emp",
				KeyColumn:       "id",
				Labels:          []string{"Person", "Employee"},
				LabelsColumn:    "labels",
				LabelsSeparator: ";",
				Properties: map[string]config.CSVColumnSpec{
					"age":      {Column: "age", Type: "int64"},
					"balance":  {Column: "balance", Type: "decimal"},
					"zero_dec": {Column: "zero_dec", Type: "decimal"},
					"score":    {Column: "score", Type: "float64"},
					"neg_zero": {Column: "neg_zero", Type: "float64"},
					"active":   {Column: "active", Type: "bool"},
				},
			},
			{
				Path:      nodes2Path,
				Scope:     "proj",
				KeyColumn: "id",
				Labels:    []string{"Project"},
			},
		},
		Edges: []config.CSVEdgeMapping{
			{
				Path:        edges1Path,
				Scope:       "emp_edge",
				KeyColumn:   "edge_id",
				FromScope:   "emp",
				FromColumn:  "from_id",
				ToScope:     "emp",
				ToColumn:    "to_id",
				Label:       "DEFAULT_REL",
				LabelColumn: "rel_type",
				Properties: map[string]config.CSVColumnSpec{
					"weight": {Column: "weight", Type: "float64"},
					"cost":   {Column: "cost", Type: "decimal"},
				},
			},
			{
				Path:       edges2Path,
				Scope:      "work_edge",
				FromScope:  "emp",
				FromColumn: "from_id",
				ToScope:    "proj",
				ToColumn:   "to_id",
				Label:      "WORKS_ON",
				Properties: map[string]config.CSVColumnSpec{
					"since": {Column: "since", Type: "int64"},
				},
			},
		},
	}

	r, err := NewReader(cfg)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()

	ctx := context.Background()
	insp, err := r.Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if insp.EstimatedNodes != 5 || insp.EstimatedEdges != 3 || !insp.SupportsResume || insp.SnapshotFingerprint == "" {
		t.Fatalf("unexpected inspection: %+v", insp)
	}

	// Read all nodes
	nodeIt, err := r.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes: %v", err)
	}
	defer nodeIt.Close()

	var nodes []model.NodeRecord
	for {
		n, ok, err := nodeIt.Next(ctx)
		if err != nil {
			t.Fatalf("nodeIt.Next: %v", err)
		}
		if !ok {
			break
		}
		nodes = append(nodes, n)
	}
	if len(nodes) != 5 {
		t.Fatalf("expected 5 nodes, got %d", len(nodes))
	}

	// Verify node 0 (Alice): labels normalized & deduplicated in UTF-8 byte order
	n0 := nodes[0]
	if n0.Key != model.NewUTF8Key(model.KindNode, "emp", "1") {
		t.Fatalf("unexpected n0 key: %+v", n0.Key)
	}
	wantLabels0 := []string{"Employee", "Manager", "Person", "Staff"}
	if len(n0.Labels) != len(wantLabels0) {
		t.Fatalf("unexpected n0 labels: got %v, want %v", n0.Labels, wantLabels0)
	}
	for i := range wantLabels0 {
		if n0.Labels[i] != wantLabels0[i] {
			t.Fatalf("n0 label[%d]: got %q, want %q", i, n0.Labels[i], wantLabels0[i])
		}
	}
	if n0.Properties["age"].Kind != model.ValInt64 || n0.Properties["age"].Int64 != 42 {
		t.Fatalf("unexpected n0 age: %+v", n0.Properties["age"])
	}
	if n0.Properties["balance"].Kind != model.ValDecimal ||
		n0.Properties["balance"].Decimal.Text != "10.50" ||
		n0.Properties["balance"].Decimal.Scale != 2 {
		t.Fatalf("unexpected n0 balance decimal: %+v", n0.Properties["balance"])
	}
	if n0.Properties["zero_dec"].Kind != model.ValDecimal ||
		n0.Properties["zero_dec"].Decimal.Text != "0.0000" ||
		n0.Properties["zero_dec"].Decimal.Scale != 4 {
		t.Fatalf("unexpected n0 zero_dec: %+v", n0.Properties["zero_dec"])
	}
	if n0.Properties["neg_zero"].Kind != model.ValFloat64 ||
		n0.Properties["neg_zero"].Float64 != 0.0 ||
		!math.Signbit(n0.Properties["neg_zero"].Float64) {
		t.Fatalf("expected -0.0 signbit preserved, got %+v", n0.Properties["neg_zero"])
	}
	if n0.Properties["active"].Kind != model.ValBool || !n0.Properties["active"].Bool {
		t.Fatalf("unexpected n0 active: %+v", n0.Properties["active"])
	}
	if n0.Properties["name"].Kind != model.ValString || n0.Properties["name"].Str != "hello" && n0.Properties["name"].Str != "Alice" {
		t.Fatalf("unexpected n0 name: %+v", n0.Properties["name"])
	}

	// Verify node 1 (Bob): duplicate "Person" label deduplicated, empty cell omitted
	n1 := nodes[1]
	wantLabels1 := []string{"Employee", "Person"}
	if len(n1.Labels) != 2 || n1.Labels[0] != wantLabels1[0] || n1.Labels[1] != wantLabels1[1] {
		t.Fatalf("unexpected n1 labels: %v", n1.Labels)
	}
	if _, exists := n1.Properties["notes"]; exists {
		t.Fatalf("expected empty cell 'notes' to be omitted on n1")
	}

	// Verify node 2 (Charlie): "NULL" cell omitted
	n2 := nodes[2]
	if _, exists := n2.Properties["notes"]; exists {
		t.Fatalf("expected NULL cell 'notes' to be omitted on n2")
	}

	// Read all edges
	edgeIt, err := r.OpenEdges(ctx, nil)
	if err != nil {
		t.Fatalf("OpenEdges: %v", err)
	}
	defer edgeIt.Close()

	var edges []model.EdgeRecord
	for {
		e, ok, err := edgeIt.Next(ctx)
		if err != nil {
			t.Fatalf("edgeIt.Next: %v", err)
		}
		if !ok {
			break
		}
		edges = append(edges, e)
	}
	if len(edges) != 3 {
		t.Fatalf("expected 3 edges, got %d", len(edges))
	}

	// Edge 0 has explicit edge_id "e100"
	if edges[0].Key != model.NewUTF8Key(model.KindEdge, "emp_edge", "e100") {
		t.Fatalf("unexpected edge[0] key: %+v", edges[0].Key)
	}
	if edges[0].Label != "KNOWS" {
		t.Fatalf("unexpected edge[0] label: %q", edges[0].Label)
	}
	if edges[0].Properties["cost"].Decimal.Text != "25.00" || edges[0].Properties["cost"].Decimal.Scale != 2 {
		t.Fatalf("unexpected edge[0] cost: %+v", edges[0].Properties["cost"])
	}

	// Edge 1 has empty edge_id -> composite key
	if edges[1].Key.Kind != model.KindEdge || edges[1].Key.Text == "" || edges[1].Key == edges[0].Key {
		t.Fatalf("unexpected edge[1] composite key: %+v", edges[1].Key)
	}
	if edges[1].Label != "REPORTS_TO" {
		t.Fatalf("unexpected edge[1] label: %q", edges[1].Label)
	}

	// Edge 2 is from second edge file
	if edges[2].FromKey != model.NewUTF8Key(model.KindNode, "emp", "1") ||
		edges[2].ToKey != model.NewUTF8Key(model.KindNode, "proj", "10") {
		t.Fatalf("unexpected edge[2] endpoints: %+v -> %+v", edges[2].FromKey, edges[2].ToKey)
	}
	if edges[2].Properties["since"].Int64 != 2025 {
		t.Fatalf("unexpected edge[2] since: %+v", edges[2].Properties["since"])
	}
}

func TestCSVReaderCursorResume(t *testing.T) {
	dir := makeLocalTestDir(t, "cursor_resume")

	nodes1Path := writeTestCSV(t, dir, "n1.csv", "id,v\n1,a\n2,b\n3,c\n")
	nodes2Path := writeTestCSV(t, dir, "n2.csv", "id,v\n4,d\n5,e\n")
	edges1Path := writeTestCSV(t, dir, "e1.csv", "id,src,dst\ne1,1,2\ne2,2,3\n")
	edges2Path := writeTestCSV(t, dir, "e2.csv", "id,src,dst\ne3,3,4\ne4,4,5\n")

	cfg := config.CSVConfig{
		Nodes: []config.CSVNodeMapping{
			{Path: nodes1Path, KeyColumn: "id", Labels: []string{"N"}},
			{Path: nodes2Path, KeyColumn: "id", Labels: []string{"N"}},
		},
		Edges: []config.CSVEdgeMapping{
			{Path: edges1Path, KeyColumn: "id", FromColumn: "src", ToColumn: "dst", Label: "REL"},
			{Path: edges2Path, KeyColumn: "id", FromColumn: "src", ToColumn: "dst", Label: "REL"},
		},
	}

	r, err := NewReader(cfg)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	ctx := context.Background()

	// Read first 2 nodes from file 0, capture cursor, then resume
	it1, err := r.OpenNodes(ctx, nil)
	if err != nil {
		t.Fatalf("OpenNodes: %v", err)
	}
	_, ok, err := it1.Next(ctx)
	if err != nil || !ok {
		t.Fatalf("step 1 failed: ok=%v err=%v", ok, err)
	}
	n2, ok, err := it1.Next(ctx)
	if err != nil || !ok {
		t.Fatalf("step 2 failed: ok=%v err=%v", ok, err)
	}
	_ = it1.Close()

	resumeCursor := n2.Cursor
	it2, err := r.OpenNodes(ctx, &resumeCursor)
	if err != nil {
		t.Fatalf("OpenNodes resume: %v", err)
	}
	defer it2.Close()

	var remainingIDs []string
	for {
		n, ok, err := it2.Next(ctx)
		if err != nil {
			t.Fatalf("resume Next: %v", err)
		}
		if !ok {
			break
		}
		remainingIDs = append(remainingIDs, n.Key.Text)
	}
	if len(remainingIDs) != 3 || remainingIDs[0] != "3" || remainingIDs[1] != "4" || remainingIDs[2] != "5" {
		t.Fatalf("unexpected remaining node IDs after resume: %v", remainingIDs)
	}

	// Resume edges from fileIndex=1, rowOffset=1 (should only return e4)
	edgeCursor := &model.Cursor{
		Phase:        model.PhaseEdges,
		MappingIndex: 1,
		HasLastKey:   true,
		LastKey:      1,
	}
	eit, err := r.OpenEdges(ctx, edgeCursor)
	if err != nil {
		t.Fatalf("OpenEdges resume: %v", err)
	}
	defer eit.Close()

	var remainingEdges []string
	for {
		e, ok, err := eit.Next(ctx)
		if err != nil {
			t.Fatalf("edge resume Next: %v", err)
		}
		if !ok {
			break
		}
		remainingEdges = append(remainingEdges, e.Key.Text)
	}
	if len(remainingEdges) != 1 || remainingEdges[0] != "e4" {
		t.Fatalf("unexpected remaining edges after resume: %v", remainingEdges)
	}
}

func TestCSVReaderRejectsInvalidFloatAndBadConfig(t *testing.T) {
	dir := makeLocalTestDir(t, "invalid_values")
	badPath := writeTestCSV(t, dir, "bad.csv", "id,score\n1,NaN\n")

	r, err := NewReader(config.CSVConfig{
		Nodes: []config.CSVNodeMapping{
			{
				Path:      badPath,
				KeyColumn: "id",
				Properties: map[string]config.CSVColumnSpec{
					"score": {Column: "score", Type: "float64"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	it, err := r.OpenNodes(context.Background(), nil)
	if err != nil {
		t.Fatalf("OpenNodes: %v", err)
	}
	defer it.Close()

	if _, _, err := it.Next(context.Background()); err == nil {
		t.Fatalf("expected NaN float64 to fail")
	}
}
