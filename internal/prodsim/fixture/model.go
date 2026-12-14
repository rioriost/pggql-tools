// SPDX-License-Identifier: MIT

package fixture

import (
	"fmt"
	"math"
)

type Phase string

const (
	PhaseTiny Phase = "tiny"
	PhaseP0   Phase = "p0"
	PhaseP1   Phase = "p1"
	PhaseP2   Phase = "p2"
	PhaseP3   Phase = "p3"

	DefaultSeed     = uint64(20260829)
	ManifestVersion = 1
)

// VertexCSVHeader is the canonical CSV header written to every vertex shard.
var VertexCSVHeader = []string{
	"source_key",
	"external_id",
	"name",
	"region",
	"created_at",
	"status",
	"score",
	"active",
	"tier_rank",
	"global_seq",
	"unit_cost",
	"description",
}

// EdgeCSVHeader is the canonical CSV header written to every edge shard.
var EdgeCSVHeader = []string{
	"source_key",
	"relationship_id",
	"start_key",
	"end_key",
	"occurred_at",
	"quantity",
	"batch_epoch",
	"status",
	"distance_km",
	"expedited",
	"freight_cost",
	"notes",
}

type VertexSpec struct {
	Label    string `json:"label"`
	Count    int64  `json:"count"`
	FirstKey int64  `json:"firstKey"`
	IDOffset int64  `json:"idOffset,omitempty"`
}

type EdgeSpec struct {
	Type     string `json:"type"`
	Start    string `json:"startLabel"`
	End      string `json:"endLabel"`
	Count    int64  `json:"count"`
	FirstKey int64  `json:"firstKey"`
	IDOffset int64  `json:"idOffset,omitempty"`
}

type Plan struct {
	Phase       Phase        `json:"phase"`
	VertexTotal int64        `json:"vertexTotal"`
	EdgeTotal   int64        `json:"edgeTotal"`
	VertexSpecs []VertexSpec `json:"vertexSpecs"`
	EdgeSpecs   []EdgeSpec   `json:"edgeSpecs"`
}

type FileEntry struct {
	Path   string `json:"path"`
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Shard  int    `json:"shard"`
	Rows   int64  `json:"rows"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type DeltaKind string

const (
	DeltaAppend DeltaKind = "append"
	DeltaUpsert DeltaKind = "upsert"
)

type DeltaSpec struct {
	Kind      DeltaKind `json:"kind"`
	Percent   int       `json:"percent"`
	BasePhase Phase     `json:"basePhase"`
	BaseRoot  string    `json:"baseRootSha256"`
}

type Manifest struct {
	Version    int         `json:"version"`
	Seed       uint64      `json:"seed"`
	Shards     int         `json:"shards"`
	Plan       Plan        `json:"plan"`
	Delta      *DeltaSpec  `json:"delta,omitempty"`
	Files      []FileEntry `json:"files"`
	RootSHA256 string      `json:"rootSha256"`
}

// VertexRecord holds the deterministic scalar fields of a generated vertex.
type VertexRecord struct {
	SourceKey   int64
	ExternalID  string
	Name        string
	Region      string
	CreatedAt   string
	Status      string // empty string represents NULL
	Score       float64
	ScoreText   string
	Active      bool
	TierRank    int64
	GlobalSeq   int64
	UnitCost    string
	Description string
}

// CSVRow returns the 12 CSV column values matching VertexCSVHeader.
func (r VertexRecord) CSVRow() []string {
	activeStr := "false"
	if r.Active {
		activeStr = "true"
	}
	return []string{
		fmt.Sprintf("%d", r.SourceKey),
		r.ExternalID,
		r.Name,
		r.Region,
		r.CreatedAt,
		r.Status,
		r.ScoreText,
		activeStr,
		fmt.Sprintf("%d", r.TierRank),
		fmt.Sprintf("%d", r.GlobalSeq),
		r.UnitCost,
		r.Description,
	}
}

// EdgeRecord holds the deterministic scalar fields of a generated edge.
type EdgeRecord struct {
	SourceKey      int64
	RelationshipID string
	StartKey       int64
	EndKey         int64
	StartLabel     string
	EndLabel       string
	OccurredAt     string
	Quantity       int64
	BatchEpoch     int64
	Status         string
	DistanceKM     float64
	DistanceKMText string
	Expedited      bool
	FreightCost    string
	Notes          string
}

// CSVRow returns the 12 CSV column values matching EdgeCSVHeader.
func (r EdgeRecord) CSVRow() []string {
	expStr := "false"
	if r.Expedited {
		expStr = "true"
	}
	return []string{
		fmt.Sprintf("%d", r.SourceKey),
		r.RelationshipID,
		fmt.Sprintf("%d", r.StartKey),
		fmt.Sprintf("%d", r.EndKey),
		r.OccurredAt,
		fmt.Sprintf("%d", r.Quantity),
		fmt.Sprintf("%d", r.BatchEpoch),
		r.Status,
		r.DistanceKMText,
		expStr,
		r.FreightCost,
		r.Notes,
	}
}

type weightedVertex struct {
	label string
	full  int64
}

type weightedEdge struct {
	edgeType string
	start    string
	end      string
	full     int64
}

var vertexModel = []weightedVertex{
	{label: "Supplier", full: 2_000_000},
	{label: "Facility", full: 1_000_000},
	{label: "Product", full: 12_000_000},
	{label: "PurchaseOrder", full: 35_000_000},
	{label: "Shipment", full: 45_000_000},
	{label: "Lot", full: 30_000_000},
	{label: "Location", full: 5_000_000},
	{label: "Carrier", full: 500_000},
	{label: "Customer", full: 29_500_000},
}

var edgeModel = []weightedEdge{
	{edgeType: "SUPPLIES", start: "Supplier", end: "Product", full: 30_000_000},
	{edgeType: "PRODUCED_AT", start: "Product", end: "Facility", full: 25_000_000},
	{edgeType: "PLACED_WITH", start: "PurchaseOrder", end: "Supplier", full: 45_000_000},
	{edgeType: "CONTAINS", start: "PurchaseOrder", end: "Product", full: 85_000_000},
	{edgeType: "FULFILLS", start: "Shipment", end: "PurchaseOrder", full: 55_000_000},
	{edgeType: "ORIGINATES_AT", start: "Shipment", end: "Facility", full: 45_000_000},
	{edgeType: "DESTINED_FOR", start: "Shipment", end: "Location", full: 45_000_000},
	{edgeType: "CARRIED_BY", start: "Shipment", end: "Carrier", full: 30_000_000},
	{edgeType: "INCLUDED_IN", start: "Lot", end: "Shipment", full: 40_000_000},
}

// VertexLabels returns the 9 canonical supply-chain vertex labels in order.
func VertexLabels() []string {
	out := make([]string, len(vertexModel))
	for i, v := range vertexModel {
		out[i] = v.label
	}
	return out
}

// EdgeTypes returns the 9 canonical supply-chain edge types in order.
func EdgeTypes() []string {
	out := make([]string, len(edgeModel))
	for i, e := range edgeModel {
		out[i] = e.edgeType
	}
	return out
}

// VertexByLabel looks up a VertexSpec by label name.
func (p Plan) VertexByLabel(label string) (VertexSpec, bool) {
	for _, spec := range p.VertexSpecs {
		if spec.Label == label {
			return spec, true
		}
	}
	return VertexSpec{}, false
}

// EdgeByType looks up an EdgeSpec by edge type name.
func (p Plan) EdgeByType(edgeType string) (EdgeSpec, bool) {
	for _, spec := range p.EdgeSpecs {
		if spec.Type == edgeType {
			return spec, true
		}
	}
	return EdgeSpec{}, false
}

func BuildPlan(phase Phase) (Plan, error) {
	vertexTotal, edgeTotal, err := phaseTotals(phase)
	if err != nil {
		return Plan{}, err
	}
	vertexWeights := make([]int64, len(vertexModel))
	for index, item := range vertexModel {
		vertexWeights[index] = item.full
	}
	vertexCounts, err := allocate(vertexTotal, vertexWeights)
	if err != nil {
		return Plan{}, err
	}

	edgeWeights := make([]int64, len(edgeModel))
	for index, item := range edgeModel {
		edgeWeights[index] = item.full
	}
	edgeCounts, err := allocate(edgeTotal, edgeWeights)
	if err != nil {
		return Plan{}, err
	}

	vertices := make([]VertexSpec, len(vertexModel))
	var nextVertexKey int64 = 1
	for index, item := range vertexModel {
		vertices[index] = VertexSpec{
			Label:    item.label,
			Count:    vertexCounts[index],
			FirstKey: nextVertexKey,
		}
		nextVertexKey += vertexCounts[index]
	}

	edges := make([]EdgeSpec, len(edgeModel))
	var nextEdgeKey int64 = 1
	for index, item := range edgeModel {
		edges[index] = EdgeSpec{
			Type:     item.edgeType,
			Start:    item.start,
			End:      item.end,
			Count:    edgeCounts[index],
			FirstKey: nextEdgeKey,
		}
		nextEdgeKey += edgeCounts[index]
	}

	return Plan{
		Phase:       phase,
		VertexTotal: vertexTotal,
		EdgeTotal:   edgeTotal,
		VertexSpecs: vertices,
		EdgeSpecs:   edges,
	}, nil
}

func deltaPlan(basePhase Phase, kind DeltaKind) (Plan, error) {
	if kind != DeltaAppend && kind != DeltaUpsert {
		return Plan{}, fmt.Errorf("unsupported delta kind %q", kind)
	}
	if basePhase != PhaseP0 && basePhase != PhaseP1 && basePhase != PhaseP2 {
		return Plan{}, fmt.Errorf("unsupported delta base phase %q", basePhase)
	}
	base, err := BuildPlan(basePhase)
	if err != nil {
		return Plan{}, err
	}
	vertexWeights := make([]int64, len(vertexModel))
	for i, item := range vertexModel {
		vertexWeights[i] = item.full
	}
	vertexCounts, err := allocate(base.VertexTotal/100, vertexWeights)
	if err != nil {
		return Plan{}, err
	}
	edgeWeights := make([]int64, len(edgeModel))
	for i, item := range edgeModel {
		edgeWeights[i] = item.full
	}
	edgeCounts, err := allocate(base.EdgeTotal/100, edgeWeights)
	if err != nil {
		return Plan{}, err
	}

	plan := Plan{
		Phase:       basePhase,
		VertexTotal: base.VertexTotal / 100,
		EdgeTotal:   base.EdgeTotal / 100,
		VertexSpecs: make([]VertexSpec, len(base.VertexSpecs)),
		EdgeSpecs:   make([]EdgeSpec, len(base.EdgeSpecs)),
	}
	nextVertexKey := int64(1)
	if kind == DeltaAppend {
		nextVertexKey = base.VertexTotal + 1
	}
	for i, item := range base.VertexSpecs {
		count := vertexCounts[i]
		if count <= 0 || count > item.Count {
			return Plan{}, fmt.Errorf("invalid 1%% vertex count %d for %s", count, item.Label)
		}
		firstKey, offset := item.FirstKey, int64(0)
		if kind == DeltaAppend {
			firstKey, offset = nextVertexKey, item.Count
			nextVertexKey += count
		}
		plan.VertexSpecs[i] = VertexSpec{Label: item.Label, Count: count, FirstKey: firstKey, IDOffset: offset}
	}
	nextEdgeKey := int64(1)
	if kind == DeltaAppend {
		nextEdgeKey = base.EdgeTotal + 1
	}
	for i, item := range base.EdgeSpecs {
		count := edgeCounts[i]
		if count <= 0 || count > item.Count {
			return Plan{}, fmt.Errorf("invalid 1%% edge count %d for %s", count, item.Type)
		}
		firstKey, offset := item.FirstKey, int64(0)
		if kind == DeltaAppend {
			firstKey, offset = nextEdgeKey, item.Count
			nextEdgeKey += count
		}
		plan.EdgeSpecs[i] = EdgeSpec{
			Type: item.Type, Start: item.Start, End: item.End,
			Count: count, FirstKey: firstKey, IDOffset: offset,
		}
	}
	return plan, nil
}

func (manifest Manifest) EndpointPlan() (Plan, error) {
	if manifest.Delta == nil {
		return manifest.Plan, nil
	}
	return BuildPlan(manifest.Delta.BasePhase)
}

func phaseTotals(phase Phase) (int64, int64, error) {
	switch phase {
	case PhaseTiny:
		return 160, 400, nil
	case PhaseP0:
		return 100_000, 358_000, nil
	case PhaseP1:
		return 1_600_000, 4_000_000, nil
	case PhaseP2:
		return 16_000_000, 40_000_000, nil
	case PhaseP3:
		return 160_000_000, 400_000_000, nil
	default:
		return 0, 0, fmt.Errorf("unsupported fixture phase %q", phase)
	}
}

func allocate(total int64, weights []int64) ([]int64, error) {
	if total < int64(len(weights)) {
		return nil, fmt.Errorf("total %d is smaller than bucket count %d", total, len(weights))
	}
	var weightSum int64
	for _, weight := range weights {
		if weight <= 0 {
			return nil, fmt.Errorf("invalid weight %d", weight)
		}
		weightSum += weight
	}

	counts := make([]int64, len(weights))
	type remainder struct {
		index int
		value float64
	}
	remainders := make([]remainder, len(weights))
	var assigned int64
	for index, weight := range weights {
		exact := (float64(total) * float64(weight)) / float64(weightSum)
		whole := int64(math.Floor(exact))
		if whole < 1 {
			whole = 1
		}
		counts[index] = whole
		assigned += whole
		remainders[index] = remainder{index: index, value: exact - float64(whole)}
	}

	for assigned < total {
		best := 0
		for index := 1; index < len(remainders); index++ {
			if remainders[index].value > remainders[best].value {
				best = index
			}
		}
		counts[remainders[best].index]++
		remainders[best].value = -1
		assigned++
	}
	for assigned > total {
		best := -1
		for index := range counts {
			if counts[index] > 1 && (best == -1 || counts[index] > counts[best]) {
				best = index
			}
		}
		if best == -1 {
			return nil, fmt.Errorf("cannot reduce allocation to %d", total)
		}
		counts[best]--
		assigned--
	}
	return counts, nil
}
