// SPDX-License-Identifier: MIT

package rangedigest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
)

func testScratchDir(t *testing.T, name string) string {
	t.Helper()
	base := filepath.Join(".", ".test-scratch", name)
	_ = os.RemoveAll(base)
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(base)
		_ = os.Remove(filepath.Join(".", ".test-scratch"))
	})
	return base
}

func TestFixtureManifestIsIndependentOfShardLayout(t *testing.T) {
	t.Parallel()

	scratch := testScratchDir(t, "shard-layout")
	roots := []string{
		filepath.Join(scratch, "one-shard"),
		filepath.Join(scratch, "three-shards"),
	}
	shards := []int{1, 3}
	manifests := make([]Manifest, len(roots))
	for i := range roots {
		_, err := fixture.Generate(context.Background(), fixture.GenerateConfig{
			Phase:   fixture.PhaseTiny,
			Output:  roots[i],
			Shards:  shards[i],
			Workers: 2,
			Seed:    fixture.DefaultSeed,
		})
		if err != nil {
			t.Fatal(err)
		}
		manifests[i], err = FixtureManifest(context.Background(), roots[i], 17)
		if err != nil {
			t.Fatal(err)
		}
	}

	if manifests[0].FixtureRoot == manifests[1].FixtureRoot {
		t.Fatal("fixture file roots unexpectedly match across different shard layouts")
	}
	if manifests[0].RootSHA256 != manifests[1].RootSHA256 {
		t.Fatalf("canonical roots differ: %s != %s", manifests[0].RootSHA256, manifests[1].RootSHA256)
	}
	if manifests[0].RecordCount != 560 || len(manifests[0].Leaves) == 0 {
		t.Fatalf("unexpected digest manifest: %#v", manifests[0])
	}

	// Verify Compare passes even when FixtureRoot is aligned to expected.FixtureRoot.
	actual := manifests[1]
	actual.Source = "pggql"
	actual.FixtureRoot = manifests[0].FixtureRoot
	cmp := Compare(manifests[0], actual)
	if cmp.Status != "PASS" {
		t.Fatalf("Compare status = %s, mismatch = %s", cmp.Status, cmp.Mismatch)
	}
}

func TestRangeBuilderRejectsOutOfOrderKeys(t *testing.T) {
	t.Parallel()

	b, err := newRangeBuilder(100_000)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.begin("v", "Supplier"); err != nil {
		t.Fatal(err)
	}
	if err := b.add(2, []byte("second\n")); err != nil {
		t.Fatal(err)
	}
	if err := b.add(1, []byte("first\n")); !errors.Is(err, ErrSourceKeyOrder) {
		t.Fatalf("expected ErrSourceKeyOrder, got %v", err)
	}
}

func TestCanonicalVertexAndEdgeParityBetweenFixtureAndTargetProps(t *testing.T) {
	t.Parallel()

	plan, err := fixture.BuildPlan(fixture.PhaseTiny)
	if err != nil {
		t.Fatal(err)
	}
	vertices := make(map[string]fixture.VertexSpec, len(plan.VertexSpecs))
	for _, spec := range plan.VertexSpecs {
		vertices[spec.Label] = spec
	}

	// Check vertex parity (including NULL status row).
	vSpec := plan.VertexSpecs[0]
	for local := int64(0); local < vSpec.Count; local++ {
		rec := fixture.GenerateVertexRecord(fixture.DefaultSeed, vSpec, local)
		fk, fLine, err := CanonicalFixtureVertex(vSpec.Label, rec.CSVRow())
		if err != nil {
			t.Fatal(err)
		}
		scoreCV, _ := floatCanonicalValue(rec.Score)
		unitCostCV, _ := decimalCanonicalValue(rec.UnitCost, 4)
		targetProps := map[string]CanonicalValue{
			"source_key":  intCanonicalValue(rec.SourceKey),
			"external_id": stringCanonicalValue(rec.ExternalID),
			"name":        stringCanonicalValue(rec.Name),
			"region":      stringCanonicalValue(rec.Region),
			"created_at":  stringCanonicalValue(rec.CreatedAt),
			"score":       scoreCV,
			"active":      boolCanonicalValue(rec.Active),
			"tier_rank":   intCanonicalValue(rec.TierRank),
			"global_seq":  intCanonicalValue(rec.GlobalSeq),
			"unit_cost":   unitCostCV,
			"description": stringCanonicalValue(rec.Description),
		}
		if rec.Status != "" {
			targetProps["status"] = stringCanonicalValue(rec.Status)
		}
		tk, extID, tLine, err := CanonicalTargetVertexFromProps(vSpec.Label, targetProps)
		if err != nil {
			t.Fatal(err)
		}
		if fk != tk || extID != rec.ExternalID || string(fLine) != string(tLine) {
			t.Fatalf("vertex canonical mismatch:\nfixture: %s\ntarget:  %s", fLine, tLine)
		}
	}

	// Check edge parity.
	eSpec := plan.EdgeSpecs[0]
	for local := int64(0); local < eSpec.Count; local++ {
		rec := fixture.GenerateEdgeRecord(fixture.DefaultSeed, plan, eSpec, local)
		fk, fLine, err := CanonicalFixtureEdge(eSpec, vertices, rec.CSVRow())
		if err != nil {
			t.Fatal(err)
		}
		startExt, _ := fixture.ExternalIDForKey(vertices[eSpec.Start], rec.StartKey)
		endExt, _ := fixture.ExternalIDForKey(vertices[eSpec.End], rec.EndKey)
		distCV, _ := floatCanonicalValue(rec.DistanceKM)
		freightCV, _ := decimalCanonicalValue(rec.FreightCost, 4)
		targetProps := map[string]CanonicalValue{
			"source_key":      intCanonicalValue(rec.SourceKey),
			"relationship_id": stringCanonicalValue(rec.RelationshipID),
			"occurred_at":     stringCanonicalValue(rec.OccurredAt),
			"quantity":        intCanonicalValue(rec.Quantity),
			"batch_epoch":     intCanonicalValue(rec.BatchEpoch),
			"status":          stringCanonicalValue(rec.Status),
			"distance_km":     distCV,
			"expedited":       boolCanonicalValue(rec.Expedited),
			"freight_cost":    freightCV,
			"notes":           stringCanonicalValue(rec.Notes),
		}
		tk, tLine, err := CanonicalTargetEdgeFromProps(eSpec.Type, eSpec.Start, startExt, eSpec.End, endExt, targetProps)
		if err != nil {
			t.Fatal(err)
		}
		if fk != tk || string(fLine) != string(tLine) {
			t.Fatalf("edge canonical mismatch:\nfixture: %s\ntarget:  %s", fLine, tLine)
		}
	}
}

func TestCompareReportsFirstLeafMismatch(t *testing.T) {
	t.Parallel()

	leaf := Leaf{
		Kind: "v", Name: "Supplier", RangeIndex: 0,
		StartKey: 1, EndKey: 2, Rows: 2, SHA256: strings.Repeat("a", 64),
	}
	expected := Manifest{
		Version:          ManifestVersion,
		CanonicalVersion: CanonicalVersion,
		Source:           "fixture",
		FixtureRoot:      strings.Repeat("b", 64),
		RangeRows:        2,
		RecordCount:      2,
		Leaves:           []Leaf{leaf},
		RootSHA256:       strings.Repeat("c", 64),
	}

	if cmp := Compare(expected, expected); cmp.Status != "FAIL" {
		t.Fatal("accepted forged root on both manifests")
	}
	expected.RootSHA256 = leavesRoot(expected.Leaves)
	actual := expected
	actual.Source = "pggql"
	cmp := Compare(expected, actual)
	if cmp.Status != "PASS" || cmp.Mismatch != "" {
		t.Fatalf("expected PASS, got %#v", cmp)
	}

	actual.Leaves = append([]Leaf(nil), actual.Leaves...)
	actual.Leaves[0].SHA256 = strings.Repeat("d", 64)
	cmp = Compare(expected, actual)
	if cmp.Status != "FAIL" || !strings.Contains(cmp.Mismatch, "leaf 0") {
		t.Fatalf("expected leaf 0 mismatch, got %#v", cmp)
	}
}

func TestGremlinPartitionIdentityRoot(t *testing.T) {
	dir := t.TempDir()
	if _, err := fixture.Generate(context.Background(), fixture.GenerateConfig{Phase: fixture.PhaseTiny, Seed: fixture.DefaultSeed, Shards: 4, Workers: 2, Output: dir}); err != nil {
		t.Fatal(err)
	}
	m, err := FixtureManifestForSource(context.Background(), dir, DefaultRangeRows, "gremlin")
	if err != nil {
		t.Fatal(err)
	}
	if m.RootSHA256 != "2c7a9abb9b8eb40fd05e9f635dfea406a537be3899879f1177efdfa6fef26cbc" {
		t.Fatalf("Gremlin partition identity mismatch %s", m.RootSHA256)
	}
}
