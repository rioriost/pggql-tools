// SPDX-License-Identifier: MIT

package fixture

import (
	"context"
	"encoding/csv"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestPlansHaveExactTotalsAndContiguousKeys(t *testing.T) {
	t.Parallel()

	wantTotals := map[Phase][2]int64{
		PhaseTiny: {160, 400},
		PhaseP0:   {100_000, 358_000},
		PhaseP1:   {1_600_000, 4_000_000},
		PhaseP2:   {16_000_000, 40_000_000},
		PhaseP3:   {160_000_000, 400_000_000},
	}

	for _, phase := range []Phase{PhaseTiny, PhaseP0, PhaseP1, PhaseP2, PhaseP3} {
		plan, err := BuildPlan(phase)
		if err != nil {
			t.Fatal(err)
		}
		if plan.VertexTotal != wantTotals[phase][0] || plan.EdgeTotal != wantTotals[phase][1] {
			t.Fatalf("%s totals = %d/%d, want %d/%d", phase, plan.VertexTotal, plan.EdgeTotal, wantTotals[phase][0], wantTotals[phase][1])
		}
		vertexTotal := int64(0)
		nextKey := int64(1)
		for _, item := range plan.VertexSpecs {
			if item.Count <= 0 || item.FirstKey != nextKey {
				t.Fatalf("%s vertex %#v after key %d", phase, item, nextKey)
			}
			vertexTotal += item.Count
			nextKey += item.Count
		}
		edgeTotal := int64(0)
		nextKey = 1
		for _, item := range plan.EdgeSpecs {
			if item.Count <= 0 || item.FirstKey != nextKey {
				t.Fatalf("%s edge %#v after key %d", phase, item, nextKey)
			}
			edgeTotal += item.Count
			nextKey += item.Count
		}
		if vertexTotal != plan.VertexTotal || edgeTotal != plan.EdgeTotal {
			t.Fatalf("%s summed totals = %d/%d", phase, vertexTotal, edgeTotal)
		}
	}
	if _, err := BuildPlan("unknown"); err == nil {
		t.Fatal("accepted unknown phase")
	}
	full, err := BuildPlan(PhaseP3)
	if err != nil {
		t.Fatal(err)
	}
	for index, item := range full.VertexSpecs {
		if item.Count != vertexModel[index].full {
			t.Fatalf("full vertex %s = %d, want %d", item.Label, item.Count, vertexModel[index].full)
		}
	}
	for index, item := range full.EdgeSpecs {
		if item.Count != edgeModel[index].full {
			t.Fatalf("full edge %s = %d, want %d", item.Type, item.Count, edgeModel[index].full)
		}
	}
}

func TestScalarPropertySchemaExercisesAllNativeTypedV3Tags(t *testing.T) {
	t.Parallel()

	plan, err := BuildPlan(PhaseTiny)
	if err != nil {
		t.Fatal(err)
	}

	var sawNullStatus, sawNonNullStatus bool
	var sawTrueActive, sawFalseActive bool
	for _, spec := range plan.VertexSpecs {
		for local := int64(0); local < spec.Count; local++ {
			rec := GenerateVertexRecord(DefaultSeed, spec, local)
			if rec.SourceKey != spec.FirstKey+local {
				t.Fatalf("vertex source_key = %d, want %d", rec.SourceKey, spec.FirstKey+local)
			}
			// Tag 17: bool
			if rec.Active {
				sawTrueActive = true
			} else {
				sawFalseActive = true
			}
			// Tag 18: 32-bit int
			if rec.TierRank < 1 || rec.TierRank > 127 || rec.TierRank > math.MaxInt32 {
				t.Fatalf("tier_rank out of int32 bounds: %d", rec.TierRank)
			}
			// Tag 21: 64-bit int64 exceeding int32
			if rec.GlobalSeq <= math.MaxInt32 {
				t.Fatalf("global_seq %d does not exceed MaxInt32", rec.GlobalSeq)
			}
			// Tag 21: exact decimal string with 4 fractional digits
			parts := strings.Split(rec.UnitCost, ".")
			if len(parts) != 2 || len(parts[1]) != 4 {
				t.Fatalf("invalid unit_cost decimal format: %q", rec.UnitCost)
			}
			// Tag 19: float64
			if _, err := strconv.ParseFloat(rec.ScoreText, 64); err != nil {
				t.Fatalf("invalid score float: %q", rec.ScoreText)
			}
			// Tag 20: string & NULL handling
			if rec.Status == "" {
				sawNullStatus = true
			} else {
				sawNonNullStatus = true
			}
			if len(rec.Description) != 32 && len(rec.Description) != 256 && len(rec.Description) != 2048 && len(rec.Description) != 8192 {
				t.Fatalf("unexpected description length %d", len(rec.Description))
			}
		}
	}
	if !sawNullStatus || !sawNonNullStatus {
		t.Fatalf("expected both null and non-null status across tiny vertices (null=%v, nonNull=%v)", sawNullStatus, sawNonNullStatus)
	}
	if !sawTrueActive || !sawFalseActive {
		t.Fatalf("expected both true and false active flags across tiny vertices")
	}

	for _, spec := range plan.EdgeSpecs {
		startSpec, ok1 := plan.VertexByLabel(spec.Start)
		endSpec, ok2 := plan.VertexByLabel(spec.End)
		if !ok1 || !ok2 {
			t.Fatalf("missing endpoint vertex specs for %s", spec.Type)
		}
		for local := int64(0); local < spec.Count; local++ {
			rec := GenerateEdgeRecord(DefaultSeed, plan, spec, local)
			if rec.SourceKey != spec.FirstKey+local {
				t.Fatalf("edge source_key = %d, want %d", rec.SourceKey, spec.FirstKey+local)
			}
			if rec.StartKey < startSpec.FirstKey || rec.StartKey >= startSpec.FirstKey+startSpec.Count {
				t.Fatalf("edge start_key %d out of range for %s", rec.StartKey, spec.Start)
			}
			if rec.EndKey < endSpec.FirstKey || rec.EndKey >= endSpec.FirstKey+endSpec.Count {
				t.Fatalf("edge end_key %d out of range for %s", rec.EndKey, spec.End)
			}
			if rec.Quantity < 1 || rec.Quantity > 10_000 || rec.Quantity > math.MaxInt32 {
				t.Fatalf("quantity out of int32 bounds: %d", rec.Quantity)
			}
			if rec.BatchEpoch <= math.MaxInt32 {
				t.Fatalf("batch_epoch %d does not exceed MaxInt32", rec.BatchEpoch)
			}
			parts := strings.Split(rec.FreightCost, ".")
			if len(parts) != 2 || len(parts[1]) != 4 {
				t.Fatalf("invalid freight_cost decimal format: %q", rec.FreightCost)
			}
		}
	}
}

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

func TestGenerateVerifyAndDetectModification(t *testing.T) {
	t.Parallel()

	root := filepath.Join(testScratchDir(t, "gen-verify"), "fixture")
	manifest, err := Generate(context.Background(), GenerateConfig{
		Phase: PhaseTiny, Output: root, Shards: 3, Workers: 2, Seed: DefaultSeed,
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Plan.VertexTotal != 160 || manifest.Plan.EdgeTotal != 400 || manifest.RootSHA256 == "" {
		t.Fatalf("manifest = %#v", manifest)
	}

	// Verify accepts both directory path and manifest.json path.
	verifiedDir, err := Verify(root)
	if err != nil {
		t.Fatal(err)
	}
	verifiedFile, err := Verify(filepath.Join(root, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if verifiedDir.RootSHA256 != manifest.RootSHA256 || verifiedFile.RootSHA256 != manifest.RootSHA256 {
		t.Fatalf("root mismatch: dir=%s file=%s want=%s", verifiedDir.RootSHA256, verifiedFile.RootSHA256, manifest.RootSHA256)
	}

	// Verify CSV header is present in shards so pggql-tools CSV reader can read them directly.
	for _, entry := range manifest.Files {
		f, err := os.Open(filepath.Join(root, filepath.FromSlash(entry.Path)))
		if err != nil {
			t.Fatal(err)
		}
		r := csv.NewReader(f)
		header, err := r.Read()
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		want := VertexCSVHeader
		if entry.Kind == "edge" {
			want = EdgeCSVHeader
		}
		if !slices.Equal(header, want) {
			t.Fatalf("shard %s header = %v, want %v", entry.Path, header, want)
		}
	}

	if _, err := Generate(context.Background(), GenerateConfig{
		Phase: PhaseTiny, Output: root, Shards: 1, Workers: 1,
	}); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("existing output error = %v", err)
	}

	var dataPath string
	for _, entry := range manifest.Files {
		if entry.Kind == "node" {
			dataPath = filepath.Join(root, filepath.FromSlash(entry.Path))
			break
		}
	}
	file, err := os.OpenFile(dataPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString("tampered\n"); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(root); err == nil {
		t.Fatal("verification accepted a modified fixture")
	}
}

func TestOnePercentDeltasPreserveBaseAndIdentityDomains(t *testing.T) {
	t.Parallel()

	dir := testScratchDir(t, "one-percent-deltas")
	baseDir := filepath.Join(dir, "base")
	base, err := Generate(context.Background(), GenerateConfig{
		Phase: PhaseP0, Output: baseDir, Shards: 4, Workers: 2, Seed: DefaultSeed,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []DeltaKind{DeltaAppend, DeltaUpsert} {
		t.Run(string(kind), func(t *testing.T) {
			output := filepath.Join(dir, string(kind))
			delta, err := GenerateDelta(context.Background(), baseDir, output, kind)
			if err != nil {
				t.Fatal(err)
			}
			if delta.Plan.VertexTotal != base.Plan.VertexTotal/100 || delta.Plan.EdgeTotal != base.Plan.EdgeTotal/100 {
				t.Fatal("delta is not exactly one percent of each base total")
			}
			if delta.Delta.BaseRoot != base.RootSHA256 {
				t.Fatal("delta does not pin its base")
			}
			if _, err := Verify(output); err != nil {
				t.Fatal(err)
			}
			seen := map[string]int64{}
			for _, entry := range delta.Files {
				var first, offset int64
				for _, spec := range delta.Plan.VertexSpecs {
					if spec.Label == entry.Name {
						first, offset = spec.FirstKey, spec.IDOffset
					}
				}
				for _, spec := range delta.Plan.EdgeSpecs {
					if spec.Type == entry.Name {
						first, offset = spec.FirstKey, spec.IDOffset
					}
				}
				f, err := os.Open(filepath.Join(output, filepath.FromSlash(entry.Path)))
				if err != nil {
					t.Fatal(err)
				}
				reader := csv.NewReader(f)
				// Skip header row
				if _, err := reader.Read(); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				for {
					row, err := reader.Read()
					if err == io.EOF {
						break
					}
					if err != nil {
						_ = f.Close()
						t.Fatal(err)
					}
					local := seen[entry.Name]
					if row[0] != strconv.FormatInt(first+local, 10) {
						_ = f.Close()
						t.Fatal("source keys are not the frozen prefix/suffix")
					}
					want, statusIdx := externalID(entry.Name, offset+local), 5
					if entry.Kind == "edge" {
						want, statusIdx = relationshipID(entry.Name, offset+local), 7
					}
					if row[1] != want || (kind == DeltaUpsert && row[statusIdx] != "updated") {
						_ = f.Close()
						t.Fatalf("delta changed identity or failed to update record: got id=%s status=%s", row[1], row[statusIdx])
					}
					seen[entry.Name]++
				}
				_ = f.Close()
			}
		})
	}
}

func TestDescriptionWidthBuckets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value uint64
		want  int
	}{
		{value: 0, want: 32},
		{value: 900, want: 256},
		{value: 990, want: 2048},
		{value: 999, want: 8192},
	}
	for _, test := range tests {
		if got := len(description("Product", test.value)); got != test.want {
			t.Fatalf("description(%d) length = %d, want %d", test.value, got, test.want)
		}
	}
}
