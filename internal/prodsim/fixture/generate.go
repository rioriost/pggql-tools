// SPDX-License-Identifier: MIT

package fixture

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type GenerateConfig struct {
	Phase   Phase
	Output  string
	Shards  int
	Workers int
	Seed    uint64
}

type task struct {
	kind  string
	name  string
	shard int
	start int64
	count int64
	vspec VertexSpec
	espec EdgeSpec
}

var regions = []string{"JP-13", "JP-27", "US-WA", "US-VA", "DE-HE", "SG-01"}

var vertexStatuses = []string{"active", "pending", "suspended", "archived"}

var edgeStatuses = []string{"planned", "in_transit", "complete", "exception"}

func Generate(ctx context.Context, cfg GenerateConfig) (Manifest, error) {
	if ctx == nil {
		return Manifest{}, errors.New("context is required")
	}
	if cfg.Output == "" {
		return Manifest{}, errors.New("output path is required")
	}
	if cfg.Shards < 1 || cfg.Shards > 1024 {
		return Manifest{}, fmt.Errorf("shards must be between 1 and 1024, got %d", cfg.Shards)
	}
	if cfg.Workers < 1 || cfg.Workers > 256 {
		return Manifest{}, fmt.Errorf("workers must be between 1 and 256, got %d", cfg.Workers)
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultSeed
	}
	plan, err := BuildPlan(cfg.Phase)
	if err != nil {
		return Manifest{}, err
	}
	return generateWithPlans(ctx, cfg, plan, plan, nil)
}

func GenerateDelta(ctx context.Context, baseManifestPath, output string, kind DeltaKind) (Manifest, error) {
	if ctx == nil || output == "" {
		return Manifest{}, errors.New("context and output path are required")
	}
	base, err := Verify(baseManifestPath)
	if err != nil {
		return Manifest{}, err
	}
	if base.Delta != nil {
		return Manifest{}, errors.New("base manifest is already a delta")
	}
	plan, err := deltaPlan(base.Plan.Phase, kind)
	if err != nil {
		return Manifest{}, err
	}
	cfg := GenerateConfig{
		Phase: base.Plan.Phase, Output: output, Shards: base.Shards, Workers: 2, Seed: base.Seed,
	}
	spec := &DeltaSpec{Kind: kind, Percent: 1, BasePhase: base.Plan.Phase, BaseRoot: base.RootSHA256}
	return generateWithPlans(ctx, cfg, plan, base.Plan, spec)
}

// GenerateVertexRecord deterministically builds a single vertex record.
func GenerateVertexRecord(seed uint64, item VertexSpec, local int64) VertexRecord {
	return generateVertexRecordWithDelta(seed, item, local, "")
}

func generateVertexRecordWithDelta(seed uint64, item VertexSpec, local int64, delta DeltaKind) VertexRecord {
	if seed == 0 {
		seed = DefaultSeed
	}
	key := item.FirstKey + local
	idOrdinal := item.IDOffset + local + 1
	hashed := splitMix64(seed ^ uint64(key)*0x9e3779b97f4a7c15)

	status := vertexStatuses[hashed%uint64(len(vertexStatuses))]
	if hashed%97 == 0 {
		status = ""
	}
	if delta == DeltaUpsert {
		status = "updated"
	}

	scoreVal := float64(hashed%1_000_000) / 10_000
	scoreText := strconv.FormatFloat(scoreVal, 'f', 4, 64)
	active := hashed%11 != 0
	tierRank := 1 + int64(hashed%127)
	globalSeq := int64(5_000_000_000) + key
	unitCost := fmt.Sprintf("%d.%04d", 10+(hashed%99_990), (hashed>>16)%10_000)
	desc := description(item.Label, hashed)

	return VertexRecord{
		SourceKey:   key,
		ExternalID:  externalID(item.Label, idOrdinal-1),
		Name:        fmt.Sprintf("%s-%d-東京", item.Label, idOrdinal),
		Region:      regions[(hashed>>8)%uint64(len(regions))],
		CreatedAt:   timestamp(hashed),
		Status:      status,
		Score:       scoreVal,
		ScoreText:   scoreText,
		Active:      active,
		TierRank:    tierRank,
		GlobalSeq:   globalSeq,
		UnitCost:    unitCost,
		Description: desc,
	}
}

// GenerateEdgeRecord deterministically builds a single edge record.
func GenerateEdgeRecord(seed uint64, plan Plan, item EdgeSpec, local int64) EdgeRecord {
	return generateEdgeRecordWithDelta(seed, plan, plan, item, local, "")
}

func generateEdgeRecordWithDelta(seed uint64, plan, endpointPlan Plan, item EdgeSpec, local int64, delta DeltaKind) EdgeRecord {
	if seed == 0 {
		seed = DefaultSeed
	}
	startVertex, _ := endpointPlan.VertexByLabel(item.Start)
	endVertex, _ := endpointPlan.VertexByLabel(item.End)
	newStartVertex, _ := plan.VertexByLabel(item.Start)
	newEndVertex, _ := plan.VertexByLabel(item.End)

	key := item.FirstKey + local
	idOrdinal := item.IDOffset + local + 1
	hashed := splitMix64(seed ^ uint64(key)*0xd6e8feb86659fd93 ^ hashString(item.Type))

	startLocal := endpointIndex(hashed, local, startVertex.Count, isSkewed(item.Start))
	endLocal := endpointIndex(splitMix64(hashed+1), local, endVertex.Count, isSkewed(item.End))
	startBase, endBase := startVertex.FirstKey, endVertex.FirstKey
	if delta == DeltaAppend {
		switch local % 4 {
		case 1:
			startBase = newStartVertex.FirstKey
			startLocal = endpointIndex(hashed, local, newStartVertex.Count, isSkewed(item.Start))
		case 2:
			endBase = newEndVertex.FirstKey
			endLocal = endpointIndex(splitMix64(hashed+1), local, newEndVertex.Count, isSkewed(item.End))
		case 3:
			startBase = newStartVertex.FirstKey
			startLocal = endpointIndex(hashed, local, newStartVertex.Count, isSkewed(item.Start))
			endBase = newEndVertex.FirstKey
			endLocal = endpointIndex(splitMix64(hashed+1), local, newEndVertex.Count, isSkewed(item.End))
		}
	}

	status := edgeStatuses[(hashed>>9)%uint64(len(edgeStatuses))]
	if delta == DeltaUpsert {
		status = "updated"
	}

	quantity := int64(1 + (hashed % 10_000))
	batchEpoch := int64(9_000_000_000) + key
	distVal := float64(hashed%2_000_000) / 100
	distText := strconv.FormatFloat(distVal, 'f', 2, 64)
	expedited := hashed%7 == 0
	freightCost := fmt.Sprintf("%d.%04d", 5+(hashed%49_995), (hashed>>20)%10_000)
	notes := description(item.Type, hashed>>3)

	return EdgeRecord{
		SourceKey:      key,
		RelationshipID: relationshipID(item.Type, idOrdinal-1),
		StartKey:       startBase + startLocal,
		EndKey:         endBase + endLocal,
		StartLabel:     item.Start,
		EndLabel:       item.End,
		OccurredAt:     timestamp(hashed),
		Quantity:       quantity,
		BatchEpoch:     batchEpoch,
		Status:         status,
		DistanceKM:     distVal,
		DistanceKMText: distText,
		Expedited:      expedited,
		FreightCost:    freightCost,
		Notes:          notes,
	}
}

func generateWithPlans(ctx context.Context, cfg GenerateConfig, plan, endpointPlan Plan, delta *DeltaSpec) (Manifest, error) {
	if info, err := os.Stat(cfg.Output); err == nil {
		if !info.IsDir() {
			return Manifest{}, fmt.Errorf("output path %q already exists", cfg.Output)
		}
		existing, readErr := os.ReadDir(cfg.Output)
		if readErr != nil {
			return Manifest{}, readErr
		}
		if len(existing) > 0 {
			return Manifest{}, fmt.Errorf("output path %q already exists and is not empty", cfg.Output)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Manifest{}, err
	}
	if err := os.MkdirAll(cfg.Output, 0o750); err != nil {
		return Manifest{}, err
	}

	tasks := buildTasks(plan, cfg.Shards)
	entries, err := runTasks(ctx, cfg, plan, endpointPlan, delta, tasks)
	if err != nil {
		return Manifest{}, err
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Path < entries[j].Path
	})

	manifest := Manifest{
		Version:    ManifestVersion,
		Seed:       cfg.Seed,
		Shards:     cfg.Shards,
		Plan:       plan,
		Delta:      delta,
		Files:      entries,
		RootSHA256: manifestRootWithDelta(entries, delta),
	}
	if err := writeManifest(filepath.Join(cfg.Output, "manifest.json"), manifest); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func buildTasks(plan Plan, shards int) []task {
	var tasks []task
	for _, item := range plan.VertexSpecs {
		for shard := 0; shard < shards; shard++ {
			start, count := shardRange(item.Count, shards, shard)
			if count > 0 {
				tasks = append(tasks, task{
					kind: "node", name: item.Label, shard: shard,
					start: start, count: count, vspec: item,
				})
			}
		}
	}
	for _, item := range plan.EdgeSpecs {
		for shard := 0; shard < shards; shard++ {
			start, count := shardRange(item.Count, shards, shard)
			if count > 0 {
				tasks = append(tasks, task{
					kind: "edge", name: item.Type, shard: shard,
					start: start, count: count, espec: item,
				})
			}
		}
	}
	return tasks
}

func runTasks(ctx context.Context, cfg GenerateConfig, plan, endpointPlan Plan, delta *DeltaSpec, tasks []task) ([]FileEntry, error) {
	var deltaKind DeltaKind
	if delta != nil {
		deltaKind = delta.Kind
	}

	workCh := make(chan task)
	entries := make([]FileEntry, 0, len(tasks))
	var mutex sync.Mutex
	var firstErr error
	var wg sync.WaitGroup

	setErr := func(err error) {
		mutex.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mutex.Unlock()
	}

	for worker := 0; worker < cfg.Workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range workCh {
				if err := ctx.Err(); err != nil {
					setErr(err)
					return
				}
				var entry FileEntry
				var err error
				if item.kind == "node" {
					entry, err = writeVertexShard(ctx, cfg.Output, cfg.Seed, item, deltaKind)
				} else {
					entry, err = writeEdgeShard(ctx, cfg.Output, cfg.Seed, plan, endpointPlan, item, deltaKind)
				}
				if err != nil {
					setErr(err)
					return
				}
				mutex.Lock()
				entries = append(entries, entry)
				mutex.Unlock()
			}
		}()
	}

	for _, item := range tasks {
		mutex.Lock()
		failed := firstErr != nil
		mutex.Unlock()
		if failed {
			break
		}
		select {
		case <-ctx.Done():
			setErr(ctx.Err())
		case workCh <- item:
		}
	}
	close(workCh)
	wg.Wait()
	return entries, firstErr
}

func writeVertexShard(ctx context.Context, root string, seed uint64, item task, delta DeltaKind) (FileEntry, error) {
	relPath := filepath.ToSlash(filepath.Join("nodes", item.name, fmt.Sprintf("part-%05d.csv", item.shard)))
	return writeCSVShard(ctx, root, relPath, item, VertexCSVHeader, func(writer *csv.Writer) error {
		for offset := int64(0); offset < item.count; offset++ {
			if offset%4096 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			local := item.start + offset
			rec := generateVertexRecordWithDelta(seed, item.vspec, local, delta)
			if err := writer.Write(rec.CSVRow()); err != nil {
				return err
			}
		}
		return nil
	})
}

func writeEdgeShard(ctx context.Context, root string, seed uint64, plan, endpointPlan Plan, item task, delta DeltaKind) (FileEntry, error) {
	relPath := filepath.ToSlash(filepath.Join("edges", item.name, fmt.Sprintf("part-%05d.csv", item.shard)))
	return writeCSVShard(ctx, root, relPath, item, EdgeCSVHeader, func(writer *csv.Writer) error {
		for offset := int64(0); offset < item.count; offset++ {
			if offset%4096 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			local := item.start + offset
			rec := generateEdgeRecordWithDelta(seed, plan, endpointPlan, item.espec, local, delta)
			if err := writer.Write(rec.CSVRow()); err != nil {
				return err
			}
		}
		return nil
	})
}

func writeCSVShard(ctx context.Context, root, relPath string, item task, header []string, fn func(*csv.Writer) error) (FileEntry, error) {
	if err := ctx.Err(); err != nil {
		return FileEntry{}, err
	}
	fullPath := filepath.Join(root, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o750); err != nil {
		return FileEntry{}, err
	}
	file, err := os.OpenFile(fullPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return FileEntry{}, err
	}
	defer func() { _ = file.Close() }()

	hasher := sha256.New()
	counter := &byteCounter{}
	multi := io.MultiWriter(file, hasher, counter)
	buffered := bufio.NewWriterSize(multi, 256*1024)
	writer := csv.NewWriter(buffered)

	if err := writer.Write(header); err != nil {
		return FileEntry{}, err
	}
	if err := fn(writer); err != nil {
		return FileEntry{}, err
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return FileEntry{}, err
	}
	if err := buffered.Flush(); err != nil {
		return FileEntry{}, err
	}
	if err := file.Sync(); err != nil {
		return FileEntry{}, err
	}

	return FileEntry{
		Path:   relPath,
		Kind:   item.kind,
		Name:   item.name,
		Shard:  item.shard,
		Rows:   item.count,
		Bytes:  counter.count,
		SHA256: hex.EncodeToString(hasher.Sum(nil)),
	}, nil
}

func externalID(label string, local int64) string {
	return strings.ToLower(label) + "-" + fmt.Sprintf("%012d", local+1)
}

func relationshipID(edgeType string, local int64) string {
	return strings.ToLower(edgeType) + "-" + fmt.Sprintf("%015d", local+1)
}

// ExternalIDForKey computes the deterministic external_id for a vertex label and source_key.
func ExternalIDForKey(spec VertexSpec, sourceKey int64) (string, error) {
	local := sourceKey - spec.FirstKey
	if local < 0 || local >= spec.Count {
		return "", fmt.Errorf("source_key %d out of range [%d, %d) for label %s", sourceKey, spec.FirstKey, spec.FirstKey+spec.Count, spec.Label)
	}
	return externalID(spec.Label, spec.IDOffset+local), nil
}

func shardRange(total int64, shards, shard int) (int64, int64) {
	base := total / int64(shards)
	extra := total % int64(shards)
	start := int64(shard)*base + minInt64(int64(shard), extra)
	count := base
	if int64(shard) < extra {
		count++
	}
	return start, count
}

func endpointIndex(hashed uint64, local, count int64, skewed bool) int64 {
	if count <= 1 {
		return 0
	}
	if skewed && (hashed%10) < 8 {
		hot := maxInt64(1, count/100)
		return int64((hashed >> 11) % uint64(hot))
	}
	return (local + int64(hashed>>17)) % count
}

func isSkewed(label string) bool {
	return label == "Supplier" || label == "Facility" || label == "Carrier"
}

func description(prefix string, hashed uint64) string {
	target := 32
	bucket := hashed % 1000
	switch {
	case bucket >= 999:
		target = 8192
	case bucket >= 990:
		target = 2048
	case bucket >= 900:
		target = 256
	}
	seedText := fmt.Sprintf("%s|payload|%016x|", prefix, hashed)
	repeats := (target / len(seedText)) + 1
	return strings.Repeat(seedText, repeats)[:target]
}

func timestamp(hashed uint64) string {
	base := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	offset := time.Duration(hashed%(365*24*3600)) * time.Second
	return base.Add(offset).Format(time.RFC3339)
}

func splitMix64(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func hashString(value string) uint64 {
	var hash uint64 = 14695981039346656037
	for index := 0; index < len(value); index++ {
		hash ^= uint64(value[index])
		hash *= 1099511628211
	}
	return hash
}

func manifestRoot(entries []FileEntry) string {
	return manifestRootWithDelta(entries, nil)
}

func manifestRootWithDelta(entries []FileEntry, delta *DeltaSpec) string {
	hasher := sha256.New()
	if delta != nil {
		_, _ = fmt.Fprintf(hasher, "delta\t%s\t%d\t%s\t%s\n", delta.Kind, delta.Percent, delta.BasePhase, delta.BaseRoot)
	}
	for _, entry := range entries {
		_, _ = fmt.Fprintf(hasher, "%s\t%s\t%d\t%d\n", entry.Path, entry.SHA256, entry.Rows, entry.Bytes)
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func writeManifest(path string, manifest Manifest) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(manifest); err != nil {
		return err
	}
	return file.Sync()
}

type byteCounter struct {
	count int64
}

func (counter *byteCounter) Write(data []byte) (int, error) {
	counter.count += int64(len(data))
	return len(data), nil
}

func minInt64(left, right int64) int64 {
	if left < right {
		return left
	}
	return right
}

func maxInt64(left, right int64) int64 {
	if left > right {
		return left
	}
	return right
}
