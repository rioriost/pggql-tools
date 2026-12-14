// SPDX-License-Identifier: MIT

package rangedigest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
)

const targetKeysetPageSize = 50_000

// CanonicalValue represents a property value with its explicit pggql native-typed-v3 tag.
type CanonicalValue struct {
	Tag   byte   // 0=null, 17=bool, 18=int32, 19=float64, 20=utf8 string, 21=exact numeric (int64 or decimal)
	Scale int32  // for Tag 21: 0 for 64-bit integer, >0 for exact decimal
	Token string // canonical string token
}

func nullCanonicalValue() CanonicalValue {
	return CanonicalValue{Tag: 0, Token: "null"}
}

func boolCanonicalValue(v bool) CanonicalValue {
	if v {
		return CanonicalValue{Tag: 17, Token: "t17:true"}
	}
	return CanonicalValue{Tag: 17, Token: "t17:false"}
}

func intCanonicalValue(v int64) CanonicalValue {
	// pggql packs [-2147483647, 2147483647] as Tag 18 (32-bit int) and everything else as Tag 21 (numeric scale 0).
	if v >= -2147483647 && v <= 2147483647 {
		return CanonicalValue{Tag: 18, Token: fmt.Sprintf("t18:%d", v)}
	}
	return CanonicalValue{Tag: 21, Scale: 0, Token: fmt.Sprintf("t21:i64:%d", v)}
}

func floatCanonicalValue(v float64) (CanonicalValue, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return CanonicalValue{}, errors.New("non-finite float64 is not allowed")
	}
	if v == 0 {
		v = 0.0 // normalize -0.0 to +0.0
	}
	bits := math.Float64bits(v)
	return CanonicalValue{Tag: 19, Token: fmt.Sprintf("t19:%016x", bits)}, nil
}

func stringCanonicalValue(v string) CanonicalValue {
	quoted, _ := json.Marshal(v)
	return CanonicalValue{Tag: 20, Token: "t20:" + string(quoted)}
}

func decimalCanonicalValue(exactText string, scale int32) (CanonicalValue, error) {
	if strings.TrimSpace(exactText) == "" {
		return CanonicalValue{}, errors.New("empty decimal text")
	}
	return CanonicalValue{
		Tag:   21,
		Scale: scale,
		Token: fmt.Sprintf("t21:dec(%d):%s", scale, exactText),
	}, nil
}

// Compare compares an expected and actual range-digest Manifest and returns PASS or FAIL with the first mismatch.
func Compare(expected, actual Manifest) Comparison {
	result := Comparison{
		Status:       "FAIL",
		FixtureRoot:  expected.FixtureRoot,
		ExpectedRoot: expected.RootSHA256,
		ActualRoot:   actual.RootSHA256,
		ExpectedRows: expected.RecordCount,
		ActualRows:   actual.RecordCount,
		LeafCount:    len(actual.Leaves),
	}

	switch {
	case expected.Version != ManifestVersion || actual.Version != ManifestVersion:
		result.Mismatch = fmt.Sprintf("manifest version expected=%d actual=%d", expected.Version, actual.Version)
	case expected.CanonicalVersion != CanonicalVersion || actual.CanonicalVersion != CanonicalVersion:
		result.Mismatch = fmt.Sprintf("canonical version expected=%q actual=%q", expected.CanonicalVersion, actual.CanonicalVersion)
	case expected.FixtureRoot == "" || expected.FixtureRoot != actual.FixtureRoot:
		result.Mismatch = fmt.Sprintf("fixture root expected=%s actual=%s", expected.FixtureRoot, actual.FixtureRoot)
	case expected.RangeRows <= 0 || expected.RangeRows != actual.RangeRows:
		result.Mismatch = fmt.Sprintf("range rows expected=%d actual=%d", expected.RangeRows, actual.RangeRows)
	case expected.RecordCount != actual.RecordCount:
		result.Mismatch = fmt.Sprintf("record count expected=%d actual=%d", expected.RecordCount, actual.RecordCount)
	case len(expected.Leaves) != len(actual.Leaves):
		result.Mismatch = fmt.Sprintf("leaf count expected=%d actual=%d", len(expected.Leaves), len(actual.Leaves))
	default:
		for index := range expected.Leaves {
			left := expected.Leaves[index]
			right := actual.Leaves[index]
			if left != right {
				result.Mismatch = fmt.Sprintf(
					"leaf %d (%s/%s range %d): expected keys=%d..%d rows=%d sha256=%s, actual keys=%d..%d rows=%d sha256=%s",
					index, left.Kind, left.Name, left.RangeIndex,
					left.StartKey, left.EndKey, left.Rows, left.SHA256,
					right.StartKey, right.EndKey, right.Rows, right.SHA256,
				)
				return result
			}
		}
		if expected.RootSHA256 == "" || expected.RootSHA256 != actual.RootSHA256 {
			result.Mismatch = fmt.Sprintf("root sha256 expected=%s actual=%s", expected.RootSHA256, actual.RootSHA256)
			return result
		}
		result.Status = "PASS"
	}
	return result
}

// FixtureManifest reads manifest.json from fixtureDir and computes the canonical range-leaf Merkle digest.
func FixtureManifest(ctx context.Context, fixtureDir string, rangeRows int64) (Manifest, error) {
	if ctx == nil {
		return Manifest{}, errors.New("context is required")
	}
	if rangeRows <= 0 {
		rangeRows = DefaultRangeRows
	}
	manifestPath, err := fixture.ResolveManifestPath(fixtureDir)
	if err != nil {
		return Manifest{}, err
	}
	root := filepath.Dir(manifestPath)
	cachePath := filepath.Join(root, fmt.Sprintf(".rangedigest-cache-%d.json", rangeRows))
	lockPath := cachePath + ".lock"
	if lockFile, lErr := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600); lErr == nil {
		defer func() { _ = lockFile.Close() }()
		if syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX) == nil {
			defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()
		}
	}
	if rawCache, readErr := os.ReadFile(cachePath); readErr == nil {
		var cached Manifest
		if json.Unmarshal(rawCache, &cached) == nil && cached.RangeRows == rangeRows && cached.RootSHA256 != "" && len(cached.Leaves) > 0 {
			if fm, fmErr := fixture.ReadManifest(manifestPath); fmErr == nil && cached.FixtureRoot == fm.RootSHA256 {
				return cached, nil
			}
		}
	}

	fixtureManifest, err := fixture.ReadManifest(manifestPath)
	if err != nil {
		return Manifest{}, err
	}
	if fixtureManifest.Plan.VertexTotal < 1_000_000 {
		fixtureManifest, err = fixture.Verify(manifestPath)
		if err != nil {
			return Manifest{}, err
		}
	}
	builder, err := newRangeBuilder(rangeRows)
	if err != nil {
		return Manifest{}, err
	}

	vertexFiles := make(map[string][]fixture.FileEntry, len(fixtureManifest.Plan.VertexSpecs))
	edgeFiles := make(map[string][]fixture.FileEntry, len(fixtureManifest.Plan.EdgeSpecs))
	for _, entry := range fixtureManifest.Files {
		switch entry.Kind {
		case "node":
			vertexFiles[entry.Name] = append(vertexFiles[entry.Name], entry)
		case "edge":
			edgeFiles[entry.Name] = append(edgeFiles[entry.Name], entry)
		}
	}

	endpointPlan, err := fixtureManifest.EndpointPlan()
	if err != nil {
		return Manifest{}, err
	}
	vertices := make(map[string]fixture.VertexSpec, len(endpointPlan.VertexSpecs))
	for _, spec := range endpointPlan.VertexSpecs {
		vertices[spec.Label] = spec
	}

	for _, spec := range fixtureManifest.Plan.VertexSpecs {
		if err := builder.begin("v", spec.Label); err != nil {
			return Manifest{}, err
		}
		var rows int64
		for _, entry := range vertexFiles[spec.Label] {
			fileRows, err := digestFixtureFile(ctx, filepath.Join(root, filepath.FromSlash(entry.Path)), fixture.VertexCSVHeader, func(record []string) error {
				key, canonical, err := CanonicalFixtureVertex(spec.Label, record)
				if err != nil {
					return err
				}
				return builder.add(key, canonical)
			})
			if err != nil {
				return Manifest{}, fmt.Errorf("digest fixture vertex %s (%s): %w", spec.Label, entry.Path, err)
			}
			rows += fileRows
		}
		if rows != spec.Count {
			return Manifest{}, fmt.Errorf("fixture vertex %s digested %d rows, expected %d", spec.Label, rows, spec.Count)
		}
		if err := builder.end(); err != nil {
			return Manifest{}, err
		}
	}

	for _, spec := range fixtureManifest.Plan.EdgeSpecs {
		if err := builder.begin("e", spec.Type); err != nil {
			return Manifest{}, err
		}
		var rows int64
		for _, entry := range edgeFiles[spec.Type] {
			fileRows, err := digestFixtureFile(ctx, filepath.Join(root, filepath.FromSlash(entry.Path)), fixture.EdgeCSVHeader, func(record []string) error {
				key, canonical, err := CanonicalFixtureEdge(spec, vertices, record)
				if err != nil {
					return err
				}
				return builder.add(key, canonical)
			})
			if err != nil {
				return Manifest{}, fmt.Errorf("digest fixture edge %s (%s): %w", spec.Type, entry.Path, err)
			}
			rows += fileRows
		}
		if rows != spec.Count {
			return Manifest{}, fmt.Errorf("fixture edge %s digested %d rows, expected %d", spec.Type, rows, spec.Count)
		}
		if err := builder.end(); err != nil {
			return Manifest{}, err
		}
	}

	res := builder.result("fixture", fixtureManifest.RootSHA256, "", "")
	if encoded, mErr := json.Marshal(res); mErr == nil {
		tmpPath := fmt.Sprintf("%s.tmp.%d", cachePath, os.Getpid())
		if os.WriteFile(tmpPath, encoded, 0o644) == nil {
			_ = os.Rename(tmpPath, cachePath)
		}
	}
	return res, nil
}

func digestFixtureFile(ctx context.Context, path string, expectedHeader []string, visit func([]string) error) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = file.Close() }()

	reader := csv.NewReader(file)
	header, err := reader.Read()
	if err != nil {
		return 0, fmt.Errorf("read header: %w", err)
	}
	if len(header) != len(expectedHeader) {
		return 0, fmt.Errorf("header column count %d != %d", len(header), len(expectedHeader))
	}
	reader.FieldsPerRecord = len(expectedHeader)

	var rows int64
	for {
		if rows%4096 == 0 && ctx.Err() != nil {
			return rows, ctx.Err()
		}
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return rows, err
		}
		if err := visit(record); err != nil {
			return rows, fmt.Errorf("row %d: %w", rows+1, err)
		}
		rows++
	}
}

// CanonicalFixtureVertex converts a 12-column vertex CSV row into its source_key and canonical line bytes.
func CanonicalFixtureVertex(label string, record []string) (int64, []byte, error) {
	if len(record) != 12 {
		return 0, nil, fmt.Errorf("vertex record has %d columns, expected 12", len(record))
	}
	sourceKey, err := strconv.ParseInt(record[0], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse vertex source_key: %w", err)
	}
	score, err := strconv.ParseFloat(record[6], 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse vertex score: %w", err)
	}
	scoreVal, err := floatCanonicalValue(score)
	if err != nil {
		return 0, nil, err
	}
	active, err := strconv.ParseBool(record[7])
	if err != nil {
		return 0, nil, fmt.Errorf("parse vertex active: %w", err)
	}
	tierRank, err := strconv.ParseInt(record[8], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse vertex tier_rank: %w", err)
	}
	globalSeq, err := strconv.ParseInt(record[9], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse vertex global_seq: %w", err)
	}
	unitCostScale, err := decimalScaleFromText(record[10])
	if err != nil {
		return 0, nil, fmt.Errorf("parse vertex unit_cost: %w", err)
	}
	unitCostVal, err := decimalCanonicalValue(record[10], unitCostScale)
	if err != nil {
		return 0, nil, err
	}
	statusVal := nullCanonicalValue()
	if record[5] != "" {
		statusVal = stringCanonicalValue(record[5])
	}

	props := map[string]CanonicalValue{
		"source_key":  intCanonicalValue(sourceKey),
		"external_id": stringCanonicalValue(record[1]),
		"name":        stringCanonicalValue(record[2]),
		"region":      stringCanonicalValue(record[3]),
		"created_at":  stringCanonicalValue(record[4]),
		"status":      statusVal,
		"score":       scoreVal,
		"active":      boolCanonicalValue(active),
		"tier_rank":   intCanonicalValue(tierRank),
		"global_seq":  intCanonicalValue(globalSeq),
		"unit_cost":   unitCostVal,
		"description": stringCanonicalValue(record[11]),
	}
	return sourceKey, formatVertexLine(label, sourceKey, record[1], props), nil
}

// CanonicalFixtureEdge converts a 12-column edge CSV row into its source_key and canonical line bytes.
func CanonicalFixtureEdge(spec fixture.EdgeSpec, vertices map[string]fixture.VertexSpec, record []string) (int64, []byte, error) {
	if len(record) != 12 {
		return 0, nil, fmt.Errorf("edge record has %d columns, expected 12", len(record))
	}
	sourceKey, err := strconv.ParseInt(record[0], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge source_key: %w", err)
	}
	startKey, err := strconv.ParseInt(record[2], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge start_key: %w", err)
	}
	endKey, err := strconv.ParseInt(record[3], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge end_key: %w", err)
	}
	startExternalID, err := fixture.ExternalIDForKey(vertices[spec.Start], startKey)
	if err != nil {
		return 0, nil, err
	}
	endExternalID, err := fixture.ExternalIDForKey(vertices[spec.End], endKey)
	if err != nil {
		return 0, nil, err
	}
	quantity, err := strconv.ParseInt(record[5], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge quantity: %w", err)
	}
	batchEpoch, err := strconv.ParseInt(record[6], 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge batch_epoch: %w", err)
	}
	distanceKM, err := strconv.ParseFloat(record[8], 64)
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge distance_km: %w", err)
	}
	distVal, err := floatCanonicalValue(distanceKM)
	if err != nil {
		return 0, nil, err
	}
	expedited, err := strconv.ParseBool(record[9])
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge expedited: %w", err)
	}
	freightScale, err := decimalScaleFromText(record[10])
	if err != nil {
		return 0, nil, fmt.Errorf("parse edge freight_cost: %w", err)
	}
	freightVal, err := decimalCanonicalValue(record[10], freightScale)
	if err != nil {
		return 0, nil, err
	}

	props := map[string]CanonicalValue{
		"source_key":      intCanonicalValue(sourceKey),
		"relationship_id": stringCanonicalValue(record[1]),
		"occurred_at":     stringCanonicalValue(record[4]),
		"quantity":        intCanonicalValue(quantity),
		"batch_epoch":     intCanonicalValue(batchEpoch),
		"status":          stringCanonicalValue(record[7]),
		"distance_km":     distVal,
		"expedited":       boolCanonicalValue(expedited),
		"freight_cost":    freightVal,
		"notes":           stringCanonicalValue(record[11]),
	}
	return sourceKey, formatEdgeLine(spec.Type, sourceKey, record[1], spec.Start, startExternalID, spec.End, endExternalID, props), nil
}

func decimalScaleFromText(s string) (int32, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty decimal string")
	}
	idx := strings.IndexByte(s, '.')
	if idx < 0 {
		return 0, nil
	}
	return int32(len(s) - idx - 1), nil
}

func formatCanonicalProperties(props map[string]CanonicalValue) []byte {
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		keyJSON, _ := json.Marshal(k)
		buf.Write(keyJSON)
		buf.WriteByte(':')
		buf.WriteString(props[k].Token)
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

func formatVertexLine(label string, key int64, externalID string, props map[string]CanonicalValue) []byte {
	var buf bytes.Buffer
	_, _ = fmt.Fprintf(&buf, "v\t%s\t%d\t%s\t", label, key, externalID)
	buf.Write(formatCanonicalProperties(props))
	buf.WriteByte('\n')
	return buf.Bytes()
}

func formatEdgeLine(edgeType string, key int64, relID, startLabel, startExtID, endLabel, endExtID string, props map[string]CanonicalValue) []byte {
	var buf bytes.Buffer
	_, _ = fmt.Fprintf(&buf, "e\t%s\t%d\t%s\t%s:%s\t%s:%s\t", edgeType, key, relID, startLabel, startExtID, endLabel, endExtID)
	buf.Write(formatCanonicalProperties(props))
	buf.WriteByte('\n')
	return buf.Bytes()
}

func unpackCanonicalPropertyMapSend(tableName string, entityID int64, raw []byte) (map[string]CanonicalValue, error) {
	if len(raw) == 0 {
		return map[string]CanonicalValue{}, nil
	}
	if len(raw) < 5 {
		return nil, fmt.Errorf("target %s id=%d corrupt property_map header len=%d", tableName, entityID, len(raw))
	}
	count := int(binary.BigEndian.Uint32(raw[1:5]))
	if count == 0 {
		return map[string]CanonicalValue{}, nil
	}
	offsetsEnd := 5 + 4*count
	if len(raw) < offsetsEnd {
		return nil, fmt.Errorf("target %s id=%d corrupt property_map offset table count=%d len=%d", tableName, entityID, count, len(raw))
	}
	props := make(map[string]CanonicalValue, count+1)
	for i := 0; i < count; i++ {
		startOff := int(binary.BigEndian.Uint32(raw[5+4*i : 9+4*i]))
		endOff := len(raw)
		if i+1 < count {
			endOff = int(binary.BigEndian.Uint32(raw[5+4*(i+1) : 9+4*(i+1)]))
		}
		if startOff < offsetsEnd || endOff < startOff || endOff > len(raw) || endOff-startOff < 4 {
			return nil, fmt.Errorf("target %s id=%d corrupt property_map entry[%d] bounds [%d:%d]", tableName, entityID, i, startOff, endOff)
		}
		entry := raw[startOff:endOff]
		nameLen := int(binary.BigEndian.Uint32(entry[0:4]))
		if nameLen < 0 || 4+nameLen > len(entry) {
			return nil, fmt.Errorf("target %s id=%d corrupt property_map entry[%d] nameLen=%d", tableName, entityID, i, nameLen)
		}
		propKey := string(entry[4 : 4+nameLen])
		scalarBytes := entry[4+nameLen:]
		if len(scalarBytes) == 0 || scalarBytes[0] == 0 {
			props[propKey] = nullCanonicalValue()
			continue
		}
		valTag := int16(scalarBytes[0])
		payload := scalarBytes[1:]
		switch valTag {
		case 17:
			if len(payload) < 1 {
				return nil, fmt.Errorf("target %s id=%d prop=%q short bool payload", tableName, entityID, propKey)
			}
			props[propKey] = boolCanonicalValue(payload[0] != 0)
		case 18:
			if len(payload) < 4 {
				return nil, fmt.Errorf("target %s id=%d prop=%q short int32 payload", tableName, entityID, propKey)
			}
			i32Val := int64(int32(binary.BigEndian.Uint32(payload[:4])))
			props[propKey] = CanonicalValue{
				Tag:   18,
				Token: fmt.Sprintf("t18:%d", i32Val),
			}
		case 19:
			if len(payload) < 8 {
				return nil, fmt.Errorf("target %s id=%d prop=%q invalid float8send length %d", tableName, entityID, propKey, len(payload))
			}
			fVal := math.Float64frombits(binary.BigEndian.Uint64(payload[:8]))
			cv, err := floatCanonicalValue(fVal)
			if err != nil {
				return nil, fmt.Errorf("target %s id=%d prop=%q: %w", tableName, entityID, propKey, err)
			}
			props[propKey] = cv
		case 20:
			strVal := string(payload)
			if (propKey == "unit_cost" || propKey == "freight_cost") && isExactScale4Decimal(strVal) {
				cv, err := decimalCanonicalValue(strVal, 4)
				if err != nil {
					return nil, fmt.Errorf("target %s id=%d prop=%q: %w", tableName, entityID, propKey, err)
				}
				props[propKey] = cv
				continue
			}
			props[propKey] = stringCanonicalValue(strVal)
		case 21:
			decText := string(payload)
			var decScale int32
			if dot := strings.IndexByte(decText, '.'); dot >= 0 {
				decScale = int32(len(decText) - dot - 1)
			}
			if decScale == 0 && !strings.Contains(decText, ".") {
				i64, err := strconv.ParseInt(decText, 10, 64)
				if err == nil {
					props[propKey] = intCanonicalValue(i64)
					continue
				}
			}
			cv, err := decimalCanonicalValue(decText, decScale)
			if err != nil {
				return nil, fmt.Errorf("target %s id=%d prop=%q: %w", tableName, entityID, propKey, err)
			}
			props[propKey] = cv
		default:
			return nil, fmt.Errorf("target %s id=%d prop=%q unsupported native-typed-v3 tag %d", tableName, entityID, propKey, valTag)
		}
	}
	return props, nil
}

type diskLineIndex struct {
	key    int64
	offset int64
	length uint32
}

type diskLineBucket struct {
	file   *os.File
	bw     *bufio.Writer
	offset int64
	count  int64
	lastK  int64
	sorted bool
	hdr    [12]byte
}

func newDiskLineBucket(dir, prefix string) (*diskLineBucket, error) {
	f, err := os.CreateTemp(dir, prefix+"-*.bin")
	if err != nil {
		return nil, err
	}
	return &diskLineBucket{
		file:   f,
		bw:     bufio.NewWriterSize(f, 256*1024),
		sorted: true,
	}, nil
}

func (b *diskLineBucket) append(key int64, line []byte) error {
	if b.count > 0 && key <= b.lastK {
		b.sorted = false
	}
	b.lastK = key
	b.count++
	binary.LittleEndian.PutUint64(b.hdr[0:8], uint64(key))
	binary.LittleEndian.PutUint32(b.hdr[8:12], uint32(len(line)))
	if _, err := b.bw.Write(b.hdr[:]); err != nil {
		return err
	}
	if _, err := b.bw.Write(line); err != nil {
		return err
	}
	b.offset += int64(12 + len(line))
	return nil
}

func (b *diskLineBucket) digestInto(builder *rangeBuilder, kind, name string, expectedCount int64) error {
	if err := b.bw.Flush(); err != nil {
		return err
	}
	if b.count != expectedCount {
		return fmt.Errorf("target %s %s count=%d, expected=%d", kind, name, b.count, expectedCount)
	}
	if err := builder.begin(kind, name); err != nil {
		return err
	}
	if b.sorted {
		if _, err := b.file.Seek(0, io.SeekStart); err != nil {
			return err
		}
		br := bufio.NewReaderSize(b.file, 256*1024)
		var hdr [12]byte
		var lineBuf []byte
		for i := int64(0); i < b.count; i++ {
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				return err
			}
			key := int64(binary.LittleEndian.Uint64(hdr[0:8]))
			lineLen := int(binary.LittleEndian.Uint32(hdr[8:12]))
			if cap(lineBuf) < lineLen {
				lineBuf = make([]byte, lineLen)
			} else {
				lineBuf = lineBuf[:lineLen]
			}
			if _, err := io.ReadFull(br, lineBuf); err != nil {
				return err
			}
			if err := builder.add(key, lineBuf); err != nil {
				return fmt.Errorf("target %s %s key=%d: %w", kind, name, key, err)
			}
		}
		return builder.end()
	}

	if _, err := b.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	br := bufio.NewReaderSize(b.file, 256*1024)
	idx := make([]diskLineIndex, b.count)
	var hdr [12]byte
	var pos int64
	for i := int64(0); i < b.count; i++ {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return err
		}
		key := int64(binary.LittleEndian.Uint64(hdr[0:8]))
		lineLen := binary.LittleEndian.Uint32(hdr[8:12])
		pos += 12
		idx[i] = diskLineIndex{
			key:    key,
			offset: pos,
			length: lineLen,
		}
		if _, err := io.CopyN(io.Discard, br, int64(lineLen)); err != nil {
			return err
		}
		pos += int64(lineLen)
	}
	sort.Slice(idx, func(i, j int) bool {
		return idx[i].key < idx[j].key
	})
	var lineBuf []byte
	for _, entry := range idx {
		n := int(entry.length)
		if cap(lineBuf) < n {
			lineBuf = make([]byte, n)
		} else {
			lineBuf = lineBuf[:n]
		}
		if _, err := b.file.ReadAt(lineBuf, entry.offset); err != nil {
			return err
		}
		if err := builder.add(entry.key, lineBuf); err != nil {
			return fmt.Errorf("target %s %s key=%d: %w", kind, name, entry.key, err)
		}
	}
	return builder.end()
}

func (b *diskLineBucket) closeAndRemove() {
	if b == nil || b.file == nil {
		return
	}
	name := b.file.Name()
	_ = b.file.Close()
	_ = os.Remove(name)
	b.file = nil
}

// TargetManifest connects to target PostgreSQL (pggql), verifies the load job state, resolves storage_schema from gql.graphs,
// streams target nodes and edges in a single streaming pass, unpacks native-typed-v3 properties in Go, and produces the target Manifest.
func TargetManifest(ctx context.Context, dsn, fixtureDir, graphName, jobID string, rangeRows int64) (Manifest, error) {
	if ctx == nil {
		return Manifest{}, errors.New("context is required")
	}
	if strings.TrimSpace(dsn) == "" {
		return Manifest{}, errors.New("target DSN is required")
	}
	if rangeRows <= 0 {
		rangeRows = DefaultRangeRows
	}
	manifestPath, err := fixture.ResolveManifestPath(fixtureDir)
	if err != nil {
		return Manifest{}, err
	}
	fixtureManifest, err := fixture.ReadManifest(manifestPath)
	if err != nil {
		return Manifest{}, err
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return Manifest{}, fmt.Errorf("connect target postgres: %w", err)
	}
	defer pool.Close()

	storageSchema, resolvedJobID, err := verifyTargetJobAndResolveSchema(ctx, pool, graphName, jobID)
	if err != nil {
		return Manifest{}, err
	}
	schemaIdent := pgx.Identifier{storageSchema}.Sanitize()

	endpointPlan, err := fixtureManifest.EndpointPlan()
	if err != nil {
		return Manifest{}, err
	}
	verticesByLabel := make(map[string]fixture.VertexSpec, len(endpointPlan.VertexSpecs))
	labelIndexByName := make(map[string]uint8, len(endpointPlan.VertexSpecs))
	labelNames := make([]string, len(endpointPlan.VertexSpecs)+1)
	for i, spec := range endpointPlan.VertexSpecs {
		verticesByLabel[spec.Label] = spec
		idx := uint8(i + 1)
		labelIndexByName[spec.Label] = idx
		labelNames[idx] = spec.Label
	}
	edgesByType := make(map[string]fixture.EdgeSpec, len(fixtureManifest.Plan.EdgeSpecs))
	for _, spec := range fixtureManifest.Plan.EdgeSpecs {
		edgesByType[spec.Type] = spec
	}

	tmpBase := ""
	if st, statErr := os.Stat("/data"); statErr == nil && st.IsDir() {
		if mkErr := os.MkdirAll("/data/tmp", 0o777); mkErr == nil {
			tmpBase = "/data/tmp"
		}
	}
	tmpDir, err := os.MkdirTemp(tmpBase, "pggql-rangedigest-*")
	if err != nil {
		return Manifest{}, fmt.Errorf("create rangedigest temp dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	vertexBuckets := make(map[string]*diskLineBucket, len(fixtureManifest.Plan.VertexSpecs))
	defer func() {
		for _, b := range vertexBuckets {
			b.closeAndRemove()
		}
	}()
	for _, spec := range fixtureManifest.Plan.VertexSpecs {
		b, err := newDiskLineBucket(tmpDir, "v-"+spec.Label)
		if err != nil {
			return Manifest{}, err
		}
		vertexBuckets[spec.Label] = b
	}

	type compactEndpoint struct {
		sourceKey int64
		labelIdx  uint8
	}
	denseEndpoints := make([]compactEndpoint, fixtureManifest.Plan.VertexTotal+1)
	var sparseEndpoints map[int64]compactEndpoint
	setEndpoint := func(nodeID int64, ep compactEndpoint) {
		if nodeID > 0 && nodeID < int64(len(denseEndpoints)) {
			denseEndpoints[nodeID] = ep
			return
		}
		if sparseEndpoints == nil {
			sparseEndpoints = make(map[int64]compactEndpoint)
		}
		sparseEndpoints[nodeID] = ep
	}
	getEndpoint := func(nodeID int64) (string, string, bool) {
		var ep compactEndpoint
		if nodeID > 0 && nodeID < int64(len(denseEndpoints)) {
			ep = denseEndpoints[nodeID]
		} else if sparseEndpoints != nil {
			ep = sparseEndpoints[nodeID]
		}
		if ep.labelIdx == 0 {
			return "", "", false
		}
		lbl := labelNames[ep.labelIdx]
		extID, err := fixture.ExternalIDForKey(verticesByLabel[lbl], ep.sourceKey)
		if err != nil {
			return "", "", false
		}
		return lbl, extID, true
	}

	nodesStreamSQL := fmt.Sprintf(
		`SELECT id::bigint, COALESCE(labels, ARRAY[]::text[]), gql.property_map_send(properties) FROM %s.nodes`,
		schemaIdent,
	)
	nodeRows, err := pool.Query(ctx, nodesStreamSQL)
	if err != nil {
		return Manifest{}, fmt.Errorf("stream target nodes: %w", err)
	}
	var totalTargetNodes int64
	for nodeRows.Next() {
		var nodeID int64
		var labels []string
		var rawProps []byte
		if err := nodeRows.Scan(&nodeID, &labels, &rawProps); err != nil {
			nodeRows.Close()
			return Manifest{}, fmt.Errorf("scan target node row: %w", err)
		}
		totalTargetNodes++
		if len(labels) != 1 {
			nodeRows.Close()
			return Manifest{}, fmt.Errorf("target node id=%d has labels %v, expected exactly 1 label", nodeID, labels)
		}
		label := labels[0]
		b, ok := vertexBuckets[label]
		if !ok {
			nodeRows.Close()
			return Manifest{}, fmt.Errorf("target node id=%d has unexpected label %q", nodeID, label)
		}
		props, err := unpackCanonicalPropertyMapSend("nodes", nodeID, rawProps)
		if err != nil {
			nodeRows.Close()
			return Manifest{}, err
		}
		if st, exists := props["status"]; !exists || st.Tag == 0 {
			props["status"] = nullCanonicalValue()
		}
		key, extID, line, err := CanonicalTargetVertexFromProps(label, props)
		if err != nil {
			nodeRows.Close()
			return Manifest{}, fmt.Errorf("target node id=%d (%s): %w", nodeID, label, err)
		}
		expectedExtID, err := fixture.ExternalIDForKey(verticesByLabel[label], key)
		if err != nil || extID != expectedExtID {
			nodeRows.Close()
			return Manifest{}, fmt.Errorf("target node id=%d (%s) key=%d external_id=%q want %q", nodeID, label, key, extID, expectedExtID)
		}
		setEndpoint(nodeID, compactEndpoint{sourceKey: key, labelIdx: labelIndexByName[label]})
		if err := b.append(key, line); err != nil {
			nodeRows.Close()
			return Manifest{}, fmt.Errorf("buffer target vertex %s key=%d: %w", label, key, err)
		}
	}
	if err := nodeRows.Err(); err != nil {
		nodeRows.Close()
		return Manifest{}, fmt.Errorf("iterate target nodes: %w", err)
	}
	nodeRows.Close()

	if totalTargetNodes != fixtureManifest.Plan.VertexTotal {
		return Manifest{}, fmt.Errorf("target vertex total=%d, expected=%d", totalTargetNodes, fixtureManifest.Plan.VertexTotal)
	}

	builder, err := newRangeBuilder(rangeRows)
	if err != nil {
		return Manifest{}, err
	}

	for _, spec := range fixtureManifest.Plan.VertexSpecs {
		b := vertexBuckets[spec.Label]
		if err := b.digestInto(builder, "v", spec.Label, spec.Count); err != nil {
			return Manifest{}, err
		}
		b.closeAndRemove()
		delete(vertexBuckets, spec.Label)
	}

	edgeBuckets := make(map[string]*diskLineBucket, len(fixtureManifest.Plan.EdgeSpecs))
	defer func() {
		for _, b := range edgeBuckets {
			b.closeAndRemove()
		}
	}()
	for _, spec := range fixtureManifest.Plan.EdgeSpecs {
		b, err := newDiskLineBucket(tmpDir, "e-"+spec.Type)
		if err != nil {
			return Manifest{}, err
		}
		edgeBuckets[spec.Type] = b
	}

	edgesStreamSQL := fmt.Sprintf(
		`SELECT id::bigint, source::bigint, target::bigint, label, gql.property_map_send(properties) FROM %s.edges`,
		schemaIdent,
	)
	edgeRows, err := pool.Query(ctx, edgesStreamSQL)
	if err != nil {
		return Manifest{}, fmt.Errorf("stream target edges: %w", err)
	}
	var totalTargetEdges int64
	for edgeRows.Next() {
		var edgeID, srcID, dstID int64
		var edgeLabel string
		var rawProps []byte
		if err := edgeRows.Scan(&edgeID, &srcID, &dstID, &edgeLabel, &rawProps); err != nil {
			edgeRows.Close()
			return Manifest{}, fmt.Errorf("scan target edge row: %w", err)
		}
		totalTargetEdges++
		spec, ok := edgesByType[edgeLabel]
		if !ok {
			edgeRows.Close()
			return Manifest{}, fmt.Errorf("target edge id=%d has unexpected type %q", edgeID, edgeLabel)
		}
		startLabel, startExtID, ok1 := getEndpoint(srcID)
		if !ok1 || startLabel != spec.Start {
			edgeRows.Close()
			return Manifest{}, fmt.Errorf("target edge id=%d (%s) invalid start endpoint id=%d (got label %q, want %q)", edgeID, edgeLabel, srcID, startLabel, spec.Start)
		}
		endLabel, endExtID, ok2 := getEndpoint(dstID)
		if !ok2 || endLabel != spec.End {
			edgeRows.Close()
			return Manifest{}, fmt.Errorf("target edge id=%d (%s) invalid end endpoint id=%d (got label %q, want %q)", edgeID, edgeLabel, dstID, endLabel, spec.End)
		}
		props, err := unpackCanonicalPropertyMapSend("edges", edgeID, rawProps)
		if err != nil {
			edgeRows.Close()
			return Manifest{}, err
		}
		key, line, err := CanonicalTargetEdgeFromProps(spec.Type, spec.Start, startExtID, spec.End, endExtID, props)
		if err != nil {
			edgeRows.Close()
			return Manifest{}, fmt.Errorf("target edge id=%d (%s): %w", edgeID, edgeLabel, err)
		}
		if err := edgeBuckets[spec.Type].append(key, line); err != nil {
			edgeRows.Close()
			return Manifest{}, fmt.Errorf("buffer target edge %s key=%d: %w", spec.Type, key, err)
		}
	}
	if err := edgeRows.Err(); err != nil {
		edgeRows.Close()
		return Manifest{}, fmt.Errorf("iterate target edges: %w", err)
	}
	edgeRows.Close()

	if totalTargetEdges != fixtureManifest.Plan.EdgeTotal {
		return Manifest{}, fmt.Errorf("target edge total=%d, expected=%d", totalTargetEdges, fixtureManifest.Plan.EdgeTotal)
	}

	for _, spec := range fixtureManifest.Plan.EdgeSpecs {
		b := edgeBuckets[spec.Type]
		if err := b.digestInto(builder, "e", spec.Type, spec.Count); err != nil {
			return Manifest{}, err
		}
		b.closeAndRemove()
		delete(edgeBuckets, spec.Type)
	}

	return builder.result("pggql", fixtureManifest.RootSHA256, graphName, resolvedJobID), nil
}

// CanonicalTargetVertexFromProps validates and formats a target vertex's unpacked properties.
// Because pggql omits NULL properties from gql.property_map, a missing "status" entry is
// normalized to the canonical null token ("null") to match the fixture's nullable status column.
func CanonicalTargetVertexFromProps(label string, props map[string]CanonicalValue) (int64, string, []byte, error) {
	key, err := extractInt64FromCanonical(props, "source_key")
	if err != nil {
		return 0, "", nil, err
	}
	extID, err := extractStringFromCanonical(props, "external_id")
	if err != nil {
		return 0, "", nil, err
	}
	if _, hasStatus := props["status"]; !hasStatus {
		copied := make(map[string]CanonicalValue, len(props)+1)
		for k, v := range props {
			copied[k] = v
		}
		copied["status"] = nullCanonicalValue()
		props = copied
	}
	if len(props) != 12 {
		return 0, "", nil, fmt.Errorf("vertex %s key=%d has %d properties, expected 12", label, key, len(props))
	}
	return key, extID, formatVertexLine(label, key, extID, props), nil
}

// CanonicalTargetEdgeFromProps validates and formats a target edge's unpacked properties.
func CanonicalTargetEdgeFromProps(edgeType, startLabel, startExtID, endLabel, endExtID string, props map[string]CanonicalValue) (int64, []byte, error) {
	key, err := extractInt64FromCanonical(props, "source_key")
	if err != nil {
		return 0, nil, err
	}
	relID, err := extractStringFromCanonical(props, "relationship_id")
	if err != nil {
		return 0, nil, err
	}
	if len(props) != 10 {
		return 0, nil, fmt.Errorf("edge %s key=%d has %d properties, expected 10", edgeType, key, len(props))
	}
	return key, formatEdgeLine(edgeType, key, relID, startLabel, startExtID, endLabel, endExtID, props), nil
}

func extractInt64FromCanonical(props map[string]CanonicalValue, name string) (int64, error) {
	v, ok := props[name]
	if !ok {
		return 0, fmt.Errorf("missing integer property %q", name)
	}
	if strings.HasPrefix(v.Token, "t18:") {
		return strconv.ParseInt(strings.TrimPrefix(v.Token, "t18:"), 10, 64)
	}
	if strings.HasPrefix(v.Token, "t21:i64:") {
		return strconv.ParseInt(strings.TrimPrefix(v.Token, "t21:i64:"), 10, 64)
	}
	return 0, fmt.Errorf("property %q is not an integer: %s", name, v.Token)
}

func extractStringFromCanonical(props map[string]CanonicalValue, name string) (string, error) {
	v, ok := props[name]
	if !ok || v.Tag != 20 || !strings.HasPrefix(v.Token, "t20:") {
		return "", fmt.Errorf("missing or non-string property %q", name)
	}
	var s string
	if err := json.Unmarshal([]byte(strings.TrimPrefix(v.Token, "t20:")), &s); err != nil {
		return "", fmt.Errorf("unmarshal string property %q: %w", name, err)
	}
	return s, nil
}

func verifyTargetJobAndResolveSchema(ctx context.Context, pool *pgxpool.Pool, graphName, jobID string) (string, string, error) {
	resolvedJobID := strings.TrimSpace(jobID)
	graphName = strings.TrimSpace(graphName)

	// Check pgt_meta.load_jobs first if it exists, then pgt_meta.migration_job.
	var hasLoadJobs, hasMigrationJob bool
	_ = pool.QueryRow(ctx, `
SELECT to_regclass('pgt_meta.load_jobs') IS NOT NULL,
       to_regclass('pgt_meta.migration_job') IS NOT NULL
`).Scan(&hasLoadJobs, &hasMigrationJob)

	jobVerified := false
	var jobStorageSchema string

	if hasLoadJobs && resolvedJobID != "" {
		normUUID := ledger.NormalizeJobUUID(resolvedJobID)
		var state string
		err := pool.QueryRow(ctx, `
SELECT state FROM pgt_meta.load_jobs
WHERE job_id::text = $1 OR job_id::text = $2
LIMIT 1`, resolvedJobID, normUUID).Scan(&state)
		if err == nil {
			if !strings.EqualFold(state, "COMMITTED") {
				return "", "", fmt.Errorf("pgt_meta.load_jobs state for %q is %q, expected COMMITTED", resolvedJobID, state)
			}
			jobVerified = true
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return "", "", fmt.Errorf("query pgt_meta.load_jobs: %w", err)
		}
	}

	if !jobVerified && hasMigrationJob {
		var rec *ledger.JobRecord
		var err error
		if resolvedJobID != "" {
			rec, err = ledger.GetJob(ctx, pool, resolvedJobID)
		} else if graphName != "" {
			rec, err = ledger.GetJobByTargetGraph(ctx, pool, graphName)
		}
		if err != nil {
			return "", "", fmt.Errorf("verify job in pgt_meta.migration_job: %w", err)
		}
		if rec != nil {
			switch strings.ToUpper(rec.State) {
			case "COMMITTED", ledger.StateFinalizeGraph, ledger.StateVerified, ledger.StatePublished:
				jobVerified = true
				resolvedJobID = rec.JobID
				jobStorageSchema = rec.StorageSchema
			default:
				return "", "", fmt.Errorf("pgt_meta.migration_job state for %q is %q, expected COMMITTED/VERIFIED/PUBLISHED", rec.JobID, rec.State)
			}
		}
	}

	if !jobVerified && resolvedJobID != "" {
		return "", "", fmt.Errorf("job %q not found in pgt_meta.load_jobs or pgt_meta.migration_job", resolvedJobID)
	}

	var storageSchema string
	if graphName != "" {
		err := pool.QueryRow(ctx, `SELECT storage_schema::text FROM gql.graphs WHERE graph_name = $1`, graphName).Scan(&storageSchema)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) && jobStorageSchema != "" {
				storageSchema = jobStorageSchema
			} else {
				return "", "", fmt.Errorf("resolve storage_schema from gql.graphs for %q: %w", graphName, err)
			}
		}
	} else if jobStorageSchema != "" {
		storageSchema = jobStorageSchema
	} else {
		return "", "", errors.New("graphName or jobID with storage_schema is required")
	}

	return storageSchema, resolvedJobID, nil
}

func queryTargetEntityCanonicalProperties(ctx context.Context, pool *pgxpool.Pool, schemaIdent, tableName string, ids []int64) (map[int64]map[string]CanonicalValue, error) {
	result := make(map[int64]map[string]CanonicalValue, len(ids))
	if len(ids) == 0 {
		return result, nil
	}

	sqlText := fmt.Sprintf(`
SELECT p.id,
       k.prop_key,
       CASE WHEN u.val IS NULL THEN 0
            ELSE get_byte(gql.property_scalar_send(u.val), 0)
       END AS val_tag,
       CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 17
            THEN (gql.unpack_property_scalar(u.val)).truth
       END AS bool_val,
       CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 18
            THEN (gql.unpack_numeric_scalar(u.val)).exact::bigint
       END AS i32_val,
       CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 19
            THEN float8send((gql.unpack_numeric_scalar(u.val)).approximate)
       END AS f64_bytes,
       CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 20
            THEN convert_from((gql.unpack_property_scalar(u.val)).utf8, 'UTF8')
       END AS str_val,
       CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 21
            THEN (gql.unpack_numeric_scalar(u.val)).exact::text
       END AS dec_text,
       CASE WHEN u.val IS NOT NULL AND get_byte(gql.property_scalar_send(u.val), 0) = 21
            THEN scale((gql.unpack_numeric_scalar(u.val)).exact)
       END AS dec_scale
FROM UNNEST($1::bigint[]) AS p(id)
JOIN %s.%s t ON t.id::bigint = p.id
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
ORDER BY p.id, k.prop_key COLLATE "C"
`, schemaIdent, tableName)

	rows, err := pool.Query(ctx, sqlText, ids)
	if err != nil {
		return nil, fmt.Errorf("unpack target %s properties: %w", tableName, err)
	}
	defer rows.Close()

	for rows.Next() {
		var id int64
		var propKey string
		var valTag pgtype.Int2
		var boolVal pgtype.Bool
		var i32Val pgtype.Int8
		var f64Bytes []byte
		var strVal pgtype.Text
		var decText pgtype.Text
		var decScale pgtype.Int4

		if err := rows.Scan(&id, &propKey, &valTag, &boolVal, &i32Val, &f64Bytes, &strVal, &decText, &decScale); err != nil {
			return nil, fmt.Errorf("scan target %s property row: %w", tableName, err)
		}

		props := result[id]
		if props == nil {
			props = make(map[string]CanonicalValue, 12)
			result[id] = props
		}

		switch valTag.Int16 {
		case 0:
			props[propKey] = nullCanonicalValue()
		case 17:
			props[propKey] = boolCanonicalValue(boolVal.Bool)
		case 18:
			props[propKey] = CanonicalValue{
				Tag:   18,
				Token: fmt.Sprintf("t18:%d", i32Val.Int64),
			}
		case 19:
			if len(f64Bytes) != 8 {
				return nil, fmt.Errorf("target %s id=%d prop=%q invalid float8send length %d", tableName, id, propKey, len(f64Bytes))
			}
			fVal := math.Float64frombits(binary.BigEndian.Uint64(f64Bytes))
			cv, err := floatCanonicalValue(fVal)
			if err != nil {
				return nil, fmt.Errorf("target %s id=%d prop=%q: %w", tableName, id, propKey, err)
			}
			props[propKey] = cv
		case 20:
			if (propKey == "unit_cost" || propKey == "freight_cost") && isExactScale4Decimal(strVal.String) {
				cv, err := decimalCanonicalValue(strVal.String, 4)
				if err != nil {
					return nil, fmt.Errorf("target %s id=%d prop=%q: %w", tableName, id, propKey, err)
				}
				props[propKey] = cv
				continue
			}
			props[propKey] = stringCanonicalValue(strVal.String)
		case 21:
			if decScale.Int32 == 0 && !strings.Contains(decText.String, ".") {
				i64, err := strconv.ParseInt(decText.String, 10, 64)
				if err == nil {
					props[propKey] = intCanonicalValue(i64)
					continue
				}
			}
			cv, err := decimalCanonicalValue(decText.String, decScale.Int32)
			if err != nil {
				return nil, fmt.Errorf("target %s id=%d prop=%q: %w", tableName, id, propKey, err)
			}
			props[propKey] = cv
		default:
			return nil, fmt.Errorf("target %s id=%d prop=%q unsupported native-typed-v3 tag %d", tableName, id, propKey, valTag.Int16)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate target %s properties: %w", tableName, err)
	}
	return result, nil
}

type rangeBuilder struct {
	rangeRows   int64
	leaves      []Leaf
	recordCount int64

	activeKind string
	activeName string
	rangeIndex int64
	startKey   int64
	endKey     int64
	prevKey    int64
	rows       int64
	hasher     hash.Hash
}

func newRangeBuilder(rangeRows int64) (*rangeBuilder, error) {
	if rangeRows <= 0 {
		return nil, fmt.Errorf("range rows must be positive, got %d", rangeRows)
	}
	return &rangeBuilder{rangeRows: rangeRows}, nil
}

func (b *rangeBuilder) begin(kind, name string) error {
	if b.activeName != "" {
		return fmt.Errorf("section %s/%s is still active", b.activeKind, b.activeName)
	}
	b.activeKind = kind
	b.activeName = name
	b.rangeIndex = 0
	b.rows = 0
	b.prevKey = 0
	b.hasher = nil
	return nil
}

func (b *rangeBuilder) add(key int64, canonicalLine []byte) error {
	if b.activeName == "" {
		return errors.New("range builder has no active section")
	}
	if key <= 0 {
		return fmt.Errorf("invalid source_key %d", key)
	}
	if (b.rows > 0 || b.rangeIndex > 0) && key <= b.prevKey {
		return fmt.Errorf("%s/%s key %d after %d: %w", b.activeKind, b.activeName, key, b.prevKey, ErrSourceKeyOrder)
	}
	if b.rows == 0 {
		b.startKey = key
		b.hasher = sha256.New()
	}
	_, _ = b.hasher.Write(canonicalLine)
	b.endKey = key
	b.prevKey = key
	b.rows++
	b.recordCount++
	if b.rows == b.rangeRows {
		b.flushLeaf()
	}
	return nil
}

func (b *rangeBuilder) end() error {
	if b.activeName == "" {
		return errors.New("range builder has no active section")
	}
	if b.rows > 0 {
		b.flushLeaf()
	}
	b.activeKind = ""
	b.activeName = ""
	return nil
}

func (b *rangeBuilder) flushLeaf() {
	b.leaves = append(b.leaves, Leaf{
		Kind:       b.activeKind,
		Name:       b.activeName,
		RangeIndex: b.rangeIndex,
		StartKey:   b.startKey,
		EndKey:     b.endKey,
		Rows:       b.rows,
		SHA256:     hex.EncodeToString(b.hasher.Sum(nil)),
	})
	b.rangeIndex++
	b.rows = 0
	b.hasher = nil
}

func (b *rangeBuilder) result(source, fixtureRoot, targetGraph, jobID string) Manifest {
	return Manifest{
		Version:          ManifestVersion,
		CanonicalVersion: CanonicalVersion,
		Source:           source,
		FixtureRoot:      fixtureRoot,
		TargetGraph:      targetGraph,
		JobID:            jobID,
		RangeRows:        b.rangeRows,
		RecordCount:      b.recordCount,
		Leaves:           b.leaves,
		RootSHA256:       leavesRoot(b.leaves),
	}
}

func leavesRoot(leaves []Leaf) string {
	hasher := sha256.New()
	for _, leaf := range leaves {
		_, _ = fmt.Fprintf(
			hasher,
			"%s\t%s\t%d\t%d\t%d\t%d\t%s\n",
			leaf.Kind, leaf.Name, leaf.RangeIndex, leaf.StartKey, leaf.EndKey, leaf.Rows, leaf.SHA256,
		)
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func isExactScale4Decimal(s string) bool {
	dot := strings.IndexByte(s, '.')
	if dot <= 0 || len(s)-dot-1 != 4 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if i == dot {
			continue
		}
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

