package csv

import (
	"context"
	"crypto/sha256"
	stdcsv "encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/simfault"
	"github.com/rioriost/pggql-tools/internal/source"
)

type Reader struct {
	cfg               config.CSVConfig
	delimiter         rune
	dataset           string
	snapshot          string
	deduplicateLabels bool
}

var _ source.Reader = (*Reader)(nil)

func NewReader(cfg config.CSVConfig) (*Reader, error) {
	delim := ','
	if cfg.Delimiter != "" {
		if utf8.RuneCountInString(cfg.Delimiter) != 1 || !utf8.ValidString(cfg.Delimiter) {
			return nil, fmt.Errorf("csv delimiter must be a single valid UTF-8 character, got %q", cfg.Delimiter)
		}
		r, _ := utf8.DecodeRuneInString(cfg.Delimiter)
		if r == '\r' || r == '\n' || r == '"' || r == utf8.RuneError {
			return nil, fmt.Errorf("invalid csv delimiter %q", cfg.Delimiter)
		}
		delim = r
	}
	for i, n := range cfg.Nodes {
		if strings.TrimSpace(n.Path) == "" {
			return nil, fmt.Errorf("csv node mapping[%d]: path is required", i)
		}
		if strings.TrimSpace(n.KeyColumn) == "" {
			return nil, fmt.Errorf("csv node mapping[%d]: keyColumn is required", i)
		}
		if err := validateKeyType(n.KeyType); err != nil {
			return nil, fmt.Errorf("csv node mapping[%d]: %w", i, err)
		}
	}
	for i, e := range cfg.Edges {
		if strings.TrimSpace(e.Path) == "" {
			return nil, fmt.Errorf("csv edge mapping[%d]: path is required", i)
		}
		if strings.TrimSpace(e.FromColumn) == "" {
			return nil, fmt.Errorf("csv edge mapping[%d]: fromColumn is required", i)
		}
		if strings.TrimSpace(e.ToColumn) == "" {
			return nil, fmt.Errorf("csv edge mapping[%d]: toColumn is required", i)
		}
		if strings.TrimSpace(e.Label) == "" && strings.TrimSpace(e.LabelColumn) == "" {
			return nil, fmt.Errorf("csv edge mapping[%d]: either label or labelColumn is required", i)
		}
		if err := validateKeyType(e.KeyType); err != nil {
			return nil, fmt.Errorf("csv edge mapping[%d] keyType: %w", i, err)
		}
		if err := validateKeyType(e.FromKeyType); err != nil {
			return nil, fmt.Errorf("csv edge mapping[%d] fromKeyType: %w", i, err)
		}
		if err := validateKeyType(e.ToKeyType); err != nil {
			return nil, fmt.Errorf("csv edge mapping[%d] toKeyType: %w", i, err)
		}
	}
	return &Reader{
		cfg:               cfg,
		delimiter:         delim,
		dataset:           "csv",
		snapshot:          "csv",
		deduplicateLabels: true,
	}, nil
}

func NewReaderFromSource(src config.SourceConfig, mapping config.MappingConfig) (*Reader, error) {
	if src.CSV == nil {
		return nil, errors.New("source.csv configuration is required")
	}
	r, err := NewReader(*src.CSV)
	if err != nil {
		return nil, err
	}
	dedup := mapping.Labels == "" || mapping.Labels == "deduplicate"
	return r.WithMeta(src.Dataset, src.Snapshot, dedup), nil
}

func (r *Reader) WithMeta(dataset, snapshot string, deduplicateLabels bool) *Reader {
	if dataset != "" {
		r.dataset = dataset
	}
	if snapshot != "" {
		r.snapshot = snapshot
	}
	r.deduplicateLabels = deduplicateLabels
	return r
}

func (r *Reader) Inspect(ctx context.Context) (*source.Inspection, error) {
	hasher := sha256.New()
	_, _ = fmt.Fprintf(hasher, "csv-v1:delim=%d:hasNull=%t:null=%s:nodes=%d:edges=%d\n",
		r.delimiter, r.cfg.HasNull, r.cfg.NullValue, len(r.cfg.Nodes), len(r.cfg.Edges))

	var totalNodes int64
	for i, nm := range r.cfg.Nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows, fileSum, err := r.inspectCSVFile(ctx, nm.Path)
		if err != nil {
			return nil, fmt.Errorf("inspect node csv[%d] %q: %w", i, nm.Path, err)
		}
		totalNodes += rows
		_, _ = fmt.Fprintf(hasher, "node:%d:path=%s:scope=%s:key=%s:keyType=%s:rows=%d:sha=%s\n",
			i, nm.Path, nm.Scope, nm.KeyColumn, nm.KeyType, rows, fileSum)
	}

	var totalEdges int64
	for i, em := range r.cfg.Edges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows, fileSum, err := r.inspectCSVFile(ctx, em.Path)
		if err != nil {
			return nil, fmt.Errorf("inspect edge csv[%d] %q: %w", i, em.Path, err)
		}
		totalEdges += rows
		_, _ = fmt.Fprintf(hasher, "edge:%d:path=%s:scope=%s:key=%s:from=%s:to=%s:label=%s:rows=%d:sha=%s\n",
			i, em.Path, em.Scope, em.KeyColumn, em.FromColumn, em.ToColumn, em.Label, rows, fileSum)
	}

	return &source.Inspection{
		Kind: "csv", ExactCounts: true,
		Dataset:             r.dataset,
		SnapshotFingerprint: hex.EncodeToString(hasher.Sum(nil)),
		EstimatedNodes:      totalNodes,
		EstimatedEdges:      totalEdges,
		SupportsResume:      true,
	}, nil
}

func (r *Reader) inspectCSVFile(ctx context.Context, path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, "", err
	}
	if !info.Mode().IsRegular() {
		return 0, "", fmt.Errorf("%q is not a regular file", path)
	}

	h := sha256.New()
	cr := stdcsv.NewReader(io.TeeReader(f, h))
	cr.Comma = r.delimiter
	cr.ReuseRecord = true

	header, err := cr.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return 0, "", fmt.Errorf("csv file %q has no header row", path)
		}
		return 0, "", err
	}
	if len(header) == 0 {
		return 0, "", fmt.Errorf("csv file %q has empty header", path)
	}

	var count int64
	for {
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
		_, err := cr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, "", err
		}
		count++
	}
	return count, hex.EncodeToString(h.Sum(nil)), nil
}

func (r *Reader) OpenNodes(ctx context.Context, cursor *model.Cursor) (source.NodeIterator, error) {
	startFileIdx, startRowOffset := extractCursorPosition(cursor)
	return &nodeIterator{
		reader:         r,
		fileIndex:      startFileIdx,
		startFileIndex: startFileIdx,
		startRowOffset: startRowOffset,
	}, nil
}

func (r *Reader) OpenEdges(ctx context.Context, cursor *model.Cursor) (source.EdgeIterator, error) {
	startFileIdx, startRowOffset := extractCursorPosition(cursor)
	return &edgeIterator{
		reader:         r,
		fileIndex:      startFileIdx,
		startFileIndex: startFileIdx,
		startRowOffset: startRowOffset,
	}, nil
}

func (r *Reader) Close() error {
	return nil
}

func (r *Reader) isNullCell(raw string) bool {
	if raw == "" || raw == "NULL" {
		return true
	}
	if r.cfg.HasNull && raw == r.cfg.NullValue {
		return true
	}
	if r.cfg.NullValue != "" && raw == r.cfg.NullValue {
		return true
	}
	return false
}

type propBinding struct {
	propName string
	colIndex int
	colType  string
}

type nodeIterator struct {
	reader         *Reader
	fileIndex      int
	rowNumber      int64
	startFileIndex int
	startRowOffset int64

	file         *os.File
	csvReader    *stdcsv.Reader
	keyColIdx    int
	labelsColIdx int
	propBindings []propBinding
	closed       bool
}

func (it *nodeIterator) Next(ctx context.Context) (model.NodeRecord, bool, error) {
	if it.closed {
		return model.NodeRecord{}, false, errors.New("csv node iterator is closed")
	}
	for {
		if err := ctx.Err(); err != nil {
			return model.NodeRecord{}, false, err
		}
		if it.csvReader == nil {
			if it.fileIndex >= len(it.reader.cfg.Nodes) {
				return model.NodeRecord{}, false, nil
			}
			if err := it.openCurrentFile(); err != nil {
				return model.NodeRecord{}, false, err
			}
		}

		record, err := it.csvReader.Read()
		if errors.Is(err, io.EOF) {
			_ = it.closeCurrentFile()
			it.fileIndex++
			it.rowNumber = 0
			continue
		}
		if err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("read node csv[%d] row %d: %w", it.fileIndex, it.rowNumber+1, err)
		}
		it.rowNumber++

		if it.fileIndex < it.startFileIndex || (it.fileIndex == it.startFileIndex && it.rowNumber <= it.startRowOffset) {
			continue
		}

		nodeRec, err := it.buildNodeRecord(record)
		if err != nil {
			return model.NodeRecord{}, false, fmt.Errorf("node csv[%d] row %d: %w", it.fileIndex, it.rowNumber, err)
		}
		return nodeRec, true, nil
	}
}

func (it *nodeIterator) openCurrentFile() error {
	spec := it.reader.cfg.Nodes[it.fileIndex]
	f, err := os.Open(spec.Path)
	if err != nil {
		return fmt.Errorf("open node csv[%d] %q: %w", it.fileIndex, spec.Path, err)
	}
	cr := stdcsv.NewReader(simfault.Wrap(f))
	cr.Comma = it.reader.delimiter
	cr.FieldsPerRecord = -1

	header, err := cr.Read()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("read header of node csv[%d] %q: %w", it.fileIndex, spec.Path, err)
	}
	if len(header) > 0 {
		header[0] = strings.TrimPrefix(header[0], "\ufeff")
	}
	cr.FieldsPerRecord = len(header)

	colIndex := make(map[string]int, len(header))
	for idx, name := range header {
		if !utf8.ValidString(name) {
			_ = f.Close()
			return fmt.Errorf("invalid UTF-8 column name in %q", spec.Path)
		}
		if _, dup := colIndex[name]; dup {
			_ = f.Close()
			return fmt.Errorf("duplicate column %q in %q", name, spec.Path)
		}
		colIndex[name] = idx
	}

	keyIdx, ok := colIndex[spec.KeyColumn]
	if !ok {
		_ = f.Close()
		return fmt.Errorf("keyColumn %q not found in %q", spec.KeyColumn, spec.Path)
	}

	labelsIdx := -1
	if spec.LabelsColumn != "" {
		labelsIdx, ok = colIndex[spec.LabelsColumn]
		if !ok {
			_ = f.Close()
			return fmt.Errorf("labelsColumn %q not found in %q", spec.LabelsColumn, spec.Path)
		}
	}

	reserved := map[string]bool{
		spec.KeyColumn: true,
	}
	if spec.LabelsColumn != "" {
		reserved[spec.LabelsColumn] = true
	}

	bindings, err := compilePropertyBindings(header, colIndex, reserved, spec.Properties)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("node csv[%d] %q: %w", it.fileIndex, spec.Path, err)
	}

	it.file = f
	it.csvReader = cr
	it.keyColIdx = keyIdx
	it.labelsColIdx = labelsIdx
	it.propBindings = bindings
	it.rowNumber = 0
	return nil
}

func (it *nodeIterator) buildNodeRecord(row []string) (model.NodeRecord, error) {
	spec := it.reader.cfg.Nodes[it.fileIndex]
	rawKey := row[it.keyColIdx]
	if it.reader.isNullCell(rawKey) {
		return model.NodeRecord{}, errors.New("node key must not be empty or null")
	}
	key, err := buildElementKey(model.KindNode, spec.Scope, spec.KeyType, rawKey)
	if err != nil {
		return model.NodeRecord{}, fmt.Errorf("parse node key: %w", err)
	}

	var rawLabels []string
	if len(spec.Labels) > 0 {
		rawLabels = append(rawLabels, spec.Labels...)
	}
	if it.labelsColIdx >= 0 {
		dynCell := row[it.labelsColIdx]
		if !it.reader.isNullCell(dynCell) {
			sep := spec.LabelsSeparator
			if sep == "" {
				sep = ";"
			}
			for _, part := range strings.Split(dynCell, sep) {
				part = strings.TrimSpace(part)
				if part != "" {
					rawLabels = append(rawLabels, part)
				}
			}
		}
	}
	labels, err := model.NormalizeNodeLabels(rawLabels, it.reader.deduplicateLabels)
	if err != nil {
		return model.NodeRecord{}, err
	}

	props, err := parseRowProperties(row, it.propBindings, it.reader.isNullCell)
	if err != nil {
		return model.NodeRecord{}, err
	}
	if err := model.ValidateProperties(props); err != nil {
		return model.NodeRecord{}, err
	}

	return model.NodeRecord{
		Key:        key,
		Labels:     labels,
		Properties: props,
		Cursor:     buildCSVCursor(it.reader.snapshot, model.PhaseNodes, it.fileIndex, it.rowNumber),
	}, nil
}

func (it *nodeIterator) closeCurrentFile() error {
	it.csvReader = nil
	if it.file != nil {
		err := it.file.Close()
		it.file = nil
		return err
	}
	return nil
}

func (it *nodeIterator) Close() error {
	it.closed = true
	return it.closeCurrentFile()
}

type edgeIterator struct {
	reader         *Reader
	fileIndex      int
	rowNumber      int64
	startFileIndex int
	startRowOffset int64

	file           *os.File
	csvReader      *stdcsv.Reader
	keyColIdx      int
	fromColIdx     int
	toColIdx       int
	labelColIdx    int
	directedColIdx int
	propBindings   []propBinding
	closed         bool
}

func (it *edgeIterator) Next(ctx context.Context) (model.EdgeRecord, bool, error) {
	if it.closed {
		return model.EdgeRecord{}, false, errors.New("csv edge iterator is closed")
	}
	for {
		if err := ctx.Err(); err != nil {
			return model.EdgeRecord{}, false, err
		}
		if it.csvReader == nil {
			if it.fileIndex >= len(it.reader.cfg.Edges) {
				return model.EdgeRecord{}, false, nil
			}
			if err := it.openCurrentFile(); err != nil {
				return model.EdgeRecord{}, false, err
			}
		}

		record, err := it.csvReader.Read()
		if errors.Is(err, io.EOF) {
			_ = it.closeCurrentFile()
			it.fileIndex++
			it.rowNumber = 0
			continue
		}
		if err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("read edge csv[%d] row %d: %w", it.fileIndex, it.rowNumber+1, err)
		}
		it.rowNumber++

		if it.fileIndex < it.startFileIndex || (it.fileIndex == it.startFileIndex && it.rowNumber <= it.startRowOffset) {
			continue
		}

		edgeRec, err := it.buildEdgeRecord(record)
		if err != nil {
			return model.EdgeRecord{}, false, fmt.Errorf("edge csv[%d] row %d: %w", it.fileIndex, it.rowNumber, err)
		}
		return edgeRec, true, nil
	}
}

func (it *edgeIterator) openCurrentFile() error {
	spec := it.reader.cfg.Edges[it.fileIndex]
	f, err := os.Open(spec.Path)
	if err != nil {
		return fmt.Errorf("open edge csv[%d] %q: %w", it.fileIndex, spec.Path, err)
	}
	cr := stdcsv.NewReader(simfault.Wrap(f))
	cr.Comma = it.reader.delimiter
	cr.FieldsPerRecord = -1

	header, err := cr.Read()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("read header of edge csv[%d] %q: %w", it.fileIndex, spec.Path, err)
	}
	if len(header) > 0 {
		header[0] = strings.TrimPrefix(header[0], "\ufeff")
	}
	cr.FieldsPerRecord = len(header)

	colIndex := make(map[string]int, len(header))
	for idx, name := range header {
		if !utf8.ValidString(name) {
			_ = f.Close()
			return fmt.Errorf("invalid UTF-8 column name in %q", spec.Path)
		}
		if _, dup := colIndex[name]; dup {
			_ = f.Close()
			return fmt.Errorf("duplicate column %q in %q", name, spec.Path)
		}
		colIndex[name] = idx
	}

	fromIdx, ok := colIndex[spec.FromColumn]
	if !ok {
		_ = f.Close()
		return fmt.Errorf("fromColumn %q not found in %q", spec.FromColumn, spec.Path)
	}
	toIdx, ok := colIndex[spec.ToColumn]
	if !ok {
		_ = f.Close()
		return fmt.Errorf("toColumn %q not found in %q", spec.ToColumn, spec.Path)
	}

	keyIdx := -1
	if spec.KeyColumn != "" {
		keyIdx, ok = colIndex[spec.KeyColumn]
		if !ok {
			_ = f.Close()
			return fmt.Errorf("keyColumn %q not found in %q", spec.KeyColumn, spec.Path)
		}
	}

	labelIdx := -1
	if spec.LabelColumn != "" {
		labelIdx, ok = colIndex[spec.LabelColumn]
		if !ok {
			_ = f.Close()
			return fmt.Errorf("labelColumn %q not found in %q", spec.LabelColumn, spec.Path)
		}
	}

	directedIdx := -1
	if spec.DirectedColumn != "" {
		directedIdx, ok = colIndex[spec.DirectedColumn]
		if !ok {
			_ = f.Close()
			return fmt.Errorf("directedColumn %q not found in %q", spec.DirectedColumn, spec.Path)
		}
	}

	reserved := map[string]bool{
		spec.FromColumn: true,
		spec.ToColumn:   true,
	}
	if spec.KeyColumn != "" {
		reserved[spec.KeyColumn] = true
	}
	if spec.LabelColumn != "" {
		reserved[spec.LabelColumn] = true
	}
	if spec.DirectedColumn != "" {
		reserved[spec.DirectedColumn] = true
	}

	bindings, err := compilePropertyBindings(header, colIndex, reserved, spec.Properties)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("edge csv[%d] %q: %w", it.fileIndex, spec.Path, err)
	}

	it.file = f
	it.csvReader = cr
	it.keyColIdx = keyIdx
	it.fromColIdx = fromIdx
	it.toColIdx = toIdx
	it.labelColIdx = labelIdx
	it.directedColIdx = directedIdx
	it.propBindings = bindings
	it.rowNumber = 0
	return nil
}

func (it *edgeIterator) buildEdgeRecord(row []string) (model.EdgeRecord, error) {
	spec := it.reader.cfg.Edges[it.fileIndex]

	rawFrom := row[it.fromColIdx]
	if it.reader.isNullCell(rawFrom) {
		return model.EdgeRecord{}, errors.New("edge fromColumn value must not be empty or null")
	}
	fromScope := spec.FromScope
	if fromScope == "" {
		fromScope = spec.Scope
	}
	fromKey, err := buildElementKey(model.KindNode, fromScope, spec.FromKeyType, rawFrom)
	if err != nil {
		return model.EdgeRecord{}, fmt.Errorf("parse fromKey: %w", err)
	}

	rawTo := row[it.toColIdx]
	if it.reader.isNullCell(rawTo) {
		return model.EdgeRecord{}, errors.New("edge toColumn value must not be empty or null")
	}
	toScope := spec.ToScope
	if toScope == "" {
		toScope = spec.Scope
	}
	toKey, err := buildElementKey(model.KindNode, toScope, spec.ToKeyType, rawTo)
	if err != nil {
		return model.EdgeRecord{}, fmt.Errorf("parse toKey: %w", err)
	}

	label := spec.Label
	if it.labelColIdx >= 0 {
		rawLabel := strings.TrimSpace(row[it.labelColIdx])
		if !it.reader.isNullCell(rawLabel) {
			label = rawLabel
		}
	}
	if err := model.ValidateIdentifier(label); err != nil {
		return model.EdgeRecord{}, fmt.Errorf("invalid edge label %q: %w", label, err)
	}

	var edgeKey model.Key
	if it.keyColIdx >= 0 && !it.reader.isNullCell(row[it.keyColIdx]) {
		edgeKey, err = buildElementKey(model.KindEdge, spec.Scope, spec.KeyType, row[it.keyColIdx])
		if err != nil {
			return model.EdgeRecord{}, fmt.Errorf("parse edge key: %w", err)
		}
	} else {
		composite := fmt.Sprintf("%s:%s->%s:%s:%s:%d:%d",
			fromScope, rawFrom, toScope, rawTo, label, it.fileIndex, it.rowNumber)
		edgeKey = model.NewUTF8Key(model.KindEdge, spec.Scope, composite)
	}

	directed := true
	if spec.Directed != nil {
		directed = *spec.Directed
	}
	if it.directedColIdx >= 0 {
		rawDir := strings.TrimSpace(row[it.directedColIdx])
		if !it.reader.isNullCell(rawDir) {
			parsedDir, err := strconv.ParseBool(rawDir)
			if err != nil {
				return model.EdgeRecord{}, fmt.Errorf("invalid directed boolean %q: %w", rawDir, err)
			}
			directed = parsedDir
		}
	}

	props, err := parseRowProperties(row, it.propBindings, it.reader.isNullCell)
	if err != nil {
		return model.EdgeRecord{}, err
	}
	if err := model.ValidateProperties(props); err != nil {
		return model.EdgeRecord{}, err
	}

	return model.EdgeRecord{
		Key:        edgeKey,
		FromKey:    fromKey,
		ToKey:      toKey,
		Label:      label,
		Directed:   directed,
		Properties: props,
		Cursor:     buildCSVCursor(it.reader.snapshot, model.PhaseEdges, it.fileIndex, it.rowNumber),
	}, nil
}

func (it *edgeIterator) closeCurrentFile() error {
	it.csvReader = nil
	if it.file != nil {
		err := it.file.Close()
		it.file = nil
		return err
	}
	return nil
}

func (it *edgeIterator) Close() error {
	it.closed = true
	return it.closeCurrentFile()
}

func validateKeyType(kt string) error {
	switch strings.ToLower(strings.TrimSpace(kt)) {
	case "", "string", "utf8", "text", "int", "int64", "bigint", "integer":
		return nil
	default:
		return fmt.Errorf("unsupported keyType %q", kt)
	}
}

func buildElementKey(kind model.ElementKind, scope, keyType, raw string) (model.Key, error) {
	if !utf8.ValidString(raw) {
		return model.Key{}, errors.New("key is not valid UTF-8")
	}
	switch strings.ToLower(strings.TrimSpace(keyType)) {
	case "int", "int64", "bigint", "integer":
		v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return model.Key{}, fmt.Errorf("invalid int64 key %q: %w", raw, err)
		}
		return model.NewInt64Key(kind, scope, v), nil
	default:
		return model.NewUTF8Key(kind, scope, raw), nil
	}
}

func compilePropertyBindings(
	header []string,
	colIndex map[string]int,
	reserved map[string]bool,
	configured map[string]config.CSVColumnSpec,
) ([]propBinding, error) {
	mappedCols := make(map[string]bool, len(configured))
	var bindings []propBinding

	if len(configured) > 0 {
		propNames := make([]string, 0, len(configured))
		for k := range configured {
			propNames = append(propNames, k)
		}
		sort.Strings(propNames)

		for _, propName := range propNames {
			if err := model.ValidateIdentifier(propName); err != nil {
				return nil, fmt.Errorf("invalid property name %q: %w", propName, err)
			}
			spec := configured[propName]
			colName := spec.Column
			if colName == "" {
				colName = propName
			}
			idx, ok := colIndex[colName]
			if !ok {
				return nil, fmt.Errorf("property %q references missing column %q", propName, colName)
			}
			if err := validateCSVPropertyType(spec.Type); err != nil {
				return nil, fmt.Errorf("property %q: %w", propName, err)
			}
			mappedCols[colName] = true
			bindings = append(bindings, propBinding{
				propName: propName,
				colIndex: idx,
				colType:  spec.Type,
			})
		}
	}

	for idx, colName := range header {
		if reserved[colName] || mappedCols[colName] {
			continue
		}
		if err := model.ValidateIdentifier(colName); err != nil {
			return nil, fmt.Errorf("invalid column property identifier %q: %w", colName, err)
		}
		bindings = append(bindings, propBinding{
			propName: colName,
			colIndex: idx,
			colType:  "string",
		})
	}
	return bindings, nil
}

func validateCSVPropertyType(t string) error {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "", "string", "text", "utf8",
		"bool", "boolean",
		"int", "int64", "bigint", "integer",
		"float", "float64", "float8", "double",
		"decimal", "numeric", "exact":
		return nil
	default:
		return fmt.Errorf("unsupported csv column type %q", t)
	}
}

func parseRowProperties(
	row []string,
	bindings []propBinding,
	isNull func(string) bool,
) (map[string]model.Value, error) {
	props := make(map[string]model.Value, len(bindings))
	for _, b := range bindings {
		raw := row[b.colIndex]
		if isNull(raw) {
			continue
		}
		val, err := ParseCSVValue(raw, b.colType)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", b.propName, err)
		}
		props[b.propName] = val
	}
	return props, nil
}

func ParseCSVValue(raw string, colType string) (model.Value, error) {
	switch strings.ToLower(strings.TrimSpace(colType)) {
	case "bool", "boolean":
		b, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return model.Value{}, fmt.Errorf("invalid bool %q: %w", raw, err)
		}
		return model.BoolValue(b), nil
	case "int", "int64", "bigint", "integer":
		v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return model.Value{}, fmt.Errorf("invalid int64 %q: %w", raw, err)
		}
		return model.Int64Value(v), nil
	case "float", "float64", "float8", "double":
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return model.Value{}, fmt.Errorf("invalid float64 %q: %w", raw, err)
		}
		return model.Float64Value(f)
	case "decimal", "numeric", "exact":
		return model.DecimalFromString(raw)
	case "", "string", "text", "utf8":
		return model.StringValue(raw)
	default:
		return model.Value{}, fmt.Errorf("unsupported column type %q", colType)
	}
}

func buildCSVCursor(snapshot string, phase model.Phase, fileIndex int, rowNumber int64) model.Cursor {
	return model.Cursor{
		Snapshot:     snapshot,
		Phase:        phase,
		MappingIndex: fileIndex,
		HasLastKey:   true,
		LastKey:      rowNumber,
		Token: map[string]any{
			"fileIndex":    fileIndex,
			"mappingIndex": fileIndex,
			"rowOffset":    rowNumber,
			"rowNumber":    rowNumber,
		},
	}
}

func extractCursorPosition(cursor *model.Cursor) (int, int64) {
	if cursor == nil {
		return 0, 0
	}
	fileIdx := cursor.MappingIndex
	if fileIdx == 0 && cursor.Token != nil {
		if v, ok := tokenFileIndex(cursor.Token, "fileIndex", "mappingIndex"); ok {
			fileIdx = v
		}
	}
	var rowOffset int64
	if cursor.Token != nil {
		if v, ok := tokenInt64(cursor.Token, "rowOffset", "rowNumber", "row", "offset"); ok {
			rowOffset = v
		}
	}
	if rowOffset == 0 && (cursor.HasLastKey || cursor.LastKey > 0) {
		rowOffset = cursor.LastKey
	}
	return fileIdx, rowOffset
}

func tokenFileIndex(token map[string]any, keys ...string) (int, bool) {
	v, ok := tokenInt64(token, keys...)
	if !ok || v <= 0 || v > math.MaxInt32 {
		return 0, false
	}
	return int(v), true
}

func tokenInt64(token map[string]any, keys ...string) (int64, bool) {
	for _, k := range keys {
		raw, exists := token[k]
		if !exists || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case int:
			return int64(v), true
		case int64:
			return v, true
		case int32:
			return int64(v), true
		case float64:
			return int64(v), true
		case json.Number:
			if n, err := v.Int64(); err == nil {
				return n, true
			}
		case string:
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				return n, true
			}
		}
	}
	return 0, false
}
