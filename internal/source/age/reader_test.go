package age

import (
	"context"
	"math"
	"testing"

	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

func TestParseAgtypeProperties(t *testing.T) {
	raw := `{
		"intVal": 42,
		"negInt": -9223372036854775808,
		"floatVal": 3.14159,
		"sciFloat": 1.25e-4,
		"negZero": -0.0,
		"decTrailing": 123.4500::numeric,
		"decNegInt": -2147483648::numeric,
		"decZeroScale": 0.0000::numeric,
		"decQuoted": "9876543210.0100"::numeric,
		"boolTrue": true,
		"boolFalse": false,
		"strVal": "hello::numeric",
		"escapedStr": "quote \"and\" ::vertex suffix",
		"nullVal": null
	}`

	props, err := ParseAgtypeProperties(raw)
	if err != nil {
		t.Fatalf("ParseAgtypeProperties failed: %v", err)
	}

	if _, exists := props["nullVal"]; exists {
		t.Fatalf("expected nullVal to be omitted from properties")
	}

	if got := props["intVal"]; got.Kind != model.ValInt64 || got.Int64 != 42 {
		t.Fatalf("unexpected intVal: %+v", got)
	}
	if got := props["negInt"]; got.Kind != model.ValInt64 || got.Int64 != math.MinInt64 {
		t.Fatalf("unexpected negInt: %+v", got)
	}
	if got := props["floatVal"]; got.Kind != model.ValFloat64 || got.Float64 != 3.14159 {
		t.Fatalf("unexpected floatVal: %+v", got)
	}
	if got := props["sciFloat"]; got.Kind != model.ValFloat64 || got.Float64 != 1.25e-4 {
		t.Fatalf("unexpected sciFloat: %+v", got)
	}

	negZero := props["negZero"]
	if negZero.Kind != model.ValFloat64 || negZero.Float64 != 0 || !math.Signbit(negZero.Float64) {
		t.Fatalf("expected negative zero float64 with signbit, got %+v (bits=%#x)", negZero, math.Float64bits(negZero.Float64))
	}

	decTrailing := props["decTrailing"]
	if decTrailing.Kind != model.ValDecimal || decTrailing.Decimal.Text != "123.4500" || decTrailing.Decimal.Scale != 4 {
		t.Fatalf("expected decimal 123.4500 with scale 4, got %+v", decTrailing)
	}

	decNegInt := props["decNegInt"]
	if decNegInt.Kind != model.ValDecimal || decNegInt.Decimal.Text != "-2147483648" || decNegInt.Decimal.Scale != 0 {
		t.Fatalf("expected decimal -2147483648 with scale 0, got %+v", decNegInt)
	}

	decZeroScale := props["decZeroScale"]
	if decZeroScale.Kind != model.ValDecimal || decZeroScale.Decimal.Text != "0.0000" || decZeroScale.Decimal.Scale != 4 {
		t.Fatalf("expected decimal 0.0000 with scale 4, got %+v", decZeroScale)
	}

	decQuoted := props["decQuoted"]
	if decQuoted.Kind != model.ValDecimal || decQuoted.Decimal.Text != "9876543210.0100" || decQuoted.Decimal.Scale != 4 {
		t.Fatalf("expected decimal 9876543210.0100 with scale 4, got %+v", decQuoted)
	}

	if got := props["boolTrue"]; got.Kind != model.ValBool || !got.Bool {
		t.Fatalf("unexpected boolTrue: %+v", got)
	}
	if got := props["boolFalse"]; got.Kind != model.ValBool || got.Bool {
		t.Fatalf("unexpected boolFalse: %+v", got)
	}
	if got := props["strVal"]; got.Kind != model.ValString || got.Str != "hello::numeric" {
		t.Fatalf("expected strVal to preserve ::numeric inside string literal, got %+v", got)
	}
	if got := props["escapedStr"]; got.Kind != model.ValString || got.Str != `quote "and" ::vertex suffix` {
		t.Fatalf("unexpected escapedStr: %+v", got)
	}

	if err := model.ValidateProperties(props); err != nil {
		t.Fatalf("ValidateProperties failed: %v", err)
	}
}

func TestParseAgtypeNestedSuffixesAndLabelsProperty(t *testing.T) {
	raw := `{"__labels__": ["Employee", "Person", "Employee"], "code": 7, "nested": {"id": 1, "label": "V", "properties": {}}::vertex}::agtype`
	props, extraLabels, err := parseAgtypePropertiesWithLabels(raw, "__labels__")
	if err != nil {
		t.Fatalf("parseAgtypePropertiesWithLabels failed: %v", err)
	}
	if _, exists := props["__labels__"]; exists {
		t.Fatalf("expected __labels__ property to be extracted and omitted from props")
	}
	norm, err := model.NormalizeNodeLabels(extraLabels, true)
	if err != nil {
		t.Fatalf("NormalizeNodeLabels failed: %v", err)
	}
	if len(norm) != 2 || norm[0] != "Employee" || norm[1] != "Person" {
		t.Fatalf("unexpected normalized labels: %v", norm)
	}
	if got := props["code"]; got.Kind != model.ValInt64 || got.Int64 != 7 {
		t.Fatalf("unexpected code property: %+v", got)
	}
	if got := props["nested"]; got.Kind != model.ValString || got.Str == "" {
		t.Fatalf("expected nested vertex to be serialized as JSON string, got %+v", got)
	}
}

func TestParseAgtypeRejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{name: "NaN", raw: `{"v": NaN}`},
		{name: "Infinity", raw: `{"v": Infinity}`},
		{name: "NegInfinity", raw: `{"v": -Infinity}`},
		{name: "UnsupportedSuffix", raw: `{"v": 123::unknown_type}`},
		{name: "UnterminatedString", raw: `{"v": "unterminated}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseAgtypeProperties(tc.raw); err == nil {
				t.Fatalf("expected error for %s (%s), got nil", tc.name, tc.raw)
			}
		})
	}
}

func TestAGECursorResumeLogic(t *testing.T) {
	c := buildAGECursor("snap1", model.PhaseNodes, 1, 844424930131969)
	st := parseAGECursor(&c)
	if !st.hasCursor || st.fileIndex != 1 || !st.hasLastInt || st.lastInt != 844424930131969 {
		t.Fatalf("unexpected parsed AGE cursor state: %+v", st)
	}
	if !st.shouldSkip(0, 999999999999999) {
		t.Fatalf("expected earlier label table index 0 to be skipped")
	}
	if !st.shouldSkip(1, 844424930131969) {
		t.Fatalf("expected graphid <= lastInt in same label table to be skipped")
	}
	if st.shouldSkip(1, 844424930131970) {
		t.Fatalf("expected graphid > lastInt in same label table not to be skipped")
	}
	if st.shouldSkip(2, 1) {
		t.Fatalf("expected later label table index 2 not to be skipped")
	}
}

func TestNewAGEReaderValidation(t *testing.T) {
	if _, err := NewReader(context.Background(), config.AGEConfig{}); err == nil {
		t.Fatalf("expected error when graphName is empty")
	}
	r, err := NewReader(context.Background(), config.AGEConfig{GraphName: "my_graph"})
	if err != nil {
		t.Fatalf("unexpected error creating AGE reader: %v", err)
	}
	defer func() { _ = r.Close() }()
}
