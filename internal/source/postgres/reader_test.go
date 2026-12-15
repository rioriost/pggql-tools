package postgres

import (
	"math/big"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
)

func TestCompiledNodeDecoder(t *testing.T) {
	fields := []pgconn.FieldDescription{
		{Name: "id"},
		{Name: "source_key"},
		{Name: "name"},
		{Name: "unit_cost"},
		{Name: "active"},
		{Name: "score"},
		{Name: "opt_note"},
	}
	spec := config.PostgresNodeMapping{
		Query:     `SELECT id, source_key, name, unit_cost, active, score, opt_note FROM "sim_src"."Product"`,
		KeyColumn: "source_key",
		Labels:    []string{"Product", "Product"},
		Properties: map[string]string{
			"cost": "unit_cost",
		},
	}

	dec, err := compileNodeDecoder(fields, spec, true)
	if err != nil {
		t.Fatalf("compileNodeDecoder: %v", err)
	}

	vals := []any{
		int64(1),
		int64(42),
		"Widget-42",
		pgtype.Numeric{Int: big.NewInt(123450), Exp: -4, Valid: true},
		true,
		float64(99.5),
		nil,
	}
	rec, rawKey, err := dec.decode(vals)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rec.Key.Type != model.KeyTypeInt64 || rec.Key.Int64 != 42 || rawKey != "42" {
		t.Fatalf("unexpected key: %+v raw=%q", rec.Key, rawKey)
	}
	if len(rec.Labels) != 1 || rec.Labels[0] != "Product" {
		t.Fatalf("unexpected labels: %v", rec.Labels)
	}
	if _, exists := rec.Properties["source_key"]; exists {
		t.Fatalf("reserved keyColumn leaked into properties")
	}
	if _, exists := rec.Properties["opt_note"]; exists {
		t.Fatalf("nil column should be omitted from properties")
	}
	cost := rec.Properties["cost"]
	if cost.Kind != model.ValDecimal || cost.Decimal.Text != "12.3450" || cost.Decimal.Scale != 4 {
		t.Fatalf("unexpected mapped decimal cost: %+v", cost)
	}
	if got := rec.Properties["id"]; got.Kind != model.ValInt64 || got.Int64 != 1 {
		t.Fatalf("unexpected id prop: %+v", got)
	}
	if got := rec.Properties["name"]; got.Kind != model.ValString || got.Str != "Widget-42" {
		t.Fatalf("unexpected name prop: %+v", got)
	}
	if got := rec.Properties["active"]; got.Kind != model.ValBool || !got.Bool {
		t.Fatalf("unexpected active prop: %+v", got)
	}
	if got := rec.Properties["score"]; got.Kind != model.ValFloat64 || got.Float64 != 99.5 {
		t.Fatalf("unexpected score prop: %+v", got)
	}
}

func TestCompiledEdgeDecoderAndCursor(t *testing.T) {
	fields := []pgconn.FieldDescription{
		{Name: "id"},
		{Name: "source_key"},
		{Name: "start_key"},
		{Name: "end_key"},
		{Name: "quantity"},
		{Name: "freight_cost"},
	}
	spec := config.PostgresEdgeMapping{
		Query:      `SELECT id, source_key, start_key, end_key, quantity, freight_cost FROM "sim_src"."SUPPLIES"`,
		KeyColumn:  "source_key",
		FromColumn: "start_key",
		ToColumn:   "end_key",
		Label:      "SUPPLIES",
	}

	if !canKeysetSeekQuery(spec.Query, spec.KeyColumn) {
		t.Fatalf("expected canKeysetSeekQuery to return true for unordered base SELECT")
	}

	dec, err := compileEdgeDecoder(fields, spec)
	if err != nil {
		t.Fatalf("compileEdgeDecoder: %v", err)
	}

	rec, rawKey, err := dec.decode([]any{
		int64(7),
		int64(500001),
		int64(10),
		int64(20),
		int64(300),
		pgtype.Numeric{Int: big.NewInt(0), Exp: -4, Valid: true},
	}, 2, 99)
	if err != nil {
		t.Fatalf("decode edge: %v", err)
	}
	if rec.Key.Int64 != 500001 || rawKey != "500001" {
		t.Fatalf("unexpected edge key: %+v raw=%q", rec.Key, rawKey)
	}
	if rec.FromKey.Int64 != 10 || rec.ToKey.Int64 != 20 {
		t.Fatalf("unexpected endpoints: from=%+v to=%+v", rec.FromKey, rec.ToKey)
	}
	if !rec.Directed || rec.Label != "SUPPLIES" {
		t.Fatalf("unexpected edge metadata: directed=%v label=%q", rec.Directed, rec.Label)
	}
	fc := rec.Properties["freight_cost"]
	if fc.Kind != model.ValDecimal || fc.Decimal.Text != "0.0000" || fc.Decimal.Scale != 4 {
		t.Fatalf("unexpected zero decimal with scale 4: %+v", fc)
	}

	cur := buildPostgresCursor("snap-1", model.PhaseEdges, 2, 99, rec.Key, rawKey)
	if !cur.HasLastKey || cur.LastKey != 500001 || cur.MappingIndex != 2 {
		t.Fatalf("unexpected cursor: %+v", cur)
	}
}
