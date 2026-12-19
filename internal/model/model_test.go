package model

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestKeyCanonicalRoundTripAndDistinction(t *testing.T) {
	kInt := NewInt64Key(KindNode, "crm", 7)
	kStr := NewUTF8Key(KindNode, "crm", "7")
	kEdge := NewInt64Key(KindEdge, "crm", 7)

	if string(kInt.CanonicalBytes()) == string(kStr.CanonicalBytes()) {
		t.Fatalf("int64(7) and string(\"7\") keys must not collide")
	}
	if string(kInt.CanonicalBytes()) == string(kEdge.CanonicalBytes()) {
		t.Fatalf("node and edge keys with same value must not collide")
	}

	for _, k := range []Key{kInt, kStr, kEdge, NewInt64Key(KindNode, "crm", math.MinInt64), NewInt64Key(KindNode, "crm", math.MaxInt64)} {
		dec, err := DecodeKey(k.CanonicalBytes())
		if err != nil {
			t.Fatalf("DecodeKey(%v): %v", k, err)
		}
		if dec != k {
			t.Fatalf("roundtrip mismatch: got %+v, want %+v", dec, k)
		}
	}
}

func TestParseDecimalPreservesTrailingZerosAndZeroScale(t *testing.T) {
	d1, err := ParseDecimal("12345678901234567890.1250")
	if err != nil {
		t.Fatalf("ParseDecimal d1: %v", err)
	}
	if d1.Scale != 4 || d1.Text != "12345678901234567890.1250" {
		t.Fatalf("unexpected d1: scale=%d text=%q coeff=%s", d1.Scale, d1.Text, d1.Coefficient)
	}

	d2, err := ParseDecimal("0.0000")
	if err != nil {
		t.Fatalf("ParseDecimal 0.0000: %v", err)
	}
	if d2.Scale != 4 || d2.Text != "0.0000" || d2.Coefficient.Sign() != 0 {
		t.Fatalf("unexpected d2: scale=%d text=%q coeff=%s", d2.Scale, d2.Text, d2.Coefficient)
	}

	if _, err := ParseDecimal("NaN"); err == nil {
		t.Fatalf("expected NaN to fail")
	}
	if _, err := ParseDecimal("Infinity"); err == nil {
		t.Fatalf("expected Infinity to fail")
	}
}

func TestNormalizeNodeLabelsAndBounds(t *testing.T) {
	sorted, err := NormalizeNodeLabels([]string{"Staff", "Person"}, false)
	if err != nil {
		t.Fatalf("NormalizeNodeLabels: %v", err)
	}
	if len(sorted) != 2 || sorted[0] != "Person" || sorted[1] != "Staff" {
		t.Fatalf("unexpected label order: %v", sorted)
	}

	if _, err := NormalizeNodeLabels([]string{"Person", "Person"}, false); err == nil {
		t.Fatalf("expected duplicate label rejection when deduplicate=false")
	}

	tooMany := make([]string, 17)
	for i := range tooMany {
		tooMany[i] = strings.Repeat("L", i+1)
	}
	if _, err := NormalizeNodeLabels(tooMany, false); err == nil {
		t.Fatalf("expected 17 labels to fail MaxNodeLabels=16")
	}
}

func TestNegativeZeroAndEmbeddedNulStringDigest(t *testing.T) {
	posZero, err := Float64Value(0.0)
	if err != nil {
		t.Fatalf("Float64Value(+0.0): %v", err)
	}
	negZero, err := Float64Value(math.Copysign(0.0, -1.0))
	if err != nil {
		t.Fatalf("Float64Value(-0.0): %v", err)
	}
	b1 := Batch{
		Phase: PhaseNodes,
		Seq:   1,
		Nodes: []NodeRecord{{Key: NewInt64Key(KindNode, "crm", 1), Properties: map[string]Value{"f": posZero}}},
	}
	b2 := Batch{
		Phase: PhaseNodes,
		Seq:   1,
		Nodes: []NodeRecord{{Key: NewInt64Key(KindNode, "crm", 1), Properties: map[string]Value{"f": negZero}}},
	}
	if b1.Digest() == b2.Digest() {
		t.Fatalf("+0.0 and -0.0 must produce distinct digests")
	}

	nulStr, err := StringValue("abc\x00def")
	if err != nil {
		t.Fatalf("StringValue with embedded NUL should succeed: %v", err)
	}
	if nulStr.Str != "abc\x00def" {
		t.Fatalf("embedded NUL lost")
	}
}

func TestLeanKeyVectors(t *testing.T) {
	for key, want := range map[Key][]byte{
		NewInt64Key(KindNode, "a", -1): {1, 110, 0, 1, 97, 1, 255, 255, 255, 255, 255, 255, 255, 255},
		NewUTF8Key(KindEdge, "", "猫"):  {1, 101, 0, 0, 2, 0, 0, 0, 3, 231, 140, 171},
		NewGraphIDKey(KindNode, "", 7): {1, 110, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 7},
	} {
		if !bytes.Equal(key.CanonicalBytes(), want) {
			t.Fatalf("unexpected encoding %x", key.CanonicalBytes())
		}
		if got, err := DecodeKey(want); err != nil || got != key {
			t.Fatal(got, err)
		}
		if _, err := DecodeKey(want[:len(want)-1]); err == nil {
			t.Fatal("accepted truncated payload")
		}
	}
}

func TestParseDecimalRejectsExponentOverflow(t *testing.T) {
	for _, input := range []string{"1e-9223372036854775808", "1.0e-9223372036854775807", "1e9223372036854775807", "1e-16384"} {
		if _, err := ParseDecimal(input); err == nil {
			t.Errorf("expected an out-of-range exponent for %s", input)
		}
	}
	d, err := ParseDecimal("1e-16383")
	if err != nil || d.Scale != MaxExactScale || d.Coefficient.Int64() != 1 {
		t.Fatalf("upper scale boundary: scale=%d err=%v", d.Scale, err)
	}
}

func TestCursorPreservesIntegerSeekKeys(t *testing.T) {
	for _, k := range []int64{1<<53 + 1, 1<<53 + 3, math.MaxInt64, math.MinInt64 + 1} {
		c := Cursor{HasLastKey: true, LastKey: k, Token: map[string]any{"lastId": k}}
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var resumed Cursor
		if err = json.Unmarshal(raw, &resumed); err != nil {
			t.Fatal(err)
		}
		again, err := json.Marshal(resumed)
		if err != nil || !bytes.Equal(raw, again) {
			t.Errorf("seek key changed on resume: %s -> %s (err=%v)", raw, again, err)
		}
	}
}
