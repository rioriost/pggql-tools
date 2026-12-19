package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	MaxIdentifierChars = 127
	MaxNodeLabels      = 16
	MaxStringChars     = 131072
	MaxExactIntDigits  = 131072
	MaxExactScale      = 16383
	MaxPropertiesCount = 65536
	MaxPropertyMapSize = 16 * 1024 * 1024
)

type ElementKind byte

const (
	KindNode ElementKind = 'n'
	KindEdge ElementKind = 'e'
)

type KeyType byte

const (
	KeyTypeInt64   KeyType = 0x01
	KeyTypeUTF8    KeyType = 0x02
	KeyTypeGraphID KeyType = 0x03
)

type Key struct {
	Kind  ElementKind `json:"kind"`
	Scope string      `json:"scope"`
	Type  KeyType     `json:"type"`
	Int64 int64       `json:"int64,omitempty"`
	Text  string      `json:"text,omitempty"`
}

func NewInt64Key(kind ElementKind, scope string, v int64) Key {
	return Key{
		Kind:  kind,
		Scope: scope,
		Type:  KeyTypeInt64,
		Int64: v,
	}
}

func NewUTF8Key(kind ElementKind, scope string, s string) Key {
	return Key{
		Kind:  kind,
		Scope: scope,
		Type:  KeyTypeUTF8,
		Text:  s,
	}
}

func NewGraphIDKey(kind ElementKind, scope string, gid int64) Key {
	return Key{
		Kind:  kind,
		Scope: scope,
		Type:  KeyTypeGraphID,
		Int64: gid,
	}
}

func (k Key) CanonicalBytes() []byte {
	scopeBytes := []byte(k.Scope)
	buf := make([]byte, 0, 1+1+2+len(scopeBytes)+1+8+len(k.Text))
	buf = append(buf, 0x01) // format version 1
	buf = append(buf, byte(k.Kind))
	var slen [2]byte
	binary.BigEndian.PutUint16(slen[:], uint16(len(scopeBytes)))
	buf = append(buf, slen[:]...)
	buf = append(buf, scopeBytes...)
	buf = append(buf, byte(k.Type))
	switch k.Type {
	case KeyTypeInt64, KeyTypeGraphID:
		var ibuf [8]byte
		binary.BigEndian.PutUint64(ibuf[:], uint64(k.Int64))
		buf = append(buf, ibuf[:]...)
	case KeyTypeUTF8:
		tbytes := []byte(k.Text)
		var tlen [4]byte
		binary.BigEndian.PutUint32(tlen[:], uint32(len(tbytes)))
		buf = append(buf, tlen[:]...)
		buf = append(buf, tbytes...)
	}
	return buf
}

func DecodeKey(raw []byte) (Key, error) {
	if len(raw) < 5 || raw[0] != 0x01 {
		return Key{}, fmt.Errorf("invalid canonical key header")
	}
	kind := ElementKind(raw[1])
	if kind != KindNode && kind != KindEdge {
		return Key{}, fmt.Errorf("invalid key kind %q", kind)
	}
	slen := int(binary.BigEndian.Uint16(raw[2:4]))
	if len(raw) < 4+slen+1 {
		return Key{}, fmt.Errorf("truncated key scope")
	}
	scope := string(raw[4 : 4+slen])
	ktype := KeyType(raw[4+slen])
	rest := raw[5+slen:]
	switch ktype {
	case KeyTypeInt64, KeyTypeGraphID:
		if len(rest) != 8 {
			return Key{}, fmt.Errorf("invalid int64 key payload length %d", len(rest))
		}
		v := int64(binary.BigEndian.Uint64(rest))
		return Key{Kind: kind, Scope: scope, Type: ktype, Int64: v}, nil
	case KeyTypeUTF8:
		if len(rest) < 4 {
			return Key{}, fmt.Errorf("truncated utf8 key length")
		}
		tlen := int(binary.BigEndian.Uint32(rest[:4]))
		if len(rest[4:]) != tlen {
			return Key{}, fmt.Errorf("invalid utf8 key payload length")
		}
		return Key{Kind: kind, Scope: scope, Type: ktype, Text: string(rest[4:])}, nil
	default:
		return Key{}, fmt.Errorf("unsupported key type 0x%02x", byte(ktype))
	}
}

func (k Key) String() string {
	switch k.Type {
	case KeyTypeInt64:
		return fmt.Sprintf("%c:%s:i64:%d", k.Kind, k.Scope, k.Int64)
	case KeyTypeGraphID:
		return fmt.Sprintf("%c:%s:gid:%d", k.Kind, k.Scope, k.Int64)
	case KeyTypeUTF8:
		return fmt.Sprintf("%c:%s:str:%s", k.Kind, k.Scope, k.Text)
	default:
		return fmt.Sprintf("%c:%s:unknown", k.Kind, k.Scope)
	}
}

type ValueKind byte

const (
	ValNull        ValueKind = 0x00
	ValBool        ValueKind = 0x11 // GQL_PROPERTY_BOOL
	ValInt64       ValueKind = 0x12 // GQL_PROPERTY_INT / GQL_PROPERTY_EXACT via bigint
	ValFloat64     ValueKind = 0x13 // GQL_PROPERTY_FLOAT
	ValString      ValueKind = 0x14 // GQL_PROPERTY_STRING
	ValDecimal     ValueKind = 0x15 // GQL_PROPERTY_EXACT via numeric
	ValUnsupported ValueKind = 0xFF
)

type DecimalValue struct {
	Coefficient *big.Int `json:"-"`
	Scale       int32    `json:"scale"`
	Text        string   `json:"text"`
}

func ParseDecimal(s string) (DecimalValue, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return DecimalValue{}, fmt.Errorf("empty decimal string")
	}
	lower := strings.ToLower(s)
	if lower == "nan" || lower == "inf" || lower == "+inf" || lower == "-inf" || lower == "infinity" || lower == "-infinity" {
		return DecimalValue{}, fmt.Errorf("GQL exact numeric must be finite: %q", s)
	}
	neg := false
	raw := s
	if strings.HasPrefix(raw, "+") {
		raw = raw[1:]
	} else if strings.HasPrefix(raw, "-") {
		neg = true
		raw = raw[1:]
	}
	if raw == "" {
		return DecimalValue{}, fmt.Errorf("invalid decimal string %q", s)
	}
	var mantissa string
	var exp int64
	if idx := strings.IndexAny(raw, "eE"); idx >= 0 {
		mantissa = raw[:idx]
		expStr := raw[idx+1:]
		var err error
		exp, err = strconv.ParseInt(expStr, 10, 64)
		if err != nil {
			return DecimalValue{}, fmt.Errorf("invalid decimal exponent in %q", s)
		}
	} else {
		mantissa = raw
	}
	parts := strings.Split(mantissa, ".")
	if len(parts) > 2 {
		return DecimalValue{}, fmt.Errorf("invalid decimal syntax %q", s)
	}
	intPart := parts[0]
	fracPart := ""
	if len(parts) == 2 {
		fracPart = parts[1]
	}
	if intPart == "" && fracPart == "" {
		return DecimalValue{}, fmt.Errorf("invalid decimal digits in %q", s)
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return DecimalValue{}, fmt.Errorf("invalid digit in decimal %q", s)
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return DecimalValue{}, fmt.Errorf("invalid fractional digit in decimal %q", s)
		}
	}
	// Check the lower bound before subtraction: a large negative exponent
	// can otherwise overflow the scale and panic while padding the integer.
	if exp < int64(len(fracPart))-MaxExactScale {
		return DecimalValue{}, fmt.Errorf("decimal scale exceeds %d", MaxExactScale)
	}
	digits := intPart + fracPart
	scale := int64(len(fracPart)) - exp
	if scale < 0 {
		if -scale > MaxExactIntDigits {
			return DecimalValue{}, fmt.Errorf("decimal integer digits exceed %d", MaxExactIntDigits)
		}
		digits += strings.Repeat("0", int(-scale))
		scale = 0
	}
	var canonicalInt, canonicalFrac string
	if int(scale) >= len(digits) {
		canonicalInt = "0"
		canonicalFrac = strings.Repeat("0", int(scale)-len(digits)) + digits
	} else {
		split := len(digits) - int(scale)
		canonicalInt = strings.TrimLeft(digits[:split], "0")
		if canonicalInt == "" {
			canonicalInt = "0"
		}
		canonicalFrac = digits[split:]
	}
	if len(canonicalInt) > MaxExactIntDigits {
		return DecimalValue{}, fmt.Errorf("decimal integer digits %d exceed %d", len(canonicalInt), MaxExactIntDigits)
	}
	coeffStr := canonicalInt + canonicalFrac
	coeff, ok := new(big.Int).SetString(coeffStr, 10)
	if !ok {
		return DecimalValue{}, fmt.Errorf("invalid decimal coefficient %q", s)
	}
	if neg && coeff.Sign() != 0 {
		coeff.Neg(coeff)
	}
	var canonical strings.Builder
	if neg && coeff.Sign() != 0 {
		canonical.WriteByte('-')
	}
	canonical.WriteString(canonicalInt)
	if scale > 0 {
		canonical.WriteByte('.')
		canonical.WriteString(canonicalFrac)
	}
	return DecimalValue{
		Coefficient: coeff,
		Scale:       int32(scale),
		Text:        canonical.String(),
	}, nil
}

type Value struct {
	Kind            ValueKind    `json:"kind"`
	Bool            bool         `json:"bool,omitempty"`
	Int64           int64        `json:"int64,omitempty"`
	Float64         float64      `json:"float64,omitempty"`
	Str             string       `json:"str,omitempty"`
	Decimal         DecimalValue `json:"decimal,omitempty"`
	UnsupportedType string       `json:"unsupportedType,omitempty"`
}

func NullValue() Value {
	return Value{Kind: ValNull}
}

func BoolValue(v bool) Value {
	return Value{Kind: ValBool, Bool: v}
}

func Int64Value(v int64) Value {
	return Value{Kind: ValInt64, Int64: v}
}

func Float64Value(v float64) (Value, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return Value{}, fmt.Errorf("GQL FLOAT property must be finite, got %v", v)
	}
	return Value{Kind: ValFloat64, Float64: v}, nil
}

func StringValue(s string) (Value, error) {
	if err := ValidateStringScalar(s); err != nil {
		return Value{}, err
	}
	return Value{Kind: ValString, Str: s}, nil
}

func DecimalFromString(s string) (Value, error) {
	d, err := ParseDecimal(s)
	if err != nil {
		return Value{}, err
	}
	return Value{Kind: ValDecimal, Decimal: d}, nil
}

func UnsupportedValue(typeName string) Value {
	return Value{Kind: ValUnsupported, UnsupportedType: typeName}
}

// ValidateIdentifier enforces pggql's GQL identifier constraints (src/labels.h):
// 1..127 UTF-8 characters, valid UTF-8, no NUL bytes, no ASCII control (<0x20 or 0x7f),
// and no Unicode Cc, Cf, Cn, Cs, Zl, Zp, Zs characters.
func ValidateIdentifier(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("GQL identifier must not be empty")
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("GQL identifier is not valid UTF-8")
	}
	if strings.IndexByte(name, 0) >= 0 {
		return fmt.Errorf("GQL identifier must not contain NUL byte")
	}
	chars := 0
	for _, r := range name {
		chars++
		if chars > MaxIdentifierChars {
			return fmt.Errorf("GQL identifier %q exceeds %d characters", name, MaxIdentifierChars)
		}
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("GQL identifier %q contains ASCII control character U+%04X", name, r)
		}
		if unicode.In(r, unicode.Cc, unicode.Cf, unicode.Cs, unicode.Zl, unicode.Zp, unicode.Zs) {
			return fmt.Errorf("GQL identifier %q contains forbidden Unicode character U+%04X", name, r)
		}
	}
	return nil
}

// ValidateStringScalar enforces pggql's string property rules (src/record.c):
// valid UTF-8 (including U+0000!) and at most 131,072 characters.
func ValidateStringScalar(s string) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("GQL string property is not valid UTF-8")
	}
	if utf8.RuneCountInString(s) > MaxStringChars {
		return fmt.Errorf("GQL string property exceeds %d characters", MaxStringChars)
	}
	return nil
}

// NormalizeNodeLabels validates each label, sorts in UTF-8 ("C" collation) byte order,
// enforces uniqueness (either deduplicating or rejecting duplicates), and caps at 16 labels.
func NormalizeNodeLabels(labels []string, deduplicate bool) ([]string, error) {
	if len(labels) == 0 {
		return []string{}, nil
	}
	out := make([]string, len(labels))
	for i, l := range labels {
		if err := ValidateIdentifier(l); err != nil {
			return nil, fmt.Errorf("invalid node label %q: %w", l, err)
		}
		out[i] = l
	}
	sort.Strings(out) // Go's sort.Strings orders by UTF-8 byte order ("C" collation)
	dedup := make([]string, 0, len(out))
	for i, l := range out {
		if i > 0 && out[i-1] == l {
			if !deduplicate {
				return nil, fmt.Errorf("duplicate node label %q", l)
			}
			continue
		}
		dedup = append(dedup, l)
	}
	if len(dedup) > MaxNodeLabels {
		return nil, fmt.Errorf("node has %d labels, exceeding maximum %d", len(dedup), MaxNodeLabels)
	}
	return dedup, nil
}

func ValidateProperties(props map[string]Value) error {
	if len(props) > MaxPropertiesCount {
		return fmt.Errorf("property count %d exceeds %d", len(props), MaxPropertiesCount)
	}
	for k, v := range props {
		if err := ValidateIdentifier(k); err != nil {
			return fmt.Errorf("invalid property name %q: %w", k, err)
		}
		switch v.Kind {
		case ValNull, ValBool, ValInt64:
		case ValFloat64:
			if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
				return fmt.Errorf("property %q has non-finite float", k)
			}
		case ValString:
			if err := ValidateStringScalar(v.Str); err != nil {
				return fmt.Errorf("property %q: %w", k, err)
			}
		case ValDecimal:
			if v.Decimal.Coefficient == nil {
				return fmt.Errorf("property %q has nil decimal coefficient", k)
			}
			if v.Decimal.Scale < 0 || v.Decimal.Scale > MaxExactScale {
				return fmt.Errorf("property %q has invalid decimal scale %d", k, v.Decimal.Scale)
			}
		case ValUnsupported:
			return fmt.Errorf("property %q has unsupported value type %q", k, v.UnsupportedType)
		default:
			return fmt.Errorf("property %q has unknown value kind 0x%02x", k, byte(v.Kind))
		}
	}
	return nil
}

type Phase string

const (
	PhasePlan      Phase = "plan"
	PhaseNodes     Phase = "nodes"
	PhaseEdges     Phase = "edges"
	PhaseCompacted Phase = "compacted"
	PhaseVerified  Phase = "verified"
	PhasePublished Phase = "published"
)

type Cursor struct {
	Snapshot     string         `json:"snapshot"`
	Phase        Phase          `json:"phase"`
	MappingIndex int            `json:"mappingIndex"`
	HasLastKey   bool           `json:"hasLastKey"`
	LastKey      int64          `json:"lastKey,omitempty"`
	Token        map[string]any `json:"token,omitempty"`
}

// UnmarshalJSON preserves integer seek keys in the opaque token. Decoding
// through float64 can move a resume boundary by one or more records.
func (c *Cursor) UnmarshalJSON(raw []byte) error {
	type wire Cursor
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return d.Decode((*wire)(c))
}

func (c Cursor) TokenJSON() ([]byte, error) {
	if c.Token == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(c.Token)
}

type NodeRecord struct {
	Key        Key              `json:"key"`
	Labels     []string         `json:"labels"`
	Properties map[string]Value `json:"properties"`
	Cursor     Cursor           `json:"cursor"`
}

func (n NodeRecord) ApproxBytes() int64 {
	size := int64(len(n.Key.CanonicalBytes())) + 32
	for _, l := range n.Labels {
		size += int64(len(l)) + 8
	}
	for k, v := range n.Properties {
		size += int64(len(k)) + v.ApproxBytes() + 16
	}
	return size
}

type EdgeRecord struct {
	Key        Key              `json:"key"`
	FromKey    Key              `json:"fromKey"`
	ToKey      Key              `json:"toKey"`
	Label      string           `json:"label"`
	Directed   bool             `json:"directed"`
	Properties map[string]Value `json:"properties"`
	Cursor     Cursor           `json:"cursor"`
}

func (e EdgeRecord) ApproxBytes() int64 {
	size := int64(len(e.Key.CanonicalBytes())+len(e.FromKey.CanonicalBytes())+len(e.ToKey.CanonicalBytes())+len(e.Label)) + 48
	for k, v := range e.Properties {
		size += int64(len(k)) + v.ApproxBytes() + 16
	}
	return size
}

func (v Value) ApproxBytes() int64 {
	switch v.Kind {
	case ValNull, ValBool:
		return 2
	case ValInt64, ValFloat64:
		return 9
	case ValString:
		return int64(len(v.Str)) + 5
	case ValDecimal:
		return int64(len(v.Decimal.Text)) + 16
	default:
		return 16
	}
}

func (v Value) WriteCanonicalDigest(buf *bytes.Buffer) {
	buf.WriteByte(byte(v.Kind))
	switch v.Kind {
	case ValNull:
	case ValBool:
		if v.Bool {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	case ValInt64:
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v.Int64))
		buf.Write(b[:])
	case ValFloat64:
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], math.Float64bits(v.Float64))
		buf.Write(b[:])
	case ValString:
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(v.Str)))
		buf.Write(l[:])
		buf.WriteString(v.Str)
	case ValDecimal:
		var s [4]byte
		binary.BigEndian.PutUint32(s[:], uint32(v.Decimal.Scale))
		buf.Write(s[:])
		var coeffStr string
		if v.Decimal.Coefficient != nil {
			coeffStr = v.Decimal.Coefficient.String()
		}
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(coeffStr)))
		buf.Write(l[:])
		buf.WriteString(coeffStr)
	}
}

func WritePropertiesDigest(buf *bytes.Buffer, props map[string]Value) {
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], uint32(len(keys)))
	buf.Write(count[:])
	for _, k := range keys {
		var kl [2]byte
		binary.BigEndian.PutUint16(kl[:], uint16(len(k)))
		buf.Write(kl[:])
		buf.WriteString(k)
		v := props[k]
		v.WriteCanonicalDigest(buf)
	}
}

type Batch struct {
	Phase    Phase        `json:"phase"`
	Seq      int64        `json:"seq"`
	Nodes    []NodeRecord `json:"nodes,omitempty"`
	Edges    []EdgeRecord `json:"edges,omitempty"`
	Cursor   Cursor       `json:"cursor"`
	ByteSize int64        `json:"byteSize"`
}

func (b Batch) RowCount() int {
	if b.Phase == PhaseNodes {
		return len(b.Nodes)
	}
	return len(b.Edges)
}

func (b Batch) Digest() [32]byte {
	var buf bytes.Buffer
	buf.WriteString(string(b.Phase))
	var seq [8]byte
	binary.BigEndian.PutUint64(seq[:], uint64(b.Seq))
	buf.Write(seq[:])
	if b.Phase == PhaseNodes {
		for _, n := range b.Nodes {
			kb := n.Key.CanonicalBytes()
			var kl [4]byte
			binary.BigEndian.PutUint32(kl[:], uint32(len(kb)))
			buf.Write(kl[:])
			buf.Write(kb)
			var lc [2]byte
			binary.BigEndian.PutUint16(lc[:], uint16(len(n.Labels)))
			buf.Write(lc[:])
			for _, l := range n.Labels {
				var ll [2]byte
				binary.BigEndian.PutUint16(ll[:], uint16(len(l)))
				buf.Write(ll[:])
				buf.WriteString(l)
			}
			WritePropertiesDigest(&buf, n.Properties)
		}
	} else {
		for _, e := range b.Edges {
			for _, k := range []Key{e.Key, e.FromKey, e.ToKey} {
				kb := k.CanonicalBytes()
				var kl [4]byte
				binary.BigEndian.PutUint32(kl[:], uint32(len(kb)))
				buf.Write(kl[:])
				buf.Write(kb)
			}
			var ll [2]byte
			binary.BigEndian.PutUint16(ll[:], uint16(len(e.Label)))
			buf.Write(ll[:])
			buf.WriteString(e.Label)
			if e.Directed {
				buf.WriteByte(1)
			} else {
				buf.WriteByte(0)
			}
			WritePropertiesDigest(&buf, e.Properties)
		}
	}
	return sha256.Sum256(buf.Bytes())
}
