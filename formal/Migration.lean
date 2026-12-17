/-
  formal/Migration.lean
  Self-contained Lean 4 formalization for pggql-tools (Architecture v0.3)
  Contracts covered:
    - MIG-01: Scalar domain, wire tags 0x11..0x15, INT32_MIN (-2147483648) boundary
              promotion to GQL_PROPERTY_EXACT (decimal value 0), and pack/unpack round-trip.
    - MIG-02: Source Key domain (scoped int64, UTF-8, GraphID), tag-prefixed length-prefixed
              encoding injectivity (encodeKey_injective), IdMap bijection, and edge endpoint
              preservation under mapEdge.
    - MIG-03: Idempotent batch application (applyBatch) with committed batch set B
              (applyBatch_idempotent).
-/

namespace PggqlTools.Formal

/-!
## Part 1: MIG-02 Key Encoding & Injectivity
-/

/-- Abstract typed fields of key format 1. The byte serializer is tested separately. -/
inductive Kind where | node | edge deriving Repr

local instance : Repr Int64 where
  reprPrec i n := reprPrec i.toInt n

inductive Payload where
  | int64 : Int64 → Payload
  | str : String → Payload
  | graphID : Int64 → Payload
  deriving Repr

structure Key where
  kind : Kind
  scope : String
  payload : Payload
  deriving Repr

def tag : Payload → UInt8
  | .int64 _ => 1
  | .str _ => 2
  | .graphID _ => 3

def payloadSize : Payload → Nat
  | .str s => s.utf8ByteSize
  | _ => 8

structure EncodedKey where
  kind : Kind
  scopeSize : Nat
  scope : String
  typeTag : UInt8
  size : Nat
  value : Payload

def encodeKey (k : Key) : EncodedKey :=
  ⟨k.kind, k.scope.utf8ByteSize, k.scope, tag k.payload, payloadSize k.payload, k.payload⟩

def decodeKey (k : EncodedKey) : Option Key :=
  if k.scopeSize = k.scope.utf8ByteSize ∧ k.typeTag = tag k.value ∧ k.size = payloadSize k.value
  then some ⟨k.kind, k.scope, k.value⟩ else none

theorem decodeKey_encodeKey (k : Key) : decodeKey (encodeKey k) = some k := by
  simp [decodeKey, encodeKey]

def bigEndian (n bytes : Nat) : List UInt8 :=
  ((List.range bytes).reverse).map (fun i => UInt8.ofNat (n / 256 ^ i))

def keyBytes (k : Key) : List UInt8 :=
  let e := encodeKey k
  let kind : UInt8 := match e.kind with | .node => 0x6e | .edge => 0x65
  [1, kind] ++ bigEndian e.scopeSize 2 ++ e.scope.toUTF8.data.toList ++ [e.typeTag] ++
    match e.value with
    | .str s => bigEndian e.size 4 ++ s.toUTF8.data.toList
    | .int64 i | .graphID i => bigEndian i.toUInt64.toNat 8

-- Same wire vectors as internal/model/model_test.go.
example : keyBytes ⟨.node, "a", .int64 (-1)⟩ =
    [1,110,0,1,97,1,255,255,255,255,255,255,255,255] := by native_decide
example : keyBytes ⟨.edge, "", .str "猫"⟩ =
    [1,101,0,0,2,0,0,0,3,231,140,171] := by native_decide
example : keyBytes ⟨.node, "", .graphID 7⟩ =
    [1,110,0,0,3,0,0,0,0,0,0,0,7] := by native_decide

/--
  MIG-02 Key Encoding Injectivity Theorem:
  Distinct keys never collide under `encodeKey`.
-/
theorem encodeKey_injective {k₁ k₂ : Key} (h : encodeKey k₁ = encodeKey k₂) : k₁ = k₂ := by
  have h₁ := decodeKey_encodeKey k₁
  have h₂ := decodeKey_encodeKey k₂
  rw [h] at h₁
  rw [h₁] at h₂
  injection h₂

/-!
## Part 2: MIG-01 Scalar Packing & `-2147483648` (`INT32_MIN`) Boundary Promotion
-/

/--
  Logical property scalar domain in pggql-tools.
  `decimal coeff scale` represents `coeff * 10^(-scale)` with exact scale preservation.
-/
inductive Scalar : Type where
  | bool        : Bool → Scalar
  | int32       : Int → Scalar
  | float64Bits : UInt64 → Scalar
  | utf8        : String → Scalar
  | decimal     : Int → Nat → Scalar
  deriving Repr, DecidableEq

/-- `pggql` `native-typed-v3` `gql.property_scalar` wire tag bytes (`0x11..0x15`). -/
def tagPropBool   : UInt8 := 0x11 -- GQL_PROPERTY_BOOL
def tagPropInt    : UInt8 := 0x12 -- GQL_PROPERTY_INT (-2147483647 .. +2147483647)
def tagPropFloat  : UInt8 := 0x13 -- GQL_PROPERTY_FLOAT (IEEE-754 bits, preserves -0.0 vs +0.0)
def tagPropString : UInt8 := 0x14 -- GQL_PROPERTY_STRING (UTF-8, preserves embedded U+0000)
def tagPropExact  : UInt8 := 0x15 -- GQL_PROPERTY_EXACT (numeric and out-of-int32 bigint including INT32_MIN)

def int32Min : Int := -2147483648
def int32SymmetricLo : Int := -2147483647
def int32SymmetricHi : Int :=  2147483647

/--
  In `pggql` `src/record.c`, only the symmetric range `[-2147483647, +2147483647]`
  is stored as `GQL_PROPERTY_INT` (`0x12`). `-2147483648` (`INT32_MIN`) is promoted
  to `GQL_PROPERTY_EXACT` (`0x15`) with scale `0`.
-/
def isCompactInt32 (value : Int) : Bool :=
  decide (int32SymmetricLo ≤ value ∧ value ≤ int32SymmetricHi)

/--
  Canonical normalization induced by `gql.pack_property_scalar`:
  any `.int32 value` outside `[-2147483647, +2147483647]` (notably `value = -2147483648`)
  is promoted to `.decimal value 0`.
-/
def normalizeScalar : Scalar → Scalar
  | .int32 value =>
      if isCompactInt32 value then .int32 value
      else .decimal value 0
  | s => s

/-- Binary wire payload emitted by `gql.property_scalar_send`. -/
structure PackedScalar where
  tag         : UInt8
  boolVal     : Bool
  intVal      : Int
  floatBits   : UInt64
  strVal      : String
  decCoeff    : Int
  decScale    : Nat
  deriving Repr, DecidableEq

/-- Pack a `Scalar` into its tagged `pggql` `native-typed-v3` wire representation. -/
def packScalar : Scalar → PackedScalar
  | .bool b =>
      { tag := tagPropBool, boolVal := b, intVal := 0, floatBits := 0, strVal := "", decCoeff := 0, decScale := 0 }
  | .int32 value =>
      if isCompactInt32 value then
        { tag := tagPropInt, boolVal := false, intVal := value, floatBits := 0, strVal := "", decCoeff := 0, decScale := 0 }
      else
        { tag := tagPropExact, boolVal := false, intVal := 0, floatBits := 0, strVal := "", decCoeff := value, decScale := 0 }
  | .float64Bits bits =>
      { tag := tagPropFloat, boolVal := false, intVal := 0, floatBits := bits, strVal := "", decCoeff := 0, decScale := 0 }
  | .utf8 s =>
      { tag := tagPropString, boolVal := false, intVal := 0, floatBits := 0, strVal := s, decCoeff := 0, decScale := 0 }
  | .decimal coeff scale =>
      { tag := tagPropExact, boolVal := false, intVal := 0, floatBits := 0, strVal := "", decCoeff := coeff, decScale := scale }

/--
  Tag-dispatched decoding (`get_byte(gql.property_scalar_send(val), 0)`):
  routes `0x11`/`0x14` to property scalar decoding and `0x12`/`0x13`/`0x15` to numeric decoding.
-/
def unpackScalar (p : PackedScalar) : Option Scalar :=
  if p.tag == tagPropBool then
    some (.bool p.boolVal)
  else if p.tag == tagPropInt then
    some (.int32 p.intVal)
  else if p.tag == tagPropFloat then
    some (.float64Bits p.floatBits)
  else if p.tag == tagPropString then
    some (.utf8 p.strVal)
  else if p.tag == tagPropExact then
    some (.decimal p.decCoeff p.decScale)
  else
    none

/--
  MIG-01 Round-Trip Theorem (`unpack_pack_id`):
  Packing and unpacking any `Scalar` yields its canonical normalized `Scalar`
  (preserving bools, compact int32s, IEEE-754 float64 bits including `-0.0` vs `+0.0`,
  UTF-8 strings with embedded NUL, and exact decimals with scale, while promoting
  `-2147483648` to `.decimal (-2147483648) 0`).
-/
theorem unpack_pack_id (s : Scalar) :
    unpackScalar (packScalar s) = some (normalizeScalar s) := by
  cases s with
  | bool b =>
      simp [packScalar, unpackScalar, normalizeScalar, tagPropBool]
  | int32 value =>
      by_cases h : isCompactInt32 value = true
      · simp [packScalar, unpackScalar, normalizeScalar, h,
              tagPropInt, tagPropBool]
      · have hf : isCompactInt32 value = false := by
          cases hc : isCompactInt32 value <;> simp_all
        simp [packScalar, unpackScalar, normalizeScalar, hf,
              tagPropExact, tagPropBool, tagPropInt, tagPropFloat, tagPropString]
  | float64Bits bits =>
      simp [packScalar, unpackScalar, normalizeScalar,
            tagPropFloat, tagPropBool, tagPropInt]
  | utf8 str =>
      simp [packScalar, unpackScalar, normalizeScalar,
            tagPropString, tagPropBool, tagPropInt, tagPropFloat]
  | decimal coeff scale =>
      simp [packScalar, unpackScalar, normalizeScalar,
            tagPropExact, tagPropBool, tagPropInt, tagPropFloat, tagPropString]

/-- Explicit boundary theorem: `-2147483648` (`INT32_MIN`) promotes to `GQL_PROPERTY_EXACT` (`0x15`) `decimal (-2147483648) 0`. -/
theorem pack_int32Min_promotes_to_decimal :
    (packScalar (.int32 int32Min)).tag = tagPropExact ∧
    unpackScalar (packScalar (.int32 int32Min)) = some (.decimal int32Min 0) := by
  decide

/-!
## Part 3: MIG-02 `IdMap` Bijection & Edge Endpoint Preservation
-/

abbrev GraphId := Nat

/-- Bijective node identity map (`pgt_meta.id_map`). -/
structure IdMap where
  toDst     : Key → GraphId
  toSrc     : GraphId → Key
  left_inv  : ∀ k : Key, toSrc (toDst k) = k
  right_inv : ∀ g : GraphId, toDst (toSrc g) = g

theorem IdMap.toDst_injective (m : IdMap) {k₁ k₂ : Key} (h : m.toDst k₁ = m.toDst k₂) :
    k₁ = k₂ := by
  have h₁ := m.left_inv k₁
  have h₂ := m.left_inv k₂
  rw [h] at h₁
  rw [← h₁, h₂]

/-- Directed or undirected graph edge parameterized over endpoint identifier type `α`. -/
structure Edge (α : Type) where
  edgeKey  : Key
  src      : α
  dst      : α
  label    : String
  directed : Bool
  deriving Repr

/-- Resolve source edge endpoints into target `GraphId` endpoints via `IdMap`. -/
def mapEdge (m : IdMap) (e : Edge Key) : Edge GraphId :=
  { edgeKey  := e.edgeKey
    src      := m.toDst e.src
    dst      := m.toDst e.dst
    label    := e.label
    directed := e.directed }

/-- Reverse-map target edge endpoints back to source `Key` endpoints for MIG-04 verification. -/
def unmapEdge (m : IdMap) (e : Edge GraphId) : Edge Key :=
  { edgeKey  := e.edgeKey
    src      := m.toSrc e.src
    dst      := m.toSrc e.dst
    label    := e.label
    directed := e.directed }

/-- `mapEdge` preserves endpoints homomorphically under `IdMap`. -/
theorem mapEdge_preserves_endpoints (m : IdMap) (e : Edge Key) :
    (mapEdge m e).src = m.toDst e.src ∧
    (mapEdge m e).dst = m.toDst e.dst ∧
    (mapEdge m e).edgeKey = e.edgeKey ∧
    (mapEdge m e).label = e.label ∧
    (mapEdge m e).directed = e.directed := by
  simp [mapEdge]

/-- `unmapEdge` is the exact left-inverse of `mapEdge` (used by MIG-04 verification). -/
theorem unmapEdge_mapEdge_id (m : IdMap) (e : Edge Key) :
    unmapEdge m (mapEdge m e) = e := by
  cases e
  simp [mapEdge, unmapEdge, m.left_inv]

/-- `mapEdge` is injective on edges, preserving parallel edges (`e₁ ≠ e₂`) and self-loops. -/
theorem mapEdge_injective (m : IdMap) {e₁ e₂ : Edge Key}
    (h : mapEdge m e₁ = mapEdge m e₂) : e₁ = e₂ := by
  have h₁ := unmapEdge_mapEdge_id m e₁
  have h₂ := unmapEdge_mapEdge_id m e₂
  rw [h] at h₁
  rw [← h₁, h₂]

/-!
## Part 4: MIG-03 Idempotent Batch Replay (`applyBatch`)
-/

abbrev BatchId := Nat

structure Batch (α : Type) where
  id            : BatchId
  payloadSha256 : List UInt8
  rows          : List α
  deriving Repr, DecidableEq

/-- Target database state tracking committed batch set `B` (`pgt_meta.batches`) and committed rows. -/
structure BatchLedgerState (α : Type) where
  B             : List BatchId
  committedRows : List α
  deriving Repr, DecidableEq

/--
  Single-transaction batch commit (`ApplyBatch`):
  If `b.id ∈ st.B`, the batch was already committed in a prior transaction and is skipped.
  Otherwise, `b.id` is recorded in `st.B` and `b.rows` are appended atomically.
-/
def applyBatch {α : Type} (st : BatchLedgerState α) (b : Batch α) : BatchLedgerState α :=
  if b.id ∈ st.B then
    st
  else
    { B := b.id :: st.B
      committedRows := st.committedRows ++ b.rows }

/--
  MIG-03 Idempotent Batch Replay Theorem (`applyBatch_idempotent`):
  Replaying a batch `b` after a lost commit ACK leaves both the committed batch set `B`
  and `committedRows` unchanged.
-/
theorem applyBatch_idempotent {α : Type} (st : BatchLedgerState α) (b : Batch α) :
    applyBatch (applyBatch st b) b = applyBatch st b := by
  unfold applyBatch
  split
  · next hIn =>
      simp [hIn]
  · next hNotIn =>
      simp

end PggqlTools.Formal
