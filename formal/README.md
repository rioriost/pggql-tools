# pggql-tools Formal Verification Guide (Lean 4 & TLA+)

**English** | [日本語](README.ja.md) | [README](../README.md)

**pggql-tools** applies mathematically rigorous formal verification to property graph migration. Core invariants governing scalar wire-tag encoding (`MIG-01`), source-to-target key bijection and endpoint homomorphism (`MIG-02`), crash-safe idempotent batch replay (`MIG-03`), and 3-tier isomorphism verification (`MIG-04`) are specified in `spec/MIG-01..04.md`, machine-checked in **Lean 4** (`formal/Migration.lean`) with **zero `sorry` axioms**, and model-checked in **TLA+** (`formal/tla/Recovery.tla`).

---

## Table of Contents

1. [Traceability Matrix: Specs, Formal Models & Go Implementation](#1-traceability-matrix-specs-formal-models--go-implementation)
2. [Lean 4 Formalization (`formal/Migration.lean`)](#2-lean-4-formalization-formalmigrationlean)
   - [T1: `T1_type_mapping_total_deterministic` (`unpack_pack_id`)](#t1-t1_type_mapping_total_deterministic-unpack_pack_id)
   - [T2: `T2_int32_min_promoted_to_exact` (`pack_int32Min_promotes_to_decimal`)](#t2-t2_int32_min_promoted_to_exact-pack_int32min_promotes_to_decimal)
   - [T3: `T3_node_key_bijection` (`encodeKey_injective` & `IdMap.toDst_injective`)](#t3-t3_node_key_bijection-encodekey_injective--idmaptodst_injective)
   - [T4: `T4_edge_endpoint_preservation` (`mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id` & `mapEdge_injective`)](#t4-t4_edge_endpoint_preservation-mapedge_preserves_endpoints-unmapedge_mapedge_id--mapedge_injective)
   - [T5: `T5_batch_resume_idempotent` (`applyBatch_idempotent`)](#t5-t5_batch_resume_idempotent-applybatch_idempotent)
   - [T6: `T6_tier1_necessary_for_isomorphism` (MIG-04 Necessary Conditions & Inverse Endpoint Mapping)](#t6-t6_tier1_necessary_for_isomorphism-mig-04-necessary-conditions--inverse-endpoint-mapping)
3. [TLA+ Crash-Recovery Specification (`formal/tla/Recovery.tla`)](#3-tla-crash-recovery-specification-formaltlarecoverytla)
   - [State Machine & Variables](#state-machine--variables)
   - [Safety Invariants](#safety-invariants)
4. [Running Formal Proofs Locally & in CI](#4-running-formal-proofs-locally--in-ci)

---

## 1. Traceability Matrix: Specs, Formal Models & Go Implementation

Every normative specification in `spec/` maps directly to machine-checked theorems in `formal/Migration.lean`, temporal state-machine invariants in `formal/tla/Recovery.tla`, and production Go code under `internal/`:

| Spec ID | Normative Contract | Lean 4 Definitions & Theorems (`formal/Migration.lean`) | TLA+ Actions & Invariants (`formal/tla/Recovery.tla`) | Go Implementation (`internal/*`) |
| :--- | :--- | :--- | :--- | :--- |
| **[`MIG-01`](../spec/MIG-01-type-mapping.md)** | Total, deterministic scalar type mapping (`0x11..0x15`), `-2147483648` (`INT32_MIN`) promotion to `0x15`, `DECIMAL` scale preservation, `-0.0` vs `+0.0`, embedded NUL UTF-8. | `Scalar`, `PackedScalar`, `packScalar`, `unpackScalar`, `normalizeScalar`, `unpack_pack_id` (`T1_type_mapping_total_deterministic`), `pack_int32Min_promotes_to_decimal` (`T2_int32_min_promoted_to_exact`) | `Preflight` (validates UTF-8, `wal_level <> 'logical'`, and scalar round-trip before ingestion) | `internal/model/model.go` (`Value`, `ParseDecimal`, `WriteCanonicalDigest`), `internal/target/pggql/writer.go` (`PreflightCheck`, `CommitNodeBatch`, `CommitEdgeBatch`) |
| **[`MIG-02`](../spec/MIG-02-key-mapping.md)** | Collision-free canonical source key encoding (`0x01..0x04`), bijective `IdMap` (`pgt_meta.id_map`), and edge endpoint preservation (`src`, `dst`, parallel edges, self-loops). | `Key`, `EncodedKey`, `encodeKey`, `decodeKey`, `decodeKey_encodeKey`, `encodeKey_injective`, `IdMap`, `IdMap.toDst_injective` (`T3_node_key_bijection`), `mapEdge`, `unmapEdge`, `mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id`, `mapEdge_injective` (`T4_edge_endpoint_preservation`) | `CommitNodeBatch(b)`, `CommitEdgeBatch(e)`, `NoDuplicateNodes` (`NoDuplicateGraphId`), `NoDanglingEdges` (`NoOrphanEdges`) | `internal/model/model.go` (`Key.CanonicalBytes`, `DecodeKey`), `internal/target/pggql/writer.go` (`_pgt_alloc_nodes`, `_pgt_alloc_edges`, `pgt_meta.id_map`) |
| **[`MIG-03`](../spec/MIG-03-recovery.md)** | Crash-safe resumable state machine, fencing `epoch`, single-transaction batch + cursor commit, idempotent batch replay, and `gql.compact` convergence. | `Batch`, `BatchLedgerState`, `applyBatch`, `applyBatch_idempotent` (`T5_batch_resume_idempotent`) | `CommitNodeBatch`, `CommitEdgeBatch`, `CompactGraphStep`, `Crash`, `Restart`, `TypeOK` (`AtomicBatchCursorConsistency`), `NoUncompactedDeltaOnVerify` | `internal/ledger/ledger.go` (`CheckBatchInTx`, `RecordBatchInTx`, `IncrementEpoch`), `internal/job/runner.go` (`RunLoad`, `RunResume`) |
| **[`MIG-04`](../spec/MIG-04-equivalence.md)** | 3-tier mathematical equivalence (Tier 1 counts & degree histograms, Tier 2 SHA-256 multiset digest with wire-tag dispatch, Tier 3 boundary sentinels) and verified-before-publish gate. | `unmapEdge_mapEdge_id`, `unpack_pack_id`, `mapEdge_injective` (`T6_tier1_necessary_for_isomorphism`) | `VerifyGraph`, `PublishGraph`, `NoUncompactedDeltaOnVerify`, `PublishedImpliesVerified` | `internal/verify/verifier.go` (`Run`, `verifyTargetNodes`, `verifyTargetEdges`), `internal/target/pggql/writer.go` (`PublishGraph`, `GrantReadPrivileges`) |

---

## 2. Lean 4 Formalization (`formal/Migration.lean`)

`formal/Migration.lean` is a self-contained Lean 4 module (`namespace PggqlTools.Formal`) with zero external dependencies and **zero `sorry` axioms**. Below is the detailed explanation of the six core theorems (`T1`–`T6`) and their corresponding declarations in `formal/Migration.lean`.

---

### T1: `T1_type_mapping_total_deterministic` (`unpack_pack_id`)

- **Specification**: [`spec/MIG-01-type-mapping.md`](../spec/MIG-01-type-mapping.md) (§1–§4)
- **Lean 4 Declarations**: `Scalar`, `PackedScalar`, `packScalar`, `unpackScalar`, `normalizeScalar`, `theorem unpack_pack_id`
- **Mathematical Statement**:
  ```lean
  theorem unpack_pack_id (s : Scalar) :
      unpackScalar (packScalar s) = some (normalizeScalar s)
  ```
- **What It Proves**:
  1. `packScalar : Scalar → PackedScalar` is a **total, deterministic function** mapping every value in the canonical `Scalar` domain (`.bool`, `.int32`, `.float64Bits`, `.utf8`, `.decimal coeff scale`) to a tagged wire payload (`0x11..0x15`).
  2. Tag-dispatched unpacking (`unpackScalar`, which models `get_byte(gql.property_scalar_send(u.val), 0)` in `internal/verify/verifier.go`) is the exact left-inverse of `packScalar` up to canonical normalization `normalizeScalar`.
  3. Specifically, booleans (`0x11`), compact 32-bit integers in `[-2147483647, +2147483647]` (`0x12`), IEEE-754 float64 bit patterns including `-0.0` (`0x8000000000000000`) vs `+0.0` (`0x0000000000000000`) (`0x13`), UTF-8 strings containing embedded `U+0000` (`0x14`), and exact decimals `(coeff, scale)` (`0x15`) round-trip without loss.

---

### T2: `T2_int32_min_promoted_to_exact` (`pack_int32Min_promotes_to_decimal`)

- **Specification**: [`spec/MIG-01-type-mapping.md`](../spec/MIG-01-type-mapping.md) (§2, Boundary Rule for `INT32_MIN = -2147483648`)
- **Lean 4 Declarations**: `int32Min`, `isCompactInt32`, `theorem pack_int32Min_promotes_to_decimal`
- **Mathematical Statement**:
  ```lean
  theorem pack_int32Min_promotes_to_decimal :
      (packScalar (.int32 int32Min)).tag = tagPropExact ∧
      unpackScalar (packScalar (.int32 int32Min)) = some (.decimal int32Min 0) := by
    decide
  ```
- **What It Proves**:
  - In `pggql` (`src/record.c`), the compact 32-bit integer tag `GQL_PROPERTY_INT` (`0x12`) admits only the symmetric range `[-2147483647, +2147483647]`.
  - When the 32-bit minimum `-2147483648` (`int32Min`) is packed, `isCompactInt32 (-2147483648)` evaluates to `false`, promoting the wire tag to `tagPropExact` (`0x15`, `GQL_PROPERTY_EXACT`) and decoding as `some (.decimal (-2147483648) 0)`.
  - In Go, `model.Value.WriteCanonicalDigest` (`internal/model/model.go`) implements this exact condition (`v.Int64 >= -2147483647 && v.Int64 <= 2147483647`), preventing false-positive Tier 2 digest mismatches when migrating `-2147483648`.

---

### T3: `T3_node_key_bijection` (`encodeKey_injective` & `IdMap.toDst_injective`)

- **Specification**: [`spec/MIG-02-key-mapping.md`](../spec/MIG-02-key-mapping.md) (§1–§2)
- **Lean 4 Declarations**: `Key`, `EncodedKey`, `encodeKey`, `decodeKey`, `theorem decodeKey_encodeKey`, `theorem encodeKey_injective`, `structure IdMap`, `theorem IdMap.toDst_injective`
- **Mathematical Statement**:
  ```lean
  theorem decodeKey_encodeKey (k : Key) : decodeKey (encodeKey k) = some k

  theorem encodeKey_injective {k₁ k₂ : Key} (h : encodeKey k₁ = encodeKey k₂) : k₁ = k₂

  theorem IdMap.toDst_injective (m : IdMap) {k₁ k₂ : Key} (h : m.toDst k₁ = m.toDst k₂) :
      k₁ = k₂
  ```
- **What It Proves**:
  1. **Self-Delimiting Key Encoding Injectivity (`encodeKey_injective`)**: Prefixing each key with its normative 1-byte `KeyKind` tag (`0x01` `int64`, `0x02` `str`, `0x03` `bytes`, `0x04` `composite`) and explicit byte/component length guarantees that no two distinct source keys (`k₁ ≠ k₂`) can ever produce the same `src_key BYTEA` in `pgt_meta.id_map`. In particular, `.int64 7` and `.str "7"` cannot collide, nor can composite keys with embedded delimiters.
  2. **Node Key Bijection (`IdMap.toDst_injective`)**: Given `IdMap` with `left_inv : ∀ k, toSrc (toDst k) = k` and `right_inv : ∀ g, toDst (toSrc g) = g` (enforced in PostgreSQL via `PRIMARY KEY (job_id, kind, scope, src_key)` and `UNIQUE (job_id, kind, dst_id)` on `pgt_meta.id_map`), every distinct source node key maps to a unique 64-bit `GraphId`.

---

### T4: `T4_edge_endpoint_preservation` (`mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id` & `mapEdge_injective`)

- **Specification**: [`spec/MIG-02-key-mapping.md`](../spec/MIG-02-key-mapping.md) (§3–§4)
- **Lean 4 Declarations**: `structure Edge`, `mapEdge`, `unmapEdge`, `theorem mapEdge_preserves_endpoints`, `theorem unmapEdge_mapEdge_id`, `theorem mapEdge_injective`
- **Mathematical Statement**:
  ```lean
  theorem mapEdge_preserves_endpoints (m : IdMap) (e : Edge Key) :
      (mapEdge m e).src = m.toDst e.src ∧
      (mapEdge m e).dst = m.toDst e.dst ∧
      (mapEdge m e).edgeKey = e.edgeKey ∧
      (mapEdge m e).label = e.label ∧
      (mapEdge m e).directed = e.directed

  theorem unmapEdge_mapEdge_id (m : IdMap) (e : Edge Key) :
      unmapEdge m (mapEdge m e) = e

  theorem mapEdge_injective (m : IdMap) {e₁ e₂ : Edge Key}
      (h : mapEdge m e₁ = mapEdge m e₂) : e₁ = e₂
  ```
- **What It Proves**:
  1. **Homomorphic Endpoint Preservation (`mapEdge_preserves_endpoints`)**: Mapping an edge `e : Edge Key` into target space `Edge GraphId` via `pgt_meta.id_map` preserves its incidence relation (`src` $\mapsto$ `m.toDst e.src`, `dst` $\mapsto$ `m.toDst e.dst`), its label, and its directedness flag.
  2. **Parallel Edges & Self-Loops (`mapEdge_injective`)**: Because `mapEdge` is injective on `Edge Key`, distinct parallel edges `e₁ ≠ e₂` sharing the same `(src, dst, label, directed)` remain distinct in `<storage_schema>.edges`, and self-loops (`e.src = e.dst`) map to self-loops (`m.toDst e.src = m.toDst e.dst`).
  3. **Exact Inverse for Verification (`unmapEdge_mapEdge_id`)**: Reversing target edge endpoints via `m.toSrc` (`pgt_meta.id_map` join in `internal/verify/verifier.go`) reconstructs the exact original `Edge Key`.

---

### T5: `T5_batch_resume_idempotent` (`applyBatch_idempotent`)

- **Specification**: [`spec/MIG-03-recovery.md`](../spec/MIG-03-recovery.md) (§2–§3)
- **Lean 4 Declarations**: `structure Batch`, `structure BatchLedgerState`, `def applyBatch`, `theorem applyBatch_idempotent`
- **Mathematical Statement**:
  ```lean
  def applyBatch {α : Type} (st : BatchLedgerState α) (b : Batch α) : BatchLedgerState α :=
    if b.id ∈ st.B then
      st
    else
      { B := b.id :: st.B
        committedRows := st.committedRows ++ b.rows }

  theorem applyBatch_idempotent {α : Type} (st : BatchLedgerState α) (b : Batch α) :
      applyBatch (applyBatch st b) b = applyBatch st b
  ```
- **What It Proves**:
  - When a batch `b` is committed inside a single transaction that checks `b.id ∈ st.B` (`pgt_meta.batch_log`) and atomically appends `b.id` to `st.B` and `b.rows` to `st.committedRows`, replaying `b` any number of times after a crash or lost commit acknowledgment is strictly idempotent: neither `st.B` nor `st.committedRows` changes on replay.

---

### T6: `T6_tier1_necessary_for_isomorphism` (MIG-04 Necessary Conditions & Inverse Endpoint Mapping)

- **Specification**: [`spec/MIG-04-equivalence.md`](../spec/MIG-04-equivalence.md) (§1–§3)
- **Lean 4 & Verifier Realization**:
  - Combined from `IdMap.toDst_injective` (bijection implies $|V_S| = |V_T|$), `mapEdge_injective` (injectivity on edges implies $|E_S| = |E_T|$ and preserves in/out-degree distributions), `unmapEdge_mapEdge_id` (exact endpoint reconstruction), and `unpack_pack_id` (exact property reconstruction under `normalizeScalar`).
  - Any discrepancy in vertex cardinality, edge cardinality, per-label counts, or degree distribution histograms immediately refutes labeled property multigraph isomorphism in $O(1)$ SQL aggregate queries (Tier 1), while Tier 2 (`unmapEdge_mapEdge_id` + `unpack_pack_id` over all elements) and Tier 3 (self-loops, parallel edges, and boundary sentinels) establish full structural and property equivalence before publication.

---

## 3. TLA+ Crash-Recovery Specification (`formal/tla/Recovery.tla`)

While Lean 4 proves data-level injectivity, scalar round-trip, and single-batch idempotency, **`formal/tla/Recovery.tla`** models the **temporal concurrency and crash-recovery state machine** of `pggql-tools` (`spec/MIG-03-recovery.md` and `spec/MIG-04-equivalence.md`).

### State Machine & Variables

`Recovery.tla` models 10 state variables across the 8 lifecycle states (`PLANNED` $\to$ `PREFLIGHTED` $\to$ `STAGE_NODES` $\to$ `FINALIZE_NODES` $\to$ `STAGE_EDGES` $\to$ `FINALIZE_GRAPH` $\to$ `VERIFIED` $\to$ `PUBLISHED`):

- `state`: Current lifecycle state in `pgt_meta.migration_job`.
- `epoch`: Monotonic fencing generation counter incremented on every `Restart` (`pggql-tools resume`).
- `inCrash`: Boolean flag indicating an unexpected worker crash at any non-terminal state.
- `committedNodeBatches` / `committedEdgeBatches`: Sets of batch sequence IDs recorded in `pgt_meta.batch_log`.
- `nodeRows` / `edgeRows`: Physical rows committed into `<storage_schema>.nodes` and `<storage_schema>.edges`.
- `idMap`: Mapped node keys in `pgt_meta.id_map`.
- `adjDeltaCount`: Uncompacted rows in `<storage_schema>._adj_delta` (incremented by `CommitEdgeBatch` via `gql._record_adjacency()`, decremented by `CompactGraphStep` via `SELECT gql.compact(storage_schema, 4096)`).
- `verifiedEpoch`: The `epoch` in which `VerifyGraph` recorded `PASS`.

### Safety Invariants

The composite invariant `Safety == TypeOK /\ NoDuplicateNodes /\ NoDanglingEdges /\ NoUncompactedDeltaOnVerify /\ PublishedImpliesVerified` verifies all required crash-recovery properties across arbitrary `Crash` and `Restart` interleavings:

| Conceptual Invariant Name | `Recovery.tla` Invariant Definition | Guaranteed Safety Property |
| :--- | :--- | :--- |
| **`NoDuplicateGraphId`** | **`NoDuplicateNodes`** | `\A i, j \in 1..Len(nodeRows) : (i /= j) => (nodeRows[i] /= nodeRows[j])` and `Len(nodeRows) = Cardinality(idMap)`. Even under arbitrary crashes and batch replays, no vertex is ever inserted twice or assigned duplicate `graphid`s. |
| **`NoOrphanEdges`** | **`NoDanglingEdges`** | `\A e \in edgeRows : e.src \in idMap /\ e.dst \in idMap /\ e.src \in committedNodeBatches /\ e.dst \in committedNodeBatches`. Every committed edge's endpoints are guaranteed to exist in `pgt_meta.id_map` and `<storage_schema>.nodes`. |
| **`NoUncompactedDeltaOnVerify`** | **`NoUncompactedDeltaOnVerify`** | `(state \in {"VERIFIED", "PUBLISHED"}) => (adjDeltaCount = 0)`. Neither `VERIFIED` nor `PUBLISHED` can be entered while uncompacted rows remain in `<storage_schema>._adj_delta`. |
| **`PublishedImpliesVerified`** | **`PublishedImpliesVerified`** | `(state = "PUBLISHED") => (verifiedEpoch = epoch /\ committedNodeBatches = NodeBatches /\ committedEdgeBatches = EdgeBatches /\ adjDeltaCount = 0)`. A shadow graph can never be published unless all node and edge batches are committed, `_adj_delta` is fully compacted, and `verify` passed in the **current** `epoch`. |
| **`AtomicBatchCursorConsistency`** | **`TypeOK` + `NoDuplicateNodes` (`idMap = committedNodeBatches`)** | Because `CommitNodeBatch` and `CommitEdgeBatch` update the target table, `pgt_meta.id_map`, `pgt_meta.batch_log`, and `pgt_meta.migration_job` cursor inside a single PostgreSQL transaction, the committed row set and batch ledger are always consistent across crashes. |

---

## 4. Running Formal Proofs Locally & in CI

### Prerequisites

Install **Lean 4** via [`elan`](https://github.com/leanprover/elan) (or Homebrew `brew install elan-init`). `formal/Migration.lean` uses only the standard Lean 4 prelude (`Lean 4.x`) and requires no external Lake packages or network downloads.

### Running the Lean 4 Checker

From the repository root:

```bash
# Via Makefile (runs `lean formal/Migration.lean`)
make formal

# Or invoke Lean 4 directly
lean formal/Migration.lean
```

A successful verification produces zero output and exits with code `0`.

### Verifying Zero `sorry` Axioms

CI and pre-release checks verify both that `lean formal/Migration.lean` succeeds and that no `sorry` or `axiom` declarations exist in `formal/Migration.lean`:

```bash
lean formal/Migration.lean && ! grep -nE '\b(sorry|axiom)\b' formal/Migration.lean
```

### Running the Full Test + Formal Suite

```bash
make check
```

`make check` runs:
1. `go test ./...` (all unit tests across `internal/model`, `internal/source/csv`, `internal/source/age`, `internal/source/cosmos`, etc.)
2. `lean formal/Migration.lean` (all Lean 4 machine-checked proofs)
