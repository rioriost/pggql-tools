# MIG-03: Crash-Safe Resumable Batch State Machine

- **Contract ID**: `MIG-03`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0-rc3` (`025a04b4d65afc4b5f7c9fa56ee74f3f85651287`), storage format `native-typed-v3`
- **Normative References**:
  - `formal/tla/Recovery.tla` (TLA+ state machine & safety invariants)
  - `formal/Migration.lean` (`applyBatch` idempotence proof)
  - `pggql` `sql/pg_gql--1.0.0.sql` (`gql.compact(storage_schema, batch_limit)`)

---

## 1. State Machine Definition

Every migration job registered in `pgt_meta.jobs` progresses monotonically through eight deterministic states:

```text
PLANNED ──► PREFLIGHTED ──► STAGE_NODES ──► FINALIZE_NODES ──► STAGE_EDGES ──► FINALIZE_GRAPH ──► VERIFIED ──► PUBLISHED
```

| State | Meaning & Entry Precondition | Permitted Actions |
| :--- | :--- | :--- |
| `PLANNED` | `plan.json` computed; source `snapshotFingerprint`, `planHash`, and `numericRuleVersion` (`rc3-numeric-v1`) fixed; no target graph mutation yet. | Target preflight validation. |
| `PREFLIGHTED` | Target PostgreSQL verified (`server_encoding = 'UTF8'`, `wal_level <> 'logical'`, `native-typed-v3` scalar round-trip passed); target graph created via `gql.request('CREATE GRAPH <name> ANY')`; physical `storage_schema` resolved from `gql.graphs` and persisted in `pgt_meta.jobs`. | Transition to `STAGE_NODES`. |
| `STAGE_NODES` | Node batches $1 \dots N_V$ are being read from the source connector, staged via `pgx.CopyFrom`, inserted into `<storage_schema>.nodes` and `pgt_meta.id_map`, and recorded in `pgt_meta.batches`. | Commit next node batch `seq`, or transition to `FINALIZE_NODES` when source node iterator reaches EOF. |
| `FINALIZE_NODES` | All node batches $1 \dots N_V$ are committed; node count matches `pgt_meta.id_map` and `<storage_schema>.nodes`. | Reset batch cursor for edge phase and transition to `STAGE_EDGES`. |
| `STAGE_EDGES` | Edge batches $1 \dots N_E$ are being read from the source connector, endpoints resolved via `pgt_meta.id_map`, inserted into `<storage_schema>.edges` (which triggers `_record_adjacency` into `<storage_schema>._adj_delta`), and recorded in `pgt_meta.batches`. | Commit next edge batch `seq`, or transition to `FINALIZE_GRAPH` when source edge iterator reaches EOF. |
| `FINALIZE_GRAPH` | All edge batches $1 \dots N_E$ are committed. Adjacency delta rows in `<storage_schema>._adj_delta` are compacted into `<storage_schema>._adj_base` via iterative `gql.compact(storage_schema, 4096)` until `0` is returned, followed by `ANALYZE`. | Run compaction loop + `ANALYZE`, then run Tier 1/2/3 verification to enter `VERIFIED`. |
| `VERIFIED` | Compaction has converged (`_adj_delta` is empty / compacted) and Tier 1, Tier 2, and Tier 3 equivalence checks (`MIG-04`) have recorded `PASS` in `pgt_meta.checks` for the current job epoch. | Grant read privileges to application role (`publish`) to enter `PUBLISHED`. |
| `PUBLISHED` | Application role privileges granted and `jobs.state = 'PUBLISHED'` committed atomically in a single transaction. Terminal state. | Read-only status inspection. |

---

## 2. Ledger Schema (`pgt_meta`)

All recovery state resides in the target PostgreSQL database alongside the graph tables:

```sql
CREATE SCHEMA IF NOT EXISTS pgt_meta;

CREATE TABLE IF NOT EXISTS pgt_meta.jobs (
    job_id               text        PRIMARY KEY,
    graph_name           text        NOT NULL UNIQUE,
    storage_schema       text        NOT NULL,
    plan_hash            text        NOT NULL,
    source_fingerprint   text        NOT NULL,
    numeric_rule_version text        NOT NULL,
    epoch                bigint      NOT NULL DEFAULT 1,
    state                text        NOT NULL CHECK (state IN (
                           'PLANNED', 'PREFLIGHTED', 'STAGE_NODES', 'FINALIZE_NODES',
                           'STAGE_EDGES', 'FINALIZE_GRAPH', 'VERIFIED', 'PUBLISHED'
                         )),
    cursor_key           bigint,
    cursor_token         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    committed_nodes      bigint      NOT NULL DEFAULT 0,
    committed_edges      bigint      NOT NULL DEFAULT 0,
    updated_at           timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS pgt_meta.batches (
    job_id         text        NOT NULL REFERENCES pgt_meta.jobs(job_id),
    phase          text        NOT NULL CHECK (phase IN ('nodes', 'edges')),
    batch_seq      bigint      NOT NULL CHECK (batch_seq >= 1),
    row_count      integer     NOT NULL CHECK (row_count >= 0),
    payload_sha256 bytea       NOT NULL CHECK (octet_length(payload_sha256) = 32),
    cursor_key     bigint,
    cursor_token   jsonb       NOT NULL DEFAULT '{}'::jsonb,
    committed_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, phase, batch_seq)
);
```

---

## 3. Single-Transaction Batch + Ledger Commit Protocol

To guarantee that a lost commit acknowledgement or mid-stream crash never causes duplicate rows or skipped batches, every batch execution (`ApplyBatch`) MUST obey the following single-transaction protocol:

1. **Session Fencing**:
   - Acquire session-level advisory lock `pg_try_advisory_lock(hashtext('pggql_tools:' || graph_name))`. If unavailable, abort with exit code `3` (`ExitResumableStop`) to prevent concurrent writers.
   - On `resume`, increment `pgt_meta.jobs.epoch` and verify that `plan_hash`, `source_fingerprint`, `numeric_rule_version`, and `storage_schema` OIDs match the persisted job row. Any drift aborts with exit code `2` (`ExitInvalidInput`).
2. **Idempotent Batch Lookup (`payload_sha256`)**:
   - Compute deterministic `payload_sha256` (`Batch.Digest()`) over `(phase, batch_seq, records...)` including all type tags, 64-bit integer bits, IEEE-754 float64 bits (`-0.0` vs `+0.0`), decimal `(scale, coefficient)`, sorted labels, and sorted property keys.
   - Inside `BEGIN`:
     - Lock `SELECT state, epoch, cursor_key, cursor_token FROM pgt_meta.jobs WHERE job_id = $1 FOR UPDATE`.
     - Check whether `(job_id, phase, batch_seq)` already exists in `pgt_meta.batches`:
       - **Case A (Already Committed with Matching `payload_sha256`)**: The prior transaction committed before a connection drop. Skip inserting into `<storage_schema>.nodes` / `edges` / `id_map` and return success immediately (`applyBatch_idempotent`).
       - **Case B (Already Committed with Different `payload_sha256`)**: Non-deterministic source mutation detected. `ROLLBACK` and fail with exit code `2` (`ExitInvalidInput`).
       - **Case C (Not Yet Committed)**: Proceed to stage and insert.
3. **Atomic Data + Ledger Write**:
   - Copy batch rows to `pg_temp` staging table (`ON COMMIT DROP` or `TRUNCATE`).
   - Reserve IDs in `<storage_schema>._ids` (`'n'` or `'e'`).
   - Insert into `<storage_schema>.nodes` (plus `pgt_meta.id_map`) or `<storage_schema>.edges` (resolving endpoints via `pgt_meta.id_map`).
   - Insert `(job_id, phase, batch_seq, row_count, payload_sha256, cursor_key, cursor_token)` into `pgt_meta.batches`.
   - Update `pgt_meta.jobs` (`cursor_key`, `cursor_token`, `committed_nodes` / `committed_edges`, `updated_at`).
   - `COMMIT`.
4. **Crash / Rollback Behavior**:
   - If a crash or error occurs before `COMMIT`, PostgreSQL rolls back the staging table, `_ids` reservations, `nodes`/`edges` insertions, `id_map` insertions, and `batches` ledger row together. Gaps in `<storage_schema>.id_seq` sequence values after rollback are benign and permitted by `pggql`.

---

## 4. `FINALIZE_GRAPH`: Adjacency Delta Compaction (`gql.compact`)

When rows are inserted into `<storage_schema>.edges`, the `AFTER INSERT` trigger `gql._record_adjacency()` appends adjacency delta entries to `<storage_schema>._adj_delta`. Before verification or publication, all delta records MUST be merged into compressed CSR-like base chunks in `<storage_schema>._adj_base`:

1. In state `FINALIZE_GRAPH`, the graph owner connection executes:
   ```sql
   SELECT gql.compact(storage_schema, 4096);
   ```
   repeatedly in a loop until the returned integer count of compacted vertices is `0`.
2. Verify convergence:
   ```sql
   SELECT count(*) = 0 AS delta_empty FROM <storage_schema>._adj_delta;
   ```
3. Execute `ANALYZE <storage_schema>.nodes, <storage_schema>.edges, <storage_schema>._adj_base, <storage_schema>._adj_delta;` so the planner has accurate statistics prior to Tier 1/2/3 verification and GQL queries.
4. Only when `delta_empty` is `true` may the job transition to `VERIFIED` (after passing `MIG-04` checks).

---

## 5. Safety Invariants (Formalized in `formal/tla/Recovery.tla`)

1. **`NoDuplicateNodes`**: No source node key is inserted more than once into `<storage_schema>.nodes` or `pgt_meta.id_map`, regardless of arbitrary crashes, lost ACKs, or batch replays.
2. **`NoDanglingEdges`**: Every edge present in `<storage_schema>.edges` references `source` and `target` `gql.graphid` values that already exist in `<storage_schema>.nodes` and `pgt_meta.id_map`.
3. **`NoUncompactedDeltaOnVerify`**: Whenever `state ∈ {"VERIFIED", "PUBLISHED"}`, the uncompacted adjacency delta count in `<storage_schema>._adj_delta` is `0`.
4. **`PublishedImpliesVerified`**: `state = "PUBLISHED"` is reachable only after `state = "VERIFIED"` has succeeded for the same job epoch and plan hash.
