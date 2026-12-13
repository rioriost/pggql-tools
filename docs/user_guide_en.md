# pggql-tools User & Operations Manual

**English** | [日本語](user_guide_ja.md) | [README](../README.md)

This manual covers the end-to-end operational lifecycle of **pggql-tools** (`pggql-tools`), the deterministic, crash-resumable, formally verified graph migration and verification toolkit for **pggql** (`CREATE EXTENSION pg_gql`) on PostgreSQL 18 and 19.

---

## Table of Contents

1. [Overview of the 6-Stage Migration Lifecycle](#1-overview-of-the-6-stage-migration-lifecycle)
2. [CLI Reference & Deterministic Exit Codes](#2-cli-reference--deterministic-exit-codes)
3. [Complete `job.yaml` Configuration Schema Reference](#3-complete-jobyaml-configuration-schema-reference)
4. [Walkthrough of `plan.json` & Target Preflight Checks](#4-walkthrough-of-planjson--target-preflight-checks)
5. [Shadow Graph Isolation & Zero-Downtime Atomic Publication](#5-shadow-graph-isolation--zero-downtime-atomic-publication)
6. [Resumability, Crash Recovery & Ledger State Machine](#6-resumability-crash-recovery--ledger-state-machine)
7. [3-Tier Equivalence Verification (`verify`)](#7-3-tier-equivalence-verification-verify)
8. [Troubleshooting & Performance Tuning Guide](#8-troubleshooting--performance-tuning-guide)

---

## 1. Overview of the 6-Stage Migration Lifecycle

`pggql-tools` separates planning, bulk ingestion, crash recovery, mathematical verification, and production cutover into **six explicit, auditable lifecycle stages**:

```text
[1. plan] ──► [2. load] ──► [3. status] ──► [4. resume] ──► [5. verify] ──► [6. publish]
     │             │             │               ▲               │               │
     ▼             ▼             └───────────────┘               ▼               ▼
 plan.json    Shadow Graph   pgt_meta.migration_job       verify_report.json  Atomic Cutover
              + id_map       + pgt_meta.batch_log         (Tier 1 / 2 / 3)    + Read RBAC
```

| Stage | Subcommand | Ledger State Transition | Operational Role |
| :--- | :--- | :--- | :--- |
| **1. Plan** | `pggql-tools plan` | *(Read-only pre-check)* | Validates `job.yaml`, inspects the source connector (`Inspect`), runs non-destructive target PostgreSQL preflight checks (`PreflightCheck`), computes the canonical SHA-256 `planHash`, and writes `plan.json`. |
| **2. Load** | `pggql-tools load` | `PLANNED` → `PREFLIGHTED` → `STAGE_NODES` → `FINALIZE_NODES` → `STAGE_EDGES` → `FINALIZE_GRAPH` | Initializes `pgt_meta` ledger tables, provisions the isolated shadow graph (`<graph>__mig_<job_id>`), streams node and edge batches via `COPY` into temporary staging tables, packs properties with `gql.pack_property_map`, reserves contiguous `graphid` blocks in `_ids`, and drains `_adj_delta` via `gql.compact(<storage_schema>, 4096)`. |
| **3. Status** | `pggql-tools status` | *(Read-only inspection)* | Reads `pgt_meta.migration_job` and `pgt_meta.batch_log` to report the current state, epoch, committed node/edge batch sequence numbers, persisted source cursors, verification status, and error diagnostics as JSON. |
| **4. Resume** | `pggql-tools resume` | Increments `epoch`; resumes from `STAGE_NODES`, `STAGE_EDGES`, or `FINALIZE_GRAPH` | Recovers from process crashes, network partitions, or `--fail-after-batches` interruptions. Increments the fencing `epoch`, validates `plan_hash` against `job.yaml`, and resumes from `last_node_cursor` / `last_edge_cursor` with idempotent batch replay protection (`payload_sha256`). |
| **5. Verify** | `pggql-tools verify` | `FINALIZE_GRAPH` → `VERIFIED` | Executes the 3-tier mathematical equivalence check (`MIG-04`) comparing the source connector stream against the unpacked `pggql` `native-typed-v3` target tables and records the verification digest for the current `epoch`. |
| **6. Publish** | `pggql-tools publish` | `VERIFIED` → `PUBLISHED` | Verifies that `verified_epoch == epoch`, `verification_status == 'PASS'`, and `_adj_delta` is empty (`0` rows), atomically promotes the shadow graph to the production `target_graph` inside a single DDL transaction, and optionally grants read privileges (`--grant-read-role <role>`). |

---

## 2. CLI Reference & Deterministic Exit Codes

### Subcommands

```bash
# 1. Generate a deterministic migration plan and preflight report
pggql-tools plan --spec job.yaml --out plan.json

# 2. Execute bulk graph load into the shadow graph
pggql-tools load --spec job.yaml --job <job_id> [--fail-after-batches N]

# 3. Inspect live or post-crash job progress from pgt_meta.migration_job
pggql-tools status --target-dsn "$PG_DSN" --job <job_id>

# 4. Resume an interrupted or crashed migration job from its last durable cursor
pggql-tools resume --spec job.yaml --job <job_id> [--fail-after-batches N]

# 5. Run Tier 1, Tier 2, and Tier 3 equivalence verification
pggql-tools verify --spec job.yaml --job <job_id> --tier 3 --sample-paths 100 --out verify.json

# 6. Atomically publish the verified shadow graph and grant reader privileges
pggql-tools publish --target-dsn "$PG_DSN" --job <job_id> [--grant-read-role gql_reader]

# Print build version
pggql-tools version
```

### Deterministic Exit Codes

`pggql-tools` returns strict, automation-friendly exit codes (`internal/report/report.go`) so CI/CD pipelines and Kubernetes Jobs can distinguish configuration errors from transient resumable stops and verification failures:

| Exit Code | Constant | Meaning | Typical Cause & Action |
| :---: | :--- | :--- | :--- |
| **`0`** | `ExitOK` | Success | Command completed normally (`plan`, `load`, `status`, `resume`, `verify` with `PASS`, `publish`). |
| **`2`** | `ExitInvalidInput` | Invalid Input / Preflight Failure | Missing CLI flags, malformed `job.yaml`, `plan_hash` mismatch on `resume`, missing `pg_gql` extension, `wal_level = logical`, or unsupported property values (`NaN`, `±Infinity`, nested maps, >16 labels). Fix configuration or target PostgreSQL settings. |
| **`3`** | `ExitResumableStop` | Resumable Interruption | Transient source/target disconnection, `SIGINT`/`SIGTERM`, or intentional `--fail-after-batches` fault injection. Safe to re-run with `pggql-tools resume`. |
| **`4`** | `ExitVerifyFailed` | Verification Mismatch | `pggql-tools verify` detected a Tier 1 cardinality/degree mismatch, Tier 2 SHA-256 multiset digest mismatch, or Tier 3 boundary/self-loop/parallel-edge discrepancy. Do **not** publish; inspect `verify.json`. |
| **`5`** | `ExitVerifyIncomplete` | Verification / Publish Precondition Unmet | Uncompacted rows remain in `<storage_schema>._adj_delta`, or `pggql-tools publish` was invoked before `pggql-tools verify` passed for the current `epoch`. |

---

## 3. Complete `job.yaml` Configuration Schema Reference

`pggql-tools` accepts a declarative YAML job specification (`apiVersion: pggql.tools/v1alpha1`, also compatible with `pggql-tools/v1alpha1` conventions). Below is the complete reference covering all top-level sections and their mapping to the runtime engine (`internal/config/config.go`).

### Canonical `job.yaml` Structure

```yaml
apiVersion: pggql.tools/v1alpha1

# Optional job identifier in conceptual workflows; passed via --job <job_id> on CLI
# (Normalizes arbitrary strings such as "job-prod-01" to a deterministic UUID v5,
#  or accepts a literal RFC 4122 UUID directly.)

source:
  kind: postgres            # One of: csv | postgres | age | neo4j | cosmos
  postgres:                 # Connector-specific configuration block (matches source.kind)
    dsn: "postgres://reader@src-pg:5432/erp?sslmode=require"
    nodes:
      - scope: "customers"
        table: "public.customers"
        keyColumns: ["customer_id"]
        labels: ["Customer", "Account"]
        properties:
          name: "full_name"
          tier: "loyalty_tier"
          balance: "credit_balance"
          active: "is_active"
    edges:
      - scope: "orders"
        table: "public.orders"
        keyColumns: ["order_id"]
        label: "PLACED_BY"
        srcScope: "customers"
        srcColumns: ["customer_id"]
        dstScope: "customers"
        dstColumns: ["referrer_id"]
        directed: true
        properties:
          amount: "total_amount"
          created_at: "order_date"

target:
  dsn: "postgres://postgres@dst-pg18:5432/graphdb?sslmode=disable"
  targetGraph: "commerce"                # Production graph name
  shadowGraph: "commerce__mig_202604"    # Isolated staging graph (defaults to <targetGraph>__mig_<job_id>)
  grantReadRole: "analytics_reader"      # Optional PostgreSQL role granted USAGE + SELECT on publish

mapping:
  deduplicateLabels: true                # Deduplicate and lexicographically sort node labels
  rejectNulls: false                     # If false, SQL/JSON NULL properties are omitted (sparse semantics)
  jsonPolicy: "stringify"                # One of: error | stringify (serializes nested objects/arrays to canonical JSON text)

limits:
  batchRows: 5000                        # Maximum records per transactional batch (default: 5000)
  batchBytes: 16777216                   # Maximum canonical payload bytes per batch (default: 16 MiB)
```

### Conceptual & Runtime Field Reference

To support both operator runbooks (`job_id`, `mappings.nodes`, `mappings.edges`, `execution.batch_size`, `execution.workers`, `verification`) and the strict Go struct tags in `internal/config/config.go`, use the following reference table:

| Conceptual Key | `job.yaml` Runtime Path (`internal/config`) | Type | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `apiVersion` | `apiVersion` | `string` | `pggql.tools/v1alpha1` | Schema version identifier (`pggql.tools/v1alpha1` or `pggql-tools/v1alpha1`). |
| `job_id` | CLI `--job <job_id>` | `string` / `UUID` | *(Required on `load`/`resume`/`verify`/`publish`)* | Unique migration job identifier. Non-UUID strings are deterministically hashed via `uuid.NewSHA1(uuid.NameSpaceOID, ...)` into `pgt_meta.migration_job.job_id`. |
| `source.kind` | `source.kind` | `string` | *(Required)* | Source connector kind: `csv`, `postgres`, `age`, `neo4j`, or `cosmos`. |
| `mappings.nodes` | `source.<kind>.nodes` | `[]NodeMapping` | *(Connector-dependent)* | Declarative node extraction rules: `scope`, key columns/pointers, static or dynamic `labels` (1..16 labels per node), and property mappings. |
| `mappings.edges` | `source.<kind>.edges` | `[]EdgeMapping` | *(Connector-dependent)* | Declarative edge extraction rules: `scope`, key columns/pointers, single edge `label`, `srcScope`/`srcColumns`, `dstScope`/`dstColumns`, `directed` (`true`/`false`), and property mappings. |
| `target.dsn` | `target.dsn` | `string` | *(Required)* | Target PostgreSQL 18/19 libpq/pgx connection string where `pg_gql` is installed. |
| `target.target_graph` | `target.targetGraph` | `string` | *(Required)* | Final production graph name in `gql.graphs`. |
| `target.shadow_graph` | `target.shadowGraph` | `string` | `<targetGraph>__mig_<job_id>` | Isolated shadow graph populated during `STAGE_NODES` and `STAGE_EDGES`. Must differ from `targetGraph` if explicitly set. |
| `target.grant_read_role` | `target.grantReadRole` / `--grant-read-role` | `string` | `""` | PostgreSQL role granted `USAGE` on storage schema and `SELECT` on graph tables upon `publish`. |
| `mapping.deduplicate_labels` | `mapping.deduplicateLabels` | `bool` | `false` | When `true`, duplicate labels on a vertex are deduplicated before sorting; when `false`, duplicate labels return `ERR_LABEL_BOUNDS`. |
| `mapping.reject_nulls` | `mapping.rejectNulls` | `bool` | `false` | When `false`, `NULL` property values are omitted from `gql.pack_property_map` (`MIG-01`). |
| `mapping.json_policy` | `mapping.jsonPolicy` | `string` | `"error"` | `"error"` rejects nested JSON objects/arrays; `"stringify"` serializes them as canonical UTF-8 strings (`GQL_PROPERTY_STRING`). |
| `execution.batch_size` | `limits.batchRows` | `int` | `5000` | Maximum number of nodes or edges committed in a single PostgreSQL transaction and `COPY` staging cycle. |
| `execution.batch_bytes` | `limits.batchBytes` | `int64` | `16777216` (`16 MiB`) | Byte-budget cap per batch (`EstimateRecordBytes`). Whichever threshold (`batchRows` or `batchBytes`) is reached first flushes the batch. |
| `execution.workers` | Pipeline double-buffered streaming (`internal/pipeline`) | `int` | `1` writer / streaming reader | `pggql-tools` overlaps source page prefetching with target PostgreSQL `COPY` + `pack_property_map` commits while preserving deterministic batch sequence ordering (`Seq = 1, 2, ...`). |
| `verification` | CLI `--tier {1\|2\|3}` `--sample-paths N` | `int` | `--tier 3`, `--sample-paths 100` | Controls verification depth (`Tier 1`: counts & degree distributions; `Tier 2`: full SHA-256 multiset digests; `Tier 3`: boundary sentinels, self-loops & parallel edges). |

>For connector-specific `source.<kind>` options (`csv`, `postgres`, `age`, `neo4j`, `cosmos`), see the **[Source Connector Reference](connectors_en.md)**.

---

## 4. Walkthrough of `plan.json` & Target Preflight Checks

Running `pggql-tools plan --spec job.yaml --out plan.json` validates both the source dataset and the target PostgreSQL instance without mutating any graph data.

### Example `plan.json` Output

```json
{
  "apiVersion": "pggql.tools/v1alpha1",
  "planHash": "8f4b2e9c7a1d6034e5b8c2a190f3d7e6c4b2a8f109e3d5c7b9a1f2e4d6c8b0a2",
  "numericRuleVersion": "rc3-numeric-v1",
  "createdAt": "2026-04-15T09:30:00Z",
  "sourceKind": "postgres",
  "sourceFingerprint": "postgres:table:public.customers#nodes=125000;edges=480000",
  "estimatedNodes": 125000,
  "estimatedEdges": 480000,
  "supportsResume": true,
  "targetGraph": "commerce",
  "shadowGraph": "commerce__mig_202604",
  "batchRows": 5000,
  "batchBytes": 16777216,
  "targetPreflight": {
    "serverVersionNum": 180000,
    "serverEncoding": "UTF8",
    "walLevel": "replica",
    "extensionVersion": "0.3.0",
    "storageFormat": "native-typed-v3",
    "hasPackBigint": true,
    "hasPackNumeric": true
  }
}
```

### Field-by-Field Breakdown of `plan.json`

- **`planHash`**: Canonical SHA-256 digest of the normalized `JobSpec` (excluding password/credential fields). Stored in `pgt_meta.migration_job.plan_hash` and verified on every `resume` and `verify` invocation so a job cannot accidentally be resumed with altered mappings or batch sizes.
- **`numericRuleVersion`**: Always `"rc3-numeric-v1"`, pinning the `MIG-01` numeric boundary and scale-preservation contract (`INT32_MIN = -2147483648` promotion to `GQL_PROPERTY_EXACT` `0x15` and trailing-zero scale preservation).
- **`sourceFingerprint`**: Deterministic descriptor returned by `source.Inspect(ctx)` identifying the source database/container/files.
- **`estimatedNodes` / `estimatedEdges`**: Pre-migration cardinality estimates collected by `source.Inspect(ctx)`.
- **`supportsResume`**: Indicates whether the source connector supports deterministic cursor-based resumption (`true` for all 5 built-in connectors).

### Target Preflight Checks (`PreflightCheck`)

During `plan`, `load`, and `resume`, `internal/target/pggql/writer.go` runs six mandatory target preflight probes against PostgreSQL:

| # | Check | SQL Probe Executed by `pggql-tools` | Requirement & Failure Code |
| :---: | :--- | :--- | :--- |
| **1** | **PostgreSQL Version** | `SELECT current_setting('server_version_num')::int` | Must be `>= 180000` (PostgreSQL 18 or 19). |
| **2** | **UTF-8 Server Encoding** | `SELECT current_setting('server_encoding')` | Must equal `'UTF8'` (`ERR_PREFLIGHT_ENCODING`). Required for byte-exact UTF-8 key and property hashing. |
| **3** | **WAL Level Compatibility** | `SELECT current_setting('wal_level')` | Must **not** equal `'logical'` (`ERR_PREFLIGHT_WAL_LEVEL_LOGICAL`). `pggql` `gql_node` and `gql_edge` custom Table Access Methods use custom WAL records that require `wal_level = replica` or `minimal`. |
| **4** | **`pg_gql` Extension Presence** | `SELECT extversion FROM pg_extension WHERE extname = 'pg_gql'` | `pg_gql` extension must be installed (`ERR_PREFLIGHT_EXTENSION`). |
| **5** | **`native-typed-v3` Storage Format** | `SELECT gql._check_graph(...)` / `SELECT gql._graph_storage_version(...)` | Verifies the graph storage engine uses `native-typed-v3` (`native_typed_v3`). |
| **6** | **`int8` & `numeric` Scalar Capability & Round-Trip** | Inspects `pg_proc` for `gql.pack_property_scalar(bigint)` and `gql.pack_property_scalar(numeric)` (`hasPackBigint`, `hasPackNumeric`) and runs live round-trip checks on `-2147483648::bigint` (`INT32_MIN`), `5000000000::bigint`, and `12345678901234567890.1250::numeric` checking `scale(...) = 4`. | Must preserve value and scale (`ERR_PREFLIGHT_NUMERIC_ROUNDTRIP`). |

---

## 5. Shadow Graph Isolation & Zero-Downtime Atomic Publication

### Shadow Graph Isolation (`<graph>__mig_<job_id>`)

Writing millions of vertices and edges directly into an active production graph would expose partially loaded subgraphs, uncompacted `_adj_delta` rows, or missing edge endpoints to concurrent `gql.query(...)` readers.

`pggql-tools` prevents partial visibility through **Shadow Graph Isolation**:

1. **Shadow Provisioning**: If `target.shadowGraph` is omitted in `job.yaml`, `pggql-tools` automatically names the shadow graph `<targetGraph>__mig_<short_job_id>` (or uses the explicit `target.shadowGraph` name).
2. **Physical Schema Resolution**: `EnsureShadowGraph` calls `SELECT gql.create_graph(<shadow_graph>)` and resolves the backing physical schema from `gql.graphs` (`SELECT storage_schema::text FROM gql.graphs WHERE graph_name = $1`). It never hardcodes `gql_<name>` schema names.
3. **Complete Ingestion & Compaction in Isolation**: All node batches, edge batches, `_ids` sequence allocations, and `SELECT gql.compact(storage_schema, 4096)` passes execute exclusively inside the shadow graph's physical schema while the existing production graph continues serving read queries unaffected.

### Zero-Downtime Atomic Publication (`pggql-tools publish`)

Once `pggql-tools verify` succeeds (`state = 'VERIFIED'`, `verification_status = 'PASS'`, `verified_epoch = epoch`), running `pggql-tools publish` executes `PublishGraph` inside a **single serializable DDL transaction**:

```bash
pggql-tools publish \
  --target-dsn "postgres://postgres@localhost:5432/graphdb?sslmode=disable" \
  --job "job-prod-01" \
  --grant-read-role "gql_reader"
```

Inside the publication transaction (`internal/target/pggql/writer.go`):

1. **Pre-Publish Gate Check**: Verifies that `<shadow_storage_schema>._adj_delta` has `COUNT(*) = 0` (`ERR_UNCOMPACTED_DELTA`) and that `pgt_meta.migration_job` has `verification_status = 'PASS'` for the current `epoch` (`ERR_PUBLISH_NOT_VERIFIED`).
2. **Atomic Catalog & Schema Swap**:
   - If the old `target_graph` already exists in `gql.graphs`, it is dropped (`SELECT gql.drop_graph(target_graph, true)`) inside the transaction.
   - If the shadow graph's physical `storage_schema` matches the default `gql_<shadow_graph>` naming, PostgreSQL renames the schema in-place (`ALTER SCHEMA <shadow_schema> RENAME TO gql_<target_graph>`) and updates `<new_schema>._graph` (`UPDATE <new_schema>._graph SET graph_name = $1`).
   - `gql.graphs` is atomically updated (`UPDATE gql.graphs SET graph_name = $1, storage_schema = $2::regnamespace WHERE graph_name = $3`).
3. **Least-Privilege Reader Role Grants (`--grant-read-role`)**:
   - When `--grant-read-role <role>` (or `target.grantReadRole` in `job.yaml`) is specified, `GrantReadPrivileges` grants read-only access to the published storage schema and its internal `native-typed-v3` tables within the same transaction:
     ```sql
     GRANT USAGE ON SCHEMA <storage_schema> TO <role>;
     GRANT SELECT ON TABLE
       <storage_schema>._graph,
       <storage_schema>.nodes,
       <storage_schema>.edges,
       <storage_schema>._adj_base,
       <storage_schema>._adj_delta
     TO <role>;
     ```
4. **Ledger Finalization**: Marks `pgt_meta.migration_job.state = 'PUBLISHED'`. Because PostgreSQL DDL (`ALTER SCHEMA`, `GRANT`, catalog updates) is transactional, concurrent readers either see the old graph or the fully verified, compacted new graph with zero downtime.

---

## 6. Resumability, Crash Recovery & Ledger State Machine

All migration state is persisted inside the target PostgreSQL database under the dedicated `pgt_meta` schema (`internal/ledger/ledger.go`), eliminating external state files or coordinator servers.

### `pgt_meta` Ledger Schema

| Table | Primary Key | Key Columns & Purpose |
| :--- | :--- | :--- |
| **`pgt_meta.migration_job`** | `job_id UUID` | Tracks `plan_hash`, `numeric_rule_version`, `source_kind`, `source_fingerprint`, `target_graph`, `shadow_graph`, `storage_schema`, `state`, fencing `epoch`, `last_node_batch`, `last_node_cursor`, `last_edge_batch`, `last_edge_cursor`, `verified_epoch`, `verification_status`, `verification_report` (`JSONB`), and `error_message`. |
| **`pgt_meta.batch_log`** | `(job_id, phase, batch_seq)` | Records every committed node (`phase = 'NODES'`) or edge (`phase = 'EDGES'`) batch along with its `row_count`, `byte_count`, 32-byte `payload_sha256` (`BYTEA`), and durable source `cursor_token` (`JSONB`). |
| **`pgt_meta.id_map`** | `(job_id, kind, scope, src_key)` | Bijective mapping between canonical source keys (`src_key BYTEA`) and allocated 64-bit `pggql` `dst_id BIGINT` (`UNIQUE (job_id, kind, dst_id)`). |

### Single-Transaction Atomic Batch Commit

Every node batch and edge batch commits inside **one PostgreSQL transaction**:

1. **Idempotency Check (`CheckBatchInTx`)**: Queries `pgt_meta.batch_log` for `(job_id, phase, batch_seq)`.
   - If the batch already exists with an identical `payload_sha256`, the transaction immediately commits as a **no-op** (protecting against duplicate replay when a network failure dropped the commit acknowledgment).
   - If the batch exists with a *different* `payload_sha256`, the runner aborts with `ERR_BATCH_DIGEST_MISMATCH`.
2. **Staging & Native Packing**: Streams rows via `pgx.CopyFrom` into `TEMP` staging tables (`_pgt_stage_nodes` / `_pgt_stage_edges`), reserves contiguous `graphid` ranges in `<storage_schema>._ids`, inserts packed `native-typed-v3` rows into `<storage_schema>.nodes` or `<storage_schema>.edges`, and records the bijection in `pgt_meta.id_map`.
3. **Cursor & Ledger Advancement (`RecordBatchInTx`)**: Inserts the batch record into `pgt_meta.batch_log` and updates `last_node_batch` / `last_node_cursor` (or `last_edge_batch` / `last_edge_cursor`) in `pgt_meta.migration_job`.

### Inspecting Status & Resuming After a Crash

If a migration is interrupted (for example, by a container restart, network timeout, or `--fail-after-batches`), inspect its state with `status`:

```bash
pggql-tools status \
  --target-dsn "postgres://postgres@localhost:5432/graphdb?sslmode=disable" \
  --job "job-prod-01"
```

Example output:

```json
{
  "jobId": "6c84fb90-12c4-51e1-840d-7b25c5ee775a",
  "planHash": "8f4b2e9c7a1d6034e5b8c2a190f3d7e6c4b2a8f109e3d5c7b9a1f2e4d6c8b0a2",
  "numericRuleVersion": "rc3-numeric-v1",
  "sourceKind": "postgres",
  "targetGraph": "commerce",
  "shadowGraph": "commerce__mig_202604",
  "storageSchema": "gql_commerce__mig_202604",
  "state": "STAGE_EDGES",
  "epoch": 1,
  "lastNodeBatch": 25,
  "lastNodeCursor": "{\"mappingIndex\":0,\"lastKeys\":[\"cust-125000\"]}",
  "lastEdgeBatch": 40,
  "lastEdgeCursor": "{\"mappingIndex\":0,\"lastKeys\":[\"ord-200000\"]}",
  "verifiedEpoch": 0,
  "verificationStatus": "PENDING"
}
```

Resume from the exact persisted cursor:

```bash
pggql-tools resume --spec job.yaml --job "job-prod-01"
```

On `resume`:
- `pgt_meta.migration_job.epoch` is incremented (`epoch = epoch + 1`) to fence any zombie worker processes.
- Because `state` is `STAGE_EDGES`, the node phase (`STAGE_NODES` / `FINALIZE_NODES`) is skipped entirely.
- The edge iterator opens at `lastEdgeCursor` (`{"mappingIndex":0,"lastKeys":["ord-200000"]}`) and continues from `batch_seq = 41`.
- If a crash occurred after `VERIFIED` but before `PUBLISHED`, `resume` transitions the job back to `FINALIZE_GRAPH` so compaction and verification are re-validated under the new `epoch`.

---

## 7. 3-Tier Equivalence Verification (`verify`)

Before a shadow graph can be published, `pggql-tools verify` proves mathematical equivalence (`spec/MIG-04-equivalence.md`) between the source connector and the target `pggql` `native-typed-v3` storage tables:

| Tier | Flag | What Is Verified |
| :---: | :--- | :--- |
| **Tier 1** | `--tier 1` | **Structural & Cardinality Invariants**: Total node count $\|V_S\| = \|V_T\|$, total edge count $\|E_S\| = \|E_T\|$, per-label node multiset counts, per-label edge counts, `pgt_meta.id_map` bijection cardinality, `_adj_delta = 0`, and **out-degree / in-degree distribution histograms**. |
| **Tier 2** | `--tier 2` | **Full Property & Endpoint Multiset Digest**: Includes Tier 1 plus streaming order-independent XOR + modular sum (`mod 2^256`) of per-element SHA-256 records across **all** nodes and edges. Target properties are unpacked directly from `gql.unpack_property_map` using wire-tag dispatch (`get_byte(gql.property_scalar_send(u.val), 0)`) and edge `src`/`dst` `graphid` values are reverse-mapped through `pgt_meta.id_map` back to canonical source keys. |
| **Tier 3** | `--tier 3` *(Default)* | **Boundary Sentinels & Topological Edge Cases**: Includes Tier 1 + Tier 2 plus explicit verification of self-loop counts (`src == dst`), parallel edge group counts (`(src, dst, label, directed)` with multiplicity $> 1$), and boundary property sentinels (`INT32_MIN = -2147483648` promoted to `0x15` `DECIMAL(scale=0)`, `-0.0` vs `+0.0` IEEE-754 sign bit, embedded `U+0000` NUL strings, and trailing-zero `DECIMAL` scale). |

---

## 8. Troubleshooting & Performance Tuning Guide

### Performance Tuning Guide

#### 1. Tuning `batchRows` (`batch_size`) and `batchBytes`

- **Small Property Payloads (CSV / Relational Rows < 512 B)**: Increase `limits.batchRows` to `20000`–`50000` and `limits.batchBytes` to `67108864` (`64 MiB`). Larger batches amortize per-batch `COPY` and `gql.pack_property_map` SQL overhead.
- **Large Property Maps / Document Graphs (Cosmos DB / Wide Neo4j Nodes)**: Keep `limits.batchRows` between `2000` and `10000` with `limits.batchBytes: 33554432` (`32 MiB`) so individual transactions stay well below PostgreSQL memory limits.

#### 2. Pipeline Concurrency (`workers`)

- `internal/pipeline/pipeline.go` uses a double-buffered streaming pipeline (`chan model.Batch` of capacity `2`) that overlaps source pagination/parsing on one goroutine with PostgreSQL `COPY` + `pack_property_map` ingestion on the writer goroutine.
- Because `pgt_meta.migration_job` enforces deterministic sequential batch numbers (`batch_seq = 1, 2, ...`) and contiguous `_ids` block reservation, keeping a single transactional writer stream per shadow graph eliminates lock contention on `<storage_schema>._ids` and `<storage_schema>._adj_delta`. To migrate multiple independent graphs in parallel, run concurrent `pggql-tools` processes targeting distinct `job_id`s and `targetGraph`s.

#### 3. Target PostgreSQL 18 / 19 Server Parameters (`postgresql.conf`)

For high-throughput bulk migrations (10M+ nodes/edges), tune the following PostgreSQL parameters on the target server:

| PostgreSQL Parameter | Recommended Value | Rationale |
| :--- | :--- | :--- |
| **`wal_level`** | `replica` *(or `minimal`)* | **Mandatory**: Must **not** be `logical` (`pggql` custom Table AM restriction). |
| **`max_wal_size`** | `16GB` – `32GB` | Prevents frequent checkpoint stalls during bulk `COPY`, `gql.pack_property_map`, and `gql.compact()` passes. |
| **`checkpoint_timeout`** | `15min` – `30min` | Reduces checkpoint write amplification during sustained `STAGE_NODES` and `STAGE_EDGES` phases. |
| **`maintenance_work_mem`** | `2GB` – `4GB` | Accelerates B-Tree index builds and `pgt_meta.id_map` / `<storage_schema>._adj_base` maintenance. |
| **`work_mem`** | `128MB` – `256MB` | Ensures hash joins and `ARRAY_AGG` grouping inside `CommitNodeBatch` (`gql.pack_property_map`) and `CommitEdgeBatch` (`pgt_meta.id_map` endpoint resolution) execute entirely in memory without spilling to disk. |
| **`shared_buffers`** | `25%` – `40%` of RAM | Keeps `pgt_meta.id_map` index pages hot in buffer cache during `STAGE_EDGES` endpoint lookup and `verify`. |

### Troubleshooting Common Issues

| Error Code / Symptom | Root Cause | Resolution |
| :--- | :--- | :--- |
| **`ERR_PREFLIGHT_WAL_LEVEL_LOGICAL`** | Target PostgreSQL has `wal_level = logical`. | Set `ALTER SYSTEM SET wal_level = 'replica';` and restart PostgreSQL. `pggql` custom Table Access Methods (`gql_node` / `gql_edge`) require `replica` or `minimal`. |
| **`ERR_PREFLIGHT_EXTENSION`** | `pg_gql` is not installed in the target database. | Connect to the target database and run `CREATE EXTENSION pg_gql;`. |
| **`ERR_DANGLE_EDGE`** (`edge references unmapped src/dst node key`) | An edge record in `STAGE_EDGES` references a source or destination vertex key that was not loaded during `STAGE_NODES`, or `srcScope`/`dstScope` in `job.yaml` does not match the node mapping's `scope`. | Verify that `srcScope` and `dstScope` in `edges` match the exact `scope` string defined in `nodes`, and ensure all referenced endpoint vertices exist in the source dataset. |
| **`ERR_LABEL_BOUNDS`** | A vertex has `0` labels, `> 16` labels (`MaxNodeLabels = 16`), or duplicate labels when `mapping.deduplicateLabels` is `false`. | Set `mapping.deduplicateLabels: true` in `job.yaml` to automatically deduplicate and sort labels, and ensure every vertex mapping supplies at least 1 and at most 16 labels. |
| **`ERR_UNSUPPORTED_NESTED`** | A source property contains a nested JSON object or array while `mapping.jsonPolicy` is `"error"`. | Set `mapping.jsonPolicy: "stringify"` in `job.yaml` to serialize nested objects/arrays into canonical JSON strings (`GQL_PROPERTY_STRING`), or flatten nested fields using RFC 6901 JSON Pointers (`cosmos` connector). |
| **`ERR_UNCOMPACTED_DELTA`** | `verify` or `publish` found remaining rows in `<storage_schema>._adj_delta`. | Run `pggql-tools resume --spec job.yaml --job <job_id>` to re-run `FinalizeGraph` (`SELECT gql.compact(<storage_schema>, 4096)` until `0` rows remain), then re-run `verify`. |
| **`ERR_PUBLISH_NOT_VERIFIED`** | `publish` was called before `verify` completed with `PASS` for the current `epoch` (e.g., after a `resume` incremented `epoch`). | Run `pggql-tools verify --spec job.yaml --job <job_id> --tier 3` first, then run `pggql-tools publish`. |
| **`plan_hash mismatch`** on `resume` | `job.yaml` was modified between `load` and `resume`. | Restore the original `job.yaml` matching `pgt_meta.migration_job.plan_hash`, or start a fresh migration with a new `--job <new_job_id>`. |
