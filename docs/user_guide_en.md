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
| 2. Load | `pggql-tools load` | `PLANNED` → `FINALIZE_GRAPH` | Load nodes and edges in batches, then compact the private graph. |
| 3. `status` | — | Read the job state, committed batch numbers and cursors. |
| 4. `resume` | — | After interruption, use the original plan, job ID and frozen source. |
| **5. Verify** | `pggql-tools verify` | `FINALIZE_GRAPH` → `VERIFIED` | Executes the 3-tier mathematical equivalence check (`MIG-04`) comparing the source connector stream against the unpacked `pggql` `native-typed-v3` target tables and records the verification digest for the current `epoch`. |
| 6. `publish` | `VERIFIED` → `PUBLISHED` | Publish under an unused graph name after checking the latest verification. |

---

## 2. CLI Reference & Deterministic Exit Codes

### Subcommands

```bash
# 1. Generate a deterministic migration plan and preflight report
pggql-tools plan --config job.yaml --out plan.json

# 2. Execute bulk graph load into the shadow graph
pggql-tools load --plan plan.json --job job-prod-01

# 3. Inspect live or post-crash job progress from pgt_meta.migration_job
pggql-tools status --plan plan.json --job job-prod-01

# 4. Resume an interrupted or crashed migration job from its last durable cursor
# pggql-tools resume --plan plan.json --job job-prod-01

# 5. Run Tier 1, Tier 2, and Tier 3 equivalence verification
pggql-tools verify --plan plan.json --job job-prod-01 --report verify.json

# 6. Publish after verify succeeds. Optionally add --grant-read-role gql_reader.
pggql-tools publish --plan plan.json --job job-prod-01

# Print build version
pggql-tools version
```

### Deterministic Exit Codes

`pggql-tools` returns strict, automation-friendly exit codes (`internal/report/report.go`) so CI/CD pipelines and Kubernetes Jobs can distinguish configuration errors from transient resumable stops and verification failures:

| Exit Code | Constant | Meaning | Typical Cause & Action |
| :---: | :--- | :--- | :--- |
| **`0`** | `ExitOK` | Success | Command completed normally (`plan`, `load`, `status`, `resume`, `verify` with `PASS`, `publish`). |
| **`2`** | `ExitInvalidInput` | Invalid Input / Preflight Failure | Missing CLI flags, malformed `job.yaml`, `plan_hash` mismatch on `resume`, missing `pg_gql` extension, `wal_level = logical`, or unsupported property values (`NaN`, `±Infinity`, nested maps, >16 labels). Fix configuration or target PostgreSQL settings. |
| `3` | `ExitResumableStop` | `status` → `resume` | Busy job, cancellation or retryable connection failure. Check status first. |
| **`4`** | `ExitVerifyFailed` | Verification Mismatch | `pggql-tools verify` detected a Tier 1 cardinality/degree mismatch, Tier 2 SHA-256 multiset digest mismatch, or Tier 3 boundary/self-loop/parallel-edge discrepancy. Do **not** publish; inspect `verify.json`. |
| `5` | `ExitVerifyIncomplete` | `verify` | Verification or report output failed. Resolve the error and verify again. |

---

## 3. Complete `job.yaml` Configuration Schema Reference

Use the exact field names shown below. Set the source and target connection strings in `PGGQL_SOURCE_DSN` and `PGGQL_TARGET_DSN` before running the commands. Keep the source fixed through verification.

### Canonical `job.yaml` Structure

```yaml
apiVersion: pggql.tools/v1alpha1

source:
  kind: postgres
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  dsnEnv: PGGQL_SOURCE_DSN
  postgres:
    nodes:
      - scope: customers
        query: SELECT customer_id, full_name FROM public.customers
        keyColumn: customer_id
        labels: [Customer]
        properties:
          name: full_name
    edges:
      - scope: referrals
        query: SELECT referral_id, customer_id, referrer_id FROM public.referrals
        keyColumn: referral_id
        label: REFERRED_BY
        fromScope: customers
        fromColumn: customer_id
        toScope: customers
        toColumn: referrer_id
        directed: true
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: commerce
mapping:
  labels: deduplicate
  unsupported: fail
limits:
  batchRows: 4096
  batchBytes: 8388608
  memoryBytes: 268435456
```

### Conceptual & Runtime Field Reference

Use `--job` to give the migration a stable name. Reuse it on every command. A non-UUID name is deterministically converted to a UUID.
| Field | Required or default | Purpose |
|---|---|---|
| `apiVersion` | `pggql.tools/v1alpha1` | Required schema version |
| `source.kind` | — | Required. csv, postgres, age, neo4j or cosmos |
| `source.dataset`, `source.snapshot` | — | Required identifiers for the frozen source |
| `target.dsnEnv` | — | Required environment variable name |
| `target.graph` | — | Required new graph name |
| `target.mode` | `create` | Only create is supported |
| `target.storage` | `native-typed-v3` | Required storage format |
| `mapping.labels` | `preserve` | Use `deduplicate` to combine duplicates |
| `mapping.unsupported` | `fail` | Unsupported types stop the job |
| `limits.batchRows` | 4096 | Batch row limit |
| `limits.batchBytes` | 8388608 | Batch byte budget |
| `limits.memoryBytes` | 268435456 | At least batchBytes |
| `limits.workers` | 0 | Automatic sizing |


>For connector-specific `source.<kind>` options (`csv`, `postgres`, `age`, `neo4j`, `cosmos`), see the **[Source Connector Reference](connectors_en.md)**.

---

## 4. Walkthrough of `plan.json` & Target Preflight Checks

Running `pggql-tools plan --config job.yaml --out plan.json` validates both the source dataset and the target PostgreSQL instance without mutating any graph data.

### Inspect the generated plan

```bash
jq '{apiVersion, planHash, numericRuleVersion, sourceFingerprint, estimatedNodes, estimatedEdges, supportsResume, targetPreflight, target: .config.target}' plan.json
```

### Field-by-Field Breakdown of `plan.json`

- `planHash` covers the configuration, source fingerprint and numeric rule version.
- **`numericRuleVersion`**: Always `"rc3-numeric-v1"`, pinning the `MIG-01` numeric boundary and scale-preservation contract (`INT32_MIN = -2147483648` promotion to `GQL_PROPERTY_EXACT` `0x15` and trailing-zero scale preservation).
- **`sourceFingerprint`**: Deterministic descriptor returned by `source.Inspect(ctx)` identifying the source database/container/files.
- **`estimatedNodes` / `estimatedEdges`**: Pre-migration cardinality estimates collected by `source.Inspect(ctx)`.
- **`supportsResume`**: Indicates whether the source connector supports deterministic cursor-based resumption (`true` for all 5 built-in connectors).

### Target Preflight Checks (`PreflightCheck`)

Preflight reads the PostgreSQL version and checks UTF-8, WAL compatibility, `pg_gql` and numeric packing. The private graph must use `native-typed-v3`. Its storage version is checked when it is created.

---

## 5. Shadow Graph Isolation & Zero-Downtime Atomic Publication

### `pgt_mig_<uuid>`

Writing millions of vertices and edges directly into an active production graph would expose partially loaded subgraphs, uncompacted `_adj_delta` rows, or missing edge endpoints to concurrent `gql.query(...)` readers.

`pggql-tools` prevents partial visibility through **Shadow Graph Isolation**:

1. The loader creates a private graph named `pgt_mig_` followed by the job UUID without hyphens.
2. It checks the storage schema and revokes public access.
3. Load and compact the graph before publication. Choose a new graph name for this migration.

### Zero-Downtime Atomic Publication (`pggql-tools publish`)

After `verify` succeeds, publish with the same plan and job ID. Omit the last option unless you have created the reader role.

```bash
pggql-tools publish \
  --plan plan.json \
  --job "job-prod-01" \
  --grant-read-role "gql_reader"
```

Inside the publication transaction (`internal/target/pggql/writer.go`):

1. Check graph ownership and the latest verification.
2. Rename the private schema to the unused target name. Existing graphs cannot be replaced.
3. Grant the requested role read access when `--grant-read-role` is supplied.
4. Commit the schema change, grants and `PUBLISHED` state together.

---

## 6. Resumability, Crash Recovery & Ledger State Machine

All migration state is persisted inside the target PostgreSQL database under the dedicated `pgt_meta` schema (`internal/ledger/ledger.go`), eliminating external state files or coordinator servers.

### `pgt_meta` Ledger Schema

| Table | Primary Key | Key Columns & Purpose |
| :--- | :--- | :--- |
| `pgt_meta.migration_job` | `job_id` | Plan digest, state and durable cursors |
| `pgt_meta.batch_log` | `job_id, phase, batch_seq` | `cursor_lo`, `cursor_hi`, `row_count`, `payload_sha256`, `committed_at` |
| `pgt_meta.id_map` | `job_id, src_namespace, src_key` | Node IDs |
| `pgt_meta.edge_map` | `job_id, src_key` | Edge IDs |

### Single-Transaction Atomic Batch Commit

Every node batch and edge batch commits inside **one PostgreSQL transaction**:

1. **Idempotency Check (`CheckBatchInTx`)**: Queries `pgt_meta.batch_log` for `(job_id, phase, batch_seq)`.
   - If the batch already exists with an identical `payload_sha256`, the transaction immediately commits as a **no-op** (protecting against duplicate replay when a network failure dropped the commit acknowledgment).
   - If the batch exists with a *different* `payload_sha256`, the runner aborts with `ERR_BATCH_DIGEST_MISMATCH`.
2. Stage the data, write graph records and record the corresponding node or edge ID mappings.
3. The writer records committed batches. The durable cursor advances only through contiguous completed batches.

### Inspecting Status & Resuming After a Crash

After interruption, check the state before resuming.

```bash
pggql-tools status \
  --plan plan.json \
  --job "job-prod-01"
```

Inspect `state`, `lastNodeBatch`, `lastEdgeBatch` and the corresponding cursors. To resume an interrupted load, run the following command.

```bash
pggql-tools resume --plan plan.json --job job-prod-01
```

Keep the original plan, source and target. Verify before publishing.

If PostgreSQL does not acknowledge a batch progress update within 60 seconds, the command stops with exit code `3`. The update may already have committed. Once connectivity is restored, check `status` and run `resume` with the same job ID.

---

## 7. 3-Tier Equivalence Verification (`verify`)

Inspect the three verification results in the JSON report emitted by `verify`.

| Tier | Report | What is verified |
| :---: | :--- | :--- |
| Tier 1 | `tier1` | Counts, mappings, labels, degrees and adjacency checks |
| Tier 2 | `tier2` | Source and target node and edge digests |
| Tier 3 | `tier3` | Graph queries including GQL node and edge counts |

---

## 8. Troubleshooting & Performance Tuning Guide

### Performance Tuning Guide

#### 1. Tuning `batchRows` (`batch_size`) and `batchBytes`

- **Small Property Payloads (CSV / Relational Rows < 512 B)**: Increase `limits.batchRows` to `20000`–`50000` and `limits.batchBytes` to `67108864` (`64 MiB`). Larger batches amortize per-batch `COPY` and `gql.pack_property_map` SQL overhead.
- **Large Property Maps / Document Graphs (Cosmos DB / Wide Neo4j Nodes)**: Keep `limits.batchRows` between `2000` and `10000` with `limits.batchBytes: 33554432` (`32 MiB`) so individual transactions stay well below PostgreSQL memory limits.

#### 2. Pipeline Concurrency (`workers`)

`PGGQL_WRITER_WORKERS` overrides `limits.workers`. Automatic sizing uses up to four workers. Explicit positive values are capped at 32.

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
| **`ERR_DANGLE_EDGE`** (`edge references unmapped src/dst node key`) | An edge record in `STAGE_EDGES` references a source or destination vertex key that was not loaded during `STAGE_NODES`, or `fromScope`/`toScope` in `job.yaml` does not match the node mapping's `scope`. | Verify that `fromScope` and `toScope` in `edges` match the exact `scope` string defined in `nodes`, and ensure all referenced endpoint vertices exist in the source dataset. |
| Labels | `mapping.labels` | Check label bounds. Set `deduplicate` to remove duplicates. |
| Properties | JSON | Project nested values into supported scalar properties. |
| Verification incomplete | `verify` | Resolve the reported issue, then repeat `verify`. |
| Publication blocked | `publish` | Require a successful verification for this graph and plan. |
| Plan mismatch | `resume` | Restore the original plan and source. |
