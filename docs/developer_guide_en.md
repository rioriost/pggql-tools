# pggql-tools Developer & Architecture Guide

**English** | [日本語](developer_guide_ja.md) | [README](../README.md)

This guide explains the internal architecture of **pggql-tools**, how `internal/target/pggql/writer.go` interacts with the `pggql` (`pg_gql`) `native-typed-v3` storage engine on PostgreSQL 18 and 19, how to implement a new `source.Reader` (`SourceReader`) connector, how to run local and Azure cloud E2E test suites, and how releases are packaged and published.

---

## Table of Contents

1. [Package-by-Package Architecture](#1-package-by-package-architecture)
2. [Target Writer Internals (`internal/target/pggql/writer.go`)](#2-target-writer-internals-internaltargetpggqlwritergo)
3. [How to Implement a New `source.SourceReader` Connector](#3-how-to-implement-a-new-sourcesourcereader-connector)
4. [Local E2E Testing (Apple Container `container` & Docker)](#4-local-e2e-testing-apple-container-container--docker)
5. [Cloud E2E Testing with Azure Cosmos DB (`infra/main.bicep`)](#5-cloud-e2e-testing-with-azure-cosmos-db-inframainbicep)
6. [Release & Multi-Platform Packaging Workflow](#6-release--multi-platform-packaging-workflow)

---

## 1. Package-by-Package Architecture

The repository follows a strict, modular Go layout under `cmd/pggql-tools` and `internal/`:

```text
pggql-tools/
├── cmd/pggql-tools/
│   └── main.go                       # CLI entrypoint (plan, load, resume, verify, publish, status, version)
├── internal/
│   ├── model/                        # Canonical data model, MIG-01 scalar values, MIG-02 key encoding & SHA-256 digests
│   ├── config/                       # JobSpec (pggql.tools/v1alpha1) YAML parser, validator & canonical planHash
│   ├── source/                       # SourceReader / NodeIterator / EdgeIterator interfaces & cursor helpers
│   │   ├── factory/                  # Connector registry dispatching csv, postgres, age, neo4j, cosmos
│   │   ├── csv/                      # Local UTF-8 CSV streaming connector
│   │   ├── postgres/                 # PostgreSQL REPEATABLE READ keyset connector
│   │   ├── age/                      # Apache AGE ag_catalog & backing table connector
│   │   ├── neo4j/                    # Neo4j 5 Bolt v5 connector
│   │   └── cosmos/                   # Azure Cosmos DB NoSQL (JSON Pointer) & Gremlin dual-mode connector
│   ├── ledger/                       # pgt_meta schema (migration_job, batch_log, id_map) & crash-recovery state machine
│   ├── target/pggql/                 # Target pggql native-typed-v3 writer, preflight, staging, compaction & publication
│   ├── pipeline/                     # Double-buffered streaming batch builder (StreamNodes / StreamEdges)
│   ├── verify/                       # MIG-04 3-tier equivalence verifier & wire-tag scalar unpacker
│   ├── plan/                         # Read-only migration planner combining source.Inspect + target.PreflightCheck
│   ├── job/                          # Lifecycle orchestrator (RunLoad, RunResume, Status)
│   └── report/                       # Structured JSON reporting & deterministic CLI exit codes (0, 2, 3, 4, 5)
├── spec/                             # Normative architectural specifications (MIG-01 .. MIG-04)
├── formal/                           # Lean 4 theorems (Migration.lean) & TLA+ crash-recovery model (tla/Recovery.tla)
└── infra/                            # Azure Bicep IaC for Cosmos DB + Network Security Perimeter + Entra ID RBAC
```

### Detailed Package Responsibilities

| Package | Key Types & Functions | Architectural Responsibility |
| :--- | :--- | :--- |
| **`internal/model`** | `Key`, `Value`, `DecimalValue`, `NodeRecord`, `EdgeRecord`, `Batch`, `MultisetDigest` | Defines the canonical in-memory graph representation. Implements self-delimiting binary key encoding (`Key.CanonicalBytes()`), `INT32_MIN` (`-2147483648`) boundary promotion (`WriteCanonicalDigest`), `ParseDecimal` scale preservation, and order-independent 256-bit multiset accumulators (`XOR` + modular `ADD mod 2^256`). |
| **`internal/config`** | `JobSpec`, `LoadSpec`, `Validate`, `PlanHash` | Parses `job.yaml`, applies defaults (`batchRows: 5000`, `batchBytes: 16 MiB`, `apiVersion: pggql.tools/v1alpha1`), redacts credentials (`sanitizedCopy`), and computes the deterministic SHA-256 `planHash`. |
| **`internal/source`** | `Reader` (`SourceReader`), `NodeIterator`, `EdgeIterator`, `Metadata` | Defines the contract between data sources and the streaming pipeline. Includes `internal/source/factory` to instantiate the concrete connector from `spec.Source.Kind`. |
| **`internal/ledger`** | `Store`, `JobRecord`, `EnsureSchema`, `InitOrLoadJob`, `IncrementEpoch`, `CheckBatchInTx`, `RecordBatchInTx`, `RecordVerification` | Manages the durable PostgreSQL migration ledger in `pgt_meta` (`pgt_meta.migration_job`, `pgt_meta.batch_log`, `pgt_meta.id_map`). Enforces fencing `epoch` increments and idempotent batch commits. |
| **`internal/target/pggql`** | `Writer`, `PreflightCheck`, `EnsureShadowGraph`, `CommitNodeBatch`, `CommitEdgeBatch`, `FinalizeGraph`, `PublishGraph`, `GrantReadPrivileges` | Bridges `pggql-tools` to `pg_gql` on PostgreSQL 18/19. Executes preflight checks, bulk `COPY` staging, `gql.pack_property_scalar` / `gql.pack_property_map` encoding, `_ids` block allocation, `gql.compact()` convergence, and atomic schema publication. |
| **`internal/pipeline`** | `StreamNodes`, `StreamEdges`, `BatchSink` | Reads records from `NodeIterator` / `EdgeIterator`, enforces `batchRows` (`5000`) and `batchBytes` (`16 MiB`) thresholds, computes batch SHA-256 digests, and feeds a double-buffered channel (`capacity = 2`) into `Writer`. |
| **`internal/verify`** | `Run`, `Report`, `Tier1Metrics`, `Tier2Metrics`, `Tier3Metrics` | Implements `MIG-04` 3-tier mathematical verification by streaming the source connector and comparing against unpacked `native-typed-v3` target tables (`gql.unpack_property_map` with wire-tag dispatch). |
| **`internal/plan`** | `Build`, `PlanReport` | Executes `source.Inspect(ctx)` and `writer.PreflightCheck(ctx)` without mutating target state, producing `plan.json`. |
| **`internal/job`** | `RunLoad`, `RunResume`, `Status`, `RunOptions` | Coordinates state transitions across `ledger.Store`, `pipeline`, and `pggql.Writer`, including `--fail-after-batches` fault-injection hooks for crash-recovery testing. |
| **`internal/report`** | `WriteJSON`, `CodedError`, `ExitCodeForError` | Maps domain errors (`ERR_*`) to deterministic process exit codes (`0`, `2`, `3`, `4`, `5`) and serializes JSON reports. |

---

## 2. Target Writer Internals (`internal/target/pggql/writer.go`)

Understanding how `internal/target/pggql/writer.go` interacts with `pggql` (`pg_gql`) is essential when modifying target ingestion or supporting new `pggql` storage features.

### 2.1 Catalog Discovery (`gql.graphs` & Physical Storage Schema)

When `SELECT gql.create_graph(<graph_name>)` is executed in `pggql`, the extension registers the graph in `gql.graphs` (the primary graph catalog; conceptual architectures also refer to `gql.graph_catalog`, `gql.label_catalog`, and `gql.property_catalog`) and provisions a physical storage schema containing:

- `<storage_schema>._graph`: Graph metadata (`graph_name`, storage format version).
- `<storage_schema>._ids`: Sequence counter table (`kind TEXT PRIMARY KEY, next_id BIGINT`) tracking the next available `graphid` for `'node'` and `'edge'`.
- `<storage_schema>.nodes`: Custom Table Access Method (`USING gql_node`) storing `(id graphid, labels text[], properties gql.property_map)`.
- `<storage_schema>.edges`: Custom Table Access Method (`USING gql_edge`) storing `(id graphid, src graphid, dst graphid, label text, directed boolean, properties gql.property_map)` with an `AFTER INSERT` trigger (`gql._record_adjacency()`) that logs adjacency updates into `_adj_delta`.
- `<storage_schema>._adj_delta`: Mutable adjacency delta buffer populated during edge inserts.
- `<storage_schema>._adj_base`: Compressed CSR-like adjacency chunks (`chunk-v2`) populated by `SELECT gql.compact(<storage_schema>, 4096)`.

`ResolveStorageSchema` always queries `gql.graphs` dynamically:

```sql
SELECT storage_schema::text
FROM gql.graphs
WHERE graph_name = $1;
```

### 2.2 Staging Tables, Key Maps & `gql.pack_property_scalar`

To achieve maximum bulk ingestion throughput without row-by-row SQL round trips, `CommitNodeBatch` and `CommitEdgeBatch` use PostgreSQL `COPY` (`pgx.CopyFrom`) into transaction-scoped staging tables (`ON COMMIT DROP`) and join against the persistent key bijection table `pgt_meta.id_map` (which unifies node key mapping `kind = 'N'` / conceptual `pgt_meta.key_map_node` and edge key mapping `kind = 'E'` / conceptual `pgt_meta.key_map_edge`).

#### Node Batch Ingestion Flow (`CommitNodeBatch`)

Inside a single `pgx.Tx` transaction:

1. **Idempotency Guard**: `ledger.CheckBatchInTx` checks `pgt_meta.batch_log` for `(job_id, 'NODES', batch.Seq)`.
2. **Staging via `COPY`**:
   - Creates `_pgt_stage_nodes (ord INT PRIMARY KEY, scope TEXT, src_key BYTEA, labels TEXT[])` and `_pgt_stage_node_props (ord INT, prop_key TEXT, val_kind SMALLINT, bool_val BOOLEAN, int_val BIGINT, float_val DOUBLE PRECISION, str_val TEXT, num_val TEXT)` (corresponding to conceptual `pgt_meta.stg_nodes_*` staging relations).
   - Streams all node headers and flattened property rows via `tx.CopyFrom`.
3. **Contiguous `graphid` Block Reservation in `_ids`**:
   - Locks `<storage_schema>._ids` (`WHERE kind = 'node' FOR UPDATE`), reads `startID = next_id`, and advances `next_id = startID + len(batch.Nodes)` in a single `UPDATE`.
   - Materializes `_pgt_alloc_nodes (ord, scope, src_key, labels, dst_id)` where `dst_id = ($1::bigint + s.ord)::graphid`.
4. **Vectorized Property Map Packing (`gql.pack_property_scalar` & `gql.pack_property_map`)**:
   - Packs each property value into a `gql.property_scalar` according to `val_kind` (`1=Bool`, `2=Int64`, `3=Float64`, `4=String`, `5=Decimal`), aggregates arrays per vertex, and inserts into `<storage_schema>.nodes`:
     ```sql
     INSERT INTO <storage_schema>.nodes (id, labels, properties)
     SELECT
       a.dst_id,
       a.labels,
       COALESCE(p.props, gql.pack_property_map(ARRAY[]::text[], ARRAY[]::gql.property_scalar[]))
     FROM _pgt_alloc_nodes a
     LEFT JOIN (
       SELECT
         ord,
         gql.pack_property_map(
           ARRAY_AGG(prop_key ORDER BY prop_key),
           ARRAY_AGG(
             CASE val_kind
               WHEN 1 THEN gql.pack_property_scalar(bool_val)
               WHEN 2 THEN gql.pack_property_scalar(int_val)
               WHEN 3 THEN gql.pack_property_scalar(float_val)
               WHEN 4 THEN gql.pack_property_scalar(str_val)
               WHEN 5 THEN gql.pack_property_scalar(num_val::numeric)
             END
             ORDER BY prop_key
           )
         ) AS props
       FROM _pgt_stage_node_props
       GROUP BY ord
     ) p ON p.ord = a.ord
     ORDER BY a.ord;
     ```
5. **Bijection & Ledger Commit**:
   - Inserts `(job_id, 'N', scope, src_key, dst_id::bigint, batch_seq)` into `pgt_meta.id_map`.
   - Calls `ledger.RecordBatchInTx` to update `pgt_meta.batch_log` and `pgt_meta.migration_job`.

#### Edge Batch Ingestion Flow (`CommitEdgeBatch`)

1. **Staging via `COPY`**:
   - Populates `_pgt_stage_edges` and `_pgt_stage_edge_props` (conceptual `pgt_meta.stg_edges_*`).
2. **Dangling Endpoint Verification (`ERR_DANGLE_EDGE`)**:
   - Verifies that every staged edge's `(src_scope, src_key)` and `(dst_scope, dst_key)` exist in `pgt_meta.id_map` (`WHERE kind = 'N'`). If any endpoint is missing, the transaction aborts with `ERR_DANGLE_EDGE`.
3. **Contiguous Edge `graphid` Reservation & Insertion**:
   - Reserves `len(batch.Edges)` IDs in `<storage_schema>._ids` (`WHERE kind = 'edge' FOR UPDATE`).
   - Joins `_pgt_alloc_edges` with `pgt_meta.id_map` twice (`m_src` and `m_dst`) to resolve 64-bit `src` and `dst` `graphid`s, packs edge properties via `gql.pack_property_map`, and inserts into `<storage_schema>.edges`.
   - Inserting into `<storage_schema>.edges` automatically fires `pggql`'s `gql._record_adjacency()` trigger, appending delta entries to `<storage_schema>._adj_delta`.

### 2.3 Adjacency Compaction Loop (`FinalizeGraph` & `gql.compact`)

After all edge batches are committed (`state = 'FINALIZE_GRAPH'`), `FinalizeGraph` drains `<storage_schema>._adj_delta` into compressed `<storage_schema>._adj_base` chunks by calling `gql.compact` in bounded steps of `4096`:

```sql
SELECT gql.compact($1::regnamespace, 4096);
```

- `FinalizeGraph` loops until `gql.compact` returns `0` AND `SELECT COUNT(*) FROM <storage_schema>._adj_delta` equals `0`.
- It then runs `ANALYZE <storage_schema>.nodes`, `ANALYZE <storage_schema>.edges`, `ANALYZE <storage_schema>._adj_base`, and `ANALYZE <storage_schema>._adj_delta` so the `pggql` cost-based query planner has accurate cardinality statistics immediately upon publication.

---

## 3. How to Implement a New `source.SourceReader` Connector

Adding a new graph or relational source connector requires implementing three interfaces from `internal/source/source.go` and registering the connector in two files.

### Step 1: Implement `source.Reader`, `source.NodeIterator`, and `source.EdgeIterator`

Create a new package `internal/source/<myconnector>/reader.go`:

```go
package myconnector

import (
	"context"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/model"
	"github.com/rioriost/pggql-tools/internal/source"
)

type Reader struct {
	cfg     config.MyConnectorSourceConfig
	mapping config.MappingConfig
}

func New(cfg config.MyConnectorSourceConfig, mapping config.MappingConfig) (*Reader, error) {
	return &Reader{cfg: cfg, mapping: mapping}, nil
}

// 1. Inspect returns deterministic source metadata for `pggql-tools plan`.
func (r *Reader) Inspect(ctx context.Context) (source.Metadata, error) {
	return source.Metadata{
		SourceFingerprint: "myconnector:endpoint/db",
		EstimatedNodes:    1000,
		EstimatedEdges:    5000,
		SupportsResume:    true,
	}, nil
}

// 2. OpenNodes opens a forward-only iterator positioned strictly AFTER `cursor`.
func (r *Reader) OpenNodes(ctx context.Context, cursor string) (source.NodeIterator, error) {
	// Parse `cursor` JSON if non-empty and seek past the last committed record.
	return &nodeIter{}, nil
}

// 3. OpenEdges opens a forward-only iterator positioned strictly AFTER `cursor`.
func (r *Reader) OpenEdges(ctx context.Context, cursor string) (source.EdgeIterator, error) {
	return &edgeIter{}, nil
}

func (r *Reader) Close() error { return nil }
```

### Step 2: Enforce Connector Invariants in `NodeIterator` & `EdgeIterator`

Every connector implementation must uphold four invariants:

1. **Deterministic Ordering & Strict Post-Cursor Resumption**:
   - `Cursor()` must return a valid JSON string representing the exact position of the most recently returned record.
   - Passing that JSON string back to `OpenNodes(ctx, cursor)` / `OpenEdges(ctx, cursor)` must start at the **next** record without duplicating or skipping records.
2. **Canonical Keys (`model.Key`)**:
   - Construct keys via `model.NewInt64Key`, `model.NewUTF8Key`, `model.NewBytesKey`, or `model.NewCompositeKey`.
   - Ensure edge `SrcKey` and `DstKey` use the exact same `Scope` and `KeyType` as the corresponding `NodeRecord.Key`.
3. **Label Normalization (`model.NormalizeNodeLabels`)**:
   - Always normalize vertex labels via `model.NormalizeNodeLabels(rawLabels, r.mapping.DeduplicateLabels)` so labels are lexicographically sorted and bounded to `1..16`.
4. **Canonical Values (`model.Value`)**:
   - Construct property values using `model.BoolValue`, `model.Int64Value`, `model.Float64Value` (which rejects `NaN`/`±Inf`), `model.StringValue` (which validates UTF-8), and `model.DecimalValueFromString` (which preserves scale).

### Step 3: Register in `internal/config/config.go` and `internal/source/factory/factory.go`

1. Add `KindMyConnector = "myconnector"` and `MyConnectorSourceConfig` to `internal/config/config.go`, and add validation rules in `JobSpec.Validate()`.
2. Add a `case config.KindMyConnector:` branch in `internal/source/factory/factory.go` (`Open`).

---

## 4. Local E2E Testing (Apple Container `container` & Docker)

`pggql-tools` supports running full E2E migration, crash-recovery, and 3-tier verification tests locally using either **Apple Container (`container`)** on macOS (Apple Silicon) or **Docker (`docker`)**.

### Container Images Used in Local E2E Suites

| Role | Container Image | Default Port | Notes |
| :--- | :--- | :---: | :--- |
| **Target PostgreSQL 18 + `pg_gql`** | `rioriost/pggql:pg18` | `55432` | Primary target database (`wal_level=replica`, `pg_gql` pre-installed). |
| **Target PostgreSQL 19 + `pg_gql`** | `rioriost/pggql:pg19` | `55433` | PostgreSQL 19 compatibility target. |
| **Source Apache AGE + PostgreSQL Relational** | `apache/age:latest` | `55434` | Used for both `kind: age` (`ag_catalog`) and `kind: postgres` relational source tests. |
| **Source Neo4j 5** | `neo4j:5-community` | `57687` (Bolt) | Used for `kind: neo4j` Bolt v5 extraction tests. |

### Running Unit & Formal Verification Checks

```bash
# Run all Go unit tests, Build tags, and Lean 4 formal proofs
make check

# Run Go unit tests only
make test

# Run Lean 4 formal proof check (formal/Migration.lean)
make formal
```

### Starting Local Containers with Apple Container (`container`) or Docker

Using **Apple Container (`container`)** on macOS:

```bash
# 1. Start Target pggql on PostgreSQL 18
container run -d --name pgt-target-pg18 \
  -e POSTGRES_PASSWORD=postgres \
  -p 55432:5432 \
  rioriost/pggql:pg18 \
  postgres -c wal_level=replica -c max_wal_size=4GB

# 2. Start Target pggql on PostgreSQL 19
container run -d --name pgt-target-pg19 \
  -e POSTGRES_PASSWORD=postgres \
  -p 55433:5432 \
  rioriost/pggql:pg19 \
  postgres -c wal_level=replica -c max_wal_size=4GB

# 3. Start Source Apache AGE container
container run -d --name pgt-source-age \
  -e POSTGRES_PASSWORD=postgres \
  -p 55434:5432 \
  apache/age:latest

# 4. Start Source Neo4j 5 Community container
container run -d --name pgt-source-neo4j \
  -e NEO4J_AUTH=neo4j/testpassword \
  -p 57687:7687 -p 57474:7474 \
  neo4j:5-community
```

*(If using Docker, replace `container run` with `docker run`.)*

### Executing an End-to-End Crash-Recovery & Verification Cycle

```bash
# Build the binary
make build

# 1. Plan
./bin/pggql-tools plan --spec job.yaml --out plan.json

# 2. Simulate a crash after 2 batches (--fail-after-batches 2 returns exit code 3)
./bin/pggql-tools load --spec job.yaml --job e2e-test-01 --fail-after-batches 2 || echo "Expected exit code: $?"

# 3. Inspect persisted cursor & state in pgt_meta.migration_job
./bin/pggql-tools status --target-dsn "postgres://postgres:postgres@localhost:55432/postgres?sslmode=disable" --job e2e-test-01

# 4. Resume remaining batches to completion
./bin/pggql-tools resume --spec job.yaml --job e2e-test-01

# 5. Run Tier 3 equivalence verification
./bin/pggql-tools verify --spec job.yaml --job e2e-test-01 --tier 3 --out verify.json

# 6. Atomically publish shadow graph to production targetGraph
./bin/pggql-tools publish --target-dsn "postgres://postgres:postgres@localhost:55432/postgres?sslmode=disable" --job e2e-test-01
```

---

## 5. Cloud E2E Testing with Azure Cosmos DB (`infra/main.bicep`)

To test `kind: cosmos` (both Mode A `nosql` JSON Pointer and Mode B `gremlin` document extraction) against a live, enterprise-hardened Azure Cosmos DB environment, `pggql-tools` provides a subscription-scoped Bicep deployment under `infra/`.

### Infrastructure Architecture (`infra/`)

```text
infra/
├── main.bicep                        # Subscription-scoped orchestrator
└── modules/
    ├── cosmos.bicep                  # Serverless Cosmos DB account (disableLocalAuth: true)
    ├── cosmos-data.bicep             # Database + 3 containers (vertices, edges, gremlin) + Entra ID RBAC
    └── network-perimeter.bicep       # Network Security Perimeter (NSP) + Developer IP inbound rule
```

Key security and architectural properties of `infra/main.bicep`:

1. **Serverless Cosmos DB Account (`infra/modules/cosmos.bicep`)**:
   - Deploys `Microsoft.DocumentDB/databaseAccounts@2024-11-15` with `EnableServerless` capability (zero idle cost).
   - Enforces **`disableLocalAuth: true`** (all master-key / SAS authentication disabled) and `minimalTlsVersion: 'Tls12'`.
2. **Data-Plane Containers & Microsoft Entra ID RBAC (`infra/modules/cosmos-data.bicep`)**:
   - Creates database `pggqltools` and three containers partitioned by `/partitionKey`:
     - `vertices` (NoSQL JSON Pointer node documents)
     - `edges` (NoSQL JSON Pointer edge documents)
     - `gremlin` (Cosmos DB Gremlin vertex & `_isEdge: true` edge documents)
   - Assigns the **Cosmos DB Built-in Data Contributor** role (`00000000-0000-0000-0000-000000000002`, which includes Data Reader `00000000-0000-0000-0000-000000000001`) to `developerPrincipalId`.
3. **Network Security Perimeter (`infra/modules/network-perimeter.bicep`)**:
   - Associates the Cosmos DB account with a `Microsoft.Network/networkSecurityPerimeters` profile (supports Learning / Enforced access modes) and restricts inbound public traffic to the developer's `/32` IPv4 CIDR (`developerIp/32`).

### Deploying & Running the Live Cosmos DB E2E Test

```bash
# 1. Obtain your Entra ID Object ID and current public IPv4 address
PRINCIPAL_ID=$(az ad signed-in-user show --query id -o tsv)
MY_IP=$(curl -s https://ifconfig.me)

# 2. Deploy the Bicep template at subscription scope
az deployment sub create \
  --location japaneast \
  --template-file infra/main.bicep \
  --parameters \
    environmentName=dev01 \
    location=japaneast \
    developerPrincipalId="$PRINCIPAL_ID" \
    developerIp="$MY_IP"

# 3. Export the Cosmos DB endpoint output
export PGGQL_COSMOS_TEST_ENDPOINT=$(az deployment sub show \
  --name main \
  --query properties.outputs.PGGQL_COSMOS_TEST_ENDPOINT.value -o tsv)
export PGGQL_COSMOS_TEST_DATABASE="pggqltools"

# 4. Run the live seed + NoSQL & Gremlin extraction test
go test -v ./internal/source/cosmos -run TestSeedAndReadAzureCosmosDB
```

---

## 6. Release & Multi-Platform Packaging Workflow

`pggql-tools` is built as a pure, static CGO-free Go binary (`CGO_ENABLED=0`) and distributed across five release channels:

| Channel | Artifact / Coordinates | Target Platforms |
| :--- | :--- | :--- |
| **1. Docker Hub** | `rioriost/pggql-tools:<tag>` & `rioriost/pggql-tools:latest` | `linux/amd64`, `linux/arm64` (multi-arch OCI image) |
| **2. GitHub Container Registry (GHCR)** | `ghcr.io/rioriost/pggql-tools:<tag>` | `linux/amd64`, `linux/arm64` |
| **3. Homebrew Tap** | `brew install rioriost/tap/pggql-tools` | `darwin/arm64`, `darwin/amd64`, `linux/amd64`, `linux/arm64` |
| **4. Debian / Ubuntu Package (`.deb`)** | `pggql-tools_<version>_linux_amd64.deb` / `arm64.deb` | Debian 12+, Ubuntu 22.04 / 24.04 (`nfpm` via GoReleaser) |
| **5. Standalone Archives (`.tar.gz` / `.zip`)** | GitHub Releases + `checksums.txt` (SHA-256) | `linux/{amd64,arm64}`, `darwin/{amd64,arm64}` |

### Automated Upstream `pggql` Release Sync Pipeline (`.github/workflows/pggql-sync.yml`)

Whenever a new release of [`rioriost/pggql`](https://github.com/rioriost/pggql) is published, `pggql-tools` automatically builds, runs full E2E compatibility tests against PostgreSQL 18 and PostgreSQL 19, and publishes a synchronized release:

1. **Release Resolution (`tools/resolve-pggql-release.py`)**:
   - Triggered on a 6-hour schedule (`0 */6 * * *`), via `repository_dispatch` (`types: [pggql-release]`), or manually via `workflow_dispatch`.
   - Inspects the latest release/tag on `rioriost/pggql` and compares it against published GitHub Releases on `rioriost/pggql-tools` and container tags on Docker Hub (`rioriost/pggql-tools`).
2. **Live E2E Compatibility Gate (`tools/test-pggql-compat.sh`)**:
   - Launches `rioriost/pggql` on both **PostgreSQL 18** and **PostgreSQL 19** (pulling from Docker Hub or building directly from the `rioriost/pggql` release tag if Docker Hub publishing is still in progress).
   - Executes `pggql-tools inspect`, `migrate --mode fresh`, `migrate --mode resume`, `verify --level structural --level statistical`, direct `gql.execute` query verification, and `clean`.
3. **Automated Multi-Channel Release (`.github/workflows/release.yml` & `docker-publish.yml`)**:
   - When a new `pggql` release version is detected and all PG 18 & PG 19 E2E checks pass, the pipeline automatically tags `v<version>`, publishes the GitHub Release (`linux`/`darwin`/`windows` `amd64`/`arm64` archives, `.deb` package, `SHA256SUMS`), and pushes multi-arch container images to Docker Hub (`rioriost/pggql-tools`) and GHCR (`ghcr.io/rioriost/pggql-tools`).

### Pre-Release Verification Checklist

Before cutting a release tag (`vX.Y.Z`):

1. **Unit & Integration Suite**: `make test` passes with zero race conditions.
2. **Formal Verification Suite**: `make formal` (`lean formal/Migration.lean`) completes with zero warnings and zero `sorry` axioms.
3. **Version Embedding**: Build with `-ldflags "-s -w -X main.version=vX.Y.Z"` and verify `./bin/pggql-tools version`.
4. **Multi-Arch Container & GoReleaser Publish**:
   - GoReleaser compiles `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64` binaries, packages `.deb` archives via `nfpm`, updates the Homebrew formula, and publishes multi-arch container manifests to `rioriost/pggql-tools` (Docker Hub) and `ghcr.io/rioriost/pggql-tools`.
