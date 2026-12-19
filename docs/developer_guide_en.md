# pggql-tools Developer & Architecture Guide

**English** | [日本語](developer_guide_ja.md) | [README](../README.md)

This guide explains the internal architecture of **pggql-tools**, how `internal/target/pggql/writer.go` interacts with the `pggql` (`pg_gql`) `native-typed-v3` storage engine on PostgreSQL 18 and 19, how to implement a new `source.Reader` (`SourceReader`) connector, how to run local and Azure cloud E2E test suites, and how releases are packaged and published.

---

## Table of Contents

1. [Package-by-Package Architecture](#1-package-by-package-architecture)
2. [Target Writer Internals (`internal/target/pggql/writer.go`)](#2-target-writer-internals-internaltargetpggqlwritergo)
3. [How to Implement a New `source.Reader` Connector](#3-how-to-implement-a-new-sourcereader-connector)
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
| [`internal/model`](../internal/model) | `Key`, `DecimalValue`, `NodeRecord`, `EdgeRecord`, `Cursor` | Typed values, external keys and restart positions |
| [`internal/config`](../internal/config) | `JobConfig`, `LoadJobConfig`, `LoadPlanDocument` | Configuration defaults of 4,096 rows and 8 MiB per batch, and plan integrity checks |
| [`internal/source`](../internal/source) | `Reader`, `Inspection`, `NodeIterator`, `EdgeIterator` | Source inspection and resumable scans |
| [`internal/ledger`](../internal/ledger) | `EnsureMetadata`, `GetOrCreateJob`, `AdvanceJobWatermark` | Job ownership, batch records and contiguous progress |
| [`internal/target/pggql`](../internal/target/pggql) | `PrepareJob`, `FinalizeNodes`, `FinalizeGraph`, `PublishGraph` | Isolated writes, adjacency construction and publication |
| [`internal/pipeline`](../internal/pipeline) | `RunLoadWithJobID`, `RunStats` | Dispatch and checkpoint node and edge batches |
| [`internal/verify`](../internal/verify) | `RunVerify`, `Result` | Structural, digest and GQL checks |
| [`internal/plan`](../internal/plan) | `RunPlan` | Inspect the source and optionally check the target |
| [`internal/job`](../internal/job) | `ExecuteLoad`, `ExecuteStatus`, `ExecuteVerify`, `ExecutePublish` | Coordinate CLI operations with target state |
| [`internal/report`](../internal/report) | `NewLoadReport`, `NewVerifyReport`, `WriteJSON` | Structured CLI output |

---

## 2. Target Writer Internals (`internal/target/pggql/writer.go`)

1. `PrepareJob` binds a private graph to its job and schema. A matching graph name alone does not establish ownership. Check `pgt_meta.graph_owner` and `gql.graphs` when diagnosing identity errors.
2. `CommitNodeBatchWorker` and `CommitEdgeBatchWorker` use transaction-local settings, temporary staging tables and `pgx.CopyFrom`. The node map resolves endpoints. The edge map preserves external edge keys. Workers commit batches independently. `AdvanceJobWatermark` advances only through contiguous committed batches. Retrying a committed batch with a different payload must fail.
3. `FinalizeGraph` rebuilds incoming and outgoing adjacency slices from edges, checks that `_adj_delta` is empty and refreshes planner statistics, including `pgt_meta.edge_map`. Keep the source frozen until verification finishes.
4. Verification must cover the current graph and ledger. A failed or interrupted recheck blocks publication. `PublishGraph` checks ownership and verification before committing the rename and optional read grants together. Do not use triggers disabled for bulk writes to edit the ledger manually.

The metadata upgrade invalidates old `VERIFIED` results for owned graphs once. Re-run `verify` before publishing those jobs. Jobs without ownership records require migration under a fresh graph name.

---

## 3. How to Implement a New `source.Reader` Connector

Implement [the reader and iterator interfaces](../internal/source/source.go) under `internal/source/<connector>`. Register configuration in [config](../internal/config/config.go) and construction in [factory.OpenReader](../internal/source/factory/factory.go).

```go
type Reader interface {
    Inspect(context.Context) (*source.Inspection, error)
    OpenNodes(context.Context, *model.Cursor) (source.NodeIterator, error)
    OpenEdges(context.Context, *model.Cursor) (source.EdgeIterator, error)
    Close() error
}
```

Return a stable snapshot fingerprint. Each record carries its own `Cursor`. A nil cursor starts a scan, and a restored cursor starts at the first unread record. Keep exact integer keys through JSON round trips. Test interrupted scans at page boundaries and inside a page, including a different page size on retry.

Use `model.NewInt64Key`, `model.NewUTF8Key` or `model.NewGraphIDKey`. The scope and type of `FromKey` and `ToKey` must match the referenced node keys. Normalize labels and validate properties before writing. Include a test that compares uninterrupted output to the concatenation of the committed prefix and resumed suffix.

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

```sh
make vet
make test
go test -race -tags=simfault ./...
make test-formal
make test-tla
python3 -m unittest discover -s packaging
```

### Local integration tests

Use a disposable target for each PostgreSQL version. The script needs Go, Python 3, `psql` and a running container engine. On macOS with Apple Container, set `CONTAINER=container`. The script builds the current checkout unless `PGGQL_TOOLS_BIN` points to an existing executable.

```sh
export CONTAINER=docker PGGQL_CONTRACT_TESTS=1
for pg in 18 19; do
  sh tools/test-pggql-compat.sh "docker.io/rioriost/pggql:1.0.0-pg$pg" "554$pg" || exit 1
done
```

This covers interruption, replay, publication, direct GQL queries and tiny CSV evidence with `wal_compression=zstd`. For Neo4j seek-key checks, see [the CI fixture](../.github/workflows/ci.yml).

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

[Release](../.github/workflows/release.yml) runs tests and compiles Linux, macOS and Windows archives for amd64 and arm64. The [Debian builder](../tools/build-deb-package.sh) also produces amd64 and arm64 packages. Verify all eight artifacts against `SHA256SUMS`. The [Homebrew formula](../packaging/homebrew/pggql-tools.rb) pins a source revision and needs a separate update.

Run the [upstream sync](../.github/workflows/pggql-sync.yml) compatibility checks against both PostgreSQL versions before publishing. For a manual rehearsal, supply a version and leave `create_release` disabled. To inspect embedded metadata locally, run `make build VERSION="$VERSION"` and `./bin/pggql-tools version`. The linker symbols are `main.Version`, `main.Commit` and `main.BuildDate`.

A release tag or explicit release run publishes the GitHub artifacts and invokes [image publication](../.github/workflows/docker-publish.yml). Regular branch pushes run CI. A prerelease must not replace `latest`. Never move a published version to a new commit.
