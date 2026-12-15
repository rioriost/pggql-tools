<div align="center">

# pggql-tools

### Offline, Batch-First, Resumable Graph Migration & Equivalence Verification Toolkit for PostgreSQL [`pggql`](https://github.com/rioriost/pggql) (ISO/IEC 39075:2024 GQL)

<p>
  <a href="https://github.com/rioriost/pggql"><img src="https://img.shields.io/badge/Target%20Engine-pggql%201.0.0%2B%20(ISO%20GQL)-007ec6.svg" alt="Target Engine: pggql 1.0.0+ (ISO GQL)"></a>
  <a href="https://github.com/rioriost/pggql"><img src="https://img.shields.io/badge/PostgreSQL-18%20%7C%2019-336791.svg" alt="PostgreSQL: 18 | 19"></a>
  <a href="https://hub.docker.com/r/rioriost/pggql-tools"><img src="https://img.shields.io/badge/Docker%20Hub-rioriost%2Fpggql--tools-2496ED?logo=docker&logoColor=white" alt="Docker Hub: rioriost/pggql-tools"></a>
  <a href="formal/"><img src="https://img.shields.io/badge/Formal%20Proofs-Lean%204%20%7C%20TLA%2B-2ea44f.svg" alt="Formal Proofs: Lean 4 | TLA+"></a>
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.24%2B-00ADD8?logo=go&logoColor=white" alt="Go: 1.24+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
</p>

<p>
  <strong>English</strong> | <a href="README.ja.md">日本語</a>
</p>

<p>
  <a href="#-what-is-pggql-tools--what-problem-does-it-solve">What is <code>pggql-tools</code>?</a> ·
  <a href="#-installation">Installation</a> ·
  <a href="#-5-minute-end-to-end-quick-start">Quick Start</a> ·
  <a href="#-source-connector-configuration-examples-jobyaml">Source Connectors</a> ·
  <a href="#-3-tier-equivalence-verification">3-Tier Verification</a> ·
  <a href="#-cli-command-reference--exit-codes">CLI Reference</a> ·
  <a href="#-part-ii-developer-guide">Developer Guide</a> ·
  <a href="#-formal-specifications--machine-checked-verification">Formal Verification</a>
</p>

</div>

---

## 🌐 What is `pggql-tools` & What Problem Does It Solve?

**`pggql-tools`** is the official property-graph migration, bulk-loading, and cryptographic equivalence-verification CLI for **[`pggql`](https://github.com/rioriost/pggql)** (`pg_gql`), the native ISO/IEC 39075:2024 (GQL) graph database engine for PostgreSQL 18 and 19. It migrates property graphs from **CSV files**, **PostgreSQL relational tables**, **Apache AGE**, **Neo4j 5**, and **Azure Cosmos DB (NoSQL JSON Pointer & Gremlin APIs)** into `pggql` with zero application downtime.

### What Problems Does `pggql-tools` Solve?

1. **Heterogeneous Identity & Topology Unification**
   External graph engines use incompatible vertex and edge identifiers—Apache AGE 64-bit `graphid`, Neo4j string `elementId` or business keys, Azure Cosmos DB `(partitionKey, id)` documents or Gremlin vertex maps, and composite relational keys. `pggql-tools` maintains a deterministic, collision-free `(namespace_id, external_id) -> gql.graphid` mapping ledger in `pgt_meta` so every directed edge resolves to the exact internal `gql.graphid` endpoints without raw ID casting or key collisions.
2. **Lossless `native_typed_v3` Storage & Numeric Fidelity**
   `pggql` stores declared schema attributes in native typed PostgreSQL columns and dynamic properties in binary `gql.property_map` (`0x12` 32-bit int vs `0x15` 64-bit/numeric `GQL_PROPERTY_EXACT`). `pggql-tools` automatically routes declared columns vs dynamic properties, promotes `INT32_MIN` (`-2147483648`) to `GQL_PROPERTY_EXACT` to avoid PostgreSQL `int4` two's-complement negation asymmetries, and canonicalizes `DECIMAL` trailing scale (`12.30 -> 12.3`) while preserving exact numeric fidelity so values round-trip without precision loss.
3. **Bounded-Memory Streaming & High-Throughput Bulk Loading**
   Naive graph loaders buffer entire graphs in RAM or issue row-by-row `INSERT` statements that fragment adjacency lists. `pggql-tools` bounds heap usage to `O(batch_size + worker_count)` using deterministic keyset/continuation-token pagination, streams batches via PostgreSQL binary `COPY` (`pgx.CopyFrom`) into `UNLOGGED` / temporary staging tables, resolves endpoints with set-based SQL CTEs, and invokes `gql.compact()` once at the end to build compressed `chunk-v2` adjacency lists.
4. **Crash-Safe Resumability & Shadow-Graph Cutover**
   Long-running migrations can fail mid-flight due to network blips or rate limits. `pggql-tools` commits each batch's cursor atomically with its target writes in `pgt_meta.migration_job` (`PLANNED -> LOADING_NODES -> LOADING_EDGES -> COMPACTING -> VERIFYING -> VERIFIED -> PUBLISHED`) and loads into an isolated shadow graph (`<graph>__mig_<job_id>`) so production traffic is never exposed to partial or unverified data.
5. **Mathematical & Cryptographic Equivalence Proof Before Cutover**
   Before publishing a migrated graph, `pggql-tools verify` proves that the target `pggql` graph is structurally, cryptographically, and semantically identical to the source across 3 tiers: **Tier 1** structural counts, label distributions, degree histograms, and orphan checks; **Tier 2** canonical SHA-256 multiset digest across 100% of nodes and edges; and **Tier 3** live ISO GQL `gql.query` traversal execution.

---

# 📖 Part I: User Guide

## 🔌 Supported Sources & Targets Matrix

### Source Connectors

| Source Connector (`source.kind`) | Supported Versions / Formats | Pagination & Streaming Strategy | Crash-Safe Resume | Authentication Options |
| :--- | :--- | :--- | :---: | :--- |
| **CSV Files** (`csv`) | RFC 4180 CSV / custom delimiters, multi-file node & edge mappings | Byte-offset & line-number streaming reader | Yes (`offset` + `line` cursor) | Local filesystem / mounted container volume |
| **PostgreSQL Relational** (`postgres`) | PostgreSQL 12 – 19 tables, views, or arbitrary SQL queries | Parallel PK-range slicing (`pk_range`) + keyset pagination (`readMode: keyset`) | Yes (deterministic per-unit keyset cursor) | Standard libpq / `pgx` DSN (`dsnEnv`), TLS, SCRAM-SHA-256 |
| **Apache AGE** (`age`) | Apache AGE 1.5+ (`ag_catalog.ag_graph`, `agtype` vertices & edges) | Parallel `ag_catalog.graphid` range slicing + keyset pagination per label table | Yes (`label_id` + `graphid` cursor) | PostgreSQL DSN (`dsnEnv`), TLS |
| **Neo4j** (`neo4j`) | Neo4j 4.4+ & 5.x (Community & Enterprise) via Bolt v4.4 / v5 | Per-label indexed keyset slicing (`id_prefix`) + `elementId` / `id` / business-key cursor | Yes (per-unit last committed key cursor) | Bolt URI (`uriEnv`) + Basic Auth (`authEnv` `user:password`) / TLS |
| **Azure Cosmos DB — NoSQL API** (`cosmos`, `mode: nosql`) | Azure Cosmos DB for NoSQL (JSON Pointer extraction) | Multi-container `PartitionKeyRanges` round-robin parallel units + continuation tokens | Yes (continuation token + key cursor) | **Microsoft Entra ID RBAC** (`auth: default_azure_credential`) or Shared Key (`key_env` / `authEnv`) |
| **Azure Cosmos DB — Gremlin API** (`cosmos`, `mode: gremlin`) | Azure Cosmos DB for Apache Gremlin (GraphSON vertex/edge containers) | Multi-container `PartitionKeyRanges` parallel scan over Gremlin vertex & `_isEdge=true` docs | Yes (continuation token + key cursor) | **Microsoft Entra ID RBAC** (`auth: default_azure_credential`) or Shared Key (`key_env` / `authEnv`) |

### Target Requirements

| Requirement | Supported Version / Setting | Notes |
| :--- | :--- | :--- |
| **PostgreSQL Server** | **PostgreSQL 18** (`18.7+`) or **PostgreSQL 19** (`19.0+`) | Requires `server_encoding = 'UTF8'` and `wal_level <> 'logical'` |
| **Target Extension** | **[`pggql`](https://github.com/rioriost/pggql)** (`pg_gql` `1.0.0-rc3+`) | Storage layout `native-typed-v3` (`native_typed_v3`), validated automatically during `plan` and `load` preflight |

---

## 📦 Installation

### Option 1: Docker Hub / GHCR Container (Recommended for Zero-Dependency Execution)

Official multi-architecture (`linux/amd64`, `linux/arm64`) images are published on Docker Hub ([`rioriost/pggql-tools`](https://hub.docker.com/r/rioriost/pggql-tools)) and GitHub Container Registry (`ghcr.io/rioriost/pggql-tools`):

```bash
# Pull from Docker Hub (or ghcr.io/rioriost/pggql-tools:latest)
docker pull rioriost/pggql-tools:latest

# Run with Docker mounting the local directory containing job.yaml and CSV/plan files
docker run --rm \
  --network host \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest version
```

On macOS with [Apple `container`](https://github.com/apple/container):

```bash
container run --rm \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@192.168.64.2:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest plan -c /work/job.yaml -o /work/plan.json
```

### Option 2: Homebrew (macOS & Linux)

```bash
# Install directly from the repository formula URL
brew install --formula https://raw.githubusercontent.com/rioriost/pggql-tools/main/packaging/homebrew/pggql-tools.rb

# Or install from a local checkout
brew install --formula ./packaging/homebrew/pggql-tools.rb
```

### Option 3: One-Line Installer Script / Prebuilt Binaries (macOS, Linux, Windows `amd64` & `arm64`)

```bash
curl -fsSL https://raw.githubusercontent.com/rioriost/pggql-tools/main/tools/install.sh | sh
```

Prebuilt archives for `darwin/{amd64,arm64}`, `linux/{amd64,arm64}`, and `windows/{amd64,arm64}` are also available on the [GitHub Releases](https://github.com/rioriost/pggql-tools/releases) page.

### Option 4: Debian / Ubuntu `.deb` Package

```bash
# Download from GitHub Releases (replace amd64 with arm64 on ARM servers)
curl -LO https://github.com/rioriost/pggql-tools/releases/latest/download/pggql-tools_1.0.0-rc3_amd64.deb
sudo apt-get install -y ./pggql-tools_1.0.0-rc3_amd64.deb

# Or build the .deb package locally from a repository checkout
sh tools/build-deb-package.sh
sudo apt-get install -y ./pggql-tools_*.deb
```

### Option 5: Go Toolchain (`go install`)

```bash
go install github.com/rioriost/pggql-tools/cmd/pggql-tools@latest
```

---

## ⚡ 5-Minute End-to-End Quick Start

### Step 1: Start a Target `pggql` Database Container

```bash
docker run -d --name pggql-db \
  -e POSTGRES_PASSWORD=postgres \
  -p 5432:5432 \
  rioriost/pggql:latest
```

### Step 2: Prepare Sample CSV Files and `job.yaml`

Create `persons.csv`, `knows.csv`, and `job.yaml` in your working directory:

```bash
cat <<'EOF' > persons.csv
id,name,age,score
101,Alice,34,98.50
102,Bob,29,87.25
103,Carol,41,92.00
EOF

cat <<'EOF' > knows.csv
edge_id,src_id,dst_id,since,weight
5001,101,102,2021,1.5
5002,102,103,2023,2.0
EOF

cat <<'EOF' > job.yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: quickstart_social
  snapshot: "2026-12-13T00:00:00Z"
  consistency: immutable
  csv:
    delimiter: ","
    nodes:
      - path: ./persons.csv
        scope: Person
        keyColumn: id
        keyType: int64
        labels: ["Person"]
        properties:
          name:  { column: name,  type: string }
          age:   { column: age,   type: int64 }
          score: { column: score, type: decimal }
    edges:
      - path: ./knows.csv
        scope: KNOWS
        keyColumn: edge_id
        keyType: int64
        fromScope: Person
        fromColumn: src_id
        fromKeyType: int64
        toScope: Person
        toColumn: dst_id
        toKeyType: int64
        label: KNOWS
        directed: true
        properties:
          since:  { column: since,  type: int64 }
          weight: { column: weight, type: decimal }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: social_graph
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
limits:
  batchRows: 4096
  batchBytes: 8388608
  memoryBytes: 268435456
EOF
```

### Step 3: Run the Migration Workflow (`plan` → `load` → `status` → `verify` → `publish`)

```bash
export PGGQL_TARGET_DSN="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"

# 1. Inspect source, run target pggql preflight, and write deterministic plan.json
pggql-tools plan --config job.yaml --out plan.json

# 2. Load nodes and edges in bounded batches, resolve endpoints, and run gql.compact()
pggql-tools load --plan plan.json --report load-report.json

# 3. Inspect job state and committed batch cursors in pgt_meta.migration_job
pggql-tools status --plan plan.json

# 4. Run 3-Tier Equivalence Verification (Structural + Canonical SHA-256 + Live ISO GQL)
pggql-tools verify --plan plan.json --report verify-report.json

# 5. Promote the VERIFIED graph to PUBLISHED
pggql-tools publish --plan plan.json --report publish-report.json

# 6. Query the migrated graph using ISO/IEC 39075:2024 GQL
docker exec -i pggql-db psql -U postgres -c "
  SELECT *
  FROM gql.query(
    'social_graph',
    'MATCH (a:Person)-[e:KNOWS]->(b:Person)
     RETURN a.name AS src, b.name AS dst, CAST(e.since AS INT64) AS since
     ORDER BY since'
  ) AS t(src text, dst text, since bigint);
"
```

---

## 🗂️ Source Connector Configuration Examples (`job.yaml`)

Full connector schemas, type mapping rules, and edge cases are documented in the [Source Connectors Reference](docs/connectors_en.md) ([日本語版](docs/connectors_ja.md)).

### 5.1 CSV (`kind: csv`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: crm_export
  snapshot: "2026-12-13"
  consistency: immutable
  csv:
    delimiter: ","
    hasNull: true
    nullValue: ""
    nodes:
      - path: ./data/accounts.csv
        scope: Account
        keyColumn: account_id
        keyType: string
        labelsColumn: labels
        labelsSeparator: "|"
        properties:
          name:    { column: name,    type: string }
          balance: { column: balance, type: decimal }
          active:  { column: active,  type: bool }
    edges:
      - path: ./data/transfers.csv
        scope: TRANSFER
        keyColumn: tx_id
        keyType: string
        fromScope: Account
        fromColumn: from_account
        fromKeyType: string
        toScope: Account
        toColumn: to_account
        toKeyType: string
        label: TRANSFERRED_TO
        directed: true
        properties:
          amount: { column: amount, type: decimal }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: crm_graph
  mode: create
  storage: native-typed-v3
```

### 5.2 PostgreSQL Relational (`kind: postgres`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: postgres
  dsnEnv: SOURCE_PG_DSN
  dataset: erp_public
  snapshot: "2026-12-13T00:00:00Z"
  consistency: snapshot
  postgres:
    readMode: keyset
    fetchRows: 5000
    nodes:
      - scope: Customer
        keyColumn: customer_id
        labels: ["Customer"]
        query: |
          SELECT customer_id, full_name, credit_limit, is_vip
          FROM public.customers
          ORDER BY customer_id
        properties:
          name:         full_name
          credit_limit: credit_limit
          is_vip:       is_vip
    edges:
      - scope: PURCHASED_FROM
        keyColumn: order_id
        fromScope: Customer
        fromColumn: buyer_id
        toScope: Customer
        toColumn: seller_id
        label: PURCHASED_FROM
        directed: true
        query: |
          SELECT order_id, buyer_id, seller_id, total_amount
          FROM public.orders
          ORDER BY order_id
        properties:
          total_amount: total_amount
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: erp_graph
  mode: create
  storage: native-typed-v3
```

### 5.3 Apache AGE (`kind: age`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: age
  dsnEnv: SOURCE_AGE_DSN
  dataset: age_social
  snapshot: "v1"
  consistency: frozen
  age:
    graphName: social_age
    fetchRows: 4096
    excludeLabels: ["_ag_label_vertex", "_ag_label_edge"]
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: social_from_age
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
```

### 5.4 Neo4j 5 (`kind: neo4j`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: neo4j
  uriEnv: NEO4J_URI          # e.g. bolt://localhost:7687 or neo4j+s://...
  authEnv: NEO4J_AUTH        # e.g. neo4j:secretpassword
  database: neo4j
  dataset: neo4j_prod
  snapshot: "2026-12-13"
  consistency: frozen
  nodeKey: n.ext_id
  edgeKey: r.ext_id
  neo4j:
    fetchRows: 10000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: neo4j_migrated
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
```

### 5.5 Azure Cosmos DB — NoSQL JSON Pointer Mode & Gremlin Mode (`kind: cosmos`)

`pggql-tools` supports both **passwordless Microsoft Entra ID RBAC** (`DefaultAzureCredential` — recommended for production Azure workloads and configured automatically when `auth: default_azure_credential` is used or when no shared key environment variable is set) and **Shared Key authentication** (`key_env` / `authEnv`).

#### Mode A: NoSQL API with JSON Pointer Extraction (`mode: nosql`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  # For passwordless Microsoft Entra ID RBAC (DefaultAzureCredential), omit authEnv
  # (or set auth: default_azure_credential in connector options).
  # For Shared Key auth, set authEnv / key_env to the environment variable holding the key.
  authEnv: COSMOS_KEY
  dataset: cosmos_nosql_social
  snapshot: "2026-12-13"
  consistency: snapshot
  cosmos:
    endpointEnv: COSMOS_ENDPOINT
    database: graphdb
    mode: nosql
    pageSize: 1000
    nodes:
      - container: vertices
        scope: Person
        query: "SELECT * FROM c WHERE c.entityType = @etype ORDER BY c.id"
        parameters:
          - name: "@etype"
            value: "person"
        keyPointer: /id
        keyType: string
        labels: ["Person"]
        properties:
          name:  { pointer: /profile/name,  type: string }
          age:   { pointer: /profile/age,   type: int64 }
          score: { pointer: /metrics/score, type: decimal }
    edges:
      - container: edges
        scope: KNOWS
        query: "SELECT * FROM c WHERE c.entityType = 'edge' ORDER BY c.id"
        keyPointer: /id
        keyType: string
        fromScope: Person
        fromPointer: /fromId
        fromKeyType: string
        toScope: Person
        toPointer: /toId
        toKeyType: string
        label: KNOWS
        directed: true
        properties:
          since: { pointer: /since, type: int64 }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: cosmos_nosql_graph
  mode: create
  storage: native-typed-v3
```

#### Mode B: Apache Gremlin API Mode (`mode: gremlin`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  dataset: cosmos_gremlin_social
  snapshot: "2026-12-13"
  consistency: snapshot
  cosmos:
    endpointEnv: COSMOS_ENDPOINT
    database: gremlindb
    mode: gremlin
    pageSize: 1000
    gremlin:
      container: graph
      partitionKeyProperty: pk
      propertyTypes:
        age: int64
        balance: decimal
        name: string
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: cosmos_gremlin_graph
  mode: create
  storage: native-typed-v3
```

---

## 🖥️ CLI Command Reference & Exit Codes

### Subcommands & Flags

All CLI subcommands emit structured, machine-readable JSON reports (`apiVersion: "pggql.tools/v1alpha1"`) to `stdout` (and optionally to a file via `-o/--out` or `-r/--report`).

| Subcommand | Purpose | Supported Flags |
| :--- | :--- | :--- |
| `pggql-tools plan` | Inspect source metadata, run target `pggql` preflight checks, compute `planHash` and `sourceFingerprint`, and write a deterministic migration plan. | `-c, --config <file>` (required)<br>`-o, --out <plan.json>` |
| `pggql-tools load` | Execute a staged migration into a target `pggql` graph (`STAGE_NODES -> FINALIZE_NODES -> STAGE_EDGES -> FINALIZE_GRAPH` with `gql.compact()`). | `-c, --config <file>` or `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools resume` | Resume an interrupted migration job from the last committed batch cursor in `pgt_meta.migration_job`, skipping already-committed batches idempotently. | `-c, --config <file>` or `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools status` | Inspect the current migration job state, storage schema, and last committed node/edge cursors in `pgt_meta.migration_job`. | `-c, --config <file>` or `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>` |
| `pggql-tools verify` | Run Tier 1, Tier 2, and Tier 3 equivalence verification between the source and target `pggql` graph and transition to `VERIFIED` on `PASS`. | `-c, --config <file>` or `-p, --plan <plan.json>`<br>`--job <id>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools publish` | Promote a `VERIFIED` shadow graph to `PUBLISHED` and optionally grant read-only access to an application database role. | `-c, --config <file>` or `-p, --plan <plan.json>`<br>`--job <id>`<br>`--grant-read-role <role>`<br>`--target-dsn <dsn>`<br>`-r, --report <file>` |
| `pggql-tools version` | Print `pggql-tools` version, commit SHA, build date, Go toolchain version, platform, and `numericRuleVersion` as JSON. | *(none)* |

### Deterministic Exit Codes

| Exit Code | Symbolic Constant | Meaning |
| :---: | :--- | :--- |
| `0` | `ExitOK` | Command completed successfully (`verify` returned `PASS`). |
| `1` | *(Runtime / CLI Error)* | General CLI invocation error or unexpected connection failure. |
| `2` | `ExitInvalidInput` | Configuration error, schema/type validation failure, duplicate source key, dangling edge endpoint, or plan hash drift. |
| `3` | `ExitResumableStop` | Transient error or concurrent advisory lock contention; safe to re-run with `pggql-tools resume`. |
| `4` | `ExitVerifyFailed` | `pggql-tools verify` detected a structural, digest, or GQL behavioral mismatch (`status: "FAIL"`). Publication is blocked. |
| `5` | `ExitVerifyIncomplete` | `pggql-tools verify` was interrupted or could not complete all 3 verification tiers (`status: "INCOMPLETE"`). Publication is blocked. |

---

## 🛡️ 3-Tier Equivalence Verification

`pggql-tools verify` never relies on random sampling. It proves that the migrated `pggql` graph is isomorphic to the source dataset across three complementary tiers:

| Tier | Verification Scope | What It Proves |
| :--- | :--- | :--- |
| **Tier 1: Structural** | Cardinality, label histograms, degree distributions, and compaction state | Verifies `sourceNodes == targetNodes == mappedNodes`, `sourceEdges == targetEdges`, `_adj_delta == 0` (all adjacency deltas compacted into `chunk-v2` `_adj_base`), per-label node/edge frequency histograms, and per-vertex `(out_degree, in_degree)` distributions. |
| **Tier 2: Canonical SHA-256 Digest** | 100% full-scan cryptographic multiset digest & pairwise record comparison | Re-reads all source nodes and edges and compares them against target records reverse-mapped via `pgt_meta.id_map`. Uses tag-dispatched decoding (`get_byte(gql.property_scalar_send(val), 0)`) to verify exact wire tags (`0x11..0x15`), `-0.0` vs `+0.0` IEEE-754 sign bits, embedded `U+0000` in UTF-8 strings, `-2147483648` (`INT32_MIN`) promotion, and `DECIMAL` scale preservation. |
| **Tier 3: ISO GQL Behavioral** | Live `gql.query` execution over compacted adjacency structures | Executes ISO/IEC 39075:2024 GQL `MATCH (n) RETURN COUNT(*)` and `MATCH ()-[e]->() RETURN COUNT(*)` queries through `pggql`'s query engine to confirm that B-Tree indexes, `chunk-v2` adjacency lists, and catalog metadata return exact counts. |

> **Why `publish` Refuses Unverified Graphs**: `pggql-tools publish` enforces a database-level state gate (`ErrPublishNotVerified`): it will refuse to promote any migration job whose state in `pgt_meta.migration_job` is not `VERIFIED`. If a crash or restart occurs prior to publication, the verification gate must succeed on the finalized compacted state before cutover is permitted.

---

## ⚙️ Operations, Resumability & Security Best Practices

- **Resuming Interrupted Loads (`pggql-tools resume`)**:
  Each node and edge batch is committed in a single PostgreSQL transaction together with its 32-byte `payload_sha256` digest and cursor in `pgt_meta.batch_log` and `pgt_meta.migration_job`. If a network blip, container restart, or cloud rate limit interrupts `load`, simply run:
  ```bash
  pggql-tools resume --plan plan.json
  ```
  `pggql-tools` acquires a session advisory lock (`pg_try_advisory_lock`), verifies that `planHash` and `sourceFingerprint` have not drifted, fast-forwards past already-committed batches (`skippedNodeBatches` / `skippedEdgeBatches`), and resumes from the exact uncommitted batch.
- **Shadow Graph Isolation & Zero-Downtime Cutover (`--grant-read-role`)**:
  During `load` and `verify`, application roles have no privileges on the target storage schema until verification completes. When running `publish`, pass `--grant-read-role <app_role>` (or configure `target.appRole`) to atomically transition the job to `PUBLISHED` and execute `GRANT USAGE ON SCHEMA` + `GRANT SELECT ON ALL TABLES` for the application role.
- **Batch Size & Memory Tuning**:
  Tune `limits.batchRows` (default: `4096`), `limits.batchBytes` (default: `8 MiB`), and `limits.memoryBytes` (default: `256 MiB`) in `job.yaml`. For wide vertices with large property maps, keep `batchBytes` between `8 MiB` and `32 MiB`; for narrow high-cardinality edge tables, increasing `batchRows` to `8192`–`16384` maximizes `pgx.CopyFrom` throughput while keeping heap allocations strictly bounded.
- **Security Recommendations**:
  - **Least-Privilege Source Credentials**: Use read-only database roles or read-only Neo4j users for source extraction.
  - **Passwordless Cloud Auth**: On Azure Cosmos DB, prefer Microsoft Entra ID RBAC (`DefaultAzureCredential` / Managed Identity) over static master keys.
  - **Secret Hygiene**: Never hardcode credentials in `job.yaml`; always reference environment variables via `dsnEnv`, `uriEnv`, `authEnv`, and `endpointEnv`.
  - **Encrypted Transport**: Use `sslmode=verify-full` on PostgreSQL DSNs, `neo4j+s://` / `bolt+s://` on Neo4j URIs, and `https://` endpoints on Azure Cosmos DB.

---

# 🛠️ Part II: Developer Guide

## 🏗️ Internal Architecture & Pipeline Design

Interactive visual diagrams and state-machine walkthroughs are available in [`docs/architecture.html`](docs/architecture.html), with deep-dive implementation details in the [Developer Guide (English)](docs/developer_guide_en.md) and [開発者ガイド (日本語)](docs/developer_guide_ja.md).

```mermaid
flowchart LR
    subgraph Source["1. Source Connectors (internal/source/*)"]
        Reader["SourceReader\n(csv | postgres | age | neo4j | cosmos)\nKeyset / Token Pagination"]
    end

    subgraph Pipeline["2. Bounded Streaming Pipeline (internal/pipeline)"]
        Chan["Bounded Batch Channel\ncap=2, O(batchRows + batchBytes)"]
    end

    subgraph Writer["3. Target Writer & Ledger (internal/target/pggql & internal/ledger)"]
        Stage["TEMP / UNLOGGED Staging\npgx.CopyFrom (_pgt_stage_*)"]
        IDMap["Bijective Identity Ledger\npgt_meta.id_map & batch_log"]
        Tables["pggql native-typed-v3 Tables\n<schema>._ids, .nodes, .edges\ngql.pack_property_map (0x11..0x15)"]
        Compact["Adjacency Compaction\ngql.compact() -> chunk-v2 _adj_base\n+ ANALYZE"]
        Stage --> IDMap --> Tables --> Compact
    end

    subgraph Verify["4. 3-Tier Verifier & Cutover (internal/verify)"]
        V["verify.Verifier\nTier 1: Counts / Histograms / _adj_delta=0\nTier 2: Canonical SHA-256 Multiset Digest\nTier 3: Live ISO GQL gql.query()"]
        Pub["PublishGraph\nState -> PUBLISHED\nGrantReadPrivileges (--grant-read-role)"]
        V --> Pub
    end

    Reader -->|"Stream Nodes then Edges"| Chan --> Stage
    Compact --> V
```

---

## 📂 Repository Structure

```text
pggql-tools/
├── cmd/
│   └── pggql-tools/          # CLI entrypoint (plan, load, resume, status, verify, publish, version)
├── internal/
│   ├── model/                # Canonical Key (0x01..0x04), Value/Scalar (0x11..0x15), Batch digest, label/identifier validation
│   ├── config/               # JobConfig YAML/JSON parser, defaults, validation, and PlanDocument SHA-256 hashing
│   ├── source/               # Reader & Iterator interfaces + 5 source connectors:
│   │   ├── csv/              #   - RFC 4180 streaming CSV reader with resumable byte/line cursors
│   │   ├── postgres/         #   - PostgreSQL relational reader (keyset & repeatable-read snapshot modes)
│   │   ├── age/              #   - Apache AGE reader with custom agtype parser & numeric sentinel handling
│   │   ├── neo4j/            #   - Neo4j 5 Bolt v5 reader with deterministic keyset pagination
│   │   ├── cosmos/           #   - Azure Cosmos DB reader (NoSQL JSON Pointer mode & Gremlin GraphSON mode)
│   │   └── factory/          #   - Connector instantiation from JobConfig
│   ├── ledger/               # pgt_meta schema (migration_job, id_map, batch_log, verify_result) & UUID normalization
│   ├── target/pggql/         # Preflight checks, pgx.CopyFrom batch staging, endpoint resolution, gql.compact(), publish
│   ├── pipeline/             # Bounded-memory node & edge streaming coordinator
│   ├── verify/               # Tier 1 (structural), Tier 2 (canonical SHA-256), Tier 3 (live ISO GQL) verifier
│   ├── plan/                 # Source inspection + target preflight planner
│   ├── job/                  # High-level command runners binding config, pool, and connectors
│   └── report/               # Structured JSON report serializers (apiVersion: pggql.tools/v1alpha1)
├── spec/
│   ├── MIG-01-type-mapping.md # Value domain, wire tags 0x11..0x15, INT32_MIN promotion, decimal scale law
│   ├── MIG-02-key-mapping.md  # Canonical key encoding (0x01..0x04), id_map bijection, endpoint integrity
│   ├── MIG-03-recovery.md     # 8-state resumable batch state machine & single-transaction commit protocol
│   └── MIG-04-equivalence.md  # Graph isomorphism definition & 3-tier verification specification
├── formal/
│   ├── Migration.lean        # Lean 4 machine-checked proofs of MIG-01, MIG-02, and MIG-03 (zero sorry)
│   └── tla/Recovery.tla      # TLA+ formal specification of crash-safe resumable state machine & safety invariants
├── infra/
│   ├── main.bicep            # Azure Bicep deployment for Cosmos DB NoSQL & Gremlin E2E testing with Entra ID RBAC
│   └── modules/              # Modular Bicep templates (cosmos.bicep, cosmos-data.bicep, network-perimeter.bicep)
├── packaging/
│   └── homebrew/             # Homebrew formula (pggql-tools.rb)
├── tools/                    # Installer script (install.sh), Debian package builder (build-deb-package.sh), CI helpers
└── docs/
    ├── architecture.html     # Interactive visual architecture & contract specification
    └── dockerhub_overview.md # Docker Hub repository overview for rioriost/pggql-tools
```

---

## 🧪 Building from Source & Running Tests

### Prerequisites

- **Go**: `1.24+` (module built with Go standard toolchain)
- **Container Runtime** (for E2E tests against `pggql` on PostgreSQL 18 & 19): [Apple `container`](https://github.com/apple/container) or `docker`
- **Lean 4** (optional, for verifying formal proofs in `formal/Migration.lean`): `leanprover/lean4`

### Build, Unit Test, Vet & Package Commands

```bash
# Build the binary into ./bin/pggql-tools
make build

# Run all Go unit and integration tests
make test

# Run static analysis
make vet

# Verify Lean 4 formal proofs (zero sorry)
lean formal/Migration.lean
```

Additional packaging and container targets (when building release artifacts):

```bash
# Build multi-arch container image, run containerized E2E tests, or build Debian .deb package
make test-formal
make docker-build
make docker-test
make package-deb
```

### Running End-to-End Tests Against PostgreSQL 18 & 19 and Azure Cosmos DB

```bash
# Start pggql on PostgreSQL 18 and PostgreSQL 19
docker run -d --name pggql-pg18 -e POSTGRES_PASSWORD=postgres -p 5432:5432 rioriost/pggql:pg18
docker run -d --name pggql-pg19 -e POSTGRES_PASSWORD=postgres -p 5433:5432 rioriost/pggql:pg19

# Run the test suite against the live target instances
export PGGQL_TARGET_DSN="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
go test -v ./...

# Optional: Provision ephemeral Azure Cosmos DB (NoSQL + Gremlin) test resources via Bicep
az deployment group create \
  --resource-group <your-rg> \
  --template-file infra/main.bicep \
  --parameters principalId="$(az ad signed-in-user show --query id -o tsv)"
```

---

## 📐 Formal Specifications & Machine-Checked Verification

All core data-integrity invariants in `pggql-tools` are specified in `spec/MIG-01..04.md` and mechanically verified in **Lean 4** ([`formal/Migration.lean`](formal/Migration.lean), zero `sorry`) and **TLA+** ([`formal/tla/Recovery.tla`](formal/tla/Recovery.tla)).

| Contract / Artifact | Formal Theorem / Invariant | Verified Property |
| :--- | :--- | :--- |
| [`spec/MIG-01-type-mapping.md`](spec/MIG-01-type-mapping.md)<br>[`formal/Migration.lean`](formal/Migration.lean) | **T1**: `unpack_pack_id`<br>**T2**: `pack_int32Min_promotes_to_decimal` | Every `Scalar` (`bool`, `int32`, `float64Bits`, `utf8`, `decimal`) round-trips losslessly through `native-typed-v3` tags `0x11..0x15`, and `-2147483648` (`INT32_MIN`) promotes deterministically to `GQL_PROPERTY_EXACT` (`0x15`) with `scale = 0`. |
| [`spec/MIG-02-key-mapping.md`](spec/MIG-02-key-mapping.md)<br>[`formal/Migration.lean`](formal/Migration.lean) | **T3**: `decodeKey_encodeKey` & `encodeKey_injective`<br>**T4**: `IdMap.toDst_injective`<br>**T5**: `mapEdge_preserves_endpoints`, `unmapEdge_mapEdge_id`, `mapEdge_injective` | Tag-prefixed (`0x01..0x04`), length-delimited canonical keys never collide across types or composite boundaries; `IdMap` is a strict bijection; edge mapping preserves endpoints homomorphically as well as parallel edges and self-loops. |
| [`spec/MIG-03-recovery.md`](spec/MIG-03-recovery.md)<br>[`formal/Migration.lean`](formal/Migration.lean)<br>[`formal/tla/Recovery.tla`](formal/tla/Recovery.tla) | **T6**: `applyBatch_idempotent`<br>**TLA+ Safety**: `NoDuplicateNodes`, `NoDanglingEdges`, `NoUncompactedDeltaOnVerify`, `PublishedImpliesVerified` | Replaying a committed batch after a crash or lost commit ACK is a strict no-op (`applyBatch (applyBatch st b) b = applyBatch st b`), and no graph can reach `VERIFIED` or `PUBLISHED` with uncompacted `_adj_delta` rows or unverified epochs. |
| [`spec/MIG-04-equivalence.md`](spec/MIG-04-equivalence.md) | 3-Tier Graph Isomorphism Specification | Defines vertex/edge bijections $\phi_V, \phi_E$, tag-dispatched SQL scalar extraction, full-scan SHA-256 multiset comparison, and ISO GQL traversal equivalence. |

---

## 🏗️ Production-Scale Qualification (`tiny` – `P3`: Up to 560M Records / Route)

`pggql-tools` is continuously qualified end-to-end across **5 deterministic Supply-Chain graph scales** (`seed = 20260829`, 9 vertex labels, 9 edge types, all 5 `native-typed-v3` scalar tags `0x11..0x15`), **7 source systems** (`csv`, `postgres`, `age` 1.7, `neo4j44` 4.4.48, `neo4j526` 5.26.30, `cosmos` NoSQL, `gremlin` Cosmos Gremlin), and **2 live targets** (`pggql` on PostgreSQL 18 & PostgreSQL 19), including mid-flight fault-injection recovery (`F1` `SIGKILL` at $\ge 40\%$, `F2` target PostgreSQL disruption, `F3` Neo4j container restart, `F4` Cosmos DB HTTP `429` rate-limit backoff).

| Wave | Scale | Vertices | Edges | Total Records / Route | Routes Executed | Duplicate V/E | Canonical Range Merkle `RootSHA256` | Evidence |
| :--- | :--- | ---: | ---: | ---: | :---: | :---: | :--- | :--- |
| **Wave 0** (Local) | `tiny` | 160 | 400 | 560 | `9 / 9 PASS` | `0 / 0` | `c92843d7a764aeeb...` | [`results/wave0/SUMMARY.md`](production-simulation/results/wave0/SUMMARY.md) |
| **Wave 1** (Azure) | `tiny` + `P0` | 100,000 | 358,000 | 458,000 | `34 / 34 PASS` | `0 / 0` | `3a31d020a4ec2d94...` | [`results/wave1/SUMMARY.md`](production-simulation/results/wave1/SUMMARY.md) |
| **Wave 2** (Azure) | `P1` | 1,600,000 | 4,000,000 | 5,600,000 | `20 / 20 PASS` | `0 / 0` | `04f9889aa4d902fa...` | [`results/wave2/SUMMARY.md`](production-simulation/results/wave2/SUMMARY.md) |
| **Wave 3** (Azure) | `P2` | 16,000,000 | 40,000,000 | 56,000,000 | `20 / 20 PASS` | `0 / 0` | `e4e3b00b99028ebc...` | [`results/wave3/SUMMARY.md`](production-simulation/results/wave3/SUMMARY.md) |
| **Wave 4** (Azure) | `P3` | 160,000,000 | 400,000,000 | 560,000,000 (5.92B props) | `20 / 20 PASS` | `0 / 0` | `3126f35c646a8e38...` | [`results/wave4/SUMMARY.md`](production-simulation/results/wave4/SUMMARY.md) |

See [`production-simulation/README.md`](production-simulation/README.md) for the multi-region Azure Bicep harness, fault-injection suite, and signed teardown verification receipt.

---

## 📚 Documentation Index, Contributing & License

### Documentation Index

| Document | English | 日本語 (Japanese) |
| :--- | :--- | :--- |
| **Main Overview & Quick Start** | [README.md](README.md) | [README.ja.md](README.ja.md) |
| **Interactive Architecture Specification** | [docs/architecture.html](docs/architecture.html) | [docs/architecture.html](docs/architecture.html) |
| **Source Connectors Guide** | [docs/connectors_en.md](docs/connectors_en.md) | [docs/connectors_ja.md](docs/connectors_ja.md) |
| **Developer & Internals Guide** | [docs/developer_guide_en.md](docs/developer_guide_en.md) | [docs/developer_guide_ja.md](docs/developer_guide_ja.md) |
| **Production-Scale Simulation (`tiny`–`P3`)** | [production-simulation/README.md](production-simulation/README.md) | — |
| **Docker Hub Overview** | [docs/dockerhub_overview.md](docs/dockerhub_overview.md) | — |
| **Normative Migration Contracts (`MIG-01`–`MIG-04`)** | [spec/MIG-01-type-mapping.md](spec/MIG-01-type-mapping.md) · [MIG-02](spec/MIG-02-key-mapping.md) · [MIG-03](spec/MIG-03-recovery.md) · [MIG-04](spec/MIG-04-equivalence.md) | — |
| **Formal Proofs (Lean 4 & TLA+)** | [formal/Migration.lean](formal/Migration.lean) · [formal/tla/Recovery.tla](formal/tla/Recovery.tla) | — |

### Contributing, Governance & License

- **Contributing Guide**: [CONTRIBUTING.md](CONTRIBUTING.md)
- **Security Policy**: [SECURITY.md](SECURITY.md)
- **Code of Conduct**: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- **Changelog**: [CHANGELOG.md](CHANGELOG.md)
- **License**: Released under the [MIT License](LICENSE).
