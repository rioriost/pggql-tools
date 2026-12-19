# pggql-tools — Offline, Batch-First, Resumable Graph Migration & Equivalence Verification CLI for PostgreSQL `pggql`

[![Target Engine: pggql 1.0.0+ (ISO GQL)](https://img.shields.io/badge/Target_Engine-pggql_1.0.0%2B_(ISO_GQL)-007ec6?logo=postgresql&logoColor=white)](https://github.com/rioriost/pggql)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18_%7C_19-336791?logo=postgresql&logoColor=white)](https://hub.docker.com/r/rioriost/pggql)
[![Formal Proofs](https://img.shields.io/badge/Formal_Proofs-Lean_4_%7C_TLA%2B-2ea44f)](https://github.com/rioriost/pggql-tools/tree/main/formal)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://github.com/rioriost/pggql-tools/blob/main/LICENSE)

**`rioriost/pggql-tools`** is the official containerized property-graph migration, high-throughput bulk-loading, and 3-tier cryptographic equivalence-verification toolkit for **[`pggql`](https://hub.docker.com/r/rioriost/pggql)** (`pg_gql`), the native **ISO/IEC 39075:2024 (GQL)** graph database engine for **PostgreSQL 18 and 19**.

It migrates property graphs in parallel from **CSV files**, **PostgreSQL relational tables**, **Apache AGE**, **Neo4j 4.4+ & 5.x**, and **Azure Cosmos DB (NoSQL JSON Pointer & Gremlin APIs)** into `pggql` (`native-typed-v3` storage) with bounded memory, crash-safe batch resumability, and zero application downtime — qualified up to **`560,000,000` records (`5.92B` scalar properties) per route** (`103 / 103 PASS`).

---

## What Problem Does `pggql-tools` Solve?

1. **Bijective Identity & Endpoint Unification (`MIG-02`)**: Maps heterogeneous source keys (AGE 64-bit `graphid`, Neo4j `elementId`/business keys, Cosmos DB `(partitionKey, id)` or Gremlin vertices, composite SQL keys) onto internal `gql.graphid` values via `pgt_meta.id_map` without raw ID casting or collisions.
2. **Lossless `native-typed-v3` Property Packing (`MIG-01`)**: Preserves exact scalar types across `gql.property_map` wire tags (`0x11..0x15`), promotes `INT32_MIN` (`-2147483648`) to `GQL_PROPERTY_EXACT` (`0x15`), preserves IEEE-754 `-0.0` vs `+0.0`, and maintains exact `DECIMAL` scale.
3. **Bounded-Memory `COPY` Streaming & Compaction**: Streams batches via `pgx.CopyFrom` into temporary staging tables, resolves edge endpoints via set-based SQL CTEs, and executes `gql.compact()` to build compressed `chunk-v2` adjacency lists.
4. **Crash-Safe Resumability (`MIG-03`)**: Commits each batch and its SHA-256 digest atomically in `pgt_meta`, allowing interrupted loads to resume (`pggql-tools resume`) without duplicate nodes or dangling edges.
5. **3-Tier Equivalence Verification Before Cutover (`MIG-04`)**: Verifies structural counts/degree histograms (Tier 1), 100% full-scan canonical SHA-256 multiset digests (Tier 2), and live ISO GQL `gql.query` traversals (Tier 3) before `publish` allows cutover.

---

## Supported Tags and Architectures

All `rioriost/pggql-tools` images are multi-architecture manifests built for **`linux/amd64`** and **`linux/arm64`** (Apple Silicon, AWS Graviton).

| Tag | Architectures | Description |
| :--- | :--- | :--- |
| **`latest`** | `linux/amd64`, `linux/arm64` | Latest stable General Availability build of `pggql-tools` (Recommended) |
| **`1.0.1`**, **`v1.0.1`** | `linux/amd64`, `linux/arm64` | Stable patch release for `pg_gql` 1.0.0 on PostgreSQL 18 and 19 |
| **`1.0.0`**, **`v1.0.0`** | `linux/amd64`, `linux/arm64` | Pinned `pggql-tools 1.0.0` GA release paired with `rioriost/pggql:1.0.0` |

---

## 60-Second Quick Start (`rioriost/pggql` + `rioriost/pggql-tools`)

### 1. Start a Target `pggql` Database Container

```bash
docker network create pggql-net

docker run -d \
  --name pggql \
  --network pggql-net \
  -e POSTGRES_PASSWORD=postgres \
  -p 5432:5432 \
  rioriost/pggql:latest
```

### 2. Create Sample CSV Files and `job.yaml`

```bash
mkdir -p pggql-demo && cd pggql-demo

cat <<'EOF' > persons.csv
id,name,age
1,Alice,34
2,Bob,29
EOF

cat <<'EOF' > knows.csv
edge_id,src_id,dst_id,since
10,1,2,2022
EOF

cat <<'EOF' > job.yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: demo_social
  snapshot: "2026-12-13"
  consistency: immutable
  csv:
    nodes:
      - path: /work/persons.csv
        scope: Person
        keyColumn: id
        keyType: int64
        labels: ["Person"]
        properties:
          name: { column: name, type: string }
          age:  { column: age,  type: int64 }
    edges:
      - path: /work/knows.csv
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
          since: { column: since, type: int64 }
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: social
  mode: create
  storage: native-typed-v3
EOF
```

### 3. Run `plan`, `load`, `verify`, and `publish`

```bash
# 1. Generate deterministic migration plan
docker run --rm --network pggql-net \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@pggql:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest plan -c /work/job.yaml -o /work/plan.json

# 2. Stream batches into pggql and compact adjacency lists
docker run --rm --network pggql-net \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@pggql:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest load -p /work/plan.json

# 3. Run Tier 1 + Tier 2 + Tier 3 equivalence verification
docker run --rm --network pggql-net \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@pggql:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest verify -p /work/plan.json

# 4. Publish the verified graph
docker run --rm --network pggql-net \
  -e PGGQL_TARGET_DSN="postgres://postgres:postgres@pggql:5432/postgres?sslmode=disable" \
  -v "$(pwd):/work" -w /work \
  rioriost/pggql-tools:latest publish -p /work/plan.json
```

---

## Supported Source Connectors

| `source.kind` | Source System | Key Features |
| :--- | :--- | :--- |
| **`csv`** | Local / mounted CSV files | Custom delimiters, null handling, multi-label splitting, resumable byte/line cursors |
| **`postgres`** | PostgreSQL 12–19 tables/queries | Parallel PK-range slicing (`pk_range`) or `REPEATABLE READ` snapshot streaming, native `numeric`/`int8`/`text` mapping |
| **`age`** | Apache AGE 1.5+ | Parallel 64-bit `graphid` range slicing over `ag_catalog` label tables and `agtype` properties (including `::numeric`) |
| **`neo4j`** | Neo4j 4.4+ & 5.x (Bolt v4.4 / v5) | Parallel per-label indexed keyset slicing (`id_prefix`) over `elementId`, `id`, or business keys, Basic Auth & TLS |
| **`cosmos`** | Azure Cosmos DB (NoSQL & Gremlin) | Multi-container `PartitionKeyRanges` parallel extraction for JSON Pointer (`mode: nosql`) & GraphSON (`mode: gremlin`), passwordless Entra ID RBAC (`DefaultAzureCredential`) or Shared Key |

---

## Docker Compose Example (`pggql` + `pggql-tools`)

```yaml
services:
  pggql:
    image: rioriost/pggql:1.0.0-pg18
    container_name: pggql
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: change_me
      POSTGRES_DB: graphdb
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d graphdb"]
      interval: 5s
      timeout: 3s
      retries: 10

  pggql-tools:
    image: rioriost/pggql-tools:1.0.1
    depends_on:
      pggql:
        condition: service_healthy
    environment:
      PGGQL_TARGET_DSN: "postgres://postgres:change_me@pggql:5432/graphdb?sslmode=disable"
    volumes:
      - ./migration:/work
    working_dir: /work
    command: ["load", "--config", "/work/job.yaml", "--report", "/work/load-report.json"]
```

---

## Documentation & Links

- **GitHub Repository (`pggql-tools`)**: <https://github.com/rioriost/pggql-tools>
- **English README**: <https://github.com/rioriost/pggql-tools/blob/main/README.md>
- **Japanese README (日本語)**: <https://github.com/rioriost/pggql-tools/blob/main/README.ja.md>
- **Target Engine on Docker Hub (`rioriost/pggql`)**: <https://hub.docker.com/r/rioriost/pggql>
- **Target Engine on GitHub (`pggql`)**: <https://github.com/rioriost/pggql>
- **License**: [MIT License](https://github.com/rioriost/pggql-tools/blob/main/LICENSE)
