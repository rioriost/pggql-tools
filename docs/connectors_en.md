# pggql-tools Source Connector Reference

**English** | [日本語](connectors_ja.md) | [README](../README.md)

This document provides the complete technical and configuration reference for all five source connectors in **pggql-tools** (`csv`, `postgres`, `age`, `neo4j`, and `cosmos`), together with the normative **Canonical Type & Numeric Normalization Rules (`MIG-01`)** and **Canonical Key Encoding (`MIG-02`)** shared across every connector.

---

## Table of Contents

1. [Connector Architecture Overview](#1-connector-architecture-overview)
2. [Connector 1: CSV (`kind: csv`)](#2-connector-1-csv-kind-csv)
3. [Connector 2: PostgreSQL Relational (`kind: postgres`)](#3-connector-2-postgresql-relational-kind-postgres)
4. [Connector 3: Apache AGE (`kind: age`)](#4-connector-3-apache-age-kind-age)
5. [Connector 4: Neo4j 4.4 & 5.x (`kind: neo4j`)](#5-connector-4-neo4j-44--5x-kind-neo4j)
6. [Connector 5: Azure Cosmos DB (`kind: cosmos`)](#6-connector-5-azure-cosmos-db-kind-cosmos)
   - [Mode A: NoSQL Document + RFC 6901 JSON Pointer Mode (`mode: nosql`)](#mode-a-nosql-document--rfc-6901-json-pointer-mode-mode-nosql)
   - [Mode B: Cosmos DB Gremlin Graph Mode (`mode: gremlin`)](#mode-b-cosmos-db-gremlin-graph-mode-mode-gremlin)
   - [Cosmos DB authentication](#cosmos-db-authentication)
7. [Canonical Type & Numeric Normalization Rules (`MIG-01`)](#7-canonical-type--numeric-normalization-rules-mig-01)
8. [Canonical Source Key Encoding & Bijection (`MIG-02`)](#8-canonical-source-key-encoding--bijection-mig-02)

---

## 1. Connector Architecture Overview

Every source connector in `internal/source/*` implements the unified `source.Reader` (`SourceReader`) interface (`internal/source/source.go`):

- **`Inspect(ctx)`**: Computes a deterministic `SourceFingerprint`, estimates total node and edge counts, and reports resumability (`SupportsResume: true`).
- **`OpenNodes(ctx, cursor)`**: Opens a deterministic, forward-only `NodeIterator` positioned immediately after the persisted JSON cursor token (`pgt_meta.migration_job.last_node_cursor`).
- **`OpenEdges(ctx, cursor)`**: Opens a deterministic, forward-only `EdgeIterator` positioned immediately after the persisted JSON cursor token (`pgt_meta.migration_job.last_edge_cursor`).

| Source Kind | Package | Transport / Driver | Resumable Cursor & Parallel Partitioning Mechanism |
| :--- | :--- | :--- | :--- |
| **`csv`** | `internal/source/csv` | Local UTF-8 CSV streaming (`encoding/csv`) | File index and row offset |
| **`postgres`** | `internal/source/postgres` | `pgx/v5` (`REPEATABLE READ READ ONLY`) | Single-column key or row offset |
| **`age`** | `internal/source/age` | `pgx/v5` (`ag_catalog` + backing relation scan) | Parallel 64-bit `graphid` range slicing + keyset pagination (`WHERE id::text::int8 > $1`) |
| **`neo4j`** | `internal/source/neo4j` | `neo4j-go-driver/v6` (Bolt v4.4 & v5 `bolt://`, `neo4j+s://`) | Property key or internal ID |
| **`cosmos`** | `internal/source/cosmos` | `azcosmos` + `azidentity` (NoSQL & Gremlin dual-mode) | Multi-container `PartitionKeyRanges` round-robin parallel units + `ContinuationToken` & keyset cursor |

Set `PGGQL_TARGET_DSN` and any source environment variables referenced below before running `plan`. Replace the dataset and snapshot identifiers and keep that source version frozen through verification.

## 2. Connector 1: CSV (`kind: csv`)

CSV files are read in file order, using UTF-8 column headers.

### Key Capabilities

1. **Header-Based Column Mapping & Validation**:
   - Automatically strips leading UTF-8 BOM (`\uFEFF`) from the first header cell.
   - Duplicate headers are rejected.
   - Use `fromColumn` and `toColumn` for edge endpoints and `labelsColumn` and `labelsSeparator` for node labels.
2. **Deterministic Resumption**:
   - Persists `{"mappingIndex": <int>, "rowNumber": <int64>}` in `pgt_meta.migration_job` after every committed batch.
   - On `pggql-tools resume`, skips completed CSV files (`mappingIndex`) and fast-forwards to the exact `rowNumber` offset without re-emitting already committed rows.
3. **Explicit Type Coercion**:
   - Empty cells, `NULL` and the configured `nullValue` are omitted from properties. Map dates and JSON text as `string` or convert them before migration.

### Supported CSV Property Types

| `type` in `job.yaml` | Coercion & Validation Rules (`internal/source/csv/reader.go`) | Target `pggql` Wire Tag |
| :--- | :--- | :--- |
| `string` / `text` / `""` | Validates UTF-8; preserves embedded `U+0000` if present. | `0x14` (`GQL_PROPERTY_STRING`) |
| `int` / `int64` / `integer` / `bigint` | Parses base-10 signed 64-bit integer (`strconv.ParseInt(raw, 10, 64)`). Values in `[-2147483647, +2147483647]` pack as `0x12`; `-2147483648` (`INT32_MIN`) and values outside 32-bit range promote to `0x15` (`scale = 0`). | `0x12` (`GQL_PROPERTY_INT`) or `0x15` (`GQL_PROPERTY_EXACT`) |
| `float` / `float64` / `double` | Parses IEEE-754 binary64 (`strconv.ParseFloat(raw, 64)`). Rejects `NaN` and `±Infinity`; preserves `-0.0` vs `+0.0`. | `0x13` (`GQL_PROPERTY_FLOAT`) |
| `decimal` / `numeric` | Parses exact base-10 decimal (`model.ParseDecimal`), preserving trailing fractional zeros (e.g., `"125.5000"` keeps `scale = 4`). | `0x15` (`GQL_PROPERTY_EXACT`) |
| `bool` / `boolean` | `strconv.ParseBool` (e.g. `true`, `false`, `1`, `0`) | `0x11` |

### `job.yaml` Example (`kind: csv`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  csv:
    delimiter: ","
    nodes:
      - scope: "accounts"
        path: ./datasets/finbench/accounts.csv
        keyColumn: account_id
        labels: ["Account"]
        labelsColumn: extra_labels
        labelsSeparator: ";"
        properties:
          owner_name:
            column: "owner_name"
            type: "string"
          tier_code:
            column: "tier_code"
            type: "int64"
          balance:
            column: "balance"
            type: "decimal"
          risk_score:
            column: "risk_score"
            type: "float64"
          is_blocked:
            column: "is_blocked"
            type: "bool"
    edges:
      - scope: "transfers"
        path: ./datasets/finbench/transfers.csv
        keyColumn: transfer_id
        label: "TRANSFERRED_TO"
        fromScope: "accounts"
        fromColumn: from_account_id
        toScope: "accounts"
        toColumn: to_account_id
        directed: true
        properties:
          amount:
            column: "amount"
            type: "decimal"
          tx_time:
            column: "tx_time"
            type: string
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "finbench"
mapping:
  labels: deduplicate
limits:
  batchRows: 10000
  batchBytes: 33554432
```

---

## 3. Connector 2: PostgreSQL Relational (`kind: postgres`)

Use read-only queries against a stable dataset.

### Key Capabilities

1. The reader uses read-only repeatable-read transactions. A resumed job opens a new transaction.
2. Each mapping uses one `keyColumn`. For a composite identifier, project a stable, unique scalar in the SQL query and use the same representation for the corresponding edge endpoints.
3. **Lossless `pgtype.Numeric` Conversion (`formatPgNumeric`)**:
   - Converts PostgreSQL `NUMERIC` (`pgtype.Numeric`) directly from its `Int * 10^Exp` representation into exact base-10 text with full trailing-zero scale preservation (`model.ParseDecimal`). Rejects PostgreSQL `NUMERIC 'NaN'` with `ERR_NONFINITE_FLOAT`.

### `job.yaml` Example (`kind: postgres`)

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
  graph: "crm_graph"
```

---

## 4. Connector 3: Apache AGE (`kind: age`)

The Apache AGE connector (`internal/source/age/reader.go`) migrates graphs directly from Apache AGE (`ag_catalog`) on PostgreSQL into native `pggql` `native-typed-v3` storage at full relational scan speed—bypassing slow openCypher query parsing on the source database.

### Key Capabilities

1. **Direct Catalog Inspection (`ag_catalog.ag_graph` & `ag_catalog.ag_label`)**:
   - Queries `ag_catalog.ag_graph` and `ag_catalog.ag_label` to discover all vertex (`kind = 'v'`) and edge (`kind = 'e'`) label backing tables:
     ```sql
     SELECT l.name, l.id, l.kind, l.relation::pg_catalog.text
     FROM ag_catalog.ag_label l
     JOIN ag_catalog.ag_graph g ON l.graph = g.graphid
     WHERE g.name = $1
     ORDER BY l.id ASC;
     ```
   - Automatically skips internal `_ag_label_vertex` and `_ag_label_edge` base parent tables when concrete user label relations exist, or falls back to `_ag_label_vertex` / `_ag_label_edge` when vertices/edges reside only in the base tables.
   - Builds an in-memory map `labelByID` (`int32 -> label_name`) so edge `start_id` and `end_id` 64-bit `graphid` values can be resolved to their corresponding vertex labels if needed (`extractGraphIDLabelID(rawID) = int32(uint64(rawID) >> 48)`).
2. **Fast Relational Backing Table Reads (`ONLY <relation>`) & 64-Bit `graphid` Ordering**:
   - Queries each label's physical relation using `FROM ONLY <relation>` (preventing duplicate rows from PostgreSQL table inheritance).
   - Preserves deterministic 64-bit `graphid` ordering and keyset pagination:
     ```sql
     -- Vertex extraction
     SELECT id::pg_catalog.text::pg_catalog.int8, properties::pg_catalog.text
     FROM ONLY "my_graph"."Person"
     WHERE id::pg_catalog.text::pg_catalog.int8 > $1
     ORDER BY id::pg_catalog.text::pg_catalog.int8 ASC
     LIMIT $2;

     -- Edge extraction
     SELECT id::pg_catalog.text::pg_catalog.int8,
            start_id::pg_catalog.text::pg_catalog.int8,
            end_id::pg_catalog.text::pg_catalog.int8,
            properties::pg_catalog.text
     FROM ONLY "my_graph"."KNOWS"
     WHERE id::pg_catalog.text::pg_catalog.int8 > $1
     ORDER BY id::pg_catalog.text::pg_catalog.int8 ASC
     LIMIT $2;
     ```
   - Encodes every AGE 64-bit `graphid` into a canonical `NewInt64Key(KindNode, "age", rawID)` (`KeyTypeInt64 = 0x01`), guaranteeing that edge `start_id` and `end_id` resolve in $O(1)$ against `pgt_meta.id_map`.
3. **`agtype` Property Decoding (`DecodeAgtypeProperties` & `normalizeAgtypeToJSON`)**:
   - Apache AGE serializes properties as `agtype` text containing type annotations such as `{"balance": 1250.7500::numeric, "tag": "vip"}::vertex`.
   - `normalizeAgtypeToJSON` tracks string literals and escape sequences while transforming `<number>::numeric` tokens into structured sentinel objects `{"$agtype_numeric":"<number>"}` and stripping `::vertex`, `::edge`, and `::path` suffixes.
   - `convertAgtypeValue` converts `$agtype_numeric` sentinels via `model.ParseDecimal` into `ValDecimal` (`GQL_PROPERTY_EXACT` `0x15` with exact scale), integers into `ValInt64`, floats into `ValFloat64`, booleans into `ValBool`, and strings into `ValString`.

### `job.yaml` Example (`kind: age`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: age
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  dsnEnv: PGGQL_SOURCE_DSN
  age:
    graphName: social_network
    fetchRows: 5000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "social_network"
mapping:
  labels: deduplicate
```

---

## 5. Connector 4: Neo4j 4.4 & 5.x (`kind: neo4j`)

The Neo4j connector (`internal/source/neo4j/reader.go`) connects to **Neo4j 4.4+** and **Neo4j 5.x** (Community & Enterprise) over the official Neo4j Go Driver (`github.com/neo4j/neo4j-go-driver/v6`) using Bolt v4.4 and v5 (`bolt://`, `bolt+s://`, `neo4j://`, `neo4j+s://`).

### Key Capabilities

1. **Bolt v4.4 / v5 Read-Mode Sessions**:
   - Opens `neo4j.AccessModeRead` sessions scoped to `database` (defaults to `"neo4j"`).
   - Store the Bolt URI in `NEO4J_URI` and credentials in `NEO4J_AUTH`.
2. **Deterministic Keyset Pagination & Parallel Per-Label Slicing**:
   - Use stable keys and keep the dataset frozen when using internal IDs.
3. **Multi-Label Vertex & Directed Relationship Extraction**:
   - Extracts full multi-label sets `labels(n)` (`1..16` labels, lexicographically sorted and validated via `model.NormalizeNodeLabels`) and `properties(n)`.
   - Extracts directed relationships `MATCH (s)-[r]->(t)` with relationship type `type(r)`, endpoints `s` and `t`, and `properties(r)`.
   - Convert unsupported values to scalar properties before migration.

### `job.yaml` Example (`kind: neo4j`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: neo4j
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  uriEnv: NEO4J_URI
  authEnv: NEO4J_AUTH
  database: neo4j
  neo4j:
    fetchRows: 5000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "neo4j_migrated"
mapping:
  labels: deduplicate
```

---

## 6. Connector 5: Azure Cosmos DB (`kind: cosmos`)

The Azure Cosmos DB connector (`internal/source/cosmos/reader.go`) is a dual-mode high-throughput extractor built on the Azure SDK for Go (`github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos` and `sdk/azidentity`). It supports both:

- **Mode A: NoSQL Document + RFC 6901 JSON Pointer Mode (`mode: nosql`)**
- **Mode B: Cosmos DB Gremlin Graph Mode (`mode: gremlin`)**

---

### Mode A: NoSQL Document + RFC 6901 JSON Pointer Mode (`mode: nosql`)

In NoSQL mode, arbitrary hierarchical JSON documents in one or more Cosmos DB containers are mapped to graph vertices and edges using **RFC 6901 JSON Pointers**.

#### 1. Gateway-Compatible Cross-Partition Projection & `ContinuationToken` Pagination (`cosmosOpenPage` / `stripOrderBy`)

The reader strips `ORDER BY` before querying. It tracks continuation tokens and consumed documents per scan unit. Preserve the original containers and document order for resume.

#### 2. RFC 6901 JSON Pointer Extraction (`ExtractJSONPointer`)

- Every pointer starts with `/` (e.g., `/meta/key`, `/profile/tier`, `/address/city`, `/items/0/sku`).
- Implements RFC 6901 unescaping in exact order: `~1` $\to$ `/` and `~0` $\to$ `~` (`unescapeJSONPointerToken`).
- Supports navigating nested JSON objects (`map[string]any`) and 0-based array indices (`[]any`).
- Map individual properties with `properties.<name>.pointer`.

#### `job.yaml` Example (`kind: cosmos`, Mode A: `nosql`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  cosmos:
    endpoint: "https://pgt-cosmos-prod.documents.azure.com:443/"
    database: "pggqltools"
    mode: "nosql"                     # Mode A: NoSQL Document + JSON Pointer Mode
    pageSize: 1000
    nodes:
      - scope: "entities"
        container: "vertices"
        keyPointer: "/meta/key"
        labelsPointer: "/meta/labels"
        query: SELECT * FROM c WHERE IS_DEFINED(c.meta.key)
        properties:
          name:
            pointer: "/payload/name"
            type: "string"
          tier:
            pointer: "/profile/tier"
            type: "string"
          city:
            pointer: "/address/city"
            type: "string"
          min_i32:
            pointer: "/payload/min_i32"
            type: "int64"
          salary:
            pointer: "/payload/salary"
            type: "decimal"
    edges:
      - scope: "relations"
        container: edges
        query: SELECT * FROM c
        keyPointer: "/id"
        labelPointer: "/rel/label"
        fromScope: "entities"
        fromPointer: "/rel/from"
        toScope: "entities"
        toPointer: "/rel/to"
        directed: true
        properties:
          role:
            pointer: "/props/role"
            type: "string"
          since:
            pointer: "/props/since"
            type: "int64"
          allocation:
            pointer: "/props/allocation"
            type: "decimal"
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "cosmos_nosql_graph"
mapping:
  labels: deduplicate
```

---

### Mode B: Cosmos DB Gremlin Graph Mode (`mode: gremlin`)

Azure Cosmos DB for Apache Gremlin stores vertices and edges as native JSON documents inside a standard Cosmos DB container. However, reading large graphs through the Gremlin WebSocket endpoint (`wss://...:443/`) incurs heavy TinkerPop GraphSON serialization overhead and severe RU/s throttling.

**Mode B (`mode: gremlin`) reads the underlying Cosmos DB Gremlin container directly via the NoSQL SDK at full native RU throughput.**

#### 1. Gremlin Vertex Document Format & Unwrapping (`ParseGremlinNodeDocument`)

Cosmos DB Gremlin stores vertices in the following internal format:

```json
{
  "id": "v-person-101",
  "label": "Person",
  "partitionKey": "entity",
  "properties": {
    "name": [{ "id": "prop-1", "value": "Alice" }],
    "min_i32": [{ "id": "prop-2", "value": -2147483648 }],
    "salary": [{ "id": "prop-3", "value": "125000.5000" }]
  }
}
```

- `IsGremlinEdgeDocument(doc)` returns `false` (no `_isEdge: true` field).
- `unwrapGremlinVertexProperty` unwraps single-cardinality Gremlin property arrays `[{"id": "...", "value": <val>}]` directly into `<val>`, while preserving multi-property lists if multiple elements exist.
- Extracts `id` $\to$ `NewUTF8Key(KindNode, scope, id)` and `label` (plus optional `labels`) $\to$ `NodeRecord.Labels`.

#### 2. Gremlin Edge Document Format & Unwrapping (`ParseGremlinEdgeDocument`)

Cosmos DB Gremlin stores edges in the same container with `_isEdge: true`:

```json
{
  "id": "e-knows-1",
  "label": "KNOWS",
  "_isEdge": true,
  "_vertexId": "v-person-101",
  "_vertexLabel": "Person",
  "_sink": "v-person-102",
  "_sinkLabel": "Person",
  "partitionKey": "entity",
  "properties": {
    "since": 2020,
    "weight": "0.7500"
  }
}
```

- `IsGremlinEdgeDocument(doc)` checks `_isEdge == true` (or presence of both `_sink` and `_vertexId`).
- Maps `_vertexId` $\to$ `SrcKey`, `_sink` $\to$ `DstKey`, `label` $\to$ `EdgeRecord.Label`, and unwraps `properties` via `unwrapGremlinEdgeProperty`.

#### `job.yaml` Example (`kind: cosmos`, Mode B: `gremlin`)

```yaml
apiVersion: pggql.tools/v1alpha1
source:
  kind: cosmos
  dataset: demo
  snapshot: demo-v1
  consistency: frozen
  cosmos:
    endpoint: "https://pgt-cosmos-prod.documents.azure.com:443/"
    database: "pggqltools"
    mode: gremlin
    gremlin:
      container: gremlin
      partitionKeyProperty: partitionKey
      propertyTypes: {salary: decimal, weight: decimal, allocation: decimal}
    pageSize: 1000
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: "cosmos_gremlin_graph"
mapping:
  labels: deduplicate
```

---

### Cosmos DB authentication

Choose a credential for reading Cosmos DB.

1. **Passwordless Microsoft Entra ID Data-Plane RBAC (Recommended for Production)**:
   - Leave `source.authEnv` unset and clear `COSMOS_KEY` and `AZURE_COSMOS_KEY` to use DefaultAzureCredential.
   - Uses `azidentity.NewDefaultAzureCredential(nil)`, supporting Azure CLI (`az login`), Managed Identity, Workload Identity Federation, and Environment credentials.
   - Designed for hardened Azure Cosmos DB accounts with **`disableLocalAuth: true`** (local master keys disabled) and **Network Security Perimeter (NSP)** enabled.
   - Requires the principal to hold the **Cosmos DB Built-in Data Reader** role definition (`00000000-0000-0000-0000-000000000001`) or **Cosmos DB Built-in Data Contributor** (`00000000-0000-0000-0000-000000000002`) on the Cosmos DB account (`infra/modules/cosmos-data.bicep`).
2. **Account key**
   - Set `source.authEnv` to the name of the environment variable holding the key, such as `COSMOS_KEY`.

---

## 7. Canonical Type & Numeric Normalization Rules (`MIG-01`)

All five connectors normalize source property values into the canonical `model.Value` domain (`internal/model/model.go`) before packing them into `pggql` `native-typed-v3` `gql.property_scalar` wire tags (`0x11..0x15`).

### Wire Tag Mapping Table

| `model.ValueKind` | `pggql` Wire Tag (`native-typed-v3`) | SQL Packing Expression (`internal/target/pggql/writer.go`) | Verification Unpacking (`internal/verify/verifier.go`) |
| :--- | :--- | :--- | :--- |
| **`ValBool`** | `0x11` (`GQL_PROPERTY_BOOL`, decimal `17`) | `gql.pack_property_scalar(val::boolean)` | `gql.unpack_property_scalar_text(u.val)` (`"true"` / `"false"`) |
| **`ValInt64` in `[-2147483647, +2147483647]`** | `0x12` (`GQL_PROPERTY_INT`, decimal `18`) | `gql.pack_property_scalar(val::bigint)` | `gql.unpack_property_numeric_text(u.val)` |
| **`ValFloat64`** (finite IEEE-754) | `0x13` (`GQL_PROPERTY_FLOAT`, decimal `19`) | `gql.pack_property_scalar(val::double precision)` | `gql.unpack_property_numeric_text(u.val)` (preserves `-0.0` vs `+0.0`) |
| **`ValString`** (valid UTF-8) | `0x14` (`GQL_PROPERTY_STRING`, decimal `20`) | `gql.pack_property_scalar(val::text)` | `gql.unpack_property_scalar_text(u.val)` (preserves embedded `U+0000`) |
| **`ValDecimal`** & **Out-of-Range `ValInt64`** | `0x15` (`GQL_PROPERTY_EXACT`, decimal `21`) | `gql.pack_property_scalar(val::numeric)` / `gql.pack_property_scalar(val::bigint)` | `gql.unpack_property_numeric_text(u.val)` + `scale(gql.unpack_property_numeric(u.val))` |

### Critical Rule 1: `INT32_MIN` (`-2147483648`) Promotion to `GQL_PROPERTY_EXACT` (`0x15`)

In `pggql`'s C storage engine (`src/record.c`), compact 32-bit integers (`GQL_PROPERTY_INT`, tag `0x12`) use the symmetric range `[-2147483647, +2147483647]` (`-INT32_MAX .. +INT32_MAX`).

- Consequently, **`-2147483648` (`INT32_MIN`, `-2^31`) is NOT stored as `0x12` (`GQL_PROPERTY_INT`)**.
- Instead, `gql.pack_property_scalar((-2147483648)::bigint)` promotes `-2147483648` to **`0x15` (`GQL_PROPERTY_EXACT`)** with `scale = 0`, identical to 64-bit integers outside `[-2147483647, +2147483647]`.
- `model.Value.WriteCanonicalDigest` and `formal/Migration.lean` (`pack_int32Min_promotes_to_decimal`) implement this exact boundary rule (`numericRuleVersion: "rc3-numeric-v1"`), ensuring source and target SHA-256 digests match bit-for-bit on `-2147483648`.

### Critical Rule 2: `DECIMAL` Trailing-Zero Scale Normalization (`ParseDecimal` / `DecimalNormalizedText`)

When migrating financial or scientific decimals (e.g., `12345678901234567890.1250` or `0.0000`):

- `model.ParseDecimal` parses the exact base-10 string into `(Coefficient *big.Int, Scale int32, Text string)` without converting through `float64`.
- Trailing fractional zeros (`Scale = 4` in `"12345678901234567890.1250"` and `"0.0000"`) are preserved in `DecimalValue.Scale` and `DecimalValue.DecimalNormalizedText()` (`coeff * 10^(-scale)`).
- During `verify`, `internal/verify/verifier.go` extracts both `gql.unpack_property_numeric_text(u.val)` and `scale(gql.unpack_property_numeric(u.val))` so that `12.50` (`scale = 2`) and `12.5000` (`scale = 4`) are distinguished.

---

## 8. Canonical Source Key Encoding & Bijection (`MIG-02`)

The ledger stores node keys in `pgt_meta.id_map` and edge keys in `pgt_meta.edge_map`. `Key.CanonicalBytes()` uses the following format.

```text
version (0x01) | kind (1 byte) | scope length (uint16 BE) | scope (UTF-8) | key type (1 byte) | payload
```

- `0x01` (int64) and `0x03` (AGE graphid) store 8-byte big-endian values.
- `0x02` (UTF-8) stores a 4-byte length followed by the string bytes. Key type and scope distinguish otherwise identical keys.
