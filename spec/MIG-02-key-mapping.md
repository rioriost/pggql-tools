# MIG-02: Node Identity Bijection & Endpoint Referential Integrity

- **Contract ID**: `MIG-02`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0-rc3` (`025a04b4d65afc4b5f7c9fa56ee74f3f85651287`), storage format `native-typed-v3`
- **Normative References**:
  - `internal/model/model.go` (`Key`, `ElementKind`, `KeyType`, `CanonicalBytes`, `DecodeKey`)
  - `pggql` `sql/pg_gql--1.0.0.sql` (`<storage_schema>._ids`, `<storage_schema>.nodes`, `<storage_schema>.edges`, `gql._fresh_id`, `gql._visible_endpoints`, `OPERATOR(gql.=)`)

---

## 1. Scope and Identity Principles

`MIG-02` specifies how source node and edge identities are canonically encoded, mapped bijectively onto `pggql` `gql.graphid` identifiers allocated from `<storage_schema>._ids`, and used to resolve edge endpoints (`source`, `target`) without ambiguity or collision.

1. **No Raw Cast to `gql.graphid`**: Source keys (whether Neo4j business keys, CSV strings/integers, PostgreSQL primary keys, AGE `graphid`s, or Cosmos DB document `id`s) MUST NEVER be cast directly into target `gql.graphid`. Target `gql.graphid` values are exclusively allocated via `INSERT INTO <storage_schema>._ids (kind) VALUES ('n'|'e') RETURNING id`.
2. **Type and Namespace Separation**: Integer key `7` and string key `"7"`, or a node key `7` and an edge key `7`, or keys from distinct namespaces (`src_namespace` / `scope`), MUST produce disjoint canonical binary keys.
3. **Parallel Edges and Self-Loops Preserved**: Edge identity is determined solely by the edge's own canonical key, never by `(source, target, label)`. Multiple edges between the same endpoints (`e1 ≠ e2` with identical `(src, dst, label)`) and self-loops (`src = dst`) are preserved 1-to-1.

---

## 2. Canonical Key Wire Encoding (`KeyKind` Tag Prefix `0x01..0x04`)

Every source identity is normalized into an injective binary representation before insertion into the metadata ledger or batch digest calculation.

### 2.1 `KeyKind` / `KeyType` Tag Prefix (`0x01..0x04`)

The type tag byte (`KeyKind` / `KeyType`) discriminates the key payload domain:

| Tag Byte | Variant Name | Payload Encoding | Usage Across Connectors |
| :--- | :--- | :--- | :--- |
| `0x01` | `KeyKindInt64` / `KeyTypeInt64` | 8-byte big-endian two's complement `uint64(int64_val)` | Signed 64-bit business keys (`neo4j`, `csv`, `postgres`, `cosmos`). |
| `0x02` | `KeyKindStr` / `KeyTypeUTF8` | 4-byte big-endian byte length `uint32(len(utf8_bytes))` followed by `utf8_bytes` | UTF-8 string keys (`csv`, `postgres`, `cosmos` document `id`). |
| `0x03` | `KeyKindBytes` / `KeyTypeGraphID` | 8-byte big-endian `graphid` or length-prefixed raw bytes (`uint32(len) || raw`) | Apache AGE `ag_catalog.graphid` (`id::bigint`) or binary key payloads. |
| `0x04` | `KeyKindComposite` | 4-byte big-endian component count `uint32(k)` followed by `k` recursively encoded length-prefixed (`uint32(len_i) || comp_i`) key components | Multi-column composite keys (`postgres`, `csv`, partitioned `cosmos`). |

### 2.2 Envelope Format (`Key.CanonicalBytes()`)

In `internal/model`, a scoped element key wraps the namespace (`scope` / `src_namespace`) and element kind (`'n'` for node, `'e'` for edge) with the `KeyKind` tag:

```text
+---------------+---------------+--------------------+-----------------+---------------+--------------------+
| Version (1 B) | Kind (1 B)    | ScopeLen (2 B BE)  | Scope (UTF-8)   | KeyTag (1 B)  | KeyPayload (var)   |
|     0x01      | 'n' | 'e'     | uint16(len(scope)) | scope bytes     | 0x01 .. 0x04  | tag-specific bytes |
+---------------+---------------+--------------------+-----------------+---------------+--------------------+
```

For composite keys (`0x04`), each component is preceded by its explicit byte length (`uint32` big-endian) and recursive tag-prefixed encoding, preventing concatenation ambiguity (e.g., `["a:b", "c"]` vs `["a", "b:c"]`).

### 2.3 Injectivity Property

For any two keys `k1, k2`:
$$\text{encodeKey}(k_1) = \text{encodeKey}(k_2) \implies k_1 = k_2$$
Because the format version (`0x01`), element kind (`'n'` or `'e'`), 16-bit big-endian scope length, scope bytes, `KeyKind` tag (`0x01..0x04`), and self-delimiting payload lengths are fixed-width or length-prefixed prior to variable-length bytes, no prefix of one key's variable field can be parsed as part of an adjacent field. This theorem is mechanically proved in `formal/Migration.lean` (`encodeKey_injective`).

---

## 3. Metadata Identity Mapping Table (`pgt_meta.id_map` / `pgt_meta.entities`)

The persistent identity mapping table in schema `pgt_meta` enforces a database-level bijection between source identities and target `pggql` `gql.graphid` values within each migration job.

### 3.1 Normative DDL Contract (`pgt_meta.id_map`)

```sql
CREATE SCHEMA IF NOT EXISTS pgt_meta;

CREATE TABLE IF NOT EXISTS pgt_meta.id_map (
    job_id        text        NOT NULL,
    src_namespace text        NOT NULL,
    src_key       bytea       NOT NULL,
    dst_node_id   gql.graphid NOT NULL,
    batch_seq     bigint      NOT NULL,
    PRIMARY KEY (job_id, src_namespace, src_key),
    UNIQUE (job_id, dst_node_id)
);
```

*(Note: When both node and edge mappings are stored in the unified `pgt_meta.entities` relation, `src_namespace` and `ElementKind` (`'n'`/`'e'`) are embedded in the canonical `source_key bytea` envelope (`Key.CanonicalBytes()`), with `PRIMARY KEY (job_id, source_key)` and `UNIQUE (job_id, gid)`.)*

### 3.2 Structural Bijection Guarantees

1. **Left-Uniqueness / Total Function on Migrated Nodes (`PRIMARY KEY (job_id, src_namespace, src_key)`)**:
   - Each `(src_namespace, src_key)` in a job maps to at most one `dst_node_id`.
   - Duplicate source keys in the input stream cause a primary key conflict and abort the batch transaction with exit code `2` (`ExitInvalidInput`).
2. **Right-Uniqueness / Injectivity (`UNIQUE (job_id, dst_node_id)`)**:
   - Two distinct source keys `(ns1, k1) ≠ (ns2, k2)` in the same job MUST NEVER map to the same `dst_node_id`.
   - Target IDs are allocated via `<storage_schema>._ids` within the batch transaction and paired deterministically by batch ordinal `ord` (`row_number() OVER (ORDER BY id::bigint)`).

---

## 4. Target ID Reservation & Endpoint Resolution Invariant

### 4.1 Deterministic Node ID Allocation

For a batch of $N$ validated source nodes staged in `pg_temp.stage_nodes(ord, src_namespace, src_key, labels, props)`:

1. Reserve $N$ fresh node `gql.graphid` values from the physical storage schema resolved via `gql.graphs`:
   ```sql
   WITH reserved AS (
     INSERT INTO <storage_schema>._ids (kind)
     SELECT 'n' FROM pg_temp.stage_nodes ORDER BY ord
     RETURNING id
   ),
   numbered AS (
     SELECT row_number() OVER (ORDER BY id::bigint) AS ord, id AS dst_node_id
     FROM reserved
   )
   INSERT INTO <storage_schema>.nodes (id, labels, properties)
   SELECT a.dst_node_id, s.labels, s.props
   FROM pg_temp.stage_nodes s
   JOIN numbered a USING (ord);
   ```
2. Record the bijection `(job_id, s.src_namespace, s.src_key, a.dst_node_id, batch_seq)` into `pgt_meta.id_map` in the **same** transaction.
3. Verify that `inserted_nodes == reserved_ids == mapped_ids == N`.

### 4.2 Edge Endpoint Resolution Invariant (`NoDanglingEdges`)

Edges are loaded only after all node batches have been committed (`FINALIZE_NODES` completed). For each edge $e = (\text{key}, \text{fromNs}, \text{fromKey}, \text{toNs}, \text{toKey}, \text{label}, \text{directed}, \text{props})$ in an edge batch:

1. **Dual Lookup in `pgt_meta.id_map`**:
   ```sql
   SELECT s.ord,
          m_src.dst_node_id AS src_gid,
          m_dst.dst_node_id AS dst_gid
   FROM pg_temp.stage_edges s
   LEFT JOIN pgt_meta.id_map m_src
     ON m_src.job_id = $1
    AND m_src.src_namespace = s.from_namespace
    AND m_src.src_key = s.from_key
   LEFT JOIN pgt_meta.id_map m_dst
     ON m_dst.job_id = $1
    AND m_dst.src_namespace = s.to_namespace
    AND m_dst.src_key = s.to_key;
   ```
2. **Strict Referential Integrity Check**:
   - If ANY staged edge has `src_gid IS NULL` or `dst_gid IS NULL`, the batch transaction MUST immediately `ROLLBACK` and fail with exit code `2` (`ExitInvalidInput`).
   - Furthermore, `<storage_schema>.edges` enforces `gql._visible_endpoints(source, target)` (which acquires `FOR KEY SHARE` on `<storage_schema>.nodes`) and `gql._fresh_id(id, 'e')`.
3. **Homomorphism Preservation Theorem**:
   Let $f: K_V \to \text{GraphId}$ be the bijective lookup in `pgt_meta.id_map` and $g: K_E \to \text{GraphId}$ be the edge ID assignment. For every migrated edge $e$:
   $$\text{source}(\text{targetEdge}(e)) = f(\text{fromKey}(e)) \quad \land \quad \text{target}(\text{targetEdge}(e)) = f(\text{toKey}(e))$$
   This endpoint preservation theorem is formalized in `formal/Migration.lean` (`mapEdge_preserves_endpoints`).
