# MIG-02: Node Identity Bijection & Endpoint Referential Integrity

- **Contract ID**: `MIG-02`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0` (`af1bba74ba239138eb69697224039c1b6e193e79`), storage format `native-typed-v3`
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

## 2. Canonical Key Wire Encoding (`KeyKind` Tag Prefix `0x01..0x03`)

Every source identity is normalized into an injective binary representation before insertion into the metadata ledger or batch digest calculation.

### 2.1 `KeyKind` / `KeyType` Tag Prefix (`0x01..0x03`)

The type tag byte (`KeyKind` / `KeyType`) discriminates the key payload domain:

| Tag Byte | Variant Name | Payload Encoding | Usage Across Connectors |
| :--- | :--- | :--- | :--- |
| `0x01` | `KeyKindInt64` / `KeyTypeInt64` | 8-byte big-endian two's complement `uint64(int64_val)` | Signed 64-bit business keys (`neo4j`, `csv`, `postgres`, `cosmos`). |
| `0x02` | `KeyKindStr` / `KeyTypeUTF8` | 4-byte big-endian byte length `uint32(len(utf8_bytes))` followed by `utf8_bytes` | UTF-8 string keys (`csv`, `postgres`, `cosmos` document `id`). |
| `0x03` | `KeyTypeGraphID` | 8-byte big-endian graph ID | Apache AGE `id::bigint` |

### 2.2 Envelope Format (`Key.CanonicalBytes()`)

In `internal/model`, a scoped element key wraps the namespace (`scope` / `src_namespace`) and element kind (`'n'` for node, `'e'` for edge) with the `KeyKind` tag:

```text
+---------------+---------------+--------------------+-----------------+---------------+--------------------+
| Version (1 B) | Kind (1 B)    | ScopeLen (2 B BE)  | Scope (UTF-8)   | KeyTag (1 B)  | KeyPayload (var)   |
|     0x01      | 'n' | 'e'     | uint16(len(scope)) | scope bytes     | 0x01 .. 0x03  | tag-specific bytes |
+---------------+---------------+--------------------+-----------------+---------------+--------------------+
```

For partitioned Gremlin documents the scope is the JSON encoding of the partition value. The start node uses the edge partition and the destination uses `_sinkPartition`. Keep scope length within 65,535 bytes. Composite and arbitrary binary payloads have no tag in this format.

### 2.3 Injectivity

The Lean theorem covers validated fields and their typed representation. Lean and Go exercise identical byte vectors for negative integers, multibyte UTF-8 strings and graph IDs. These examples do not prove the byte parser for every input.

## 3. Persistent correspondence

The authoritative DDL is in `internal/ledger/ledger.go`. The vertex primary key is `(job_id, src_namespace, src_key)`. The edge primary key is `(job_id, src_key)`. Both constrain the job and destination ID to be unique.

| Relation | Destination column |
|---|---|
| `pgt_meta.id_map` | `dst_node_id` |
| `pgt_meta.edge_map` | `dst_edge_id` |

## 4. Target IDs and endpoints

IDs come from the private graph's sequence and may have gaps. The writer resolves both endpoints via the same job's node map before committing edges. Edge identity includes the scoped external key. Parallel edges and self-loops each require distinct keys. Replaying a committed batch checks the payload digest before skipping it. A duplicate in a different batch fails the unique constraint.
