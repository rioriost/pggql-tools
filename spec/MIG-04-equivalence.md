# MIG-04: Source-to-Target Graph Isomorphism & Tier 1/2/3 Verification

- **Contract ID**: `MIG-04`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0-rc3` (`025a04b4d65afc4b5f7c9fa56ee74f3f85651287`), storage format `native-typed-v3`
- **Normative References**:
  - `pggql` `src/record.c` (`property_scalar_send`, `unpack_numeric_scalar`, `unpack_property_scalar`)
  - `pggql` `sql/pg_gql--1.0.0.sql` (`gql.query`, `gql.get_property_scalar`, `gql.property_map_send`)
  - `formal/Migration.lean` (`IdMap`, `mapEdge_preserves_endpoints`, `unpack_pack_id`)

---

## 1. Graph Isomorphism Definition

Let the immutable source property graph be $G_S = (V_S, E_S, \text{src}_S, \text{dst}_S, \ell_V, \ell_E, \text{dir}_S, P_V, P_E)$ and the migrated `pggql` graph in `<storage_schema>` be $G_T = (V_T, E_T, \text{src}_T, \text{dst}_T, \ell'_V, \ell'_E, \text{dir}_T, P'_V, P'_E)$.

Migration is **isomorphic (`PASS`)** if and only if the persisted bijection $\phi_V : V_S \xrightarrow{\sim} V_T$ (`pgt_meta.id_map` / `pgt_meta.entities` with `kind = 'n'`) and edge bijection $\phi_E : E_S \xrightarrow{\sim} E_T$ (`kind = 'e'`) satisfy:

1. **Vertex Bijection**: $|V_S| = |V_T| = |\phi_V|$, every $v \in V_S$ maps to a unique $\phi_V(v) \in V_T$, and no unmapped or orphan rows exist in `<storage_schema>.nodes` or `pgt_meta.id_map`.
2. **Edge Bijection & Endpoint Homomorphism**: $|E_S| = |E_T| = |\phi_E|$, and for all $e \in E_S$:
   $$\text{src}_T(\phi_E(e)) = \phi_V(\text{src}_S(e)) \quad \land \quad \text{dst}_T(\phi_E(e)) = \phi_V(\text{dst}_S(e))$$
   $$\ell'_E(\phi_E(e)) = \ell_E(e) \quad \land \quad \text{dir}_T(\phi_E(e)) = \text{dir}_S(e)$$
3. **Label & Property Map Equality**:
   - For all $v \in V_S$: $\ell'_V(\phi_V(v)) = \text{NormalizeNodeLabels}(\ell_V(v))$ and $\forall k, \text{unpack}(P'_V(\phi_V(v))[k]) = P_V(v)[k]$.
   - For all $e \in E_S$: $\forall k, \text{unpack}(P'_E(\phi_E(e))[k]) = P_E(e)[k]$.

---

## 2. Tag-Dispatched Scalar Decoding (`get_byte(gql.property_scalar_send(val), 0)`)

In `pggql` `1.0.0-rc3`, calling `gql.unpack_property_scalar(val)` on an exact numeric scalar (`0x15`, which includes `numeric` and 64-bit integers outside `[-2147483647, +2147483647]` such as `-2147483648`) raises a runtime error (`SQLSTATE 22023` / `42804`). Conversely, `gql.unpack_numeric_scalar(val)` only accepts numeric tags (`0x12`, `0x13`, `0x15`).

Therefore, every verification query that inspects individual scalars MUST dispatch on the leading tag byte `get_byte(gql.property_scalar_send(val), 0)`:

| Tag Byte (Hex / Dec) | Scalar Variant | Required Unpack Function | Verification Extraction Expression |
| :--- | :--- | :--- | :--- |
| `0x11` (`17`) | `GQL_PROPERTY_BOOL` | `gql.unpack_property_scalar(val)` | `u.bool_val` (`boolean`), assert all other columns `IS NULL` |
| `0x12` (`18`) | `GQL_PROPERTY_INT` | `gql.unpack_numeric_scalar(val)` | `u.exact::bigint` (in `[-2147483647, 2147483647]`), `scale(u.exact) = 0`, `u.approximate IS NULL` |
| `0x13` (`19`) | `GQL_PROPERTY_FLOAT` | `gql.unpack_numeric_scalar(val)` | `u.approximate` (`float8`) + sign-bit check for `-0.0` via `float8send(u.approximate)`, `u.exact IS NULL` |
| `0x14` (`20`) | `GQL_PROPERTY_STRING` | `gql.unpack_property_scalar(val)` | `u.string_val` / `convert_from(substring(gql.property_scalar_send(val) FROM 2), 'UTF8')` (preserves `U+0000`) |
| `0x15` (`21`) | `GQL_PROPERTY_EXACT` | `gql.unpack_numeric_scalar(val)` | `u.exact::text` and `scale(u.exact)` (`int4`), `u.approximate IS NULL` |

### 2.1 Reference Tag-Dispatched SQL Extraction Query

```sql
SELECT
  k.key AS prop_key,
  get_byte(gql.property_scalar_send(s.val), 0) AS tag,
  CASE WHEN get_byte(gql.property_scalar_send(s.val), 0) IN (17, 20)
       THEN (gql.unpack_property_scalar(s.val)).bool_val
  END AS bool_val,
  CASE WHEN get_byte(gql.property_scalar_send(s.val), 0) = 20
       THEN convert_from(substring(gql.property_scalar_send(s.val) FROM 2), 'UTF8')
  END AS str_val,
  CASE WHEN get_byte(gql.property_scalar_send(s.val), 0) IN (18, 21)
       THEN (gql.unpack_numeric_scalar(s.val)).exact::text
  END AS exact_text,
  CASE WHEN get_byte(gql.property_scalar_send(s.val), 0) IN (18, 21)
       THEN scale((gql.unpack_numeric_scalar(s.val)).exact)
  END AS exact_scale,
  CASE WHEN get_byte(gql.property_scalar_send(s.val), 0) = 19
       THEN float8send((gql.unpack_numeric_scalar(s.val)).approximate)
  END AS float8_ieee_bytes
FROM gql.property_map_keys(props) AS k(key)
CROSS JOIN LATERAL (
  SELECT gql.get_property_scalar(props, k.key) AS val
) s
ORDER BY k.key COLLATE "C";
```

---

## 3. Three-Tier Verification Protocol

Verification (`pggql-tools verify`) runs on a read-only snapshot after `FINALIZE_GRAPH` (`gql.compact` convergence) and executes all three tiers in order. All three tiers MUST pass for the job to enter `VERIFIED` (`PASS`).

### 3.1 Tier 1: Structural Cardinality, Label Distribution & Degree Histograms

1. **Total & Per-Mapping Cardinality**:
   - Compare source node count, target `<storage_schema>.nodes` count, and `pgt_meta.id_map` count.
   - Compare source edge count and target `<storage_schema>.edges` count.
   - Verify `<storage_schema>._adj_delta` has `0` remaining rows.
2. **Label Distribution**:
   - Unnest `labels` on `<storage_schema>.nodes` (including unlabeled nodes `cardinality(labels) = 0`) and compare per-label frequencies against the source scan.
   - Compare per-label frequencies on `<storage_schema>.edges`.
3. **In-Degree / Out-Degree Histograms**:
   - Compute per-node `(out_degree, in_degree)` over `<storage_schema>.edges` mapped back to source node keys via `pgt_meta.id_map`, and verify exact match of the degree histogram multiset against the source graph.

### 3.2 Tier 2: Full-Scan Canonical Multiset SHA-256 & Key-Ordered Record Comparison

Sampling is prohibited as a substitute for full verification. Tier 2 re-reads 100% of source nodes and edges through an independent verification reader and compares them against target records mapped back to their source keys via `pgt_meta.id_map`:

1. **Node Canonical Digest & Pairwise Comparison**:
   - For every node, construct the canonical tuple:
     $$\text{CanonicalNode}(v) = \big(\text{encodeKey}(k_v),\; \text{NormalizeNodeLabels}(\ell_V(v)),\; \text{CanonicalProps}(P_V(v))\big)$$
   - Where `CanonicalProps` sorts keys by UTF-8 byte order (`"C"` collation) and encodes each value using its tag-dispatched canonical form (`0x11..0x15`, distinguishing `-0.0` from `+0.0`, preserving `scale(exact)` on decimals, and promoting `-2147483648` and out-of-int32 `int64` values identically on both sides).
   - Compare both per-key ordered records and the aggregate multiset SHA-256 digest across all nodes.
2. **Edge Canonical Digest & Endpoint Reverse-Lookup Comparison**:
   - Join `<storage_schema>.edges e` with `pgt_meta.id_map m_src ON e.source OPERATOR(gql.=) m_src.dst_node_id` and `pgt_meta.id_map m_dst ON e.target OPERATOR(gql.=) m_dst.dst_node_id`.
   - Reconstruct:
     $$\text{CanonicalEdge}(e) = \big(\text{encodeKey}(k_e),\; \text{encodeKey}(k_{\text{src}}),\; \text{encodeKey}(k_{\text{dst}}),\; \ell_E(e),\; \text{dir}(e),\; \text{CanonicalProps}(P_E(e))\big)$$
   - Compare every edge record and the aggregate multiset SHA-256 digest against the source edge stream.

### 3.3 Tier 3: `gql.query` End-to-End Traversals & Reachability

To confirm that `pggql`'s GQL execution engine, compacted `_adj_base` CSR structures, label indexes, and RLS policies return identical traversal results to the source graph:

1. **1-Hop Typed Pattern Match**:
   ```sql
   SELECT m_src.src_namespace, m_src.src_key,
          e.label,
          m_dst.src_namespace, m_dst.src_key
   FROM gql.query(
     $1,
     'MATCH (a)-[e]->(b) RETURN GRAPH_ID(a), GRAPH_ID(e), GRAPH_ID(b)'
   ) AS q(src_gid gql.graphid, edge_gid gql.graphid, dst_gid gql.graphid)
   JOIN <storage_schema>.edges e ON e.id OPERATOR(gql.=) q.edge_gid
   JOIN pgt_meta.id_map m_src ON m_src.job_id = $2 AND m_src.dst_node_id OPERATOR(gql.=) q.src_gid
   JOIN pgt_meta.id_map m_dst ON m_dst.job_id = $2 AND m_dst.dst_node_id OPERATOR(gql.=) q.dst_gid;
   ```
   Verify that the returned 1-hop multiset (including parallel edges `(A, B)` and self-loops `(B, B)`) equals the source edge multiset.
2. **Label-Filtered & Property-Filtered Reachability**:
   - Execute deterministic GQL queries over label combinations and boundary property values (including `INT64_MIN`, `INT32_MIN = -2147483648`, `INT64_MAX`, and exact `numeric` with scale) via `gql.query` / `gql.query_typed` and verify exact cardinality and endpoint agreement.

---

## 4. Verification Outcomes & Exit Codes

Verification writes an immutable audit row to `pgt_meta.checks(job_id, epoch, last_batch_seq, plan_hash, status, diff_count, report_json, checked_at)`:

- **`PASS` (Exit Code `0`)**: Tier 1, Tier 2, and Tier 3 all succeeded with `diff_count = 0`, `unmapped_count = 0`, and `_adj_delta` empty. Transitions `pgt_meta.jobs.state` to `'VERIFIED'`.
- **`FAIL` (Exit Code `4`, `ExitVerifyFailed`)**: Any cardinality mismatch, missing/extra key, endpoint reversal, label mismatch, or property value/scale/sign-bit mismatch detected. Publication is blocked.
- **`INCOMPLETE` (Exit Code `5`, `ExitVerifyIncomplete`)**: Verification was interrupted, timed out, lacked permissions, or could not complete full scan across all tiers. Publication is blocked.
