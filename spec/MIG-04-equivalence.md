# MIG-04: Source-to-Target Graph Isomorphism & Tier 1/2/3 Verification

- **Contract ID**: `MIG-04`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0` (`af1bba74ba239138eb69697224039c1b6e193e79`), storage format `native-typed-v3`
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

In `pggql` `1.0.0`, calling `gql.unpack_property_scalar(val)` on an exact numeric scalar (`0x15`, which includes `numeric` and 64-bit integers outside `[-2147483647, +2147483647]` such as `-2147483648`) raises a runtime error (`SQLSTATE 22023` / `42804`). Conversely, `gql.unpack_numeric_scalar(val)` only accepts numeric tags (`0x12`, `0x13`, `0x15`).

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

### 3.1 Structural checks

Require completed contiguous batches, matching source, mapped and target cardinalities, unique source keys, label and property counts, sampled degrees and no residual delta. Expand both directions of the stored adjacency and compare the multisets of edge ID, node ID and neighbor ID to the edge table. For sources with exact counts, check the independently inspected counts against the scan.

### 3.2 Full-scan digest

Rescan the frozen source. The node digest includes the typed external key. The edge digest includes the typed external edge key, both external endpoint keys, label, direction and normalized properties. Resolve IDs by joining the job's maps in PostgreSQL. Compare order-independent SHA-256 multisets and sampled records. The simulation's fixed-fixture range digest is a separate check.

### 3.3 Execution

Check GQL node and edge counts, sampled materialization, and actual incoming and outgoing one-hop walks. These checks cover the exercised query forms only.

## 4. Outcomes

`verify` writes PASS (0), FAIL (4), or INCOMPLETE (5) for an attempted verification. Invalid inputs can fail earlier (2). See [MIG-03](MIG-03-recovery.md) for the publication gate.
