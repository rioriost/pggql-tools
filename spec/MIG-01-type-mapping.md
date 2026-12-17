# MIG-01: Value Domain & Property Packing Law

- **Contract ID**: `MIG-01`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0` (`af1bba74ba239138eb69697224039c1b6e193e79`), storage format `native-typed-v3`
- **Normative References**:
  - `pggql` `src/record.c` (`gql_property_scalar` binary format, `GQL_PROPERTY_*` tags `0x11..0x15`, `INT32_MIN` promotion in `pack_property_scalar(bigint)`)
  - `pggql` `src/labels.h` (`gql._valid_node_labels`, identifier validation rules)
  - `pggql` `sql/pg_gql--1.0.0.sql` (`gql.pack_property_scalar`, `gql.pack_property_map`, `gql.unpack_numeric_scalar`, `gql.unpack_property_scalar`)

---

## 1. Scope and Invariant Summary

`MIG-01` defines the normative value domain, identifier normalization rules, and property packing law across all five supported source connectors (`neo4j`, `csv`, `postgres`, `age`, `cosmos`) into `pggql` `native-typed-v3` graphs.

1. **No Silent Coercion or Truncation**: Every source property value MUST either map losslessly into one of the five `gql.property_scalar` wire variants (`0x11..0x15`), be omitted due to explicit `NULL`/missing semantics, or fail the job with exit code `2` (`ExitInvalidInput`).
2. **Database Preflight Gate**: Before creating a graph or staging batches, the target database MUST satisfy:
   - `current_setting('server_encoding') = 'UTF8'`
   - `current_setting('wal_level') <> 'logical'` (`pggql` native table AM `gql_native_check_write` rejects writes under `wal_level = logical` with SQLSTATE `0A000`)
   - Existence and round-trip correctness of `gql.pack_property_scalar(bigint)` and `gql.pack_property_scalar(numeric)`.

---

## 2. `gql.property_scalar` Binary Wire Tags (`0x11..0x15`)

`pggql` `native-typed-v3` encodes each non-null property scalar with a leading 1-byte type tag (`get_byte(gql.property_scalar_send(val), 0)`):

| Wire Tag | Symbolic Name | SQL Packing Function | Domain & Binary Representation |
| :--- | :--- | :--- | :--- |
| `0x11` (`17`) | `GQL_PROPERTY_BOOL` | `gql.pack_property_scalar(bool_val::boolean)` | Boolean `false` (`0x00`) or `true` (`0x01`). |
| `0x12` (`18`) | `GQL_PROPERTY_INT` | `gql.pack_property_scalar(int_val::bigint)` | Signed 32-bit symmetric range `[-2147483647, +2147483647]` (`-(2^31 - 1) .. 2^31 - 1`), stored in compact 5-byte form. |
| `0x13` (`19`) | `GQL_PROPERTY_FLOAT` | `gql.pack_property_scalar(f64_val::float8)` | Finite IEEE-754 binary64 values (`NaN`, `+Inf`, `-Inf` rejected). Preserves `-0.0` (`0x8000000000000000`) vs `+0.0` (`0x0000000000000000`). |
| `0x14` (`20`) | `GQL_PROPERTY_STRING` | `gql.pack_property_scalar(str_bytes::bytea)` | Valid UTF-8 string up to `131,072` Unicode code points (`MaxStringChars`), including embedded `U+0000` (`NUL`). Passed via `bytea` so PostgreSQL `text` C-string termination does not truncate `U+0000`. |
| `0x15` (`21`) | `GQL_PROPERTY_EXACT` | `gql.pack_property_scalar(int_val::bigint)` or `gql.pack_property_scalar(dec_val::pg_catalog.numeric)` | Exact arbitrary-precision decimal (`numeric`) and signed 64-bit integers outside `[-2147483647, +2147483647]`, **including `INT32_MIN` (`-2147483648`)**. |

### 2.1 The `-2147483648` (`INT32_MIN`) Boundary Promotion Law

In `pggql` `1.0.0` (`src/record.c`), the compact 32-bit integer tag `GQL_PROPERTY_INT` (`0x12`) covers the symmetric interval `[-2147483647, +2147483647]` because `-2147483648` (`INT32_MIN`) cannot be negated in signed 32-bit two's complement without overflow. Consequently:

- For `v ∈ [-2147483647, 2147483647]`, `gql.pack_property_scalar(v::bigint)` produces tag `0x12` (`GQL_PROPERTY_INT`).
- For `v = -2147483648` (`INT32_MIN`) or `v < -2147483648` or `v > 2147483647` (up to `[-2^63, 2^63 - 1]`), `gql.pack_property_scalar(v::bigint)` promotes `v` to tag `0x15` (`GQL_PROPERTY_EXACT`) with `scale = 0`.
- Calling `gql.unpack_property_scalar(s)` on a `0x15` scalar raises SQLSTATE `22023`/`42804`; decoders MUST inspect `get_byte(gql.property_scalar_send(s), 0)` and route `0x12`, `0x13`, `0x15` to `gql.unpack_numeric_scalar(s)`.

### 2.2 Exact Decimal (`dec_val::pg_catalog.numeric`) Scale Preservation

For PostgreSQL binary NUMERIC zero, retain the original wire dscale before converting the value. Verify the resulting scale independently in SQL, including zero, negative values and significant trailing zeroes.

- Exact decimal values are represented in the intermediate model as `DecimalValue{Coefficient: *big.Int, Scale: int32, Text: string}`.
- Maximum integer digits: `131,072` (`MaxExactIntDigits`). Maximum fractional scale: `16,383` (`MaxExactScale`).
- Non-finite values (`NaN`, `Inf`, `-Inf`, `sNaN`) MUST be rejected prior to staging.
- Trailing fractional zeros (e.g., `12345678901234567890.1250` and `0.0000` with `scale = 4`) MUST be preserved:
  - Staging passes canonical decimal text cast via `dec_val::pg_catalog.numeric` (unconstrained `numeric`) or `pgtype.Numeric{Int: coeff, Exp: -scale, Valid: true}` without stripping trailing zeros on zero coefficients.
  - Verification queries `scale(u.exact)` alongside `u.exact` from `gql.unpack_numeric_scalar(val)` because binary `pgx` decoding of zero `numeric` values can normalize `Exp` to `0` if scale is not checked in SQL.

### 2.3 IEEE-754 Float64 Sign Bit (`-0.0` vs `+0.0`)

- `Float64Value` accepts only finite IEEE-754 `float64` values (`!math.IsNaN(v) && !math.IsInf(v, 0)`).
- `-0.0` (`math.Float64bits(v) == 0x8000000000000000`) and `+0.0` (`math.Float64bits(v) == 0x0000000000000000`) are distinct in canonical batch digests (`WriteCanonicalDigest`) and in `GQL_PROPERTY_FLOAT` (`0x13`) binary payloads.
- Source `int64` values MUST NEVER be routed through `float64` (preserving `2^53 + 1 = 9007199254740993` through `2^63 - 1 = 9223372036854775807`).

### 2.4 Null Elimination & Missing Key Semantics

- In property graphs, an unset property and a `NULL`-valued property column produce no entry in the packed `gql.property_map` (or are omitted during staging before invoking `gql.pack_property_map(keys, vals)`).
- Missing keys in source records MUST NOT be padded with synthetic `NULL` keys.
- When a node or edge has zero non-null properties, `gql.pack_property_map(ARRAY[]::text[], ARRAY[]::gql.property_scalar[])` produces the canonical empty `gql.property_map`.

---

## 3. Source Connector Type Mapping Matrix

| Source Connector | `GQL_PROPERTY_BOOL` (`0x11`) | `GQL_PROPERTY_INT` (`0x12`) / `EXACT` (`0x15`) | `GQL_PROPERTY_FLOAT` (`0x13`) | `GQL_PROPERTY_STRING` (`0x14`) | `GQL_PROPERTY_EXACT` (`0x15` via `numeric`) | Rejected (`ValUnsupported`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Neo4j** (`neo4j`) | Bolt `Boolean` (`bool`) | Bolt `Integer` (`int64`) | Bolt `Float` (finite `float64`) | Bolt `String` (UTF-8 `≤ 131072` chars) | N/A (Bolt v5 has no decimal scalar) | `List`, `Map`, `Point2D/3D`, `Date`, `Time`, `LocalTime`, `DateTime`, `Duration`, `ByteArray`, `NaN`/`±Inf` |
| **CSV** (`csv`) | `type: bool` (`true`/`false`) | `type: int64` (base-10 signed 64-bit) | `type: float64` (finite IEEE-754) | `type: string` (valid UTF-8) | `type: decimal` (exact decimal string) | Malformed literals, `NaN`/`±Inf`, undeclared complex types |
| **PostgreSQL** (`postgres`) | `bool` | `int2`, `int4`, `int8` | `float4`, `float8` (finite) | `text`, `varchar`, `bpchar` | `numeric` / `decimal` (finite, within precision/scale bounds) | `NumericNaN`, `bytea`, `json`/`jsonb`, arrays (except `labels` `text[]`), temporal/geometric types |
| **Apache AGE** (`age`) | `agtype` boolean (`true`/`false`) | `agtype` 64-bit integer token | `agtype` float token (finite) | `agtype` string token (unquoted UTF-8) | `agtype` `::numeric` suffix token | Nested `agtype` lists/maps, vertex/edge/path values inside properties, `NaN`/`±Inf` |
| **Azure Cosmos DB** (`cosmos`) | JSON boolean or `type: bool` | `type: int64` (exact integer JSON number or string) | JSON number (`type: float64`, finite) | JSON string (`type: string`) | `type: decimal` (JSON string or exact number representation) | Nested JSON objects/arrays (outside Gremlin `_value` wrapper), `NaN`/`±Inf` |

---

## 4. Identifier & Label Validation Rules

All identifiers (`ValidateIdentifier`, `ValidatePropertyKey`, `NormalizeNodeLabels`, `ValidateEdgeLabel`) enforce `pggql` `src/labels.h` and `gql._valid_node_labels`:

### 4.1 `ValidateIdentifier` / `ValidatePropertyKey` / `ValidateEdgeLabel`

An identifier string `s` (used as a property key, node label element, or edge label) is valid if and only if:
1. **Non-empty**: `len(s) > 0`.
2. **Valid UTF-8**: `utf8.ValidString(s) == true`.
3. **Character Count Bound**: `1 <= utf8.RuneCountInString(s) <= 127` (`MaxIdentifierChars = 127`). Identifiers are NEVER truncated.
4. **No NUL Byte**: `strings.IndexByte(s, 0x00) < 0` (unlike string property values, identifiers MUST NOT contain `U+0000`).
5. **No Control or Forbidden Unicode Categories**: For every rune `r` in `s`:
   - `r >= 0x20 && r != 0x7F` (no ASCII control characters)
   - `r` is not in Unicode categories `Cc` (Control), `Cf` (Format), `Cs` (Surrogate), `Zl` (Line Separator), `Zp` (Paragraph Separator), or `Zs` (Space Separator, including ASCII space `' '`).

### 4.2 `NormalizeNodeLabels`

Open graphs created with `CREATE GRAPH <name> ANY` do not attach a row-level label-sorting trigger on `<storage_schema>.nodes`, but `gql._check_graph` and `gql._valid_node_labels(labels, true)` require node labels to be strictly sorted and deduplicated in UTF-8 byte order (`"C"` collation):

1. Every label `l ∈ labels` MUST pass `ValidateIdentifier(l)`.
2. Labels are sorted in ascending UTF-8 byte order (`sort.Strings(out)`, equivalent to PostgreSQL `COLLATE "C"`).
3. Duplicate labels:
   - If `mapping.labels == "deduplicate"`, adjacent identical labels after sorting are collapsed to a single occurrence.
   - If `mapping.labels == "preserve"`, any duplicate label on the same node fails validation with an error.
4. **Cardinality Bound**: After normalization, `0 <= len(labels) <= 16` (`MaxNodeLabels = 16`). Unlabeled nodes are represented as an empty slice `[]string{}` (`ARRAY[]::text[]`, never SQL `NULL`).

### 4.3 `ValidateEdgeLabel`

1. Every edge MUST have exactly one relationship type (`label string`) that passes `ValidateIdentifier(edge.Label)`.
2. Every edge carries a boolean `directed` flag (`true` for directed edges in v0.3).

### 4.4 Property Map Bounds

1. Each node or edge may contain at most `65,536` (`MaxPropertiesCount`) distinct property keys.
2. Property keys are sorted in UTF-8 byte order before invoking `gql.pack_property_map(keys, vals)`.
3. Total serialized `gql.property_map` payload per element MUST NOT exceed `16 MiB` (`16,777,216` bytes, `MaxPropertyMapSize`).
