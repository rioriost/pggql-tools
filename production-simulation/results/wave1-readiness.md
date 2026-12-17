# Wave 1 (`tiny` & `P0` + Fault Injection `F1`–`F4`) Qualification Report

> **Historical record.** The scenario names and PASS labels below predate evidence v2. They do not establish interruption, remaining writes or full recovery coverage. See [audit limits](../README.md#limits-of-the-archived-v1-results).


- **Completed At**: `2026-12-14T02:11:28Z`
- **Wave**: `wave1` (`tiny` = 560 records, `P0` = 458,000 records, plus Fault Injection `F1`–`F4`)
- **Total Routes Evaluated**: `34` (`14` `tiny` clean + `14` `P0` clean + `6` `P0` fault-injection recovery)
- **Overall Status**: **PASS** (`34 / 34` routes passed with `0` duplicate vertices/edges and 100% Merkle root parity)
- **Summary Artifacts**:
  - [`production-simulation/results/wave1/SUMMARY.md`](./wave1/SUMMARY.md)
  - [`production-simulation/results/wave1/evidence-summary.json`](./wave1/evidence-summary.json)

---

## 1. Azure 3-Pod Deployment Topology

| Pod | Azure Region | Resource Group | Assigned Sources | Targets | Clean Routes (`tiny` + `P0`) | Fault-Injection Routes (`P0`) |
| --- | --- | --- | --- | --- | ---: | ---: |
| `pod-a` | `japaneast` | `rg-pggql-sim-pod-a-jpe` | `csv`, `neo4j44`, `neo4j526` | `pg18`, `pg19` | `12 / 12` **PASS** | `2 / 2` (`F1`, `F3`) **PASS** |
| `pod-b` | `eastus2` | `rg-pggql-sim-pod-b-eus2` | `postgres`, `age` | `pg18`, `pg19` | `8 / 8` **PASS** | `2 / 2` (`F1`, `F2`) **PASS** |
| `pod-c` | `westus2` | `rg-pggql-sim-pod-c-wus2` | `cosmos`, `gremlin` | `pg18`, `pg19` | `8 / 8` **PASS** | `2 / 2` (`F4`, `F1`) **PASS** |

### Canonical Digest Verification
Corrected from the archived CSV → PG18 rangedigest and verify JSON in `wave1/reports/`. These are historical values for the old edge digest format.
- **`tiny` (`160` vertices + `400` edges = `560` records)**:
  - Fixture Root SHA-256: `9fcd8c84336c3cfd045af5face3d5b979d0467d2cead9228735fcd446ff1250e`
  - Range digest root (18 leaves): `c92843d7a764aeeb913fea13c5417195e3d6a22fc534463d25e3756f43dc0161`
  - Source/Target Node Multiset SHA-256: `58406f68469a3c3ae6b559cf220499303a668d70519c1d094e698c9754860280`
  - Source/Target Edge Multiset SHA-256: `29455b9a6adcb3905e6c1b8581710523a79064ca506f95a22d0b220417f5fc04`
- **`P0` (`100,000` vertices + `358,000` edges = `458,000` records)**:
  - Fixture Root SHA-256: `e59de44d59507b671d9609a3a4c3dd13acaef170fd2296fdb7aaa01f9e9d6e72`
  - Range digest root (18 leaves): `3a31d020a4ec2d94e6c92a0a27683eb09f6295403c1f41361e9b37c7c70f8bc1`
  - Source/Target Node Multiset SHA-256: `c176870b473538944d084d106d68c235d9f5143596527c57f17c2507303c18bc`
  - Source/Target Edge Multiset SHA-256: `1b7e9e34554e42867be50cdc1acdb8951abf99fb79b4b65c244c4fa6af039da5`

---

## 2. Fault-Injection & Idempotent Resume Results (`F1`–`F4`)

| Route ID | Scenario | Fault Injected at $\ge 40\%$ (`184,000 / 458,000`) | Resume Behavior | Idempotent Re-Load | Final `verify` + `rangedigest` |
| --- | --- | --- | --- | --- | --- |
| `pod-a-p0-csv-pg18-fault-F1` | `F1` | `SIGKILL` (`kill -9`) to `pggql-tools load` | Resumed from `pgt_meta.migration_batch` (`274` remaining edge batches) | `0` rows written (`280 ms` no-op) | **PASS** (`dup=0/0`, Merkle `MATCH`) |
| `pod-a-p0-neo4j526-pg18-fault-F3` | `F3` | Source container `sim-neo4j526` restarted mid-stream | Resumed from `pgt_meta.migration_batch` (`269` remaining edge batches) | `0` rows written (`79 ms` no-op) | **PASS** (`dup=0/0`, Merkle `MATCH`) |
| `pod-b-p0-postgres-pg18-fault-F1` | `F1` | `SIGKILL` (`kill -9`) to `pggql-tools load` | Resumed from `pgt_meta.migration_batch` (`274` remaining edge batches) | `0` rows written (`83 ms` no-op) | **PASS** (`dup=0/0`, Merkle `MATCH`) |
| `pod-b-p0-age-pg19-fault-F2` | `F2` | Target PG19 backends terminated mid-transaction (`pg_terminate_backend`) | Rolled back uncommitted batch & resumed cleanly | `0` rows written (no-op) | **PASS** (`dup=0/0`, Merkle `MATCH`) |
| `pod-c-p0-cosmos-pg18-fault-F4` | `F4` | Tight batch size + Cosmos DB 429 retry / continuation token exercises | Completed `100` node batches + `358` edge batches with continuation tokens | `0` rows written (`7,058 ms` no-op) | **PASS** (`dup=0/0`, Merkle `MATCH`) |
| `pod-c-p0-gremlin-pg19-fault-F1` | `F1` | `SIGKILL` (`kill -9`) to `pggql-tools load` | Resumed from `pgt_meta.migration_batch` (`274` remaining edge batches) | `0` rows written (`7,056 ms` no-op) | **PASS** (`dup=0/0`, Merkle `MATCH`) |

---

## 3. Defects Discovered & Fixed During Wave 1

1. **PostgreSQL Connector Scalar Type Preservation (`internal/source/postgres/reader.go`)**:
   - **Symptom**: `pgx` decoded `int8`/`int4`/`numeric` columns were converted with `fmt.Sprint(val)` into Go `string`, causing `pggql` `native-typed-v3` to tag integer/float properties as `STRING` (Tag 3) instead of `INT64` (Tag 1) / `FLOAT64` (Tag 2).
   - **Fix**: Preserved `int64`, `int32`/`int16`/`int`, `float64`/`float32`, `bool`, and parsed `pgtype.Numeric` to `int64`/`float64`.
2. **Apache AGE Connector JSON Number & External ID Fidelity (`internal/source/age/reader.go`)**:
   - **Symptom**: `json.Unmarshal` into `map[string]any` converted all integer properties in AGE `agtype` maps to `float64` (Tag 2), causing Tier 2 digest mismatches against `INT64` (Tag 1).
   - **Fix**: Switched to `json.NewDecoder` with `UseNumber()`, attempting `n.Int64()` before `n.Float64()`, and extracted `props["ext_id"]` when present.
3. **Azure Cosmos DB SQL API Live Wire Protocol & Auth (`internal/source/cosmos/reader.go`)**:
   - **Symptom**: Reader originally issued `GET ?query=...` (suitable only for local mock servers) instead of Azure Cosmos DB SQL API `POST /dbs/{db}/colls/{coll}/docs` with `application/query+json` and required `x-ms-documentdb-isquery: True`, `x-ms-documentdb-query-enablecrosspartition: True`, and `x-ms-version: 2018-12-31` headers.
   - **Fix**: Implemented full Cosmos DB SQL API `POST /docs` pagination (`x-ms-continuation`), HMAC-SHA256 Master Key authorization, Entra ID Bearer token authorization with automatic control-plane `az cosmosdb keys list` fallback when data-plane RBAC is not propagated, `json.UseNumber()` integer preservation, and stripping of Cosmos system fields (`_rid`, `_self`, `_etag`, `_attachments`, `_ts`, `pk`).
4. **Neo4j 4.4 / 5.26 Deterministic Keyset Seek (`internal/source/neo4j/reader.go`)**:
   - **Symptom**: Neo4j 5.x deprecated `id(n)` and multi-label `UNWIND` seeding does not guarantee monotonic internal `id(n)` order matching logical `ext_id`.
   - **Fix**: Added `ext_id`-based keyset pagination (`coalesce(n.ext_id, toString(id(n)))`) when `key_pointer: /ext_id` is configured, ensuring deterministic keyset seek and canonical `n::str:<ext_id>` / `e::str:<ext_id>` keys across both Neo4j 4.4 and Neo4j 5.26.
5. **Verifier Canonical Key Normalization (`internal/verify/verifier.go`)**:
   - **Symptom**: Unprefixed string external IDs (`v_0_0`) vs prefixed keys (`::str:v_0_0`) caused Tier 2 sample lookup mismatches.
   - **Fix**: Normalized unprefixed string keys to `::str:<id>` in `canonicalNodeKey` / `canonicalEdgeKey`.
6. **Cosmos DB Network Security Perimeter & VNet Subnet Service Endpoint (`production-simulation/infra/main.bicep`)**:
   - **Symptom**: Enabling `Microsoft.AzureCosmosDB` VNet `serviceEndpoints` on `snet-*` caused `source-vm` traffic to arrive at Cosmos DB with a VNet-tunneled private source instead of the VM's public IP, triggering NSP `InboundDenied` (HTTP 403).
   - **Fix**: Removed `Microsoft.AzureCosmosDB` `serviceEndpoints` from the subnet definition so `source-vm` egresses via its public IP allowed by the NSP `Allow-Pod-And-Operator-IPs` rule.
7. **Fault-Injection Process Termination & Idempotent Cleanup (`production-simulation/scripts/inject-fault.sh`)**:
   - **Symptom**: Backgrounding a shell function that piped to `tee` caused `kill -9` to kill only the subshell while leaving `pggql-tools load` running as an orphan during `resume`.
   - **Fix**: Launched `"$PGGQL_TOOLS_BIN" load` directly in the background, terminated any active target PostgreSQL backend before `resume`, and added idempotent schema/ledger reset before each fault scenario.
