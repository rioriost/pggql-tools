# Wave 0 Readiness & Qualification Evidence Report

- **Date**: `2026-12-14`
- **Wave**: `Wave 0` (Pre-Flight Scale Fixes, Multi-Source Fixture & Seeder Implementation, Azure IaC Build Verification, and Local E2E Qualification)
- **Seed**: `20260829`
- **Canonical `tiny` Fixture `RootSHA256`**: `9fcd8c84336c3cfd045af5face3d5b979d0467d2cead9228735fcd446ff1250e`
- **Canonical `tiny` Range-Leaf Merkle `RootSHA256` (18 leaves)**: `c92843d7a764aeeb913fea13c5417195e3d6a22fc534463d25e3756f43dc0161`
- **Status**: **PASS (9 / 9 E2E Routes Passed)**

---

## 1. Bugs & Scale Bottlenecks Discovered and Fixed in Wave 0

During Wave 0 implementation and end-to-end execution against `rioriost/pggql:1.0.0-rc3-pg18`, `rioriost/pggql:1.0.0-rc3-pg19`, `pggql-age:pg18-age1.8.0`, and `neo4j:5.26.33-community`, the following **7 production-blocking issues** were identified, fixed, and regression-tested:

| # | Component | Issue / Root Cause Discovered | Fix Applied |
|---|---|---|---|
| **1** | `internal/verify/verifier.go` (Tier 2 Memory) | `buildSourceMultiset` and `buildTargetMultiset` materialized every node and edge in Go RAM (`map[string]canonicalNode`, `map[string]canonicalEdge`) before sorting and hashing, which would OOM at `P1`–`P3` (`5.6M`–`560M` records). | Replaced with a bounded-memory 256-bit commutative multiset digest (`multisetAccumulator`, mod $2^{64}$ across 4 independent 64-bit lanes) plus reservoir sampling (`maxSamples = 100`) for point-lookup spot checks. Memory usage is $O(1)$ regardless of graph scale. |
| **2** | `internal/verify/verifier.go` (Tier 1 SQL Joins) | `verifyTier1` executed `LEFT JOIN` across `pgt_meta.id_map` and `<schema>.nodes` (`COUNT(*) FILTER (WHERE n.id IS NULL)`), requiring a multi-hundred-million-row hash join at `P2`/`P3`. | Replaced with $O(1)$ catalog/index scans and count arithmetic (`mappedNodes == targetNodes && mappedNodes == sourceNodes`) plus bounded `LIMIT` spot checks. |
| **3** | `internal/verify/verifier.go` (Tier 3 GQL Timeout & ISO `GROUP BY ()`) | (a) `verifyTier3` had a hardcoded `5s` timeout (`defaultGQLTimeout = 5 * time.Second`).<br>(b) In `pggql` ISO/IEC 39075 mode (`gql_legacy_return_grouping = false`), `MATCH (n) RETURN COUNT(*) AS cnt` without `GROUP BY ()` evaluates `COUNT(*)` per unit binding row (`1` per row) rather than aggregating over the whole binding table (`src/query/plan.c` `unit_return_aggregates`). | (a) Made Tier 3 GQL timeout dynamic (`30s` floor, scaled by `+15s` per million records up to `30m`).<br>(b) Updated `gqlNodesSQL` and `gqlEdgesSQL` to `MATCH (n) RETURN COUNT(*) AS cnt GROUP BY ()` and `MATCH ()-[e]->() RETURN COUNT(*) AS cnt GROUP BY ()`. |
| **4** | `internal/source/neo4j/reader.go` & `internal/config/config.go` | Neo4j reader previously scanned `MATCH (n) WHERE id(n) > $last_id` across all labels and had a JSON unmarshal bug where `cursor.Token["labelIndex"]` (`float64` after JSON round-trip) failed `.(int)` type assertion on crash recovery. | Added `NodeLabels`, `EdgeTypes`, and `SeekMode: "label-index"` to `config.Neo4jConfig`, implemented per-label/per-type indexed keyset pagination (`MATCH (n:<Label>) WHERE n.<key> > $last_id ORDER BY _key ASC`), and added `asInt()` helper handling `int`, `int64`, `float64`, and `json.Number`. |
| **5** | `internal/prodsim/rangedigest/digest.go` | (a) `edgesPageSQL` queried `src::bigint, dst::bigint` instead of `pggql`'s actual storage columns `source::bigint, target::bigint`.<br>(b) `queryTargetEntityCanonicalProperties` parsed `gql.property_map_send` without skipping the `n_entries * 4` byte offset table at byte 5 and decoded UTF-8 scalars via `val::text` instead of `convert_from((gql.unpack_property_scalar(u.val)).utf8, 'UTF8')`. | Updated `edgesPageSQL` to select `source::bigint, target::bigint` and aligned `queryTargetEntityCanonicalProperties` with `verifier.go`'s binary offset-table unpacking (`5 + gs.idx * 4`) and `gql.unpack_property_scalar` UTF-8 conversion. |
| **6** | `internal/prodsim/configs/configs.go` | `GenerateJobConfig` hardcoded `PGGQL_SOURCE_*` environment variable names even when callers exported `PGGQL_SRC_DSN` / `PGGQL_SRC_URI` / `PGGQL_SRC_AUTH`. | Added `firstSetEnvName()` so `GenerateJobConfig` automatically binds to the active environment variable name when set. |
| **7** | `production-simulation/scripts/bootstrap-vm.sh` | PostgreSQL 18 and 19 container images set `PGDATA=/var/lib/postgresql/18/docker` (and `/19/docker`), which would bypass `-v /data/pg18-target:/var/lib/postgresql/data` on Azure VMs and write to the OS root disk during `P1`–`P3`. | Explicitly passed `-e PGDATA=/var/lib/postgresql/data/pgdata` to `postgres`, `age`, `pg18`, and `pg19` container definitions in `bootstrap-vm.sh`. |

---

## 2. Azure Infrastructure-as-Code (Bicep) Verification

All Bicep modules under `production-simulation/infra/` compiled with **zero errors and zero warnings** via `az bicep build`:

- `production-simulation/infra/main.bicep`
- `production-simulation/infra/modules/network.bicep` (VNet, Subnet, NSG with SSH + internal VNet rules)
- `production-simulation/infra/modules/vm.bicep` (`Standard_E8ds_v5` / `Standard_E16ds_v5` Ubuntu 24.04 LTS + Premium SSD v2 `1 TiB`–`4 TiB`, `5000 IOPS`, `500 MB/s`)
- `production-simulation/infra/modules/cosmos.bicep` (Cosmos DB NoSQL autoscale, `disableLocalAuth: true`, Entra ID Data Contributor RBAC `00000000-0000-0000-0000-000000000002`, Network Security Perimeter `SecuredByPerimeter`)
- Parameter files for the 3 regional Pods:
  - `production-simulation/infra/parameters/pod-a-japaneast.json` (`japaneast`, `rg-pggql-sim-pod-a-jpe`)
  - `production-simulation/infra/parameters/pod-b-eastus2.json` (`eastus2`, `rg-pggql-sim-pod-b-eus2`)
  - `production-simulation/infra/parameters/pod-c-westus2.json` (`westus2`, `rg-pggql-sim-pod-c-wus2`)

---

## 3. Local End-to-End Qualification Matrix (`wave0`)

Executed via `./production-simulation/scripts/run-wave0-local.sh` using Apple `container` CLI across 4 local sources (`csv`, `postgres`, `age`, `neo4j526`), 2 target engines (`pg18`, `pg19`), and Fault Scenario `F1` (mid-job worker SIGKILL + cursor resume with `--Verify`):

| Route ID | Source | Target | Mode | Vertices | Edges | Dup V/E | Fixture `RootSHA256` | Range `RootSHA256` (18 leaves) | Tier 1/2/3 `verify` | `rangedigest` | Duration (ms) | Status |
|---|---|---|---|---:|---:|---|---|---|---|:---:|---:|---|
| `wave0-tiny-csv-pg18` | `csv` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 10,862 | **PASS** |
| `wave0-tiny-csv-pg19` | `csv` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 1,152 | **PASS** |
| `wave0-tiny-postgres-pg18` | `postgres` | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 10,137 | **PASS** |
| `wave0-tiny-postgres-pg19` | `postgres` | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 1,239 | **PASS** |
| `wave0-tiny-age-pg18` | `age` (`1.8.0`) | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 10,658 | **PASS** |
| `wave0-tiny-age-pg19` | `age` (`1.8.0`) | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 1,454 | **PASS** |
| `wave0-tiny-neo4j526-pg18` | `neo4j526` (`5.26.33`) | `pg18` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 11,394 | **PASS** |
| `wave0-tiny-neo4j526-pg19` | `neo4j526` (`5.26.33`) | `pg19` | `clean` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 1,128 | **PASS** |
| `local-tiny-postgres-pg18-fault-F1` | `postgres` | `pg18` | `fault-F1` | 160 | 400 | 0/0 | `9fcd8c84336c3cfd...` | `c92843d7a764aeeb...` | PASS | PASS | 15,969 | **PASS** |

---

## 4. Evidence Artifacts

- Summary table: `production-simulation/results/wave0/SUMMARY.md`
- Aggregated JSON receipt (`receiptSHA256: 97f403e16302d38099020a3bab4daac55693288656de33f00bc788749dfbcd26`): `production-simulation/results/wave0/evidence-summary.json`
- Fixture manifest: `production-simulation/results/wave0/fixtures/tiny/manifest.json`
- Route receipts: `production-simulation/results/wave0/*-receipt.json`
- Detailed per-step reports (`plan`, `migrate`, `verify`, `publish`, `rangedigest`): `production-simulation/results/wave0/reports/`
