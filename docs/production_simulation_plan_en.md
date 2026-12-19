# pggql-tools Production-Simulation (`tiny` / `P0` / `P1` / `P2` / `P3`) Parallel Execution Plan

This document defines the parallel qualification plan for `pggql-tools`, modeled on AGEFreighter's `production-simulation` supply-chain graph benchmark (up to 160,000,000 vertices and 400,000,000 edges = 560,000,000 records). It covers **all combinations of Scale (`tiny`, `P0`, `P1`, `P2`, `P3`) × Source (`7` sources) × Target (`PostgreSQL 18` & `PostgreSQL 19` with `pggql`)** executed in parallel across Azure VMs and Azure Cosmos DB, followed by deterministic deletion of all provisioned Azure resources.

---

## 1. Qualification Matrix (Scale × Source × Target)

### 1.1 Scale Phases (Deterministic `seed = 20260829`)

Using the deterministic Supply-Chain Property Graph model (9 vertex labels: `Supplier`, `Facility`, `Product`, `PurchaseOrder`, `Shipment`, `Lot`, `Location`, `Carrier`, `Customer`; 9 edge types: `SUPPLIES`, `PRODUCED_AT`, `PLACED_WITH`, `CONTAINS`, `FULFILLS`, `ORIGINATES_AT`, `DESTINED_FOR`, `CARRIED_BY`, `INCLUDED_IN`) scaled via largest-remainder allocation:

| Phase | Scale Ratio | Vertices | Edges | Total Records | Shards | Range Digest Leaves (100k/leaf) | Objective & Gate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **`tiny`** | `0.0001%` | `160` | `400` | `560` | `4` | `18` | End-to-end harness, schema/type mapping, and GQL query smoke check across all 14 routes |
| **`P0`** | `~0.08%` | `100,000` | `358,000` | `458,000` | `4` | `18` | Azure VNet/VM/Cosmos harness baseline, checkpointing, and `SIGKILL` `resume` validation |
| **`P1`** | `1%` | `1,600,000` | `4,000,000` | `5,600,000` | `4` | `64` | 1% scale correctness, streaming Range Digest verification, throughput & RU/IOPS calibration |
| **`P2`** | `10%` | `16,000,000` | `40,000,000` | `56,000,000` | `4` | `561` | 10% scale tuning and 4-fault injection recovery (`process`, `source`, `target`, `loader-reboot`) |
| **`P3`** | `100%` | `160,000,000` | `400,000,000` | `560,000,000` | `8` | `5,600` | Full production-scale (560M records) clean migration + chained 2-fault recovery qualification |

### 1.2 Sources (All 7 Connectors / Variants)

In addition to AGEFreighter's 6 sources, `pggql-tools` includes **Apache AGE (`age`)** as a first-class migration source:

| # | Source ID | `pggql-tools` (`source.kind`) | Version / Backing System | Key & Cursor Strategy |
| --- | --- | --- | --- | --- |
| 1 | **`csv`** | `kind: csv` | Sharded Supply-Chain CSV (RFC 4180) | `source_key` (`int64`), file + row offset cursor |
| 2 | **`postgres`** | `kind: postgres` | PostgreSQL `18` Relational Tables (9 vertex + 9 edge tables) | `readMode: keyset` (ordered primary key `source_key` seek) |
| 3 | **`age`** | `kind: age` | PostgreSQL `18` + Apache AGE `1.7` (`ag_catalog` graph) | Per-label `id` (`graphid`) keyset seek + exact `agtype` decoding |
| 4 | **`neo4j44`** | `kind: neo4j` | Neo4j Community `4.4.48` (Bolt v4.4) | Per-label `source_key` B-tree index keyset seek |
| 5 | **`neo4j526`** | `kind: neo4j` | Neo4j Community `5.26.30` (Bolt v5) | Per-label `source_key` Range index keyset seek |
| 6 | **`cosmos`** | `kind: cosmos` (`mode: nosql`) | Azure Cosmos DB for NoSQL | JSON Pointer projection (`/source_key`, `/external_id`, etc.) + continuation/key cursor |
| 7 | **`gremlin`** | `kind: cosmos` (`mode: gremlin`) | Azure Cosmos DB Gremlin Backing Documents (via NoSQL API) | Mixed vertex/edge backing-document parser + partition-aware edge resolution |

### 1.3 Targets (Both Supported PostgreSQL Majors with `pggql`)

| # | Target ID | Version / Image | Storage Format |
| --- | --- | --- | --- |
| 1 | **`pg18`** | PostgreSQL `18` + `pggql 1.0.0` (`docker.io/rioriost/pggql:1.0.0-pg18`) | `native-typed-v3` (`gql.property_map` Tags 17/18/19/20/21 + `_adj_delta` CSR compaction) |
| 2 | **`pg19`** | PostgreSQL `19` + `pggql 1.0.0` (`docker.io/rioriost/pggql:1.0.0-pg19`) | `native-typed-v3` (`gql.property_map` Tags 17/18/19/20/21 + `_adj_delta` CSR compaction) |

### 1.4 Full Combinatorial Matrix (70 Route-Scales / 126 Test Cases)

- **Routes per Phase**: `7 Sources × 2 Targets (pg18, pg19) = 14 Routes`
- **Total Route-Phase Combinations**: `5 Phases × 14 Routes = 70 Route-Phases`
- **Total Test Cases (`126` Cases)**:
  - **`tiny`**: 14 routes × 1 mode (Clean full pipeline: `plan` → `load` → `status` → `resume` idempotency → `verify` Tier 1/2/3 → `publish` → `gql.query`) = **14 cases**
  - **`P0`**: 14 routes × 2 modes (Clean + 25% `SIGKILL` `resume` under same JobID) = **28 cases**
  - **`P1`**: 14 routes × 2 modes (Clean + 25% `SIGKILL` `resume` under same JobID) = **28 cases**
  - **`P2`**: 14 routes × 2 modes (Clean + 4 fault-injection modes `process` 25% / `source` 40% / `target` 60% / `loader-reboot` 75% across all 14 routes) = **28 cases**
  - **`P3`**: 14 routes × 2 modes (Clean + Chained 2-fault recovery: `25% SIGKILL + 40% source restart` on `pg18` lanes; `60% target blackhole + 75% loader reboot` on `pg19` lanes) = **28 cases**

---

## 2. Phase 0: `pggql-tools` Scale Readiness Enhancements (Pre-Azure Code Preparation)

Before provisioning large Azure waves, three components are implemented and unit-tested in parallel via subagents:

1. **Deterministic Supply-Chain Fixture Generator for `pggql` (`production-simulation/cmd/fixturegen`)**
   - Preserves AGEFreighter's `seed = 20260829` cardinalities, skewed endpoint distributions, and variable text widths (32B / 256B / 2KiB / 8KiB) while exercising all 5 `pggql` `native-typed-v3` scalar tags:
     - Tag 17 (`bool`): `active`
     - Tag 18 (`int64` within 32-bit signed range): `quantity`, `tier_code`
     - Tag 19 (`float64`): `score`, `distance_km`
     - Tag 20 (`string` UTF-8): `external_id` / `relationship_id`, `name`, `region`, `created_at`, `status`, `tags`, `description` / `notes`
     - Tag 21 (`decimal` & `int64` outside 32-bit range): `source_key`, `unit_price` / `total_amount` (`numeric(38,4)`)
2. **Streaming / Bounded-Memory Verification (`internal/verify` + `production-simulation/cmd/rangedigest`)**
   - Upgrades `internal/verify/verifier.go` so P1–P3 (`5.6M` to `560M` records) verify with bounded memory (`< 2 GiB` RSS) instead of loading all records into Go `map`s:
     - **Tier 1**: SQL-side aggregate counts, label histograms, degree-mismatch joins, and `gql._check_graph(schema, false)` in $O(1)$ Go memory.
     - **Tier 2**: Streaming 100,000-record leaf range digests (`rangedigest` ordered hash over `src_key` ranges) comparing source canonical records against unpacked target `gql.property_map` rows.
     - **Tier 3**: Dynamic row limits / per-label GQL `MATCH` count verification so graphs exceeding `1,000,000` entities do not hit the default 1M row cap in `gql.query`.
3. **Indexed Keyset / Range Seek Optimization for Neo4j 4.4 & 5.26 (`internal/source/neo4j`)**
   - Ensures $O(1)$ per-page seek cost across 160M vertices and 400M edges on both Neo4j `4.4.48` (B-tree indexes) and Neo4j `5.26.30` (Range indexes).

---

## 3. Multi-Region Parallel Pod Topology Within Subscription Quotas

The [P0 recovery drill for Pods A and C](../production-simulation/results/azure-p0-bastion-20261218/README.ja.md) validated 20 routes including the Pod C rerun. SSH went through Azure Bastion. The loader resumed automatically after all five reboots. On Pod C it authenticated with its managed identity and checked both Cosmos DB containers before resuming. These drills are separate from the 126 qualification cases.

The [Cosmos DB P0 trials](../production-simulation/results/azure-p0-cosmos-live-20261219/README.ja.md) confirmed recovery from service throttling and TCP resets on the loader. All eight published digests matched across PG18 and PG19. Record throttles separately for seeding, loading and verification in the P2 pilot.

The [Cosmos DB timeout and regional recovery trials](../production-simulation/results/azure-p0-cosmos-geo-20261219/README.ja.md) passed all eight P0 cases. Four solo loads experienced 330 seconds of silent packet loss. Four concurrent loads shared one forced regional failover. The first failed page recovered on the new gateway 18.82–33.85 seconds after the controller requested the outage. Record time to first successful retry and all subsequent timeouts separately in the P2 pilot.

The [Azure P0 rerun after the cursor fixes](../production-simulation/results/azure-p0-cosmos-rc-20261219/README.ja.md) passed all 24 Cosmos DB cases on PG18 and PG19. All eight interruptions left a cursor inside a page. Each published graph matched the expected 458,000 rows and replay wrote zero rows.

The [January 2027 P2 and P3 plan](../production-simulation/results/azure-p2-p3-plan-202701/README.ja.md) assumes three concurrent pods with one shared source/loader VM and two dedicated targets per pod. Each region needs 48 vCPUs across three `Standard_E16bs_v5` VMs with 128 GiB each. Pod A in Japan East handles CSV and both Neo4j versions (12 cases). Pod B in East US 2 handles PostgreSQL and AGE (8). Pod C in West US 2 handles the two Cosmos layouts (8), each with a separate 100,000 RU/s autoscale maximum.

|Wave|Premium SSD v2 per VM|IOPS|MB/s|Projected hours per run|USD per run|
|---|---:|---:|---:|---:|---:|
|P2|2 TiB|20,000|750|9.58|312.45|
|P3|4 TiB|40,000|1,000|87.14|2,944.94|

Use 10,000 rows and four workers for the baseline. Recheck the P3 budget and disk sizes after P2. Verify all 28 cases. Report the observation gap and resume duration separately on F4 routes, leaving 25 performance comparisons for P2 and 21 for P3. The dedicated P0 recovery drill stays outside the 126-case matrix.

### 3.1 One target at a time on each shared loader

The [Azure Neo4j 5.26 P1 follow-up](../production-simulation/results/azure-neo4j526-zstd-20261218/README.ja.md) measured mean solo load times 29.76 s shorter on PG18 and 28.61 s shorter on PG19. About 99% of the difference occurred before graph finalization.

The [full Wave 2 benchmark](../production-simulation/README.md#azure-p1-results-for-all-28-cases) qualified two solo runs of all 28 P1 cases. Against one concurrent run on the same build, solo verification averaged 80.5 s instead of 116.1 s. For scheduling, allow for both targets to finish. The mean elapsed time per source and scenario rose from 294.2 s to 442.1 s. These P1 observations do not establish P2 or P3 timings.

Use the [default target schedule](../production-simulation/README.md#target-scheduling) for performance comparisons. Seed each source once, complete PG18 through the post-publication digest, then run PG19 on the same immutable source. Repeat that order for recovery on P0 through P3. Independent pods may run concurrently. Reserve `--parallel-targets` for separate diagnostics. P2 and P3 recovery stays sequential. The collector rejects parallel or overlapping routes within a pod for `--performance`.

## 4. Parallel Execution Waves & Automated Resource Teardown

1. **Wave 1 (`tiny` + `P0`, 42 cases)**: Parallel deployment of Pods A, B, C (8-vCPU VM tier) → execute 14 `tiny` routes and 28 `P0` Clean/Resume cases in pod order.
2. **Wave 2 (`P1` — 5.6M records, 28 cases)**: Execute all 14 `P1` Clean + 14 `P1` `SIGKILL` Resume cases across independent pods and verify 64-leaf Range Digest parity.
3. **Wave 3 (`P2` — 56M records, 28 cases)**: Scale Pods A, B, C to 16-vCPU / 128 GiB RAM + 2 TiB Premium SSD v2 tier → execute all 14 `P2` Clean + 14 `P2` 4-fault recovery cases (`process`, `source`, `target`, `loader-reboot`); verify 561-leaf Range Digest parity.
4. **Wave 4 (`P3` — 560M records, 28 cases)**: Attach 4 TiB Premium SSD v2 (`40,000` IOPS / `1,000` MB/s) → execute `P3` Clean + Chained 2-Fault Recovery across Pods A, B, C; verify 5,600-leaf Range Digest parity.
5. **Teardown and verification**. Match the saved subscription, resource IDs and run-specific ownership tags before removing any groups. Query errors leave the result incomplete.

## 5. Binding recovery assignments

Follow the [execution protocol](../production-simulation/README.md) and [matrix](../production-simulation/scripts/evidence.py). P0 and P1 use F1 on all routes. In P2, PG18 uses F2 for postgres, neo4j44 and cosmos, and F1 for the remaining sources. PG19 uses F4 for age, neo4j526 and gremlin, and F3 for the remaining sources. P3 chains F1 then F2 for PG18 and F3 then F4 for PG19. Synthetic HTTP 429 is a separate diagnostic.

Record observed resource configuration for every wave. Timing comparisons require repeated trials and complete resource measurements. The archived results do not qualify this matrix.

[Evidence v4](../production-simulation/README.md#2-evidence-v4) records load, resume and verification phases in `phaseNs` and samples target PostgreSQL statistics before and after each command. Exclude skipped phases from aggregates and treat reset counters as missing. As in the [P1 investigation](../production-simulation/results/load-timing-20261218/README.ja.md), distinguish the time spent refreshing statistics from the change in total load time.

Following the [Neo4j 5.26 investigation](../production-simulation/results/azure-neo4j526-load-20261218/README.ja.md), use explicit `zstd` WAL compression on both targets. Sample loader VM CPU utilization and pressure alongside target checkpoints, WAL and VACUUM progress every 250 ms. Concurrent lanes share the same VM counters.
