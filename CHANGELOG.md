# Changelog

All notable changes to **`pggql-tools`** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.1] - 2026-12-19

### Upgrade notes

- The target stays on `pg_gql` 1.0.0 for PostgreSQL 18 and 19. No target extension upgrade is required.
- Run `verify` again before publishing an owned job verified with the previous ledger triggers. The metadata upgrade invalidates those checks once. Published graphs stay published. Legacy jobs without proof of ownership require a fresh target name.

### Fixed

- Isolate job schemas, reject incomplete or stale verification, and commit publication and grants together. Changes to mappings or batch logs, including inserts and truncation, invalidate earlier checks.
- Preserve integer resume keys above 2^53, external edge keys and decimal zero scale. Reject overflowing decimal scales, missing or duplicate Neo4j seek keys and inconsistencies in either direction of the adjacency index.
- Protect configuration, plan and CSV inputs against colliding output paths. Invalidate stale verification reports when input checks fail.
- Reserve target connections for progress updates. If PostgreSQL does not acknowledge an update within 60 seconds, stop with exit code 3. Check `status` and resume the same job after connectivity returns.
- Retry interrupted Cosmos DB responses at the original page while the job remains active. Discard idle connections after timeouts, retain the resume offset across shorter or empty pages, and reject missing result arrays.
- Bound decoded prefetch in PostgreSQL, Apache AGE and Neo4j readers. Analyze edge mappings before finalizing the graph to avoid slow verification plans.
- Require a matching SHA-256 checksum before installing downloaded archives. Protect existing release tags and keep ordinary branch pushes, dry runs and prereleases from moving the stable image tag.

### Validation and benchmarks

- [Azure P0 Cosmos DB recovery](production-simulation/results/azure-p0-cosmos-rc-20261219/README.ja.md) passed all 24 cases across PostgreSQL 18 and 19, covering NoSQL and Gremlin storage layouts through the NoSQL API. Each published graph matched all 458,000 rows across 18 ranges. Replay wrote zero rows.
- All eight interruptions left a cursor inside a page. The loaders recovered from 28 real HTTP 429 responses, TCP resets and four 330-second network cuts. No new timeout occurred after connectivity returned. Four loads shared one forced regional failover and recovered the interrupted page in West US 3 within 22.89–23.27 seconds of the request.
- [Azure P1](production-simulation/results/azure-p1-solo-20261218/README.ja.md) covered all 28 routes. Performance comparisons now run targets separately with Zstandard WAL compression and record stage timings, PostgreSQL statistics, source CPU waits, checkpoints and vacuum activity. P2 and P3 remain pending.
- Verify release archives on Linux, macOS and Windows, and check Debian packages and container images on both Linux architectures.

## [1.0.0] - 2026-12-16

### Added
- **Parallel `PartitionedReader` Source Connectors (`internal/source/`)**:
  - **PostgreSQL Relational (`postgres`)**: Primary-key range partitioning (`pk_range`) for parallel multi-worker extraction alongside catalog-backed (`pg_class.reltuples`) planning estimates.
  - **Apache AGE (`age`)**: 64-bit `graphid` range-sliced parallel vertex and edge extraction, native `agtype` vertex/edge property decoding, and fast catalog cardinality estimation.
  - **Neo4j 4.4+ & 5.x (`neo4j`)**: Added Bolt v4.4 (`Neo4j 4.4+`) compatibility alongside `Neo4j 5.x` via official `neo4j-go-driver/v6`, plus per-label indexed count discovery and keyset prefix/range parallel slicing (`id_prefix`).
  - **Azure Cosmos DB NoSQL & Gremlin (`cosmos`)**: Multi-container configuration (`containers[]`, `vertexContainers[]`, `edgeContainers[]`), physical `PartitionKeyRanges` discovery with 96-unit round-robin scheduling (`rrUnits`), 32-shard HTTP/2 transport, and parallel page prefetching.
- **Full-Matrix Production-Simulation Suite (`cmd/pggql-sim`, `internal/prodsim/`, `production-simulation/`)**:
  - Archived 103 PASS receipts. The audit found missing stage reports, zero-write repeats and incomplete fault coverage. See [evidence limits](production-simulation/README.md).
- **Multi-Architecture Debian Packages**:
  - Extended `tools/build-deb-package.sh` and the release pipeline to publish both `amd64` and `arm64` `.deb` binary packages (`pggql-tools_1.0.0-1_amd64.deb`, `pggql-tools_1.0.0-1_arm64.deb`).

### Changed
- **General Availability (`1.0.0`) Release Paired with `pggql 1.0.0`**:
  - Promoted `pggql-tools` CLI, multi-architecture (`linux/amd64`, `linux/arm64`) Docker Hub (`rioriost/pggql-tools:1.0.0`, `v1.0.0`, `latest`) and GHCR (`ghcr.io/rioriost/pggql-tools:1.0.0`, `v1.0.0`, `latest`) container images, GitHub Release archives, Debian `.deb` packages, and Homebrew formula (`packaging/homebrew/pggql-tools.rb`) to stable `1.0.0`.
  - Added parallel ingestion and disk-backed verification. Peak memory at full scale remains unverified.

### Fixed
- **Static & Security Hardening**:
  - Enforced strict signed-integer bounds on slice capacity hints across parallel source readers, TLS 1.2+ certificate verification across simulation clients, and SemVer 2.0.0 pre-release tag precedence in `tools/resolve-pggql-release.py` (`0` open CodeQL alerts, `govulncheck` clean).

## [1.0.0-rc3] - 2026-12-13

### Added
- **5 Production Source Connectors (`internal/source/`)**:
  - **CSV / TSV (`csv`)**: Deterministic streaming reader with configurable header parsing, multi-label splitting, and RFC 8785 / JCS canonical property coercion.
  - **PostgreSQL Relational (`postgres`)**: Read-only cursor-based extraction from arbitrary SQL tables, views, or queries into property graph nodes and edges.
  - **Apache AGE (`age`)**: Direct extraction from `ag_catalog.ag_graph` and `ag_catalog.ag_label` backing tables with `agtype` parsing and endpoint resolution.
  - **Neo4j 5 (`neo4j`)**: Official Bolt driver (`neo4j-go-driver`) streaming reader with deterministic key extraction, multi-label preservation, and temporal/numeric normalization.
  - **Azure Cosmos DB NoSQL JSON Pointer & Gremlin (`cosmos_nosql`, `cosmos_gremlin`)**: Native Microsoft Entra ID RBAC authentication (`DefaultAzureCredential` with `disableLocalAuth: true`), RFC 6901 JSON Pointer extraction, TinkerPop GraphSON / Gremlin vertex and edge projection, and Gateway-compatible continuation token pagination (`Response.ContinuationToken`).
- **Target `pggql` (`pg_gql` 1.0.0-rc3 on PostgreSQL 18 & 19) `native_typed_v3` Bulk Writer (`internal/target/`)**:
  - High-throughput staged ingestion combining `pgx.CopyFrom` into unlogged staging tables, set-based SQL CTE transformations, lossless 64-bit `bigint` (`int8`) and exact `numeric` packing into `gql.property_map` (`native_typed_v3`), and post-load `gql.compact()` adjacency compression.
  - Shadow graph isolation (`<graph>__mig_<job_id>`) ensuring live target graphs remain untouched until verification succeeds and `pggql-tools publish` is invoked.
- **Resumable State Machine & Deterministic Key Ledger (`pgt_meta`)**:
  - Crash-safe state transitions (`PLANNED` -> `PRECHECKED` -> `LOADING_NODES` -> `LOADING_EDGES` -> `COMPACTING` -> `VERIFYING` -> `VERIFIED` -> `PUBLISHED`) persisted in `pgt_meta.migration_job` and `pgt_meta.migration_step`.
  - Added vertex key mapping. The unreleased revision adds the persistent edge key map.
- **3-Tier Equivalence Verifier (`internal/verify/`)**:
  - **Tier 1 (Structural)**: Cardinality checks per node label, edge label, and degree distribution histogram between source and target shadow graph.
  - **Tier 2 (Canonical Digest)**: Order-independent SHA-256 multiset digest over canonicalized node keys, labels, endpoints, and `numeric_v1` property payloads.
  - **Tier 3 (Live ISO GQL Execution)**: End-to-end execution of live ISO/IEC 39075:2024 GQL queries via `gql.query` / `gql.request` against the migrated `pggql` graph.
- **Formal Verification (`formal/`)**:
  - **Lean 4 (`formal/Migration.lean`)**: Machine-checked proofs (`0 sorry`) covering value coercion totality, key ledger injectivity, edge endpoint preservation, idempotent batch replay, and multiset digest soundness.
  - **TLA+ (`formal/tla/Recovery.tla`)**: Formal state machine specification verifying crash recovery, cursor monotonicity, and shadow-to-published cutover safety.
- **Multi-Channel Distribution & CI/CD**:
  - Official multi-architecture (`linux/amd64`, `linux/arm64`) container images published to Docker Hub (`rioriost/pggql-tools`) and GitHub Container Registry (`ghcr.io/rioriost/pggql-tools`).
  - Homebrew formula (`packaging/homebrew/pggql-tools.rb`), Debian `.deb` binary package builder (`tools/build-deb-package.sh`), GoReleaser v2 configuration (`.goreleaser.yaml`), and POSIX one-line installer (`tools/install.sh`).
