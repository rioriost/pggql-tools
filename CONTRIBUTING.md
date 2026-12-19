# Contributing to `pggql-tools`

Thank you for your interest in contributing to **`pggql-tools`**, the offline, batch-first, resumable graph migration and equivalence verification CLI for PostgreSQL [`pggql`](https://github.com/rioriost/pggql) (`pg_gql`).

Before modifying source connectors, the `pgt_meta` state machine, `native_typed_v3` target ingestion, or verification tiers, please review the project documentation:
- **English:** [Overview (`README.md`)](README.md) · [User Guide](docs/user_guide_en.md) · [Developer Guide](docs/developer_guide_en.md) · [Source Connectors Guide](docs/connectors_en.md) · [Interactive Architecture Diagram](docs/architecture.html)
- **日本語:** [概要 (`README.ja.md`)](README.ja.md) · [ユーザーガイド](docs/user_guide_ja.md) · [開発者ガイド](docs/developer_guide_ja.md) · [ソースコネクタ詳細ガイド](docs/connectors_ja.md) · [アーキテクチャ図](docs/architecture.html)

---

## 1. Architecture & Component Overview

```
pggql-tools/
├── cmd/pggql-tools/          # Cobra CLI entry points (plan, load, status, resume, verify, publish, version)
├── internal/
│   ├── config/               # JobConfig & PlanDocument schema validation, SHA-256 plan hashing
│   ├── model/                # Canonical GraphRecord IR, rc3-numeric-v1 coercion, SHA-256 multiset digest
│   ├── source/               # 5 source connectors: CSV, PostgreSQL, Apache AGE, Neo4j 4.4 and 5, Azure Cosmos DB
│   ├── ledger/               # pgt_meta schema DDL, job/step state machine, external-to-graphid key ledger
│   ├── target/               # pggql native_typed_v3 bulk writer (pgx.CopyFrom + CTE + CSR rebuild)
│   ├── pipeline/             # Resumable batch orchestration and cursor checkpointing
│   ├── verify/               # 3-Tier equivalence verifier (Structural, SHA-256 Multiset, Live GQL)
│   ├── plan/                 # Source discovery, target preflight, deterministic plan generation
│   ├── job/                  # High-level command coordinators
│   └── report/               # Structured JSON report emitters
├── formal/
│   ├── Migration.lean        # Lean 4 formal proofs of key injectivity, idempotent replay & digest soundness
│   └── tla/Recovery.tla      # TLA+ specification of crash recovery & shadow graph cutover
├── spec/                     # Normative specifications (MIG-01 through MIG-04)
├── infra/                    # Azure Bicep templates for integration testing (Cosmos DB + Entra ID RBAC)
└── tools/                    # Installer, Debian .deb builder, container smoke tests, Docker Hub sync
```

---

## 2. Development Workflow & Prerequisites

### Prerequisites
- **Go:** Go 1.27.5+ (`GOTOOLCHAIN=auto`)
- **Container Runtime:** [Apple Container](https://github.com/apple/container) (`container`) or Docker (`CONTAINER=docker`)
- **Formal Verification (Optional for local dev, required in CI):**
  - [Lean 4](https://lean-lang.org/) (`elan` / `lean`) for verifying `formal/Migration.lean`

### Building and Running Tests

```sh
# Build the CLI binary into bin/pggql-tools with version metadata injected
make build

# Run Go static analysis
make vet

# Run Go tests with the race detector
make test

# Check migration, ledger upgrades and recovery on disposable databases.
# Requires Docker, psql and Python 3.
PGGQL_CONTRACT_TESTS=1 sh tools/test-pggql-compat.sh rioriost/pggql:1.0.0-pg18 55418
PGGQL_CONTRACT_TESTS=1 sh tools/test-pggql-compat.sh rioriost/pggql:1.0.0-pg19 55419

# Verify Lean 4 formal proofs (zero sorry check)
make test-formal

# Build the production container image and run the runtime smoke test
make docker-test
```

---

## 3. Coding Standards & Engineering Rules

1. **Go Conventions & Safety:**
   - Every `.go` and `.sh` file must begin with `// SPDX-License-Identifier: MIT` or `# SPDX-License-Identifier: MIT`.
   - Pass `context.Context` through all network, database, and streaming operations so cancellation and timeouts propagate cleanly.
   - Never interpolate SQL identifiers or user strings directly into SQL text; always quote identifiers via `pgx.Identifier` and pass values as parameterized arguments (`$1`, `$2`, ...) or `pgx.CopyFrom` rows.
   - Maintain zero warnings under `go vet ./...` and pass `go test -race ./...`.

2. **Determinism & Resumability (`spec/MIG-01` – `spec/MIG-04`):**
   - Numeric normalization must strictly follow the `rc3-numeric-v1` rule set (`spec/MIG-01-type-mapping.md`) so Tier 2 SHA-256 multiset digests remain identical across CSV, PostgreSQL, AGE, Neo4j, and Azure Cosmos DB sources.
   - Commit `pgt_meta.batch_log` and the relevant key mappings (`pgt_meta.id_map` or `pgt_meta.edge_map`) atomically with each target batch. Advance the cursor in `pgt_meta.migration_job` only through consecutive committed batches. Ledger upgrades must invalidate stale verification records without changing published graphs.
   - If you change key mapping, batch replay, or digest rules, update [`formal/Migration.lean`](formal/Migration.lean) with zero `sorry` axioms and run `make test-formal`.

3. **Cloud & Database Security:**
   - Source connectors must operate in read-only mode.
   - Azure Cosmos DB connectors must use Microsoft Entra ID RBAC (`azidentity.NewDefaultAzureCredential`) compatible with `disableLocalAuth: true` and Gateway continuation token pagination (`Response.ContinuationToken`).

4. **Bilingual Documentation Parity:**
   - Keep English (`README.md`, `docs/*_en.md`) and Japanese (`README.ja.md`, `docs/*_ja.md`) documentation synchronized whenever CLI flags, configuration fields, or connector capabilities change.

---

## 4. Submitting Pull Requests

1. **Focused Changes:** Keep pull requests scoped to a single connector, pipeline enhancement, or bug fix.
2. **Verification Checklist:**
   - [ ] `make build` and `make vet` pass cleanly
   - [ ] `make test` passes with `-race`
   - [ ] `make test-formal` passes (`lean formal/Migration.lean` with zero `sorry`)
   - [ ] `make docker-test` passes runtime image smoke checks
   - [ ] Bilingual documentation (`README.md`, `README.ja.md`, `docs/*_en.md`, `docs/*_ja.md`) updated
3. **Clean Workspace:** Never commit credentials, `.env` files, temporary artifacts, or compiled binaries.

---

## 5. License

All contributions to `pggql-tools` are licensed under the [MIT License](LICENSE). See [NOTICE](NOTICE) for third-party dependency license attributions.
