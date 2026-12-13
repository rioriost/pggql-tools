# Security Policy

## Supported Versions

| Version | Target `pggql` (`pg_gql`) Versions | PostgreSQL Versions | Status |
| :--- | :--- | :--- | :--- |
| `1.0.x` (`main`) | `pggql` `1.0.0+` (`1.0.0-rc3+`) | PostgreSQL 18.7+, PostgreSQL 19.0+ | Actively supported |

---

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report suspected vulnerabilities privately via [GitHub Security Advisories](https://github.com/rioriost/pggql-tools/security/advisories/new) on the repository.

When reporting a vulnerability, please include:
1. `pggql-tools` version / commit SHA (from `pggql-tools version`) and target `pggql` / PostgreSQL versions.
2. Minimal sanitized job configuration (`YAML`/`JSON`) or reproduction steps demonstrating the issue.
3. Impact assessment (e.g., SQL injection via identifier handling, credential leakage in reports/logs, unauthorized source mutation, or premature shadow graph publication).

We aim to acknowledge reports within **48 hours** and provide a remediation plan or patch within **14 days**.

---

## Security Architecture & Invariants

`pggql-tools` enforces strict defense-in-depth guarantees across source extraction, staging, verification, and publication:

1. **Read-Only Source Connections:**
   - All 5 source connectors (CSV, PostgreSQL relational, Apache AGE, Neo4j 5, and Azure Cosmos DB NoSQL / Gremlin) execute strictly read-only queries or file reads and never mutate source datasets.

2. **Keyless Cloud Authentication (`DefaultAzureCredential` & `disableLocalAuth: true`):**
   - The Azure Cosmos DB NoSQL (`cosmos_nosql`) and Gremlin (`cosmos_gremlin`) connectors authenticate via Microsoft Entra ID RBAC (`azidentity.NewDefaultAzureCredential`) and operate cleanly on accounts enforcing `disableLocalAuth: true` without requiring shared master keys in configuration files.

3. **SQL Identifier Quoting & Parameterized Queries:**
   - Every schema, table, column, and graph identifier sent to PostgreSQL is sanitized through `pgx.Identifier.Sanitize()` or validated against strict identifier grammars before DDL construction.
   - Data payloads are ingested exclusively via PostgreSQL binary `COPY` (`pgx.CopyFrom`) and parameterized queries (`$1`, `$2`, ...); user data is never interpolated into raw SQL or GQL strings.

4. **Shadow Graph Isolation Prior to Verification:**
   - `pggql-tools load` and `pggql-tools resume` write exclusively into an isolated shadow graph (`<graph>__mig_<job_id>`) and the `pgt_meta` ledger schema.
   - `pggql-tools publish` refuses to cut over to the production graph name unless `pgt_meta.migration_job.status` has reached `VERIFIED` after passing equivalence verification.
   - Optional read privileges (`--grant-read-role`) are granted only at publication time using sanitized role identifiers.

5. **Non-Root Container Execution & Static Hardening:**
   - Official container images (`rioriost/pggql-tools` and `ghcr.io/rioriost/pggql-tools`) compile a static `CGO_ENABLED=0` Go binary, include up-to-date TLS root certificates (`ca-certificates`), and run as an unprivileged user (`pggql`, `UID 10001`).
   - Continuous integration enforces CodeQL (`security-extended`), `govulncheck ./...`, and `go vet ./...` on every push and pull request.
