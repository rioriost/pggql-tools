# MIG-03: Crash-Safe Resumable Batch State Machine

- **Contract ID**: `MIG-03`
- **Architecture Version**: `0.3` (`2026-12-13`)
- **Upstream Target**: `pggql` `1.0.0` (`af1bba74ba239138eb69697224039c1b6e193e79`), storage format `native-typed-v3`
- **Normative References**:
  - `formal/tla/Recovery.tla` (TLA+ state machine & safety invariants)
  - `formal/Migration.lean` (`applyBatch` idempotence proof)

## 1. Job ownership and states

```text
PREFLIGHTED → STAGE_NODES → FINALIZE_NODES → STAGE_EDGES
           → FINALIZE_GRAPH → VERIFIED → PUBLISHED
```

The coordinator locks the target name for the session. Before any writes, create mode rejects a reserved or existing target. A new job creates a private `pgt_mig_<uuid without hyphens>` schema, revokes PUBLIC access, and records its OID in `pgt_meta.graph_owner` in one transaction. Every writer transaction checks the job, phase, schema identity and current epoch. Resuming an unfinished load advances that epoch after old transactions release their locks.

The upgrade is intentionally conservative. Jobs created without proof of ownership or the edge key ledger cannot be adopted safely. Retain existing graphs, migrate from a frozen source to a fresh name, verify, and then redirect clients.

## 2. Batch recovery

See `internal/ledger/ledger.go` for executable DDL. `migration_job` stores the plan hash, physical and logical names and contiguous cursors. Graph changes, the relevant `id_map` or `edge_map` rows and the `batch_log` entry commit together. The cursor can lag an out-of-order commit. On replay, the batch sequence and payload SHA-256 must match. A gap prevents the watermark from advancing.

The loader keeps separate pool capacity for the coordinator and progress updates. Freeze the source for the whole job. It is re-inspected even for large plans. A database snapshot label alone cannot establish immutability.

## 3. Adjacency recovery

The bulk writer suppresses row triggers. While still in `STAGE_EDGES`, it advances generation, clears base and delta, then builds outgoing and incoming CSR ranges in separate transactions. Only completion of both directions with no residual delta permits `FINALIZE_GRAPH`. On interruption, run `resume` to rebuild both passes from the edge relation.

## 4. Verification and publication

Each verification attempt first commits an INCOMPLETE record and demotes an old VERIFIED state to FINALIZE_GRAPH. A failed or interrupted attempt blocks publication. A consistent verification pins the graph and mapping tables and records the check against the current epoch, generation and plan. A new graph write invalidates the check. Only the latest PASS permits promotion. Publication checks the job under lock and commits the schema rename, state and grants together. A published audit preserves PUBLISHED. A later audit failure requires operator action on the already visible graph.

## 5. Regression coverage

`make test-tla` checks the abstract model with two batches per phase and epoch ≤ 3, including separate CSR passes and invalidation. `tools/test-migration-contract.py` tests the actual SQL and process boundaries. Neither model checking nor tests establish correctness under arbitrary privileged DDL or ledger tampering.
