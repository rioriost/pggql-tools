------------------------------- MODULE Recovery -------------------------------
(***************************************************************************)
(* Formal TLA+ Specification for MIG-03: Crash-Safe Resumable Batch        *)
(* State Machine in pggql-tools (Architecture v0.3).                       *)
(*                                                                         *)
(* Models:                                                                 *)
(*   - Lifecycle states: PLANNED -> PREFLIGHTED -> STAGE_NODES ->          *)
(*     FINALIZE_NODES -> STAGE_EDGES -> FINALIZE_GRAPH -> VERIFIED ->      *)
(*     PUBLISHED                                                           *)
(*   - Single-transaction batch + ledger commit for nodes and edges        *)
(*   - Two directional CSR passes after clearing old adjacency           *)
(*     Reverification, failed checks and invalidation before publication   *)
(*   - Arbitrary crash and restart transitions at any pre-publish state    *)
(*   - Safety invariants:                                                  *)
(*       * NoDuplicateNodes                                                *)
(*       * NoDanglingEdges                                                 *)
(*       * NoUncompactedDeltaOnVerify                                      *)
(*       * PublishedImpliesVerified                                        *)
(***************************************************************************)

EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    NodeBatches,    \* Set of node batch sequence numbers, e.g., 1..2
    EdgeBatches     \* Set of edge batch sequence numbers, e.g., 1..2

ASSUME
    /\ NodeBatches \subseteq (Nat \ {0})
    /\ EdgeBatches \subseteq (Nat \ {0})

States == {
    "PLANNED",
    "PREFLIGHTED",
    "STAGE_NODES",
    "FINALIZE_NODES",
    "STAGE_EDGES",
    "FINALIZE_GRAPH",
    "VERIFIED",
    "PUBLISHED"
}

\* Each node batch b introduces a deterministic source node key b.
\* Each edge batch e introduces a directed edge whose endpoints lie in NodeBatches.
EdgeSrc(e) ==
    IF e \in NodeBatches THEN e
    ELSE CHOOSE n \in NodeBatches : TRUE

EdgeDst(e) ==
     CHOOSE n \in NodeBatches : TRUE

VARIABLES
    state,              \* Current job state in pgt_meta.jobs
    epoch,              \* Monotonic execution generation in pgt_meta.jobs
    inCrash,            \* TRUE when worker process has crashed and awaits restart
    committedNodeBatches, \* Committed node batch IDs in pgt_meta.batches
    committedEdgeBatches, \* Committed edge batch IDs in pgt_meta.batches
    nodeRows,           \* Sequence of committed node keys in <storage_schema>.nodes
    idMap,              \* Set of mapped source node keys in pgt_meta.id_map
    edgeRows,           \* Set of committed edge records [id |-> e, src |-> s, dst |-> d]
    csrPass,
    adjDeltaCount,      \* Residual delta rows
    verifiedEpoch       \* Epoch for which MIG-04 verification recorded PASS (0 if none)

vars == <<
    state,
    epoch,
    inCrash,
    committedNodeBatches,
    committedEdgeBatches,
    nodeRows,
    idMap,
    edgeRows,
    csrPass,
    adjDeltaCount,
    verifiedEpoch
>>

-----------------------------------------------------------------------------
(* Type Invariant *)

EdgeRecordSet ==
    [id : EdgeBatches, src : NodeBatches, dst : NodeBatches]

SeqRange(s) ==
    { s[i] : i \in 1..Len(s) }

TypeOK ==
    /\ state \in States
    /\ epoch \in Nat \ {0}
    /\ inCrash \in BOOLEAN
    /\ committedNodeBatches \subseteq NodeBatches
    /\ committedEdgeBatches \subseteq EdgeBatches
    /\ SeqRange(nodeRows) \subseteq NodeBatches
    /\ idMap \subseteq NodeBatches
    /\ edgeRows \subseteq EdgeRecordSet
    /\ csrPass \in 0..3
    /\ adjDeltaCount \in Nat
    /\ verifiedEpoch \in Nat

-----------------------------------------------------------------------------
(* Initial State *)

Init ==
    /\ state = "PLANNED"
    /\ epoch = 1
    /\ inCrash = FALSE
    /\ committedNodeBatches = {}
    /\ committedEdgeBatches = {}
    /\ nodeRows = <<>>
    /\ idMap = {}
    /\ edgeRows = {}
    /\ adjDeltaCount = 0
    /\ csrPass = 0
    /\ verifiedEpoch = 0

-----------------------------------------------------------------------------
(* State Transitions *)

\* PLANNED -> PREFLIGHTED: validate UTF8, wal_level <> 'logical', scalar round-trip,
\* create graph, and resolve physical storage_schema from gql.graphs.
Preflight ==
    /\ ~inCrash
    /\ state = "PLANNED"
    /\ state' = "PREFLIGHTED"
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* PREFLIGHTED -> STAGE_NODES
BeginStageNodes ==
    /\ ~inCrash
    /\ state = "PREFLIGHTED"
    /\ state' = "STAGE_NODES"
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* Single-transaction commit of node batch b:
\* If b is already in committedNodeBatches (e.g., replay after lost ACK), it is a no-op.
\* Otherwise, atomically appends node row, updates pgt_meta.id_map, and records batch b.
CommitNodeBatch(b) ==
    /\ ~inCrash
    /\ state = "STAGE_NODES"
    /\ b \in NodeBatches
    /\ IF b \in committedNodeBatches
       THEN UNCHANGED <<csrPass, committedNodeBatches, nodeRows, idMap>>
       ELSE /\ committedNodeBatches' = committedNodeBatches \cup {b}
            /\ nodeRows' = Append(nodeRows, b)
            /\ idMap' = idMap \cup {b}
    /\ UNCHANGED <<csrPass, state, epoch, inCrash, committedEdgeBatches,
                   edgeRows, adjDeltaCount, verifiedEpoch>>

\* STAGE_NODES -> FINALIZE_NODES once all node batches are committed.
FinalizeNodes ==
    /\ ~inCrash
    /\ state = "STAGE_NODES"
    /\ committedNodeBatches = NodeBatches
    /\ state' = "FINALIZE_NODES"
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* FINALIZE_NODES -> STAGE_EDGES
BeginStageEdges ==
    /\ ~inCrash
    /\ state = "FINALIZE_NODES"
    /\ state' = "STAGE_EDGES"
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* Single-transaction commit of edge batch e:
\* Requires endpoints EdgeSrc(e) and EdgeDst(e) to resolve in pgt_meta.id_map.
\* The bulk writer suppresses delta triggers.
CommitEdgeBatch(e) ==
    /\ ~inCrash
    /\ state = "STAGE_EDGES"
    /\ e \in EdgeBatches
    /\ EdgeSrc(e) \in idMap
    /\ EdgeDst(e) \in idMap
    /\ IF e \in committedEdgeBatches
       THEN UNCHANGED <<csrPass, committedEdgeBatches, edgeRows, adjDeltaCount>>
       ELSE /\ committedEdgeBatches' = committedEdgeBatches \cup {e}
            /\ edgeRows' = edgeRows \cup {[id |-> e, src |-> EdgeSrc(e), dst |-> EdgeDst(e)]}
            /\ adjDeltaCount' = adjDeltaCount
    /\ UNCHANGED <<csrPass, state, epoch, inCrash, committedNodeBatches,
                   nodeRows, idMap, verifiedEpoch>>

\* Separate commits for clearing CSR and the two directions. A restart
\* can discard any partial build. Only pass 3 has both directions.
BuildCSR ==
    /\ ~inCrash
    /\ state = "STAGE_EDGES"
    /\ committedEdgeBatches = EdgeBatches
    /\ csrPass < 3
    /\ csrPass' = csrPass + 1
    /\ UNCHANGED <<state, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

BeginFinalizeGraph ==
    /\ ~inCrash
    /\ state = "STAGE_EDGES"
    /\ committedEdgeBatches = EdgeBatches
    /\ csrPass = 3
    /\ adjDeltaCount = 0
    /\ state' = "FINALIZE_GRAPH"
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* Starting a new check revokes prior success. Failure or interruption
\* leaves FINALIZE_GRAPH with no publishable check.
Invalidate ==
    /\ ~inCrash
    /\ state = "VERIFIED"
    /\ state' = "FINALIZE_GRAPH"
    /\ verifiedEpoch' = 0
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount>>

\* FINALIZE_GRAPH -> VERIFIED:
\* Requires all node & edge batches committed and CSR complete (adjDeltaCount = 0).
VerifyGraph ==
    /\ ~inCrash
    /\ state = "FINALIZE_GRAPH"
    /\ committedNodeBatches = NodeBatches
    /\ committedEdgeBatches = EdgeBatches
    /\ adjDeltaCount = 0
    /\ state' = "VERIFIED"
    /\ verifiedEpoch' = epoch
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount>>

\* VERIFIED -> PUBLISHED:
\* Requires verifiedEpoch = epoch and no uncompacted delta.
PublishGraph ==
    /\ ~inCrash
    /\ state = "VERIFIED"
    /\ verifiedEpoch = epoch
    /\ adjDeltaCount = 0
    /\ state' = "PUBLISHED"
    /\ UNCHANGED <<csrPass, epoch, inCrash, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* Crash can occur at any non-terminal state; uncommitted work is rolled back by PostgreSQL,
\* leaving committed ledger and graph state intact.
Crash ==
    /\ ~inCrash
    /\ state /= "PUBLISHED"
    /\ inCrash' = TRUE
    /\ UNCHANGED <<csrPass, state, epoch, committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

\* Resume / Restart increments the fencing epoch and resumes from persisted state.
\* If the crash occurred after VERIFIED but before PUBLISHED, verifiedEpoch is invalidated
\* or re-verified under the new epoch before publication.
Restart ==
    /\ inCrash
    /\ inCrash' = FALSE
    /\ epoch' = epoch + 1
    /\ csrPass' = IF state = "STAGE_EDGES" THEN 0 ELSE csrPass
    /\ state' = IF state = "VERIFIED" THEN "FINALIZE_GRAPH" ELSE state
    /\ UNCHANGED <<committedNodeBatches, committedEdgeBatches,
                   nodeRows, idMap, edgeRows, adjDeltaCount, verifiedEpoch>>

Terminated ==
    /\ state = "PUBLISHED"
    /\ ~inCrash
    /\ UNCHANGED vars

Next ==
    \/ Preflight
    \/ BeginStageNodes
    \/ \E b \in NodeBatches : CommitNodeBatch(b)
    \/ FinalizeNodes
    \/ BeginStageEdges
    \/ \E e \in EdgeBatches : CommitEdgeBatch(e)
    \/ BeginFinalizeGraph
    \/ BuildCSR
    \/ Invalidate
    \/ VerifyGraph
    \/ PublishGraph
    \/ Crash
    \/ Restart
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety Invariants *)

\* 1. NoDuplicateNodes: Every committed node key appears at most once in nodeRows,
\*    and the length of nodeRows equals the cardinality of idMap.
NoDuplicateNodes ==
    /\ \A i, j \in 1..Len(nodeRows) :
        (i /= j) => (nodeRows[i] /= nodeRows[j])
    /\ Len(nodeRows) = Cardinality(idMap)
    /\ idMap = committedNodeBatches

\* 2. NoDanglingEdges: Every committed edge's source and target endpoints exist in
\*    both idMap and the committed node table.
NoDanglingEdges ==
    \A e \in edgeRows :
        /\ e.src \in idMap
        /\ e.dst \in idMap
        /\ e.src \in committedNodeBatches
        /\ e.dst \in committedNodeBatches

\* 3. NoUncompactedDeltaOnVerify: Entering or remaining in VERIFIED or PUBLISHED
\*    requires both passes done and _adj_delta empty.
NoUncompactedDeltaOnVerify ==
    (state \in {"VERIFIED", "PUBLISHED"}) => (adjDeltaCount = 0 /\ csrPass = 3)

\* 4. PublishedImpliesVerified: A graph is PUBLISHED only if it passed verification
\*    in the current active epoch with all nodes, edges, and compaction complete.
PublishedImpliesVerified ==
    (state = "PUBLISHED") =>
        /\ verifiedEpoch = epoch
        /\ committedNodeBatches = NodeBatches
        /\ committedEdgeBatches = EdgeBatches
        /\ adjDeltaCount = 0

Safety ==
    /\ TypeOK
    /\ NoDuplicateNodes
    /\ NoDanglingEdges
    /\ NoUncompactedDeltaOnVerify
    /\ PublishedImpliesVerified

=============================================================================
