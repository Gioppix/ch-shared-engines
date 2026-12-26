----------------------------- MODULE EpochReuse ----------------------------
EXTENDS Naturals

\* The candidate epoch can be fresh, or the generator can repeat
\* a value whose closure proof is being compacted.
CONSTANT Fault
VARIABLES proof, old, revision, observed, joined

Init ==
    /\ proof \in {"new", "open", "node", "list"}
    /\ old = (proof # "new") /\ revision = 1
    /\ observed = 0 /\ joined = FALSE

Close ==
    /\ proof = "open" /\ proof' = "node"
    /\ UNCHANGED <<old, revision, observed, joined>>

Compact ==
    /\ proof = "node" /\ proof' = "list"
    /\ revision' = revision + 1
    /\ UNCHANGED <<old, observed, joined>>

Read ==
    /\ ~joined /\ (proof # "list" \/ Fault = "SkipList")
    /\ observed' = revision
    /\ UNCHANGED <<proof, old, revision, joined>>

Join ==
    /\ ~joined /\ observed # 0 /\ proof # "open"
    /\ proof # "node" \/ Fault = "SkipNode"
    /\ observed = revision \/ Fault = "SkipRevision"
    /\ joined' = TRUE
    /\ UNCHANGED <<proof, old, revision, observed>>

Next == Close \/ Compact \/ Read \/ Join
NeverReused == joined => ~old
=============================================================================
