----------------------------- MODULE LogAuthor -----------------------------
EXTENDS Naturals

\* An administrator without a join needs a fresh author for a close
\* entry. The candidate can collide with an unrelated open writer,
\* the departing owner or a closure proof that is being compacted.
CONSTANT Fault
VARIABLES prior, active, proof, sampled, appended, blob, committed

Init ==
    /\ prior \in {"new", "writer", "owner", "node", "list"}
    /\ active = (prior \in {"writer", "owner"})
    /\ proof = IF prior \in {"node", "list"} THEN prior ELSE "none"
    /\ sampled = FALSE /\ appended = FALSE
    /\ blob = (prior = "writer") /\ committed = FALSE

Read ==
    /\ ~appended /\ (proof # "list" \/ Fault = "SkipList")
    /\ sampled' = TRUE
    /\ UNCHANGED <<prior, active, proof, appended, blob, committed>>

Compact ==
    /\ proof = "node" /\ proof' = "list"
    /\ sampled' = (sampled /\ Fault = "SkipVersion")
    /\ UNCHANGED <<prior, active, appended, blob, committed>>

Append ==
    /\ sampled /\ ~appended /\ proof # "node"
    /\ ~active \/ Fault = "IgnoreOpen" \/ (Fault = "CheckAfter" /\ prior = "owner")
    /\ active' = (active /\ prior # "owner")
    /\ proof' = IF Fault = "NoProof" THEN proof ELSE "node"
    /\ appended' = TRUE
    /\ UNCHANGED <<prior, sampled, blob, committed>>

\* There is a pending upload but no record to protect it yet.
Sweep ==
    /\ blob /\ ~committed
    /\ IF Fault = "SampleOnly" THEN sampled ELSE proof # "none"
    /\ blob' = FALSE
    /\ UNCHANGED <<prior, active, proof, sampled, appended, committed>>

Commit ==
    /\ prior = "writer" /\ active /\ committed' = TRUE
    /\ UNCHANGED <<prior, active, proof, sampled, appended, blob>>

Next == Read \/ Compact \/ Append \/ Sweep \/ Commit
Fresh == appended => prior = "new"
Evidence == appended => proof # "none"
I1 == committed => blob
=============================================================================
