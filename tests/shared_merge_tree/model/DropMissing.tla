----------------------------- MODULE DropMissing ---------------------------
EXTENDS Naturals

\* The first insert was acknowledged before DROP PARTITION started.
\* A fresh partition, one with an insert at block 0, or a restored
\* partition with a live block 9 and first suffix 0.
CONSTANT Fault
VARIABLES kind, phase, fresh, session, row, finished

Init ==
    /\ kind \in {"missing", "insert", "restored"}
    /\ phase = "read" /\ fresh \in BOOLEAN /\ session = 1
    /\ row = (kind # "missing") /\ finished = FALSE

Read ==
    /\ phase = "read" /\ ~finished
    /\ IF fresh /\ kind # "missing"
       THEN /\ phase' = "allocate" /\ UNCHANGED finished
       ELSE /\ phase' = "sync" /\ finished' = (Fault = "StaleSuccess")
    /\ UNCHANGED <<kind, fresh, session, row>>

Sync ==
    /\ phase = "sync" /\ ~finished
    /\ fresh' = TRUE /\ phase' = "verify"
    /\ UNCHANGED <<kind, session, row, finished>>

Reconnect ==
    /\ phase = "verify" /\ session = 1
    /\ session' = 2 /\ fresh' = FALSE
    /\ phase' = IF Fault = "ReuseBarrier" THEN "verify" ELSE "read"
    /\ UNCHANGED <<kind, row, finished>>

Verify ==
    /\ phase = "verify"
    /\ finished' = (kind = "missing" \/ ~fresh)
    /\ phase' = IF finished' THEN "done" ELSE "allocate"
    /\ UNCHANGED <<kind, fresh, session, row>>

Allocate ==
    LET suffix == IF kind = "insert" THEN 1 ELSE 0
        base == IF kind = "restored" THEN 10 ELSE 0
        w == IF Fault = "SuffixOnly" THEN suffix ELSE base + suffix
    IN
    /\ phase = "allocate"
    /\ row' = (row /\ w = 0) /\ finished' = TRUE /\ phase' = "done"
    /\ UNCHANGED <<kind, fresh, session>>

Next == Read \/ Sync \/ Reconnect \/ Verify \/ Allocate
I19 == finished => ~row
=============================================================================
