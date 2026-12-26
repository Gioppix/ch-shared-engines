----------------------------- MODULE DeltaFloor ----------------------------
EXTENDS Naturals

\* The durable chain contains entry A at position 1. Its delta can be
\* folded into a base and deleted. A delayed duplicate can land later.
\* A new session sees either a prefix of that history or an inconsistent
\* snapshot with another id at the same position.
CONSTANT Fault
VARIABLES base, delta, k, logId, storedId, stage

Init ==
    /\ base = FALSE /\ delta = TRUE
    /\ k \in {0, 1} /\ logId = "A" /\ storedId = IF k = 1 THEN "A" ELSE "initial"
    /\ stage = "old"

Fold ==
    /\ stage = "old" /\ k = 1 /\ base' = TRUE
    /\ UNCHANGED <<delta, k, logId, storedId, stage>>

Trim ==
    /\ base /\ delta /\ delta' = FALSE
    /\ UNCHANGED <<base, k, logId, storedId, stage>>

Delayed ==
    /\ base /\ ~delta /\ delta' = TRUE
    /\ UNCHANGED <<base, k, logId, storedId, stage>>

\* The bad snapshot with K=1 is an input to validation. At K=0
\* entry 1 might still exist, might be missing or might be replaced.
Restart ==
    /\ stage = "old"
    /\ k' \in 0..k
    /\ logId' \in IF k' = 0 THEN {"A", "B", "missing"} ELSE {"A", "B"}
    /\ storedId' = IF k' = 0 THEN "initial" ELSE logId'
    /\ stage' = IF Fault = "JoinOnly" THEN "ready" ELSE "check"
    /\ UNCHANGED <<base, delta>>

\* K<P can be repaired only from the chain, with every id available.
Validate ==
    /\ stage = "check"
    /\ LET useBase == base /\ Fault # "OnlyList"
           proof == IF ~useBase /\ ~delta THEN k = 0
                    ELSE IF k = 1 THEN storedId = "A" \/ (useBase /\ Fault = "NoBaseId")
                    ELSE ~useBase /\ (logId = "A" \/ Fault = "SkipCompare")
           catchUp == proof /\ k = 0 /\ ~useBase /\ delta
       IN /\ stage' = IF proof THEN "ready" ELSE "stop"
          /\ k' = IF catchUp THEN 1 ELSE k
          /\ storedId' = IF catchUp THEN "A" ELSE storedId
    /\ UNCHANGED <<base, delta, logId>>

\* A new id can be allocated after validation. If the base was
\* forgotten, the writer may try to reuse the original delta slot.
Append ==
    /\ stage = "ready" /\ k = 0 /\ logId = "missing"
    /\ logId' = "B"
    /\ UNCHANGED <<base, delta, k, storedId, stage>>

Act ==
    /\ stage = "ready" /\ logId # "missing"
    /\ stage' = "done"
    /\ UNCHANGED <<base, delta, k, logId, storedId>>

Next == Fold \/ Trim \/ Delayed \/ Restart \/ Validate \/ Append \/ Act
I33 == stage = "done" => logId = "A" /\ (k = 0 \/ storedId = "A")
=============================================================================
