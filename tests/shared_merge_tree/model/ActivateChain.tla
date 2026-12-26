----------------------------- MODULE ActivateChain -------------------------
EXTENDS Naturals

\* Two replicas have taken consistent snapshots at 10 and 11 while
\* recovery is starting. Both contain the same row. The entry at 12
\* removes that row. A candidate PUT can finish after the delta.
CONSTANT Fault
VARIABLES candidates, start, k, dropped, delta, restored

Init ==
    /\ candidates = {} /\ start = 0 /\ k = 0
    /\ dropped = FALSE /\ delta = 0 /\ restored = "none"

Candidate ==
    /\ \E pos \in {10, 11} \ candidates : candidates' = candidates \cup {pos}
    /\ UNCHANGED <<start, k, dropped, delta, restored>>

Choose ==
    /\ start = 0 /\ start' \in candidates
    /\ UNCHANGED <<candidates, k, dropped, delta, restored>>

Activate ==
    /\ start # 0 /\ k = 0
    /\ k' \in IF Fault = "OwnSnapshot" THEN candidates ELSE {start}
    /\ UNCHANGED <<candidates, start, dropped, delta, restored>>

Drop ==
    /\ dropped' = TRUE
    /\ UNCHANGED <<candidates, start, k, delta, restored>>

\* The only delta ends at 12. Its key is the position it follows.
Write ==
    /\ dropped /\ k \in {10, 11} /\ delta = 0
    /\ delta' = k
    /\ UNCHANGED <<candidates, start, k, dropped, restored>>

Advance ==
    /\ delta # 0 /\ k' = 12
    /\ UNCHANGED <<candidates, start, dropped, delta, restored>>

Recover ==
    /\ k = 12 /\ restored = "none"
    /\ LET first == IF Fault = "LatestCandidate" /\ 11 \in candidates THEN 11 ELSE start
       IN restored' = IF first = delta THEN "absent" ELSE "present"
    /\ UNCHANGED <<candidates, start, k, dropped, delta>>

Next == Candidate \/ Choose \/ Activate \/ Drop \/ Write \/ Advance \/ Recover
I22 == restored # "present"
=============================================================================
