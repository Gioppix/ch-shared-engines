----------------------------- MODULE TokenRead -----------------------------
EXTENDS Naturals

\* A fresh retry sees a token from entry 1. Entry 2, when present, voids
\* it. A duplicate answer must be valid at some instant of the retry.
CONSTANT Fault
VARIABLES head, applied, phase, start, promised

Init ==
    /\ head = 1 /\ applied = 0 /\ phase = "new"
    /\ start = 0 /\ promised = 0

Drop ==
    /\ head = 1 /\ head' = 2
    /\ UNCHANGED <<applied, phase, start, promised>>

Retry ==
    /\ phase = "new" /\ phase' = "lookup"
    /\ start' = head /\ UNCHANGED <<head, applied, promised>>

\* With a read barrier the prefix is at least the head at invocation.
\* A void token takes the ordinary insertion path, checked in Partition.
Lookup ==
    /\ phase = "lookup"
    /\ \E prefix \in 1..head :
        /\ prefix >= start \/ Fault = "NoTokenSync"
        /\ phase' = IF prefix = 1 THEN "duplicate" ELSE "insert"
        /\ promised' = IF Fault = "ForgetHead" THEN 0 ELSE prefix
    /\ UNCHANGED <<head, applied, start>>

Replay ==
    /\ applied < head /\ applied' = applied+1
    /\ UNCHANGED <<head, phase, start, promised>>

Read ==
    /\ phase = "duplicate" /\ applied >= promised
    /\ phase' = "returned" /\ UNCHANGED <<head, applied, start, promised>>

Next == Drop \/ Retry \/ Lookup \/ Replay \/ Read
I14 == phase \in {"duplicate", "returned"} => start = 1
ReadYourWrites == phase = "returned" => applied >= 1
=============================================================================
