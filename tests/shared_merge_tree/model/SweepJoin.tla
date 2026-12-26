----------------------------- MODULE SweepJoin -----------------------------
EXTENDS Naturals

\* A late join can publish its first uid during a sweep. Alternatively,
\* the only object was already detached when the sweeper first joined.
CONSTANT Fault
VARIABLES writer, blob, phase, candidate, final, owned
First == IF Fault = "OwnersFirst" THEN "epochs" ELSE "list"

Init ==
    /\ writer \in {"new", "detached"}
    /\ blob = (writer = "detached") /\ phase = First
    /\ candidate = FALSE /\ final = FALSE /\ owned = FALSE

Publish ==
    /\ writer \in {"new", "joined", "uploaded", "committed"}
    /\ writer' = CASE writer = "new" -> "joined"
                   [] writer = "joined" -> "uploaded"
                   [] writer = "uploaded" -> "committed"
                   [] writer = "committed" -> "ack"
    /\ blob' = (blob \/ writer = "joined")
    /\ UNCHANGED <<phase, candidate, final, owned>>

List ==
    /\ phase = "list" /\ candidate' = blob
    /\ phase' = IF First = "list" THEN "epochs" ELSE "check"
    /\ UNCHANGED <<writer, blob, final, owned>>

Epochs ==
    /\ phase = "epochs" /\ phase' = "apply"
    \* Only the detached part has a positive closure record. The two
    \* legacy variants also treat a missing epoch as a closed one.
    /\ final' = (writer = "detached" \/ (writer = "new" /\ Fault = "OwnersFirst")
                 \/ Fault = "StaleEpoch")
    /\ UNCHANGED <<writer, blob, candidate, owned>>

Apply ==
    /\ phase = "apply" /\ phase' = "detached"
    /\ owned' = (writer \in {"committed", "ack"})
    /\ UNCHANGED <<writer, blob, candidate, final>>

Detached ==
    /\ phase = "detached"
    /\ owned' = (owned \/ (writer = "detached" /\ Fault # "CachedDetached"))
    /\ phase' = IF First = "list" THEN "check" ELSE "list"
    /\ UNCHANGED <<writer, blob, candidate, final>>

Check ==
    /\ phase = "check" /\ candidate /\ final /\ ~owned
    /\ phase' = "delete"
    /\ UNCHANGED <<writer, blob, candidate, final, owned>>

Delete ==
    /\ phase = "delete" /\ phase' = "done" /\ blob' = FALSE
    /\ UNCHANGED <<writer, candidate, final, owned>>

Next == Publish \/ List \/ Epochs \/ Apply \/ Detached \/ Check \/ Delete
I1 == writer \in {"ack", "detached"} => blob
=============================================================================
