----------------------------- MODULE Abandon -------------------------------
EXTENDS Naturals

\* Two records in the same unpublished attempt. One builder has
\* already checked the source and may send a delayed multi. Another
\* worker learns that a competing recovery or drop won the decision.
CONSTANT Fault
Records == {1, 2}
VARIABLES marker, records, refs, pending, ended, blob, unguarded
vars == <<marker, records, refs, pending, ended, blob, unguarded>>

Init ==
    /\ marker = "recovering" /\ records = {} /\ refs = {}
    /\ pending = Records /\ ended = FALSE /\ blob = TRUE /\ unguarded = FALSE

Build(i) ==
    /\ i \in pending
    /\ marker = "recovering" \/ Fault = "NoReservation"
    /\ pending' = pending \ {i}
    /\ records' = records \cup {i} /\ refs' = refs \cup {i}
    /\ UNCHANGED <<marker, ended, blob, unguarded>>

Lose ==
    /\ ~ended /\ ended' = TRUE
    /\ UNCHANGED <<marker, records, refs, pending, blob, unguarded>>

GiveUp ==
    /\ ended /\ marker = "recovering"
    /\ marker' = IF Fault = "RemoveOnly" THEN "free" ELSE "abandoning"
    /\ UNCHANGED <<records, refs, pending, ended, blob, unguarded>>

\* The losing root cannot collect data. Its sole permission is to
\* undo the reference of a prepared record with that exact record.
Undo(i) ==
    /\ i \in records /\ ended
    /\ marker = "abandoning" \/ Fault = "NoGuard"
    /\ Fault # "NoException"
    /\ records' = records \ {i}
    /\ refs' = IF Fault = "LeakRef" THEN refs ELSE refs \ {i}
    /\ blob' = (blob /\ Fault # "DeleteBlob")
    /\ unguarded' = (unguarded \/ marker # "abandoning")
    /\ UNCHANGED <<marker, pending, ended>>

Finish ==
    /\ marker = "abandoning" /\ records = {}
    /\ marker' = "free"
    /\ UNCHANGED <<records, refs, pending, ended, blob, unguarded>>

\* After any pause, a repeated restore or create can finish a rollback.
Rollback == GiveUp \/ Finish \/ (\E i \in Records : Undo(i))
Next == Lose \/ Rollback \/ (\E i \in Records : Build(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Rollback)
I10 == refs = records
I31 == blob /\ ~unguarded
Reusable == ended ~> [] (marker = "free" /\ records = {} /\ refs = {})
=============================================================================
