------------------------------- MODULE Discard -----------------------------
EXTENDS Naturals

\* Resolution proved the first attempt absent. Its immutable object is
\* still present. The writer may transmit a new commit or a delete.
CONSTANT Fault
VARIABLES discarded, sent, committed, delete, blob, stopped

Init ==
    /\ discarded = FALSE /\ sent = FALSE /\ committed = FALSE
    /\ delete = "none" /\ blob = TRUE /\ stopped = FALSE

DiscardUid ==
    /\ ~stopped /\ ~sent
    /\ discarded' = TRUE
    /\ UNCHANGED <<sent, committed, delete, blob, stopped>>

IssueDelete ==
    /\ ~stopped /\ delete = "none" /\ discarded
    /\ delete' = "pending"
    /\ UNCHANGED <<discarded, sent, committed, blob, stopped>>

Retry ==
    /\ ~stopped /\ ~sent
    /\ ~discarded \/ (Fault = "Both" /\ delete = "pending")
    /\ sent' = TRUE
    /\ UNCHANGED <<discarded, committed, delete, blob, stopped>>

Commit ==
    /\ sent /\ ~committed
    /\ committed' = TRUE
    /\ UNCHANGED <<discarded, sent, delete, blob, stopped>>

Land ==
    /\ delete = "pending"
    /\ delete' = IF committed THEN "late" ELSE "done"
    /\ blob' = FALSE
    /\ UNCHANGED <<discarded, sent, committed, stopped>>

Stop ==
    /\ stopped' = TRUE
    /\ UNCHANGED <<discarded, sent, committed, delete, blob>>

Next == DiscardUid \/ IssueDelete \/ Retry \/ Commit \/ Land \/ Stop
I5 == ~(discarded /\ sent)
I1 == committed => blob
NoLateDelete == delete # "late"
=============================================================================
