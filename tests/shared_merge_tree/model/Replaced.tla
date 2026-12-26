----------------------------- MODULE Replaced ------------------------------
EXTENDS Naturals

\* A observes the permanent fence in object storage. B has not
\* received a watch yet. Its own commit may already be in flight.
CONSTANT Fault
VARIABLES closed, observed, marker, sent, committed, unsafe, dropped

Init ==
    /\ closed = FALSE /\ observed = FALSE /\ marker = FALSE
    /\ sent = FALSE /\ committed = FALSE /\ unsafe = FALSE /\ dropped = FALSE

Close ==
    /\ closed' = TRUE
    /\ UNCHANGED <<observed, marker, sent, committed, unsafe, dropped>>

Observe ==
    /\ closed /\ observed' = TRUE
    /\ UNCHANGED <<closed, marker, sent, committed, unsafe, dropped>>

Report ==
    /\ observed /\ ~dropped /\ marker' = TRUE
    /\ UNCHANGED <<closed, observed, sent, committed, unsafe, dropped>>

Send ==
    /\ ~dropped /\ ~committed /\ ~sent
    /\ ~marker \/ Fault = "OnlyObserver"
    /\ sent' = TRUE
    /\ UNCHANGED <<closed, observed, marker, committed, unsafe, dropped>>

Commit ==
    /\ sent /\ ~dropped
    /\ ~marker \/ Fault \in {"OnlyObserver", "BeforeSend"}
    /\ committed' = TRUE /\ sent' = FALSE /\ unsafe' = marker
    /\ UNCHANGED <<closed, observed, marker, dropped>>

Drop ==
    /\ dropped' = TRUE
    /\ UNCHANGED <<closed, observed, marker, sent, committed, unsafe>>

Next == Close \/ Observe \/ Report \/ Send \/ Commit \/ Drop
I34 == ~unsafe
=============================================================================
