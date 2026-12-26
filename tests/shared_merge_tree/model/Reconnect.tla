----------------------------- MODULE Reconnect ------------------------------
EXTENDS Naturals

\* Session 1 owns the marker. Session 2 has sent a replacement using
\* the first child version. Session 3 is the current reconnect attempt.
\* A different server can take the name after the active child expires.
CONSTANT Fault
VARIABLES epoch, owner, version, delayed, phase, seen, lost, gap, chosen, merged, retried
Selection == <<gap, chosen, merged>>
Client == <<phase, seen, lost, Selection, retried>>

Init ==
    /\ epoch = 1 /\ owner = 1 /\ version = 1 /\ delayed = TRUE
    /\ phase = "stale" /\ seen = 0 /\ lost = FALSE /\ retried = FALSE
    /\ gap = "open" /\ chosen = FALSE /\ merged = FALSE

\* The new connection still lags the prefix already applied locally.
\* A sync followed by a stat read catches up, but grants no ownership.
Read ==
    /\ phase \in {"stale", "read"} /\ epoch = 1
    /\ seen' = version /\ phase' = "sent" /\ retried' = (phase = "read")
    /\ UNCHANGED <<epoch, owner, version, delayed, lost, Selection>>

\* Model the child changes of a single multi. With no existing marker
\* it creates one child. Otherwise it removes and creates the child.
Replace(s) ==
    /\ owner' = s /\ version' = version + (IF owner = 0 THEN 1 ELSE 2)

Install ==
    /\ phase = "sent"
    /\ IF (epoch # 1 /\ Fault # "NoEpoch") \/ version # seen
       THEN /\ phase' = "read" /\ UNCHANGED <<owner, version>>
       ELSE /\ phase' = "ready"
            /\ IF Fault = "SyncOnly" \/ (Fault = "Exists" /\ owner # 0)
               THEN UNCHANGED <<owner, version>>
               ELSE Replace(3)
    /\ UNCHANGED <<epoch, delayed, seen, lost, Selection, retried>>

Late ==
    /\ delayed /\ delayed' = FALSE
    /\ IF (epoch = 1 \/ Fault = "NoEpoch") /\ (version = 1 \/ Fault = "NoVersion") /\ owner # 0
       THEN Replace(2)
       ELSE UNCHANGED <<owner, version>>
    /\ UNCHANGED <<epoch, Client>>

\* A superseded loop must not refresh its version and take the marker
\* back. Collapse its fresh read and immediate replacement in this fault.
OldLoop ==
    /\ Fault = "OldLoop" /\ phase = "ready" /\ ~delayed
    /\ epoch = 1 /\ seen = 1 /\ owner = 3
    /\ Replace(2)
    /\ UNCHANGED <<epoch, delayed, Client>>

Expire ==
    /\ owner \in {1,2}
    /\ owner' = 0 /\ version' = version + 1
    /\ UNCHANGED <<epoch, delayed, Client>>

\* The same path is recreated with the initial child version but a
\* different creation id. An old request must leave it untouched.
Takeover ==
    /\ owner = 0 /\ epoch = 1
    /\ epoch' = 2 /\ owner' = 4 /\ version' = 1
    /\ UNCHANGED <<delayed, Client>>

\* The applied prefix includes 10 and 12. The stale follower has not
\* even seen the allocation of 11. Keeper has lost no writes here.
Compare ==
    /\ phase = "ready" \/ Fault = "CompareEarly"
    /\ lost' = (phase = "stale")
    /\ UNCHANGED <<epoch, owner, version, delayed, phase, seen, Selection, retried>>

ResolveGap ==
    /\ gap = "open" /\ gap' \in {"cancelled", "inserted"}
    /\ UNCHANGED <<epoch, owner, version, delayed, phase, seen, lost, chosen, merged, retried>>

Choose ==
    /\ phase = "ready" \/ Fault = "SelectEarly"
    /\ phase = "stale" \/ gap = "cancelled"
    /\ chosen' = TRUE
    /\ UNCHANGED <<epoch, owner, version, delayed, phase, seen, lost, gap, merged, retried>>

Commit ==
    /\ phase = "ready" /\ epoch = 1 /\ chosen
    /\ merged' = TRUE
    /\ UNCHANGED <<epoch, owner, version, delayed, phase, seen, lost, gap, chosen, retried>>

Next == Read \/ Install \/ Late \/ OldLoop \/ Expire \/ Takeover \/ Compare \/ ResolveGap \/ Choose \/ Commit
P0 == epoch = 2 => owner = 4
Owns == phase = "ready" => owner = 3
NoTakeover == phase = "ready" => epoch = 1
I30 == ~lost
I3 == merged => gap # "inserted"
NoRetryWitness == Fault # "RetryProbe" \/ ~(retried /\ phase = "ready" /\ merged)
NoLateWitness == Fault # "LateProbe" \/ ~(phase = "ready" /\ ~delayed /\ version = 3 /\ seen = 1)
=============================================================================
