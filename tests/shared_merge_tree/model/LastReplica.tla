----------------------------- MODULE LastReplica ---------------------------
EXTENDS Naturals, FiniteSets

\* Two original registrations and a single reuse of name A on the
\* same server, by another table UUID. The original sessions expired.
CONSTANT Fault
Names == {"A", "B"}
VARIABLES owner, opened, version, seen, dropped, pending, joined,
          active, inspected, removed, inserted

Present == {n \in Names : owner[n] # 0}

Init ==
    /\ owner = [n \in Names |-> 1] /\ opened \in SUBSET Names
    /\ version = 0
    /\ seen = [n \in Names |-> [id |-> 0, v |-> 0, last |-> FALSE, open |-> FALSE]]
    /\ dropped = FALSE /\ pending = FALSE /\ joined = FALSE
    /\ active = FALSE /\ inspected = FALSE /\ removed = FALSE /\ inserted = FALSE

Inspect(n) ==
    /\ n \in Present
    /\ owner[n] = 1 \/ (Fault = "ForgetOwner" /\ n \notin opened)
    /\ seen' = [seen EXCEPT ![n] =
          [id |-> owner[n], v |-> version, last |-> Present = {n}, open |-> n \in opened]]
    /\ UNCHANGED <<owner, opened, version, dropped, pending, joined, active, inspected, removed, inserted>>

\* An open epoch's path is unique. For a closed one, the stat of the
\* registration distinguishes a replacement after the read. Here the
\* only change to a registration is a new epoch, which changes its stat.
Leave(n) ==
    LET view == seen[n] IN
    /\ ~dropped /\ view.id # 0 /\ n \in Present
    /\ IF view.open
       THEN n \in opened /\ owner[n] = view.id
       ELSE owner[n] = view.id \/ (Fault = "NoStat" /\ n \notin opened)
    /\ IF view.last
       THEN Present = {n} \/ Fault = "SkipChildren"
       ELSE version = view.v \/ Fault = "NoCVersion"
    /\ owner' = [owner EXCEPT ![n] = 0]
    /\ opened' = opened \ {n} /\ version' = version + 1
    /\ dropped' = (view.last /\ Fault # "TwoSteps")
    /\ pending' = (pending \/ (view.last /\ Fault = "TwoSteps"))
    /\ UNCHANGED <<seen, joined, active, inspected, removed, inserted>>

\* A crash after the multi loses the local read. A retry cannot use
\* the missing old registration to claim the right to drop the table.
Forget(n) ==
    /\ seen[n].id # 0 /\ owner[n] # 1
    /\ seen' = [seen EXCEPT ![n].id = 0]
    /\ UNCHANGED <<owner, opened, version, dropped, pending, joined, active, inspected, removed, inserted>>

Join ==
    /\ ~joined /\ ~dropped
    /\ joined' = TRUE /\ active' = TRUE
    /\ owner' = [owner EXCEPT !["A"] = 2] /\ opened' = opened \cup {"A"}
    /\ version' = IF "A" \in Present THEN version ELSE version + 1
    /\ UNCHANGED <<seen, dropped, pending, inspected, removed, inserted>>

Insert ==
    /\ active /\ owner["A"] = 2 /\ "B" \notin Present
    /\ inserted' = TRUE
    /\ UNCHANGED <<owner, opened, version, seen, dropped, pending, joined, active, inspected, removed>>

SessionChange ==
    /\ owner["A"] = 2 /\ "A" \in opened
    /\ active' = ~active
    /\ UNCHANGED <<owner, opened, version, seen, dropped, pending, joined, inspected, removed, inserted>>

Close ==
    /\ owner["A"] = 2 /\ ~active
    /\ opened' = opened \ {"A"}
    /\ UNCHANGED <<owner, version, seen, dropped, pending, joined, active, inspected, removed, inserted>>

\* An administrator removes an inactive replacement with SYSTEM DROP
\* REPLICA. The child active may have reappeared since the read.
Observe ==
    /\ owner["A"] = 2 /\ ~active
    /\ inspected' = TRUE
    /\ UNCHANGED <<owner, opened, version, seen, dropped, pending, joined, active, removed, inserted>>

Remove ==
    /\ inspected /\ owner["A"] = 2
    /\ ~active \/ Fault = "RemoveActive"
    /\ owner' = [owner EXCEPT !["A"] = 0] /\ opened' = opened \ {"A"}
    /\ removed' = TRUE /\ version' = version + 1
    /\ UNCHANGED <<seen, dropped, pending, joined, active, inspected, inserted>>

SecondStep ==
    /\ pending /\ Present = {}
    /\ dropped' = TRUE /\ pending' = FALSE
    /\ UNCHANGED <<owner, opened, version, seen, joined, active, inspected, removed, inserted>>

Next ==
    \/ \E n \in Names : Inspect(n) \/ Leave(n) \/ Forget(n)
    \/ Join \/ Insert \/ SessionChange \/ Close \/ Observe \/ Remove \/ SecondStep

I16 == dropped => (Present = {} /\ opened = {})
NewOwner == joined /\ ~removed => owner["A"] = 2
ActiveWins == removed => ~active
LastLeaves == (Present = {} /\ ~removed) => dropped \/ pending
KeepRow == inserted => ~dropped
=============================================================================
