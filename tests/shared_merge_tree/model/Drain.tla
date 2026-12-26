-------------------------------- MODULE Drain ------------------------------
EXTENDS Naturals

\* One merge removes two inputs. The first is still referenced. A follower
\* and a delta writer independently replay the entry. A local reader may
\* hold the second input after the follower applies the entry.
CONSTANT Fault
Inputs == {1, 2}
VARIABLES entry, retired, replica, delta, pinned, cleaning, blob

Init ==
    /\ entry = Inputs /\ retired = {}
    /\ replica = Inputs /\ delta = Inputs
    /\ pinned = TRUE /\ cleaning = FALSE /\ blob = TRUE

Replay ==
    /\ replica = Inputs /\ entry # {}
    /\ replica' = replica \ entry
    /\ UNCHANGED <<entry, retired, delta, pinned, cleaning, blob>>

Persist ==
    /\ delta = Inputs /\ entry # {}
    /\ delta' = delta \ entry
    /\ UNCHANGED <<entry, retired, replica, pinned, cleaning, blob>>

Release ==
    /\ pinned /\ pinned' = FALSE
    /\ UNCHANGED <<entry, retired, replica, delta, cleaning, blob>>

Rewrite ==
    /\ Fault = "PartialEntry" /\ entry = Inputs
    /\ retired' = {1} /\ entry' = {2}
    /\ UNCHANGED <<replica, delta, pinned, cleaning, blob>>

Plan ==
    /\ entry # {}
    /\ replica = {} \/ Fault = "SkipFollower"
    /\ delta = {} \/ Fault = "SkipDelta"
    /\ ~pinned \/ Fault = "SkipPin"
    /\ cleaning' = TRUE
    /\ UNCHANGED <<entry, retired, replica, delta, pinned, blob>>

Delete ==
    /\ cleaning /\ blob' = FALSE
    /\ UNCHANGED <<entry, retired, replica, delta, pinned, cleaning>>

Finish ==
    /\ ~blob /\ entry # {}
    /\ entry' = {} /\ retired' = {1}
    /\ UNCHANGED <<replica, delta, pinned, cleaning, blob>>

Next == Replay \/ Persist \/ Release \/ Rewrite \/ Plan \/ Delete \/ Finish
I11 == replica \in {Inputs, {}} /\ delta \in {Inputs, {}}
I1 == (pinned \/ 2 \in replica) => blob
I21 == 2 \in delta => blob
=============================================================================
