----------------------------- MODULE DeltaWrite ----------------------------
EXTENDS Naturals, FiniteSets

\* A writer sent delta-1-0 but the response is missing and Keeper was
\* restored. A fresh session saw no delta yet and has a different id B
\* at 1. The conditional PUT for A may still reach storage.
CONSTANT Fault
VARIABLES sent, stored, confirmed, stopped

Init ==
    /\ sent = {"A", "B"} /\ stored = {}
    /\ confirmed = FALSE /\ stopped = FALSE

Put(id) ==
    /\ id \in sent
    /\ sent' = sent \ {id}
    /\ stored' = IF stored = {} \/ Fault = "SeparateKeys" THEN stored \cup {id} ELSE stored
    /\ UNCHANGED <<confirmed, stopped>>

\* On conflict or a lost response, compare the entry identities
\* before advancing the recovery position of the new Keeper.
Confirm ==
    /\ "B" \notin sent /\ ~confirmed /\ ~stopped
    /\ confirmed' = ("B" \in stored \/ Fault = "PositionOnly")
    /\ stopped' = ~confirmed'
    /\ UNCHANGED <<sent, stored>>

Next == Confirm \/ (\E id \in sent : Put(id))
I33 == Cardinality(stored) <= 1 /\ (confirmed => stored = {"B"})
=============================================================================
