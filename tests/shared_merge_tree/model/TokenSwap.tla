---------------------------- MODULE TokenSwap -------------------------------
EXTENDS Naturals, FiniteSets

\* Block 1 was dropped and its token is void. Two writers retry with the
\* same token and distinct block numbers. No new drop or expiry occurs.
\* A nonzero birth stands for a unique Keeper creation transaction id.
CONSTANT Fault
Writers == {2, 3}
VARIABLES owner, birth, rows, phase, seen, conflict, cleaned

Init ==
    /\ owner = 1 /\ birth = 1 /\ rows = {}
    /\ phase = [i \in Writers |-> "lookup"]
    /\ seen = [i \in Writers |-> 0]
    /\ conflict = {} /\ cleaned = FALSE

\* A single fresh view determines whether to insert or return a duplicate.
Lookup(i) ==
    /\ phase[i] = "lookup"
    /\ seen' = [seen EXCEPT ![i] = birth]
    /\ phase' = [phase EXCEPT ![i] = IF owner \in Writers THEN "done" ELSE "ready"]
    /\ UNCHANGED <<owner, birth, rows, conflict, cleaned>>

\* An absent token requires create, a void token requires remove and
\* create in one multi. A new node has data version zero like the old one.
CanPublish(i) ==
    IF seen[i] = 0 THEN owner = 0 \/ Fault = "Overwrite"
    ELSE owner # 0 /\ (birth = seen[i] \/ Fault = "VersionOnly")

Publish(i) ==
    /\ phase[i] = "ready"
    /\ IF CanPublish(i)
       THEN /\ owner' = i /\ rows' = rows \cup {i}
            /\ birth' = IF Fault = "Set" /\ owner # 0 THEN birth ELSE i
            /\ phase' = [phase EXCEPT ![i] = "done"]
            /\ UNCHANGED conflict
       ELSE /\ phase' = [phase EXCEPT ![i] = IF Fault = "AssumeDuplicate" THEN "done" ELSE "lookup"]
            /\ conflict' = conflict \cup {i}
            /\ UNCHANGED <<owner, birth, rows>>
    /\ UNCHANGED <<seen, cleaned>>

CleanVoid ==
    /\ owner = 1
    /\ owner' = 0 /\ birth' = 0 /\ cleaned' = TRUE
    /\ UNCHANGED <<phase, seen, rows, conflict>>

Next == CleanVoid \/ \E i \in Writers : Lookup(i) \/ Publish(i)

I14 == /\ Cardinality(rows) <= 1
       /\ (\E i \in Writers : phase[i] = "done") => rows # {}
       /\ rows = IF owner \in Writers THEN {owner} ELSE {}

BothDone == \A i \in Writers : phase[i] = "done"
NoSwapWitness == Fault # "SwapProbe" \/ ~(BothDone /\ conflict # {} /\ ~cleaned)
NoCleanWitness == Fault # "CleanProbe" \/ ~(BothDone /\ conflict = Writers /\ cleaned)
=============================================================================
