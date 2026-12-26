--------------------------- MODULE CreateFollow ---------------------------
EXTENDS Naturals

\* A single Keeper path with a handover A to B to C. A later cleanup
\* can remove an index entry. Its permanent end always remains readable.
CONSTANT Fault
VARIABLES last, index, seen, decision, dropped, createdOverLive

Init ==
    /\ last = 1 /\ index = {1} /\ seen = {} /\ decision = "idle"
    /\ dropped = FALSE /\ createdOverLive = FALSE

Index ==
    /\ ~dropped /\ last < 3 /\ index' = index \cup {last + 1}
    /\ UNCHANGED <<last, seen, decision, dropped, createdOverLive>>

Recover ==
    /\ ~dropped /\ last + 1 \in index /\ last' = last + 1
    /\ UNCHANGED <<index, seen, decision, dropped, createdOverLive>>

Drop ==
    /\ ~dropped /\ dropped' = TRUE
    /\ UNCHANGED <<last, index, seen, decision, createdOverLive>>

Release(i) ==
    /\ i \in index /\ (i < last \/ dropped)
    /\ index' = index \ {i}
    /\ UNCHANGED <<last, seen, decision, dropped, createdOverLive>>

List ==
    /\ decision = "idle" /\ decision' = "search" /\ seen' = index
    /\ UNCHANGED <<last, index, dropped, createdOverLive>>

\* Each member of seen is checked independently. A higher index
\* whose predecessor has not chosen it is not itself a real table.
Read(i) ==
    /\ decision = "search" /\ i \in seen
    /\ IF i = last /\ ~dropped
       THEN /\ decision' = "reject" /\ UNCHANGED seen
       ELSE /\ decision' = decision
            /\ seen' = IF i < last /\ Fault # "ListOnly"
                       THEN (seen \ {i}) \cup {i+1} ELSE seen \ {i}
    /\ UNCHANGED <<last, index, dropped, createdOverLive>>

Create ==
    /\ decision = "search" /\ seen = {}
    /\ decision' = "create" /\ createdOverLive' = ~dropped
    /\ UNCHANGED <<last, index, seen, dropped>>

Next == Index \/ Recover \/ Drop \/ List \/ Create
        \/ (\E i \in index : Release(i)) \/ (\E i \in seen : Read(i))
I26 == ~createdOverLive
=============================================================================
