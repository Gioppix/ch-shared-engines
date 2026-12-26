----------------------------- MODULE MergeGap -------------------------------
EXTENDS Naturals

\* Block 10 is live. Two new allocations have suffixes 1 and 2. Merge
\* candidates are blocks 10 and 12, with a potential gap at block 11.
CONSTANT Fault
Base == 10
First == IF Fault = "FencesFirst" THEN "fences" ELSE "before"
VARIABLES next, fences, live, phase, before, listed, merged

Init ==
    /\ next = 1 /\ fences = {} /\ live = {Base}
    /\ phase = First /\ before = {} /\ listed = {} /\ merged = FALSE

Allocate ==
    /\ next <= 2
    /\ fences' = fences \cup {next} /\ next' = next+1
    /\ UNCHANGED <<live, phase, before, listed, merged>>

Insert(i) ==
    /\ i \in fences
    /\ fences' = fences \ {i} /\ live' = live \cup {Base+i}
    /\ UNCHANGED <<next, phase, before, listed, merged>>

Cancel ==
    /\ 1 \in fences
    /\ fences' = fences \ {1}
    /\ UNCHANGED <<next, live, phase, before, listed, merged>>

Snapshot ==
    /\ phase = "before"
    /\ before' = live
    /\ phase' = IF First = "before" THEN "fences" ELSE "now"
    /\ UNCHANGED <<next, fences, live, listed, merged>>

ListFences ==
    /\ phase = "fences"
    \* A second connection can see the empty list from before allocation.
    /\ listed' = CASE Fault = "OldConnection" -> {}
                   [] Fault = "RawSuffix" -> fences
                   [] OTHER -> {Base+i : i \in fences}
    /\ phase' = IF First = "before" THEN "now" ELSE "before"
    /\ UNCHANGED <<next, fences, live, before, merged>>

Now == IF Fault = "StaleNow" THEN before ELSE live

Select ==
    /\ phase = "now"
    /\ {10, 12} \subseteq Now \cap before
    /\ 11 \notin Now \cup listed
    /\ phase' = "ready"
    /\ UNCHANGED <<next, fences, live, before, listed, merged>>

Merge ==
    /\ phase = "ready" /\ {10,12} \subseteq live
    /\ live' = live \ {10,12} /\ merged' = TRUE /\ phase' = "done"
    /\ UNCHANGED <<next, fences, before, listed>>

Next == Cancel \/ Allocate \/ Snapshot \/ ListFences \/ Select \/ Merge \/ \E i \in fences : Insert(i)
NoMergeWitness == Fault # "MergeProbe" \/ ~merged
I3 == merged => 11 \notin live
=============================================================================
