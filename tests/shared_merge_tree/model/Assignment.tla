----------------------------- MODULE Assignment -----------------------------
EXTENDS Naturals, FiniteSets

\* A part is the set of blocks it covers. Each rival target doubles as a
\* unique job id. The selector has its own id and can choose either target.
CONSTANT Fault
Inputs(j) == {{i} : i \in j}
Jobs == {{1,2}, {2,3}}
VARIABLES live, issued, active, phase, before, listed, version, contents, now, ours
Worker == <<live, issued, active>>
Selector == <<phase, before, listed, version, contents, now, ours>>

Init ==
    /\ live = Inputs({1,2,3}) /\ issued = {} /\ active = {}
    /\ phase = "before" /\ before = {} /\ listed = {} /\ version = 0
    /\ contents = {} /\ now = {} /\ ours = {}

\* Every rival takes block 2. Assignment increments the parent version.
\* A cancellation or a commit only removes the job.
Start(j) ==
    /\ active = {} /\ j \notin issued /\ Inputs(j) \subseteq live
    /\ active' = {j} /\ issued' = issued \cup {j}
    /\ UNCHANGED <<live, Selector>>

Finish(j) ==
    /\ j \in active /\ active' = {}
    /\ live' \in {live, (live \ Inputs(j)) \cup {j}}
    /\ UNCHANGED <<issued, Selector>>

Before ==
    /\ phase = "before" /\ before' = live /\ phase' = "list"
    /\ UNCHANGED <<Worker, listed, version, contents, now, ours>>

FirstRead == IF Fault = "LateContent" THEN "now" ELSE "read"

ListJobs ==
    /\ phase = "list" /\ listed' = active
    /\ version' = Cardinality(issued)
    /\ phase' = IF Fault = "SplitList" THEN "version" ELSE FirstRead
    /\ UNCHANGED <<Worker, before, contents, now, ours>>

ReadVersion ==
    /\ phase = "version" /\ version' = Cardinality(issued) /\ phase' = FirstRead
    /\ UNCHANGED <<Worker, before, listed, contents, now, ours>>

ReadJobs ==
    /\ phase = "read" /\ contents' = listed \cap active
    /\ phase' = IF FirstRead = "read" THEN "now" ELSE "choose"
    /\ UNCHANGED <<Worker, before, listed, version, now, ours>>

After ==
    /\ phase = "now" /\ now' = IF Fault = "StaleHead" THEN before ELSE live
    /\ phase' = IF FirstRead = "now" THEN "read" ELSE "choose"
    /\ UNCHANGED <<Worker, before, listed, version, contents, ours>>

\* Only the domain of the reservation map matters for these singletons.
Choose(j) ==
    /\ phase = "choose" /\ Inputs(j) \subseteq (before \cap now)
    /\ (Fault = "IgnoreMap" \/ j \cap (UNION contents) = {})
    /\ (Fault = "SkipVersion" \/ version = Cardinality(issued))
    /\ ours' = j /\ phase' = "done"
    /\ UNCHANGED <<Worker, before, listed, version, contents, now>>

Next ==
    /\ phase # "done"
    /\ Before \/ ListJobs \/ ReadVersion \/ ReadJobs \/ After
       \/ \E j \in Jobs : Start(j) \/ Finish(j) \/ Choose(j)

View == IF Fault = "Targets" THEN now \cup contents ELSE now
NoCrossing == \A p,q \in View : p \cap q = {} \/ p \subseteq q \/ q \subseteq p
NoConflict == ours \cap (UNION active) = {}
InputsLive == Inputs(ours) \subseteq live

NoOvertakeWitness == Fault # "OvertakeProbe" \/ (now \cap Jobs) \ contents = {} \/ contents = {}
NoCancelWitness == Fault # "CancelProbe" \/ listed = {} \/ ours = {}
NoCommitWitness == Fault # "CommitProbe" \/ contents # {} \/ listed \cap now = {}
=============================================================================
