----------------------------- MODULE Ownership ------------------------------
EXTENDS Naturals

\* Two tables and one immutable physical object. The first table owns the
\* object. Creation of a clone in the second table is already planned.
\* The writing epoch has closed. Its objects may be swept independently.
CONSTANT Fault
VARIABLES owner, clone, ref, table, reader, proof, blob, scan, earlyEmpty

vars == <<owner, clone, ref, table, reader, proof, blob, scan, earlyEmpty>>
Init ==
    /\ owner = "live"
    /\ clone = "planned"
    /\ ref = FALSE
    /\ table \in {"source", "destination"}
    /\ reader = "absent"
    /\ proof = FALSE
    /\ blob = TRUE
    /\ scan = "start"
    /\ earlyEmpty = "none"

\* The reader observes one of the tables. Before it applies a removal its
\* low position protects the object. Afterwards the position includes the
\* removal in `in_use` until the final local reference is released.
record == IF table = "source" THEN owner ELSE clone
Waiting(t) == table = t /\ reader \in {"registered", "reading"}
InUse(t) == table = t /\ reader = "holding"
Drained(t) == ~Waiting(t) /\ (~InUse(t) \/ Fault = "IgnoreUse")

Register ==
    /\ reader = "absent"
    /\ reader' = "registered"
    /\ UNCHANGED <<owner, clone, ref, table, proof, blob, scan, earlyEmpty>>

ReadSnapshot ==
    /\ record = "live"
    /\ IF reader = "absent" /\ Fault = "LateRegister"
       THEN reader' = "unregistered"
       ELSE /\ reader = "registered"
            /\ reader' = "reading"
    /\ UNCHANGED <<owner, clone, ref, table, proof, blob, scan, earlyEmpty>>

InstallLate ==
    /\ reader = "unregistered"
    /\ reader' = "reading"
    /\ UNCHANGED <<owner, clone, ref, table, proof, blob, scan, earlyEmpty>>

ApplyRemoval ==
    /\ record # "live"
    /\ reader = "reading"
    /\ reader' = "holding"
    /\ UNCHANGED <<owner, clone, ref, table, proof, blob, scan, earlyEmpty>>

Release ==
    /\ reader \in {"registered", "reading", "holding"}
    /\ reader' = "done"
    /\ UNCHANGED <<owner, clone, ref, table, proof, blob, scan, earlyEmpty>>

\* The cross-table multi checks the exact source and creates the global
\* reference with the destination part. Source retirement leaves its uid,
\* in the removal log until collection. Table drops are checked separately.
Clone ==
    /\ clone = "planned"
    /\ owner = "live" \/ Fault = "UncheckedSource"
    /\ clone' = "live"
    /\ ref' = TRUE
    /\ UNCHANGED <<owner, table, reader, proof, blob, scan, earlyEmpty>>

DropSource ==
    /\ owner = "live"
    /\ owner' = "log"
    /\ UNCHANGED <<clone, ref, table, reader, proof, blob, scan, earlyEmpty>>

DropClone ==
    /\ clone = "live"
    /\ clone' = "log"
    /\ UNCHANGED <<owner, ref, table, reader, proof, blob, scan, earlyEmpty>>

CollectClone ==
    /\ clone = "log"
    /\ Drained("destination") \/ Fault = "EarlyUnref"
    /\ clone' = "gone"
    /\ ref' = FALSE
    /\ UNCHANGED <<owner, table, reader, proof, blob, scan, earlyEmpty>>

MoveToRetired ==
    /\ owner = "log"
    /\ Drained("source")
    /\ ref
    /\ owner' = "retired"
    /\ UNCHANGED <<clone, ref, table, reader, proof, blob, scan, earlyEmpty>>

ReadRefsEarly ==
    /\ Fault = "EarlyRefs" /\ owner = "live" /\ ~ref
    /\ earlyEmpty' = "refs"
    /\ UNCHANGED <<owner, clone, ref, table, reader, proof, blob, scan>>

ReadPositionsEarly ==
    /\ Fault = "EarlyPositions" /\ owner = "live" /\ reader = "absent"
    /\ earlyEmpty' = "positions"
    /\ UNCHANGED <<owner, clone, ref, table, reader, proof, blob, scan>>

\* Separate the decision to collect from the irreversible operation.
ProveUnreachable ==
    /\ owner \in {"log", "retired"}
    /\ Drained("source") \/ earlyEmpty = "positions"
    /\ ~ref \/ earlyEmpty = "refs"
    /\ proof' = TRUE
    /\ UNCHANGED <<owner, clone, ref, table, reader, blob, scan, earlyEmpty>>

CollectOwner ==
    /\ proof
    /\ owner' = "gone"
    /\ blob' = FALSE
    /\ UNCHANGED <<clone, ref, table, reader, proof, scan, earlyEmpty>>

\* Follow only scans that have not yet seen the uid. Finding it ends the
\* scan without deleting anything. Records can move between any two steps.
Scan ==
    /\ CASE scan = "start" ->
                /\ owner # "live"
                /\ scan' = IF Fault = "ReverseScan" THEN "retired" ELSE "log"
         [] scan = "log" ->
                /\ owner # "log"
                /\ scan' = IF Fault = "ReverseScan" THEN "delete" ELSE "retired"
         [] scan = "retired" ->
                /\ owner # "retired"
                /\ scan' = IF Fault = "ReverseScan" THEN "log" ELSE "delete"
         [] OTHER -> FALSE
    /\ UNCHANGED <<owner, clone, ref, table, reader, proof, blob, earlyEmpty>>

Sweep ==
    /\ scan = "delete"
    /\ blob' = FALSE
    /\ UNCHANGED <<owner, clone, ref, table, reader, proof, scan, earlyEmpty>>

Next ==
    \/ Register \/ ReadSnapshot \/ InstallLate \/ ApplyRemoval \/ Release
    \/ Clone \/ DropSource \/ DropClone \/ CollectClone \/ MoveToRetired
    \/ ReadRefsEarly \/ ReadPositionsEarly \/ ProveUnreachable \/ CollectOwner \/ Scan \/ Sweep

NeedsBlob == owner = "live" \/ clone = "live" \/ reader \in {"reading", "holding"}
I1 == (NeedsBlob \/ owner = "retired") => blob
I9 == proof => (~NeedsBlob /\ ~ref)
I10 == ref = (clone \in {"live", "log"})
=============================================================================
