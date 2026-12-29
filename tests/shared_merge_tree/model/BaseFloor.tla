----------------------------- MODULE BaseFloor -----------------------------
EXTENDS Naturals

\* The first state, deltas and bases of one generation in the object storage.
\* The delta at f holds the entry f + 1. A base at p replaces everything
\* before it. Several servers write bases, also at one position, and each of
\* them writes its segments first. Several servers delete what is replaced.
\* A deletion was decided with one listing and can arrive much later.
CONSTANT Fault
Writers == {1, 2, 3}     \* The smaller id wins at one position.
MaxEnd == 2
VARIABLES end, objects, place, stage, doomed, seen
vars == <<end, objects, place, stage, doomed, seen>>

Object(kind, p, w) == [kind |-> kind, p |-> p, w |-> w]
First == Object("first", 0, 0)
None == Object("none", 0, 0)

Init ==
    /\ end = 0 /\ objects = {First}
    /\ place = [w \in Writers |-> 0] /\ stage = [w \in Writers |-> "idle"]
    /\ doomed = {} /\ seen = None

\* Of two bases at one position all readers take the same one.
Beginning(s) ==
    LET bases == {o \in s : o.kind = "base"} IN
    IF bases = {} THEN First
    ELSE CHOOSE o \in bases : \A q \in bases : q.p < o.p \/ (q.p = o.p /\ o.w <= q.w)

Append ==
    /\ end < MaxEnd /\ end' = end + 1
    /\ objects' = objects \cup {Object("delta", end, 0)}
    /\ UNCHANGED <<place, stage, doomed, seen>>

Begin(w) ==
    /\ stage[w] = "idle" /\ end > 0
    /\ \E p \in 1..end : place' = [place EXCEPT ![w] = p]
    /\ stage' = [stage EXCEPT ![w] = IF Fault = "BaseFirst" THEN "base" ELSE "segment"]
    /\ UNCHANGED <<end, objects, doomed, seen>>

WriteSegment(w) ==
    /\ stage[w] = "segment"
    /\ objects' = objects \cup {Object("segment", place[w], w)}
    /\ stage' = [stage EXCEPT ![w] = IF Fault = "BaseFirst" THEN "done" ELSE "base"]
    /\ UNCHANGED <<end, place, doomed, seen>>

WriteBase(w) ==
    /\ stage[w] = "base"
    /\ objects' = objects \cup {Object("base", place[w], w)}
    /\ stage' = [stage EXCEPT ![w] = IF Fault = "BaseFirst" THEN "segment" ELSE "done"]
    /\ UNCHANGED <<end, place, doomed, seen>>

\* The one who deletes takes only what it has listed.
Decide ==
    LET b == Beginning(objects)
        others == {o \in objects : o.p = b.p /\ o.w # b.w}
    IN /\ b # First \/ Fault = "NoBase"
       /\ doomed' = doomed
            \cup {o \in objects : o.p < IF Fault = "NoBase" THEN end ELSE b.p}
            \cup (IF Fault = "SamePosition" THEN {o \in others : o.kind \in {"base", "segment"}} ELSE {})
            \cup (IF Fault = "SameBases" THEN {o \in others : o.kind = "base"} ELSE {})
            \cup (IF Fault = "DeltaAtBase" THEN {o \in others : o.kind = "delta"} ELSE {})
       /\ UNCHANGED <<end, objects, place, stage, seen>>

Delete ==
    \E o \in doomed :
        /\ objects' = objects \ {o} /\ doomed' = doomed \ {o}
        /\ UNCHANGED <<end, place, stage, seen>>

\* A reader lists, and reads the state later.
List == seen' = Beginning(objects) /\ UNCHANGED <<end, objects, place, stage, doomed>>

Next == Append \/ Decide \/ Delete \/ List \/ \E w \in Writers : Begin(w) \/ WriteSegment(w) \/ WriteBase(w)

\* The table can be recovered at each moment.
Recoverable ==
    LET b == Beginning(objects) IN
    /\ b \in objects
    /\ b # First => Object("segment", b.p, b.w) \in objects
    /\ \A f \in b.p..(end - 1) : Object("delta", f, 0) \in objects

\* A state that a reader has chosen disappears only if there is a newer one.
\* So a missing state at the newest position is always damage.
Stable == seen # None /\ seen \notin objects => Beginning(objects).p > seen.p

NoTwoWitness ==
    \/ Fault # "TwoProbe"
    \/ ~\E v, w \in Writers : v < w /\ {Object("base", 2, v), Object("base", 2, w)} \subseteq objects /\ First \notin objects
=============================================================================
