----------------------------- MODULE MoveOrder -----------------------------
EXTENDS Naturals

\* Keeper serializes each move in one multi. Number moves by that order,
\* independent of which order the writers try to make them durable.
CONSTANT Fault
Moves == 1..3
Tables == {"A", "B", "C"}
VARIABLES back, ops, permitted, durable, closed, cut, decided
vars == <<back, ops, permitted, durable, closed, cut, decided>>

Pair(i) ==
    CASE i = 1 -> {"A", "B"}
      [] i = 2 -> IF back THEN {"B", "A"} ELSE {"B", "C"}
      [] i = 3 -> {"C", "A"}
Prior(t, i) == {j \in Moves : j < i /\ t \in Pair(j)}

Init ==
    /\ back \in BOOLEAN
    /\ ops = {} /\ permitted = {}
    /\ durable = [t \in Tables |-> {}]
    /\ closed = FALSE /\ cut = {} /\ decided = FALSE

\* A writer may have to help a preceding move on either side first.
Ready(t, i) ==
    IF Fault = "ReverseOrder" /\ back /\ t = "B" /\ i = 1
    THEN 2 \in durable[t]
    ELSE Prior(t,i) \subseteq durable[t]

Write(i) ==
    /\ i \notin ops
    /\ Fault = "NoPrior" \/ (\A t \in Pair(i) : Ready(t,i))
    /\ ops' = ops \cup {i}
    /\ UNCHANGED <<back, permitted, durable, closed, cut, decided>>

Look(i) ==
    /\ ~closed /\ i \in ops \ permitted
    /\ permitted' = permitted \cup {i}
    /\ UNCHANGED <<back, ops, durable, closed, cut, decided>>

Advance(t, i) ==
    /\ i \in permitted \ durable[t]
    /\ t \in Pair(i) /\ Prior(t,i) \subseteq durable[t]
    /\ durable' = [durable EXCEPT ![t] = @ \cup {i}]
    /\ UNCHANGED <<back, ops, permitted, closed, cut, decided>>

Seal ==
    /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<back, ops, permitted, durable, cut, decided>>

ListOps ==
    /\ closed /\ ~decided /\ cut' = ops /\ decided' = TRUE
    /\ UNCHANGED <<back, ops, permitted, durable, closed>>

Persist ==
    \E i \in Moves : Write(i) \/ Look(i) \/ (\E t \in Pair(i) : Advance(t,i))
Next == Persist \/ Seal \/ ListOps
Spec == Init /\ [][Next]_vars /\ WF_vars(Persist)

\* A table cannot apply a later move across a gap in its own log.
Restored(t) == durable[t] \cup {i \in cut : t \in Pair(i) /\ Prior(t,i) \subseteq cut}
I28 == decided => /\ permitted \subseteq cut
                  /\ \A i \in cut : \A t \in Pair(i) : i \in Restored(t)
Progress == <>(closed \/ (\A i \in Moves : \A t \in Pair(i) : i \in durable[t]))
=============================================================================
