------------------------------- MODULE Move --------------------------------
EXTENDS Naturals

\* One move already committed in Keeper. Both durable prefixes end just
\* before it. Each recovery restores one table. A bit represents inclusion
\* of the move in an object or in a recovered prefix, 2 means undecided.
CONSTANT Fault
Tables == {"source", "destination"}
Empty == [t \in Tables |-> 2]
VARIABLES op, permitted, ack, deltas, closed, listed, cut, restored

Init ==
    /\ op = 0 /\ permitted = FALSE /\ ack = FALSE /\ deltas = {}
    /\ closed = FALSE /\ listed = Empty /\ cut = 2 /\ restored = Empty

WriteOp ==
    /\ op = 0 /\ op' = 1
    /\ UNCHANGED <<permitted, ack, deltas, closed, listed, cut, restored>>

Look ==
    /\ op = 1 /\ ~closed
    /\ permitted' = TRUE
    /\ UNCHANGED <<op, ack, deltas, closed, listed, cut, restored>>

Return ==
    /\ permitted /\ ack' = TRUE
    /\ UNCHANGED <<op, permitted, deltas, closed, listed, cut, restored>>

Delta(t) ==
    /\ permitted \/ Fault = "EarlyDelta"
    /\ deltas' = deltas \cup {t}
    /\ UNCHANGED <<op, permitted, ack, closed, listed, cut, restored>>

\* Crashes discard only volatile observations. A repeated operation on
\* durable state is idempotent, including after a lost response.
StopWriter ==
    /\ permitted' = FALSE
    /\ UNCHANGED <<op, ack, deltas, closed, listed, cut, restored>>

Seal ==
    /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<op, permitted, ack, deltas, listed, cut, restored>>

ListOps(t) ==
    /\ closed \/ Fault = "ListBeforeClose"
    /\ listed' = [listed EXCEPT ![t] = op]
    /\ UNCHANGED <<op, permitted, ack, deltas, closed, cut, restored>>

StopRecovery(t) ==
    /\ listed' = [listed EXCEPT ![t] = 2]
    /\ UNCHANGED <<op, permitted, ack, deltas, closed, cut, restored>>

Decide(t) ==
    /\ closed /\ listed[t] # 2 /\ cut = 2
    /\ cut' = listed[t]
    /\ UNCHANGED <<op, permitted, ack, deltas, closed, listed, restored>>

Recover(t) ==
    /\ cut # 2 /\ restored[t] = 2
    /\ LET decision == IF Fault = "LocalList" /\ listed[t] # 2 THEN listed[t] ELSE cut
       IN restored' = [restored EXCEPT ![t] = IF t \in deltas THEN 1 ELSE decision]
    /\ UNCHANGED <<op, permitted, ack, deltas, closed, listed, cut>>

Next ==
    \/ WriteOp \/ Look \/ Return \/ StopWriter \/ Seal
    \/ \E t \in Tables : Delta(t) \/ ListOps(t) \/ StopRecovery(t) \/ Decide(t) \/ Recover(t)

I28 == /\ \A t \in Tables : ack => restored[t] # 0
       /\ {restored[t] : t \in Tables} # {0, 1}
=============================================================================
