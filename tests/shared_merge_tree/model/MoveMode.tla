----------------------------- MODULE MoveMode ------------------------------
EXTENDS Naturals

\* Source can stop recovery and publish a new base or perform the last
\* drop. Its destination stays on. One move races the stopping multi.
CONSTANT Fault
VARIABLES mode, moved, settled, op, closed, cut

Init ==
    /\ mode = "on" /\ moved = FALSE /\ settled = FALSE
    /\ op = FALSE /\ closed = FALSE /\ cut = "unset"

Commit ==
    /\ mode = "on" \/ (mode = "disabled" /\ Fault = "LateMove")
    /\ ~moved /\ moved' = TRUE
    /\ UNCHANGED <<mode, settled, op, closed, cut>>

Stop ==
    /\ mode = "on"
    /\ mode' \in {"stopping", "dropping"}
    /\ UNCHANGED <<moved, settled, op, closed, cut>>

WriteOp ==
    /\ moved /\ ~op /\ mode \in {"on", "stopping", "dropping"}
    /\ op' = TRUE
    /\ UNCHANGED <<mode, moved, settled, closed, cut>>

Settle ==
    /\ op /\ ~closed /\ settled' = TRUE
    /\ UNCHANGED <<mode, moved, op, closed, cut>>

Disable ==
    /\ mode = "stopping"
    /\ ~moved \/ settled \/ Fault = "ResetFirst"
    /\ mode' = "disabled"
    /\ UNCHANGED <<moved, settled, op, closed, cut>>

TurnOff ==
    /\ mode = "disabled" /\ ~closed
    /\ mode' = "off"
    /\ UNCHANGED <<moved, settled, op, closed, cut>>

NewBase ==
    /\ mode = "off" /\ mode' = "new"
    /\ UNCHANGED <<moved, settled, op, closed, cut>>

LastDrop ==
    /\ mode = "dropping"
    /\ ~moved \/ settled \/ Fault = "DropFirst"
    /\ mode' = "dropped"
    /\ UNCHANGED <<moved, settled, op, closed, cut>>

Close ==
    /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<mode, moved, settled, op, cut>>

Decide ==
    /\ closed /\ cut = "unset"
    /\ cut' = IF op THEN "include" ELSE "exclude"
    /\ UNCHANGED <<mode, moved, settled, op, closed>>

Next == Commit \/ Stop \/ WriteOp \/ Settle \/ Disable \/ TurnOff \/ NewBase
        \/ LastDrop \/ Close \/ Decide

\* A replacement base includes the committed move. A dropped source
\* can no longer supply the entries needed by the destination.
I28 == (moved /\ mode \in {"new", "dropped"}) => cut # "exclude"
=============================================================================
