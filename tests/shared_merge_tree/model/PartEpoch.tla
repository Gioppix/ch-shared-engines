----------------------------- MODULE PartEpoch -----------------------------
EXTENDS Naturals

\* A single Keeper multi by epoch 2 adds two parts. The candidate
\* records may refer to uploads left behind by epoch 1. Treat each
\* uid as owning one object old enough for a sweep.
CONSTANT Fault
VARIABLES epoch, closed, committed, deleting, present
Parts == {1, 2}
Author == 2

Init ==
    /\ epoch \in [Parts -> {1, 2}]
    /\ closed = FALSE /\ committed = FALSE
    /\ deleting = {} /\ present = Parts

Close ==
    /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<epoch, committed, deleting, present>>

\* Epoch 2 stays open. Checking just the transaction's fence id
\* therefore succeeds regardless of who uploaded the parts.
Checked == CASE Fault = "OnlyFence" -> {}
             [] Fault = "FirstOnly" -> {1}
             [] Fault = "LastOnly" -> {2}
             [] OTHER -> Parts

\* Force opposite schedules in the two partial-check controls.
Commit ==
    /\ ~committed /\ \A i \in Checked : epoch[i] = Author
    /\ Fault # "LastOnly" \/ present # Parts
    /\ committed' = TRUE
    /\ UNCHANGED <<epoch, closed, deleting, present>>

\* All objects were listed before closure. After seeing the closure,
\* the sweep reads the owners. Deletion itself can be delayed.
Select ==
    /\ closed /\ ~committed /\ deleting = {}
    /\ deleting' = {i \in present : epoch[i] = 1}
    /\ deleting' # {}
    /\ UNCHANGED <<epoch, closed, committed, present>>

Delete ==
    /\ deleting # {}
    /\ Fault # "FirstOnly" \/ committed
    /\ present' = present \ deleting /\ deleting' = {}
    /\ UNCHANGED <<epoch, closed, committed>>

Next == Close \/ Commit \/ Select \/ Delete
I1 == committed => present = Parts
NoCommitWitness == Fault # "CommitProbe" \/ ~(closed /\ committed)
NoSweepWitness == Fault # "SweepProbe" \/ present = Parts
=============================================================================
