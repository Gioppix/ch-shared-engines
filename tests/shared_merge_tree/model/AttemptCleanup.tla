--------------------------- MODULE AttemptCleanup -------------------------
EXTENDS Naturals

\* A closed generation. B has reserved a path in a second Keeper.
\* A drop in the old one (1) or recovery C (3) will win end(A).
\* B can stop permanently at any step, even after issuing its copy.
CONSTANT Fault
VARIABLES quiet, late, phase, announced, parents, table, winner, copy, cleaner, found,
          removedBy, reported
vars == <<quiet, late, phase, announced, parents, table, winner, copy, cleaner, found,
          removedBy, reported>>

Init ==
    /\ quiet = FALSE /\ late = FALSE
    /\ phase = "announce" /\ announced = FALSE /\ parents = FALSE /\ table = FALSE
    /\ winner = 0 /\ copy = FALSE /\ cleaner = "wait" /\ found = FALSE
    /\ removedBy = 0 /\ reported = FALSE

Announce ==
    /\ phase = "announce"
    /\ announced' = (Fault # "AfterCopy") /\ phase' = "metadata"
    /\ UNCHANGED <<quiet, late, parents, table, winner, copy, cleaner, found, removedBy, reported>>

Metadata ==
    /\ phase = "metadata"
    /\ parents' = (parents \/ Fault # "TableFirst" \/ table)
    /\ table' = (table \/ Fault = "TableFirst" \/ parents)
    /\ phase' = IF table' /\ parents' THEN "check" ELSE phase
    /\ UNCHANGED <<quiet, late, announced, winner, copy, cleaner, found, removedBy, reported>>

Send ==
    /\ phase = "check"
    /\ winner = 0 \/ Fault = "NoEndRead"
    /\ phase' = "sent"
    /\ UNCHANGED <<quiet, late, announced, parents, table, winner, copy, cleaner, found, removedBy, reported>>

Put ==
    /\ phase = "sent"
    /\ copy' = TRUE /\ phase' = "copied" /\ late' = quiet
    /\ UNCHANGED <<quiet, announced, parents, table, winner, cleaner, found, removedBy, reported>>

LateMarker ==
    /\ phase = "copied" /\ ~announced /\ announced' = TRUE
    /\ UNCHANGED <<quiet, late, phase, parents, table, winner, copy, cleaner, found, removedBy, reported>>

Decide ==
    /\ winner = 0 /\ winner' \in {1, 3}
    /\ UNCHANGED <<quiet, late, phase, announced, parents, table, copy, cleaner, found, removedBy, reported>>

List ==
    /\ winner # 0 /\ cleaner = "wait"
    /\ found' = announced /\ cleaner' = "sweep"
    /\ UNCHANGED <<quiet, late, phase, announced, parents, table, winner, copy, removedBy, reported>>

Quiet ==
    /\ cleaner # "wait" /\ ~quiet /\ quiet' = TRUE
    /\ UNCHANGED <<late, phase, announced, parents, table, winner, copy, cleaner, found, removedBy, reported>>

Sweep ==
    /\ cleaner = "sweep" /\ cleaner' = "done"
    /\ quiet \/ (Fault = "EmptyList" /\ ~copy)
    /\ removedBy' = IF found /\ copy THEN (IF Fault = "OwnCopies" THEN 2 ELSE winner) ELSE 0
    /\ copy' = (copy /\ ~found)
    /\ UNCHANGED <<quiet, late, phase, announced, parents, table, winner, found, reported>>

\* A PUT arriving after the quiet period is reported by audit.
\* Permission to release such a key follows the predecessor's decision.
Audit ==
    /\ cleaner = "done" /\ copy /\ announced /\ Fault # "NoAudit"
    /\ reported' = TRUE
    /\ UNCHANGED <<quiet, late, phase, announced, parents, table, winner, copy, cleaner, found, removedBy>>

Next == Announce \/ Metadata \/ Send \/ Put \/ LateMarker \/ Decide \/ List \/ Quiet \/ Sweep \/ Audit
Spec == Init /\ [][Next]_vars /\ WF_vars(List) /\ WF_vars(Quiet) /\ WF_vars(Sweep) /\ WF_vars(Audit)
Classifiable == table => parents
Tracked == copy => announced
Discovered == (cleaner # "wait" /\ phase \in {"sent", "copied"}) => found
I31 == removedBy \in {0, winner}
NotEarly == (cleaner = "done" /\ copy) => late
Accounted == winner # 0 ~> [] (~copy \/ reported)
=============================================================================
