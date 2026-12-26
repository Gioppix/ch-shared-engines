----------------------------- MODULE OpenSweep -----------------------------
EXTENDS Naturals

\* One uploaded uid, counter 0. Its epoch never closes. Model repeated
\* sweeps and one late duplicate upload, even after a successful delete.
CONSTANT Fault
VARIABLES outcome, mark, seenFinal, seenPart, phase, blob, late
vars == <<outcome, mark, seenFinal, seenPart, phase, blob, late>>
First == IF Fault = "ApplyFirst" THEN "apply" ELSE "marks"

Init ==
    /\ outcome = "pending" /\ mark = 0
    /\ phase = "list" /\ seenFinal = FALSE /\ seenPart = FALSE
    /\ blob = TRUE /\ late = TRUE

Resolve ==
    /\ outcome = "pending"
    /\ outcome' \in {"committed", "discarded"}
    /\ UNCHANGED <<mark, phase, seenFinal, seenPart, blob, late>>

PublishMark ==
    /\ outcome # "pending" /\ mark = 0
    /\ mark' = 1
    /\ UNCHANGED <<outcome, phase, seenFinal, seenPart, blob, late>>

LatePut ==
    /\ late /\ late' = FALSE /\ blob' = TRUE
    /\ UNCHANGED <<outcome, mark, phase, seenFinal, seenPart>>

ReadMarks ==
    /\ phase = "marks" /\ seenFinal' = (mark > 0 /\ Fault # "ClosedOnly")
    /\ phase' = IF First = "marks" THEN "apply" ELSE "choose"
    /\ UNCHANGED <<outcome, mark, seenPart, blob, late>>

Apply ==
    /\ phase = "apply" /\ seenPart' = (outcome = "committed")
    /\ phase' = IF First = "apply" THEN "marks" ELSE "choose"
    /\ UNCHANGED <<outcome, mark, seenFinal, blob, late>>

ListKeys ==
    /\ phase = "list"
    /\ blob /\ phase' = First
    /\ UNCHANGED <<outcome, mark, seenFinal, seenPart, blob, late>>

Choose ==
    /\ phase = "choose"
    /\ phase' = IF seenFinal /\ ~seenPart THEN "delete" ELSE "list"
    /\ UNCHANGED <<outcome, mark, seenFinal, seenPart, blob, late>>

Delete ==
    /\ phase = "delete" /\ phase' = "list" /\ blob' = FALSE
    /\ UNCHANGED <<outcome, mark, seenFinal, seenPart, late>>

Sweep == Choose \/ ReadMarks \/ Apply \/ ListKeys \/ Delete
Next == Resolve \/ PublishMark \/ LatePut \/ Sweep
Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep) /\ WF_vars(PublishMark)
I9 == phase = "delete" => outcome = "discarded"
I1 == outcome = "committed" => blob
I18 == (outcome = "discarded") ~> [](~blob)
=============================================================================
