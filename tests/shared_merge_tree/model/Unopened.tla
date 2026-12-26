----------------------------- MODULE Unopened ------------------------------
EXTENDS Naturals

\* Two readable parts surround a middle block. Entry 1 adds the
\* middle block. Entry 2 removes it. Keeper and its records are healthy.
\* Only the object read can fail, time out or stay in flight forever.
CONSTANT Fault
VARIABLES applied, present, opened, request, query, expected, selection
vars == <<applied, present, opened, request, query, expected, selection>>

Init ==
    /\ applied = 0 /\ present = FALSE /\ opened = FALSE /\ request = "idle"
    /\ query = "idle" /\ expected = FALSE
    /\ selection = [made |-> FALSE, inputs |-> {}, records |-> {}, ready |-> {}]

Insert ==
    /\ applied = 0 /\ applied' = 1 /\ present' = TRUE
    /\ opened' \in BOOLEAN
    /\ UNCHANGED <<request, query, expected, selection>>

Drop ==
    /\ applied = 1 /\ (opened \/ Fault # "WaitForObject")
    /\ applied' = 2 /\ present' = FALSE
    /\ UNCHANGED <<opened, request, query, expected, selection>>

\* Completing a late read can satisfy a query holding the old part.
\* It cannot put the part back into the replica's current set.
StartOpen ==
    /\ ~opened /\ request # "sent"
    /\ present \/ (query = "waiting" /\ expected)
    /\ request' = "sent"
    /\ UNCHANGED <<applied, present, opened, query, expected, selection>>

Open ==
    /\ request = "sent" /\ request' = "done" /\ opened' = TRUE
    /\ present' = (present \/ Fault = "Reinsert")
    /\ UNCHANGED <<applied, query, expected, selection>>

Fail ==
    /\ request = "sent" /\ request' \in {"404", "timeout"}
    /\ present' = (present /\ Fault # "EraseOnError")
    /\ UNCHANGED <<applied, opened, query, expected, selection>>

\* The query either needs this block or prunes it using its record.
\* The expected answer comes from the log at the snapshot position.
Snapshot ==
    /\ applied > 0 /\ query = "idle"
    /\ \E needs \in BOOLEAN :
        /\ expected' = (needs /\ applied = 1)
        /\ query' = IF needs /\ present THEN "waiting"
                    ELSE IF Fault = "WaitAll" /\ present /\ ~opened THEN "exception"
                    ELSE "empty"
    /\ UNCHANGED <<applied, present, opened, request, selection>>

Answer ==
    /\ query = "waiting"
    /\ query' = IF Fault = "ForgetReader" /\ ~present THEN "empty"
                ELSE IF opened THEN "row"
                ELSE IF Fault = "RowOnError" /\ request = "404" THEN "row"
                ELSE IF Fault = "SkipUnreadable" THEN "empty" ELSE "exception"
    /\ UNCHANGED <<applied, present, opened, request, expected, selection>>

\* Isolate selection at the second head read. Both outer parts are
\* available in both snapshots. The gap check must see unopened parts.
Select ==
    /\ applied > 0 /\ ~selection.made
    /\ LET records == IF present THEN {1, 2, 3} ELSE {1, 3}
           ready == IF opened THEN records ELSE records \ {2}
           candidates == IF Fault = "UseUnopened" THEN records ELSE ready
           gap == records \ candidates
           inputs == IF gap = {} \/ Fault = "SkipGap" THEN candidates ELSE {}
       IN selection' = [made |-> TRUE, inputs |-> inputs, records |-> records, ready |-> ready]
    /\ UNCHANGED <<applied, present, opened, request, query, expected>>

Apply == Insert \/ Drop
Next == Apply \/ StartOpen \/ Open \/ Fail \/ Snapshot \/ Answer \/ Select
Spec == Init /\ [][Next]_vars /\ WF_vars(Apply) /\ WF_vars(Answer)

I12 == present = (applied = 1)
I17 == /\ query = "empty" => ~expected
       /\ query \in {"row", "exception"} => expected
       /\ query = "row" => opened
I3 == {1, 3} \subseteq selection.inputs => selection.records \subseteq selection.inputs
Readable == selection.inputs \subseteq selection.ready
Progress == <>(applied = 2) /\ (query = "waiting" ~> query # "waiting")
=============================================================================
