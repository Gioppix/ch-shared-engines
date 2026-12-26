-------------------------------- MODULE Join -------------------------------
EXTENDS Naturals

\* Last replica is leaving. An old binary attempts one join while an
\* upgrade and the final drop each have an opportunity to proceed.
CONSTANT Fault
VARIABLES last, incarnation, feature, epoch, version, checked, scanned

Init ==
    /\ last = TRUE /\ incarnation = 1 /\ feature = FALSE
    /\ epoch = 0 /\ version = 0 /\ checked = FALSE /\ scanned = FALSE

Leave ==
    /\ last /\ last' = FALSE
    /\ UNCHANGED <<incarnation, feature, epoch, version, checked, scanned>>

Drop ==
    /\ ~last /\ incarnation = 1
    /\ epoch = 0 \/ Fault = "SkipChildren"
    /\ incarnation' = 0
    /\ UNCHANGED <<last, feature, epoch, version, checked, scanned>>

Recreate ==
    /\ incarnation = 0
    /\ incarnation' = 2 /\ feature' = FALSE /\ version' = 0
    /\ UNCHANGED <<last, epoch, checked, scanned>>

CheckFormat ==
    /\ incarnation = 1 /\ ~feature
    /\ checked' = TRUE
    /\ UNCHANGED <<last, incarnation, feature, epoch, version, scanned>>

Register ==
    /\ checked /\ epoch = 0
    /\ incarnation = 1 \/ (incarnation = 2 /\ Fault = "SkipMarker")
    /\ ~feature \/ Fault = "NoFormatCheck"
    /\ epoch' = 1 /\ version' = IF Fault = "NoEpochBump" THEN version ELSE version+1
    /\ UNCHANGED <<last, incarnation, feature, checked, scanned>>

\* Only one old join is possible. An empty epoch list before the join
\* always has version zero. The departing replica supports the feature.
Scan ==
    /\ incarnation = 1 /\ epoch = 0
    /\ scanned' = TRUE
    /\ UNCHANGED <<last, incarnation, feature, epoch, version, checked>>

Enable ==
    /\ scanned /\ incarnation = 1
    /\ version = 0 \/ Fault = "NoEpochCheck"
    /\ feature' = TRUE
    /\ UNCHANGED <<last, incarnation, epoch, version, checked, scanned>>

Next == Leave \/ Drop \/ Recreate \/ CheckFormat \/ Register \/ Scan \/ Enable
I16 == epoch = 0 \/ (incarnation = epoch /\ ~feature)
=============================================================================
