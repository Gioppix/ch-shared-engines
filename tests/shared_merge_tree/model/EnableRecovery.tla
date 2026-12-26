----------------------------- MODULE EnableRecovery -------------------------
EXTENDS Integers

\* A cleaner can pause across initialization of recovery. The initial
\* position is 0. Retirement and enabling each advance the log by one.
CONSTANT Fault
VARIABLES retired, start, base, deleting, blob

Init ==
    /\ retired = 0 /\ start = 0 /\ base = -1
    /\ deleting = FALSE /\ blob = TRUE

Retire ==
    /\ retired = 0
    /\ retired' = start + 1
    /\ UNCHANGED <<start, base, deleting, blob>>

Enable ==
    /\ start = 0
    /\ start' = retired + 1
    /\ UNCHANGED <<retired, base, deleting, blob>>

PublishBase ==
    /\ start > 0 /\ base = -1
    /\ base' = IF Fault = "OldBase" THEN 0 ELSE start
    /\ UNCHANGED <<retired, start, deleting, blob>>

Plan ==
    /\ retired > 0
    /\ start = 0 \/ base >= retired
    /\ deleting' = TRUE
    /\ UNCHANGED <<retired, start, base, blob>>

Delete ==
    /\ deleting
    /\ blob' = FALSE
    /\ UNCHANGED <<retired, start, base, deleting>>

Next == Retire \/ Enable \/ PublishBase \/ Plan \/ Delete
I21 == (base # -1 /\ (retired = 0 \/ base < retired)) => blob
=============================================================================
