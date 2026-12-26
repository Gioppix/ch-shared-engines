----------------------------- MODULE IdleMark ------------------------------
EXTENDS Naturals

\* Counter 1 was discarded and its delete completed while counter 0 was
\* still open. A duplicate upload can arrive before the last quiet sweep.
CONSTANT Fault
VARIABLES lower, pending, position, sweeps, late, blob
vars == <<lower, pending, position, sweeps, late, blob>>

Init ==
    /\ lower = "open" /\ pending = TRUE /\ position = 0
    /\ sweeps = 2 /\ late = TRUE /\ blob = FALSE

Resolve ==
    /\ lower = "open" /\ lower' = "committed"
    /\ UNCHANGED <<pending, position, sweeps, late, blob>>

WritePosition ==
    /\ pending /\ Fault # "OnlyOnTraffic"
    /\ position' = IF lower = "open" THEN 0 ELSE 2
    /\ pending' = (position' <= 1 /\ Fault # "OneWrite")
    /\ sweeps' = IF position' > 1 /\ Fault # "NoRestart" THEN 2 ELSE sweeps
    /\ UNCHANGED <<lower, late, blob>>

LatePut ==
    /\ late /\ sweeps > 0
    /\ late' = FALSE /\ blob' = TRUE
    /\ UNCHANGED <<lower, pending, position, sweeps>>

Sweep ==
    /\ sweeps > 0 /\ sweeps' = sweeps-1
    /\ blob' = (blob /\ position <= 1)
    /\ UNCHANGED <<lower, pending, position, late>>

Next == Resolve \/ WritePosition \/ LatePut \/ Sweep
Spec == Init /\ [][Next]_vars /\ WF_vars(Resolve) /\ WF_vars(WritePosition) /\ WF_vars(Sweep)
I18 == <>[](~blob)
=============================================================================
