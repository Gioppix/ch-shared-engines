----------------------------- MODULE IdleMark ------------------------------
EXTENDS Naturals

\* Counter 1 was discarded and its delete completed while counter 0 was
\* still open. A duplicate upload can arrive before the quiet period ends.
\* A sweep takes its object only if it is old: here, if a sweep saw it before.
CONSTANT Fault
VARIABLES lower, pending, position, sweeps, late, blob
vars == <<lower, pending, position, sweeps, late, blob>>

Lifetime == 1
Sweeps == 2 + (IF Fault = "NoLifetime" THEN 0 ELSE Lifetime)

Init ==
    /\ lower = "open" /\ pending = TRUE /\ position = 0
    /\ sweeps = Sweeps /\ late = TRUE /\ blob = "none"

Resolve ==
    /\ lower = "open" /\ lower' = "committed"
    /\ UNCHANGED <<pending, position, sweeps, late, blob>>

WritePosition ==
    /\ pending /\ Fault # "OnlyOnTraffic"
    /\ position' = IF lower = "open" THEN 0 ELSE 2
    /\ pending' = (position' <= 1 /\ Fault # "OneWrite")
    /\ sweeps' = IF position' > 1 /\ Fault # "NoRestart" THEN Sweeps ELSE sweeps
    /\ UNCHANGED <<lower, late, blob>>

\* The quiet period has two sweeps, whatever comes after them.
LatePut ==
    /\ late /\ sweeps > Sweeps-2
    /\ late' = FALSE /\ blob' = "young"
    /\ UNCHANGED <<lower, pending, position, sweeps>>

Sweep ==
    /\ sweeps > 0 /\ sweeps' = sweeps-1
    /\ blob' = CASE blob = "young" -> "old"
                 [] blob = "old" /\ position > 1 -> "none"
                 [] OTHER -> blob
    /\ UNCHANGED <<lower, pending, position, late>>

Next == Resolve \/ WritePosition \/ LatePut \/ Sweep
Spec == Init /\ [][Next]_vars /\ WF_vars(Resolve) /\ WF_vars(WritePosition) /\ WF_vars(Sweep)
I18 == <>[](blob = "none")
=============================================================================
