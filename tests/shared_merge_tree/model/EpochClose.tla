----------------------------- MODULE EpochClose ----------------------------
EXTENDS Naturals

\* A single reader can span a local DETACH. Its original part can
\* be replaced by a merge elsewhere. No timeout or remote takeover.
CONSTANT Fault
VARIABLES local, reader, retired, open, active, blob, canClose

Init ==
    /\ local = "serving" /\ reader = "idle" /\ retired = FALSE
    /\ open = TRUE /\ active = TRUE /\ blob = TRUE /\ canClose = FALSE

\* The reader gets the old snapshot while admission is still open.
Read ==
    /\ reader = "idle" /\ ~retired
    /\ local = "serving" \/ (local = "stopping" /\ Fault = "LateAdmission")
    /\ reader' = "pinned"
    /\ UNCHANGED <<local, retired, open, active, blob, canClose>>

Release ==
    /\ reader = "pinned" /\ reader' = "done"
    /\ UNCHANGED <<local, retired, open, active, blob, canClose>>

Merge ==
    /\ ~retired /\ retired' = TRUE
    /\ UNCHANGED <<local, reader, open, active, blob, canClose>>

\* Shut admission before deciding whether to publish a closure.
Stop ==
    /\ local = "serving" /\ local' = "stopping"
    /\ canClose' = (reader # "pinned" \/ Fault = "IgnoreReaders")
    /\ UNCHANGED <<reader, retired, open, active, blob>>

\* A refusal leaves the epoch open. Either way the ephemeral
\* disappears, which says nothing about a local reader.
Detach ==
    /\ local = "stopping" /\ local' = "detached"
    /\ active' = FALSE
    /\ IF canClose THEN open' \in BOOLEAN ELSE open' = TRUE
    /\ UNCHANGED <<reader, retired, blob, canClose>>

\* Same server, table UUID and directory. The local database prevents
\* reattachment until the old storage is no longer in use.
Attach ==
    /\ local = "detached"
    /\ reader # "pinned" \/ Fault = "SkipLocalGuard"
    /\ local' = "rejoined" /\ open' = FALSE
    /\ UNCHANGED <<reader, retired, active, blob, canClose>>

\* Only this reader can delay deletion. An open epoch's pin survives
\* removal of the ephemeral. A closed epoch has lost its position.
Clean ==
    /\ retired /\ blob
    /\ ~open \/ reader # "pinned" \/ (~active /\ Fault = "InactiveEnough")
    /\ blob' = FALSE
    /\ UNCHANGED <<local, reader, retired, open, active, canClose>>

Next == Read \/ Release \/ Merge \/ Stop \/ Detach \/ Attach \/ Clean
I1 == reader = "pinned" => blob
NoPinnedWitness == Fault # "PinProbe" \/ ~(reader = "pinned" /\ local = "detached" /\ retired)
NoCleanWitness == Fault # "CleanProbe" \/ ~(local = "rejoined" /\ reader = "done" /\ ~blob)
=============================================================================
