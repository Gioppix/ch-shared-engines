---------------------------- MODULE CleanSession ---------------------------
EXTENDS Naturals

\* Keeper revision 0 has no reference. Revision 1 may create a clone.
\* Revision 2 retires the owner. Its entry is drained. After a reconnect
\* a reader can again see a prefix behind its last observation.
CONSTANT Fault
VARIABLES referenced, session, phase, synced, checked, blob, regressed, epoch

Init ==
    /\ referenced \in BOOLEAN /\ session = 1 /\ phase = "sync"
    /\ synced = 0 /\ checked = 0 /\ blob = TRUE
    /\ regressed \in {"none", "head", "writes"}
    /\ epoch \in {"closed", "unknown"}

Sync ==
    /\ phase = "sync"
    /\ synced' = session /\ phase' = "check"
    /\ UNCHANGED <<referenced, session, checked, blob, regressed, epoch>>

\* Local memory remembers two applied entries and one confirmed position
\* write. A restored Keeper can be behind on either comparison.
Check ==
    /\ phase = "check"
    /\ regressed # "head" \/ Fault = "SkipHead"
    /\ regressed # "writes" \/ Fault = "SkipWrites"
    /\ checked' = session /\ phase' = "proof"
    /\ UNCHANGED <<referenced, session, synced, blob, regressed, epoch>>

Proof ==
    /\ phase = "proof"
    /\ epoch = "closed" \/ Fault = "MissingEpoch"
    /\ phase' = "refs"
    /\ UNCHANGED <<referenced, session, synced, checked, blob, regressed, epoch>>

Reconnect ==
    /\ session = 1 /\ phase \in {"refs", "marker"}
    /\ session' = 2
    /\ phase' = IF Fault = "ReuseProof" /\ phase = "refs" /\ referenced THEN phase ELSE "sync"
    /\ UNCHANGED <<referenced, synced, checked, blob, regressed, epoch>>

ReadRefs ==
    /\ phase = "refs"
    /\ \E revision \in (IF synced = session THEN {2} ELSE 0..2) :
        revision = 0 \/ ~referenced
    /\ phase' = "marker"
    /\ UNCHANGED <<referenced, session, synced, checked, blob, regressed, epoch>>

Delete ==
    /\ phase = "marker"
    /\ phase' = "done" /\ blob' = FALSE
    /\ UNCHANGED <<referenced, session, synced, checked, regressed, epoch>>

Next == Sync \/ Check \/ Proof \/ Reconnect \/ ReadRefs \/ Delete
I1 == referenced => blob
I30 == ~blob => (epoch = "closed" /\ checked = session /\ regressed = "none")
=============================================================================
