----------------------------- MODULE PatchOrder -----------------------------
EXTENDS Naturals

\* A single row starts at zero. An optional mutation at 10 adds one.
\* Patch 11 sets the row to four. Mutation 12 maps x to 2*x + 1.
CONSTANT Fault
VARIABLES earlier, update, mutation, phase, before, listed, patch, version, value
Part == <<earlier, version, value>>
Selection == <<phase, before, listed, patch>>

Init ==
    /\ earlier \in BOOLEAN /\ update = "none" /\ mutation = FALSE
    /\ phase = "before" /\ before = FALSE /\ listed = "none" /\ patch = FALSE
    /\ version = 0 /\ value = 0

\* Allocation of 11 precedes allocation of 12. Publication can be reversed.
Allocate ==
    /\ update = "none" /\ update' \in {"Update", "Unknown"}
    /\ UNCHANGED <<mutation, Part, Selection>>

Resolve ==
    /\ update \in {"Update", "Unknown"} /\ update' \in {"patch", "cancel"}
    /\ UNCHANGED <<mutation, Part, Selection>>

Publish ==
    /\ update # "none" /\ ~mutation /\ mutation' = TRUE
    /\ UNCHANGED <<update, Part, Selection>>

Before ==
    /\ phase = "before" /\ before' = mutation /\ phase' = "list"
    /\ UNCHANGED <<update, mutation, Part, listed, patch>>

Fences ==
    /\ phase = "list" /\ listed' = update /\ phase' = "now"
    /\ UNCHANGED <<update, mutation, Part, before, patch>>

Now ==
    /\ phase = "now" /\ mutation
    /\ patch' = (update = "patch") /\ phase' = "run"
    /\ UNCHANGED <<update, mutation, Part, before, listed>>

Pending == earlier /\ version < 10
Blocked == listed \in {"Update", "Unknown"}

\* End the first job at 10 if a patch separates the commands or the
\* fence at 11 is still open. The fence does not block mutation 10.
Split ==
    /\ phase = "run" /\ Pending /\ (Blocked \/ (patch /\ Fault # "Group"))
    /\ version' = 10 /\ phase' = "before"
    /\ value' = IF Fault = "SkipFirst" THEN value ELSE value + 1
    /\ UNCHANGED <<earlier, update, mutation, before, listed, patch>>

Retry ==
    /\ phase = "run" /\ (~before \/ Blocked) /\ phase' = "before"
    /\ UNCHANGED <<update, mutation, Part, before, listed, patch>>

Apply ==
    /\ phase = "run" /\ (~Pending \/ ~patch \/ Fault = "Group")
    /\ before \/ Fault = "LateMutation"
    /\ listed # "Update" \/ Fault = "IgnoreUpdate"
    /\ listed # "Unknown" \/ Fault = "IgnoreUnknown"
    /\ LET patched == IF patch /\ Fault # "SkipPatch" THEN 4 ELSE value
           input == IF Pending THEN patched + 1 ELSE patched
       IN value' = 2*input + 1
    /\ version' = 12 /\ phase' = "done"
    /\ UNCHANGED <<earlier, update, mutation, before, listed, patch>>

Next == Allocate \/ Resolve \/ Publish \/ Before \/ Fences \/ Now \/ Split \/ Retry \/ Apply

\* Patches below the part version will never be applied again.
Expected == IF update = "patch" THEN 9 ELSE IF earlier THEN 3 ELSE 1
InOrder == /\ version = 10 => earlier /\ value = 1
           /\ (version = 12 /\ update \in {"patch", "cancel"}) => value = Expected
NoSplitWitness == Fault # "SplitProbe" \/ ~(version = 12 /\ earlier /\ update = "patch")
NoCancelWitness == Fault # "CancelProbe" \/ ~(version = 12 /\ update = "cancel")
NoBelowWitness == Fault # "BelowProbe" \/ ~(version = 10 /\ update \in {"Update", "Unknown"})
NoRetryWitness == Fault # "RetryProbe" \/ ~(phase = "before" /\ Blocked /\ ~earlier)
=============================================================================
