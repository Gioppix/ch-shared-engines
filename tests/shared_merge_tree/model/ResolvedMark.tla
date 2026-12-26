----------------------------- MODULE ResolvedMark ----------------------------
EXTENDS Naturals

\* Two counters from one epoch. The first upload can be delayed. The
\* second commit carries the writer's resolved mark into a recovery base.
CONSTANT Fault
VARIABLES first, issued, committed, saved, mark, above, removed, blob

vars == <<first, issued, committed, saved, mark, above, removed, blob>>
Init ==
    /\ first = "new"
    /\ issued = FALSE /\ committed = {} /\ saved = {}
    /\ mark = 0 /\ above = {} /\ removed = {} /\ blob = {}

Allocate ==
    /\ first = "new"
    /\ first' = IF Fault = "SplitAllocation" THEN "unregistered" ELSE "pending"
    /\ UNCHANGED <<issued, committed, saved, mark, above, removed, blob>>

Register ==
    /\ first = "unregistered"
    /\ first' = "pending"
    /\ UNCHANGED <<issued, committed, saved, mark, above, removed, blob>>

Timeout ==
    /\ first = "pending"
    /\ first' = "unknown"
    /\ UNCHANGED <<issued, committed, saved, mark, above, removed, blob>>

Resolve ==
    /\ first \in {"pending", "unknown"}
    /\ first' \in {"ack", "abandoned"}
    /\ committed' = IF first' = "ack" THEN committed \cup {0} ELSE committed
    /\ blob' = blob \cup {0}
    /\ UNCHANGED <<issued, saved, mark, above, removed>>

\* Save the prefix through counter 1's commit. Its mark cannot pass an
\* unresolved counter even when the outcome is already unknown to the caller.
Checkpoint ==
    /\ first # "new" /\ ~issued
    /\ issued' = TRUE
    /\ committed' = committed \cup {1}
    /\ saved' = committed'
    /\ mark' = IF first = "pending" \/ (first = "unknown" /\ Fault # "ForgetUnknown") THEN 0 ELSE 1
    /\ above' = {i \in saved' : i >= mark'}
    /\ blob' = blob \cup {1}
    /\ UNCHANGED <<first, removed>>

\* Remove a committed part and compact away its removal. An acknowledged
\* drop includes all earlier commits in its durable prefix.
Drop(i) ==
    /\ issued /\ i \in committed \ removed
    /\ removed' = removed \cup {i}
    /\ saved' = committed
    /\ above' = {j \in committed : j >= mark} \ (IF Fault = "ForgetHistory" THEN removed' ELSE {})
    /\ blob' = blob \ {i}
    /\ UNCHANGED <<first, issued, committed, mark>>

LatePut(i) ==
    /\ i \in removed
    /\ blob' = blob \cup {i}
    /\ UNCHANGED <<first, issued, committed, saved, mark, above, removed>>

Next ==
    \/ Allocate \/ Register \/ Timeout \/ Resolve \/ Checkpoint
    \/ \E i \in 0..1 : Drop(i) \/ LatePut(i)

Offered == {i \in blob : i >= mark /\ i \notin above}
I25 == Offered \cap saved = {}
I27 == (committed \ saved) \subseteq Offered
=============================================================================
