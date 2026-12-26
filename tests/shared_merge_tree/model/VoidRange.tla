---------------------------- MODULE VoidRange -------------------------------
EXTENDS Naturals

\* One merged part spans two blocks with independent tokens. A retry of
\* token i uses fresh block i + 2. A token value of zero means absent.
CONSTANT Fault
Old == 1..2
VARIABLES removed, void, tokens, rows, attempted

Init ==
    /\ removed = FALSE /\ void = {}
    /\ tokens = [i \in Old |-> i]
    /\ rows = Old /\ attempted = {}

DropPart ==
    /\ ~removed
    /\ removed' = TRUE
    /\ rows' = rows \ Old
    /\ void' = IF Fault = "LastBlock" THEN {2} ELSE Old
    /\ UNCHANGED <<tokens, attempted>>

Retry(i) ==
    /\ i \notin attempted /\ removed
    /\ attempted' = attempted \cup {i}
    /\ IF tokens[i] = 0 \/ tokens[i] \in void
       THEN /\ rows' = rows \cup {i+2}
            /\ tokens' = [tokens EXCEPT ![i] = i+2]
       ELSE UNCHANGED <<rows, tokens>>
    /\ UNCHANGED <<removed, void>>

RemoveToken(i) ==
    /\ tokens[i] \in void
    /\ tokens' = [tokens EXCEPT ![i] = 0]
    /\ UNCHANGED <<removed, void, rows, attempted>>

CleanRange ==
    /\ void # {}
    /\ (\A i \in Old : tokens[i] \notin void) \/ Fault = "EarlyClean"
    /\ void' = {}
    /\ UNCHANGED <<removed, tokens, rows, attempted>>

Next ==
    \/ DropPart \/ CleanRange
    \/ \E i \in Old : Retry(i) \/ RemoveToken(i)

I19 == /\ rows \cap void = {}
       /\ (removed /\ void = {}) => (\A i \in Old : tokens[i] # i)
I14 == \A i \in attempted : i+2 \in rows
=============================================================================
