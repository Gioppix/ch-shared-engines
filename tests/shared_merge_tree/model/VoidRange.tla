---------------------------- MODULE VoidRange -------------------------------
EXTENDS Naturals

\* One merged part spans two blocks with independent tokens. A retry of
\* token i uses fresh block i + 2. A token value of zero means absent.
\* The cleaner reads the void range and each token in steps of their own.
\* Everything else can happen between them. Its last step is the write, at
\* the version of the range that it has read.
CONSTANT Fault
Old == 1..2
Unread == 9
VARIABLES removed, void, version, tokens, rows, attempted, seenVoid, seenVersion, seenTokens
table == <<removed, void, version, tokens, rows, attempted>>
cleaner == <<seenVoid, seenVersion, seenTokens>>

Nothing == {Unread}
NoTokens == [i \in Old |-> Unread]

Init ==
    /\ removed = FALSE /\ void = {} /\ version = 0
    /\ tokens = [i \in Old |-> 0]
    /\ rows = {} /\ attempted = {}
    /\ seenVoid = Nothing /\ seenVersion = 0 /\ seenTokens = NoTokens

Insert(i) ==
    /\ i \notin rows /\ ~removed
    /\ rows' = rows \cup {i}
    /\ tokens' = [tokens EXCEPT ![i] = i]
    /\ UNCHANGED <<removed, void, version, attempted, cleaner>>

\* The merge of both parts is not a step of its own.
DropPart ==
    /\ ~removed /\ Old \subseteq rows
    /\ removed' = TRUE
    /\ rows' = rows \ Old
    /\ void' = IF Fault = "LastBlock" THEN {2} ELSE Old
    /\ version' = version + 1
    /\ UNCHANGED <<tokens, attempted, cleaner>>

Retry(i) ==
    /\ i \notin attempted /\ removed
    /\ attempted' = attempted \cup {i}
    /\ IF tokens[i] = 0 \/ tokens[i] \in void
       THEN /\ rows' = rows \cup {i+2}
            /\ tokens' = [tokens EXCEPT ![i] = i+2]
       ELSE UNCHANGED <<rows, tokens>>
    /\ UNCHANGED <<removed, void, version, cleaner>>

RemoveToken(i) ==
    /\ tokens[i] \in void
    /\ tokens' = [tokens EXCEPT ![i] = 0]
    /\ UNCHANGED <<removed, void, version, rows, attempted, cleaner>>

AllTokensRead == \A i \in Old : seenTokens[i] # Unread

ReadRange ==
    /\ seenVoid = Nothing
    /\ Fault = "TokensFirst" => AllTokensRead
    /\ seenVoid' = void /\ seenVersion' = version
    /\ UNCHANGED <<table, seenTokens>>

\* The names and the contents of the tokens. One that is created after this
\* step is missed.
ReadToken(i) ==
    /\ seenTokens[i] = Unread
    /\ Fault # "TokensFirst" => seenVoid # Nothing
    /\ seenTokens' = [seenTokens EXCEPT ![i] = tokens[i]]
    /\ UNCHANGED <<table, seenVoid, seenVersion>>

EndRound ==
    /\ seenVoid' = Nothing /\ seenVersion' = 0 /\ seenTokens' = NoTokens

CleanRange ==
    /\ seenVoid # Nothing /\ AllTokensRead
    /\ IF /\ seenVoid # {}
          /\ seenVersion = version
          /\ (\A i \in Old : seenTokens[i] \notin seenVoid) \/ Fault = "EarlyClean"
       THEN void' = {} /\ version' = version + 1
       ELSE UNCHANGED <<void, version>>
    /\ EndRound
    /\ UNCHANGED <<removed, tokens, rows, attempted>>

Next ==
    \/ DropPart \/ ReadRange \/ CleanRange
    \/ \E i \in Old : Insert(i) \/ Retry(i) \/ RemoveToken(i) \/ ReadToken(i)

I19 == /\ rows \cap void = {}
       /\ (removed /\ void = {}) => (\A i \in Old : tokens[i] # i)
I14 == \A i \in attempted : i+2 \in rows
=============================================================================
