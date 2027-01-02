---------------------------- MODULE JoinCreated ---------------------------
EXTENDS Naturals

\* A statement creates a table with its recovery on, and then joins it. It
\* compares Keeper with the object storage first, unless it knows that this
\* very session has created the table. Another server can join and commit
\* between the two. Keeper can be replaced by any earlier state of itself,
\* which ends all sessions, and then it can give out the same id again.
CONSTANTS Fault, MaxEntry, MaxSession, MaxReplaced
VARIABLES keeper, earlier, replaced,   \* now, all states so far, how often it went back
          existed, delta, index,       \* the object storage: the last entry of the chain, and the entry in the index by path
          other,                       \* another server has joined in its present session
          phase, session, creator, short
vars == <<keeper, earlier, replaced, existed, delta, index, other, phase, session, creator, short>>

Nobody == [object |-> 0, id |-> 0]
Empty == [table |-> FALSE, position |-> 0]
Ended == {"joined", "stopped", "gone", "dead"}

Init ==
    /\ keeper = Empty /\ earlier = {Empty} /\ replaced = 0
    /\ existed = FALSE /\ delta = 0 /\ index = FALSE /\ other = FALSE
    /\ phase = "create" /\ session = [object |-> 1, id |-> 1] /\ creator = Nobody /\ short = FALSE

Become(state) == keeper' = state /\ earlier' = earlier \cup {state}

\* ---- The statement ----
\* Its reply arrives, or is lost together with the session.
Create ==
    /\ phase = "create" /\ ~keeper.table
    /\ Become([table |-> TRUE, position |-> 0]) /\ existed' = TRUE
    /\ \/ phase' = "open" /\ creator' = session /\ UNCHANGED session
       \/ /\ session.object < MaxSession /\ phase' = "resolve" /\ UNCHANGED creator
          /\ session' = [object |-> session.object + 1, id |-> session.id + 1]
    /\ UNCHANGED <<replaced, delta, index, other, short>>

\* It finds its table, but not that nothing has happened since.
Resolve ==
    /\ phase = "resolve"
    /\ phase' = IF keeper.table THEN "open" ELSE "gone"
    /\ creator' = IF Fault = "LostReply" /\ keeper.table THEN session ELSE creator
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, index, other, session, short>>

IsCreator == IF Fault = "SessionId" THEN creator.id = session.id ELSE creator = session

\* The comparison needs many steps. But a session never sees an older Keeper,
\* so what was right at its beginning is still right at the join.
Decide ==
    /\ phase = "open"
    /\ short' = IsCreator
    /\ phase' = IF ~keeper.table THEN "gone" ELSE IF IsCreator \/ keeper.position >= delta THEN "join" ELSE "stopped"
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, index, other, session, creator>>

Join ==
    /\ phase = "join" /\ phase' = "joined"
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, index, other, session, creator, short>>

\* Beside the join.
WriteIndex ==
    /\ ~index /\ (phase \in {"join", "joined"} \/ (Fault = "IndexFirst" /\ phase = "create"))
    /\ index' = TRUE
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, other, phase, session, creator, short>>

Expire ==
    /\ phase \in {"open", "join"} /\ session.object < MaxSession /\ phase' = "open"
    /\ session' = [object |-> session.object + 1, id |-> session.id + 1]
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, index, other, creator, short>>

Die ==
    /\ phase \notin Ended /\ phase' = "dead"
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, index, other, session, creator, short>>

\* ---- All members ----
OtherJoins ==
    /\ ~other /\ keeper.table /\ keeper.position >= delta /\ other' = TRUE
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, index, phase, session, creator, short>>

OtherWritesIndex ==
    /\ other /\ ~index /\ index' = TRUE
    /\ UNCHANGED <<keeper, earlier, replaced, existed, delta, other, phase, session, creator, short>>

Commit ==
    /\ other \/ phase = "joined"
    /\ index \/ Fault = "NoWait"
    /\ keeper.position < MaxEntry /\ Become([keeper EXCEPT !.position = @ + 1])
    /\ UNCHANGED <<replaced, existed, delta, index, other, phase, session, creator, short>>

WriteDelta ==
    /\ other \/ phase = "joined"
    /\ delta < keeper.position /\ delta' = delta + 1
    /\ UNCHANGED <<keeper, earlier, replaced, existed, index, other, phase, session, creator, short>>

\* ---- Keeper ----
Replace ==
    /\ replaced < MaxReplaced /\ session.object < MaxSession /\ replaced' = replaced + 1
    /\ keeper' \in earlier \ {keeper} /\ other' = FALSE
    /\ \E id \in {session.id, session.id + 1} : session' = [object |-> session.object + 1, id |-> id]
    /\ phase' = IF phase = "join" THEN "open" ELSE IF phase = "joined" THEN "gone" ELSE phase
    /\ UNCHANGED <<earlier, existed, delta, index, creator, short>>

Next ==
    \/ Create \/ Resolve \/ Decide \/ Join \/ WriteIndex \/ Expire \/ Die
    \/ OtherJoins \/ OtherWritesIndex \/ Commit \/ WriteDelta \/ Replace

\* Nobody joins a Keeper that has forgotten what the object storage has.
Complete == phase = "joined" => keeper.position >= delta
\* An entry without a table would block the path for ever.
Real == index => existed
\* Otherwise a new table could be created at the path of one that can be recovered.
Found == delta > 0 => index

\* The way without a comparison is taken, also beside another writer.
NoShort == Fault # "ShortProbe" \/ ~(phase = "joined" /\ short /\ delta > 0)
\* A new session compares, and finds both answers.
NoCompared == Fault # "ComparedProbe" \/ ~(phase = "joined" /\ ~short /\ replaced > 0 /\ delta > 0)
NoStopped == Fault # "StoppedProbe" \/ phase # "stopped"
=============================================================================
