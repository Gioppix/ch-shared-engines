---------------------------- MODULE CloseRemote ----------------------------
EXTENDS Naturals

\* A cleaner wants to close the epoch of another replica. Entry 1 removes
\* the part that a query on that replica may still read. A tick is one
\* period of the sign of life. EpochLife checks the timing of the signs.
CONSTANT Fault
Cutoff == 2
Limit == 1
VARIABLES node, head, blob, replica, watch, early, ghost

\* cversion counts every change of a child, pzxid only a new child.
Init ==
    /\ node = [open |-> TRUE, active |-> TRUE, pzxid |-> 0, cversion |-> 0,
               signs |-> 0, writes |-> 0, applied |-> 0, inUse |-> FALSE]
    /\ head = 0 /\ blob = TRUE /\ early = FALSE
    /\ replica = [seen |-> 0, query |-> "none", rejoined |-> FALSE]
    /\ watch = [phase |-> "idle", pzxid |-> 0, cversion |-> 0, signs |-> 0,
                writes |-> 0, behind |-> FALSE, elapsed |-> 0]
    /\ ghost = [since |-> 0, back |-> FALSE, wrong |-> FALSE, damaged |-> FALSE]

Behind == head > node.applied + Limit

Commit ==
    /\ head < 3 /\ head' = head + 1
    /\ UNCHANGED <<node, blob, replica, watch, early, ghost>>

Apply ==
    /\ node.open /\ replica.seen < head
    /\ replica' = [replica EXCEPT !.seen = @ + 1]
    /\ UNCHANGED <<node, head, blob, watch, early, ghost>>

\* The replica may not know yet that its epoch was closed.
Begin ==
    /\ replica.query = "none" /\ replica.seen = 0 /\ ~replica.rejoined
    /\ replica' = [replica EXCEPT !.query = "pinned"]
    /\ UNCHANGED <<node, head, blob, watch, early, ghost>>

\* Keeper drops the ephemeral node. Only cversion shows it.
Leave ==
    /\ node.open /\ node.active
    /\ node' = [node EXCEPT !.active = FALSE, !.cversion = @ + 1]
    /\ ghost' = [ghost EXCEPT !.since = 0]
    /\ UNCHANGED <<head, blob, replica, watch, early>>

Return ==
    /\ node.open /\ ~node.active /\ node.pzxid < 2
    /\ node' = [node EXCEPT !.active = TRUE, !.pzxid = @ + 1, !.cversion = @ + 1]
    /\ ghost' = [ghost EXCEPT !.since = 0, !.back = TRUE]
    /\ UNCHANGED <<head, blob, replica, watch, early>>

\* Position and in_use of one moment. A replica writes them only while its
\* active exists. Close does not rely on that, so a faulty one is allowed.
Publish ==
    LET pin == replica.query = "pinned" /\ replica.seen >= 1
    IN /\ node.open
       /\ node.applied # replica.seen \/ node.inUse # pin
       /\ node' = [node EXCEPT !.applied = replica.seen, !.inUse = pin,
                               !.writes = @ + 1, !.cversion = @ + 1]
       /\ UNCHANGED <<head, blob, replica, watch, early, ghost>>

\* An earlier look at the positions. Only EarlyLag trusts it.
Look ==
    /\ Fault = "EarlyLag" /\ watch.phase = "idle" /\ ~early
    /\ Behind /\ early' = TRUE
    /\ UNCHANGED <<node, head, blob, replica, watch, ghost>>

Watch ==
    /\ watch.phase = "idle" /\ node.open
    /\ ~node.active \/ Fault = "EarlyStart"
    /\ watch' = [phase |-> "watch", pzxid |-> node.pzxid, cversion |-> node.cversion,
                 signs |-> node.signs, writes |-> node.writes, elapsed |-> 0,
                 behind |-> IF Fault = "EarlyLag" THEN early ELSE Behind]
    /\ ghost' = [ghost EXCEPT !.since = 0, !.back = FALSE]
    /\ UNCHANGED <<node, head, blob, replica, early>>

\* Without active a connected replica gives a sign, also while Keeper
\* refuses everything that needs memory.
Tick(connected) ==
    LET sign == connected /\ ~node.active
    IN /\ watch.phase = "watch" /\ watch.elapsed < Cutoff
       /\ watch' = [watch EXCEPT !.elapsed = @ + 1]
       /\ node' = IF sign THEN [node EXCEPT !.signs = @ + 1, !.cversion = @ + 1] ELSE node
       /\ ghost' = [ghost EXCEPT !.since = IF connected \/ node.active THEN 0 ELSE @ + 1]
       /\ UNCHANGED <<head, blob, replica, early>>

\* One multi. Everything above can happen before Keeper executes it. It
\* never removes active, and Keeper keeps a node that still has a child.
Close ==
    LET same == CASE Fault = "SkipChildren" -> TRUE
                  [] Fault = "Cversion" -> node.cversion = watch.cversion
                  [] OTHER -> node.pzxid = watch.pzxid
        silent == node.signs = watch.signs \/ watch.behind \/ Fault = "SkipSign"
        unwritten == node.writes = watch.writes \/ Fault = "SkipPosition"
        allowed == ghost.since >= Cutoff \/ (Behind /\ ~ghost.back)
    IN /\ watch.phase = "watch" /\ watch.elapsed = Cutoff
       /\ IF same /\ silent /\ unwritten /\ ~node.active
          THEN /\ watch' = [watch EXCEPT !.phase = "closed"]
               /\ node' = [node EXCEPT !.open = FALSE, !.inUse = FALSE]
               /\ ghost' = [ghost EXCEPT !.wrong = ~allowed]
          ELSE /\ watch' = [watch EXCEPT !.phase = "refused"]
               /\ ghost' = [ghost EXCEPT !.back = @ \/ node.active]
               /\ UNCHANGED node
       /\ UNCHANGED <<head, blob, replica, early>>

\* The same process joins again under a new epoch, which is open.
\* A query from before can still run.
Rejoin ==
    /\ ~node.open /\ ~replica.rejoined
    /\ replica' = [replica EXCEPT !.rejoined = TRUE]
    /\ UNCHANGED <<node, head, blob, watch, early, ghost>>

Clean ==
    /\ blob /\ head >= 1
    /\ ~node.open \/ (node.applied >= 1 /\ (~node.inUse \/ Fault = "IgnoreUse"))
    /\ blob' = FALSE
    /\ UNCHANGED <<node, head, replica, watch, early, ghost>>

\* An object that a query needs is lost although its epoch is open.
Damage ==
    /\ blob /\ node.open /\ replica.query = "pinned"
    /\ blob' = FALSE /\ ghost' = [ghost EXCEPT !.damaged = TRUE]
    /\ UNCHANGED <<node, head, replica, watch, early>>

\* A missing object is legal only because the epoch of the query, not of
\* the table, was closed.
Read ==
    LET open == \/ node.open /\ Fault # "HideDamage"
                \/ Fault = "TableEpoch" /\ replica.rejoined
                \* Without sync a Keeper node that lags still shows it.
                \/ Fault = "NoSync"
    IN /\ replica.query = "pinned"
       /\ replica' = [replica EXCEPT !.query =
              IF blob THEN "rows" ELSE IF open THEN "corrupted" ELSE "readonly"]
       /\ UNCHANGED <<node, head, blob, watch, early, ghost>>

Next ==
    \/ Commit \/ Apply \/ Begin \/ Leave \/ Return \/ Publish \/ Look \/ Watch
    \/ Close \/ Rejoin \/ Clean \/ Damage \/ Read
    \/ \E connected \in BOOLEAN : Tick(connected)

Pinned == replica.query = "pinned" /\ ~blob => ~node.open \/ ghost.damaged
Allowed == ~ghost.wrong
\* Only a reconnect, a new position or a sign within the limit may refuse.
Bounded == watch.phase = "refused" =>
    ghost.back \/ node.writes # watch.writes \/ (node.signs # watch.signs /\ ~watch.behind)
Reason == /\ replica.query = "corrupted" => ghost.damaged
          /\ replica.query = "readonly" => ~node.open
NoLagWitness == Fault # "LagProbe" \/ ~(watch.phase = "closed" /\ node.signs = 2)
NoReaderWitness == Fault # "ReaderProbe" \/ ~(replica.query = "readonly" /\ replica.rejoined /\ node.applied = 1)
=============================================================================
