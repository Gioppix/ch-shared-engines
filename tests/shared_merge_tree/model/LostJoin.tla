------------------------------ MODULE LostJoin -----------------------------
EXTENDS Naturals, Sequences

\* A process had an epoch and wants to join again. Before that it compares
\* Keeper with what it remembers. Keeper can go back once to an earlier
\* moment, and the others go on from there. Ids are never used twice.
CONSTANT Fault
MaxLog == 4
VARIABLES keeper, saved, restored, replica, next, lost
\* An entry is its id and whether it is still there. Trimming keeps the slot.
Entry(id) == [id |-> id, there |-> TRUE]
Fresh(id) == [table |-> 1, epoch |-> "none", log |-> <<Entry(id)>>]

Init ==
    /\ keeper = Fresh(0) /\ saved = Fresh(0)
    /\ restored = FALSE /\ next = 1 /\ lost = FALSE
    /\ replica = [phase |-> "new", applied |-> 0, acked |-> 0, ids |-> <<>>, tried |-> FALSE]

Newest(k) == Len(k.log)
Extend(k) == [k EXCEPT !.log = Append(@, Entry(next))]
\* What the replica has seen, by number. It remembers only the ids of the
\* highest applied and the highest acknowledged entry.
Learn(ids, k) == [n \in 1..Newest(k) |-> IF n <= Len(ids) THEN ids[n] ELSE k.log[n].id]

Save ==
    /\ ~restored /\ saved # keeper
    /\ saved' = keeper
    /\ UNCHANGED <<keeper, restored, replica, next, lost>>

Join ==
    /\ replica.phase = "new" /\ ~restored
    /\ keeper' = [keeper EXCEPT !.epoch = "open"]
    /\ replica' = [replica EXCEPT !.phase = "joined", !.applied = Newest(keeper), !.ids = Learn(@, keeper)]
    /\ UNCHANGED <<saved, restored, next, lost>>

\* The answer does not wait until the own entry is applied.
Insert ==
    /\ replica.phase = "joined" /\ ~restored /\ Newest(keeper) < MaxLog
    /\ keeper' = Extend(keeper) /\ next' = next + 1
    /\ replica' = [replica EXCEPT !.acked = Newest(keeper'), !.ids = Learn(@, keeper')]
    /\ UNCHANGED <<saved, restored, lost>>

Apply ==
    /\ replica.phase = "joined" /\ ~restored /\ replica.applied < Newest(keeper)
    /\ replica' = [replica EXCEPT !.applied = @ + 1, !.ids = Learn(@, keeper)]
    /\ UNCHANGED <<keeper, saved, restored, next, lost>>

Other ==
    /\ Newest(keeper) < MaxLog
    /\ keeper' = Extend(keeper) /\ next' = next + 1
    /\ UNCHANGED <<saved, restored, replica, lost>>

Leave ==
    /\ replica.phase = "joined"
    /\ replica' = [replica EXCEPT !.phase = "away"]
    /\ UNCHANGED <<keeper, saved, restored, next, lost>>

Known == IF replica.acked > replica.applied THEN replica.acked ELSE replica.applied

Restore ==
    /\ ~restored /\ replica.phase \in {"joined", "away"} /\ keeper.table = 1
    /\ restored' = TRUE /\ keeper' = saved
    /\ replica' = [replica EXCEPT !.phase = "away"]
    /\ lost' = (saved.epoch = "none" \/ Newest(saved) < Known \/ (replica.tried /\ saved.epoch = "open"))
    /\ UNCHANGED <<saved, next>>

\* The closure is an entry as well, so there must be room for it.
Close ==
    /\ replica.phase = "away" /\ keeper.epoch = "open" /\ Newest(keeper) < MaxLog
    /\ keeper' = [Extend(keeper) EXCEPT !.epoch = "closed"] /\ next' = next + 1
    /\ UNCHANGED <<saved, restored, replica, lost>>

\* Only the open epoch of this replica holds an entry back. The head stays.
Trim ==
    /\ keeper.epoch # "open" /\ replica.phase = "away"
    /\ \E n \in 1..Newest(keeper) - 1 :
        /\ keeper.log[n].there
        /\ keeper' = [keeper EXCEPT !.log[n].there = FALSE]
    /\ UNCHANGED <<saved, restored, replica, next, lost>>

\* Another table takes the path after a drop.
Reuse ==
    /\ replica.phase = "away" /\ keeper.table = 1 /\ keeper.epoch # "open"
    /\ keeper' = [Fresh(next) EXCEPT !.table = 2] /\ next' = next + 1
    /\ UNCHANGED <<saved, restored, replica, lost>>

\* The replica has seen the proof that its epoch was closed, and the parts
\* from before can be deleted. The request for its next join never arrived,
\* so the epoch of that one does not exist.
TryJoin ==
    /\ replica.phase = "away" /\ keeper.epoch = "closed" /\ ~replica.tried
    /\ replica' = [replica EXCEPT !.tried = TRUE]
    /\ UNCHANGED <<keeper, saved, restored, next, lost>>

Finding(k) ==
    LET n == IF Fault = "OnlyApplied" THEN replica.applied ELSE Known
        there == n <= Newest(k)
    IN \/ k.epoch = "none" /\ Fault # "NoEpoch"
       \/ replica.tried /\ k.epoch = "open" /\ Fault # "Reopen"
       \/ replica.tried /\ Fault = "Tried"
       \/ ~there /\ Fault # "NoHead"
       \/ there /\ k.log[n].there /\ k.log[n].id # replica.ids[n] /\ Fault # "NoId"
       \/ there /\ ~k.log[n].there /\ Fault = "Missing"

\* One session after sync. Without it the replica can see the state from
\* before its first join. An open epoch is compared elsewhere (LogIdentity),
\* unless the replica knows that it was closed.
Return ==
    /\ replica.phase = "away" /\ (keeper.epoch # "open" \/ replica.tried)
    /\ \E k \in IF Fault = "NoSync" THEN {keeper, Fresh(0)} ELSE {keeper} :
        replica' = [replica EXCEPT !.phase =
            IF k.table # 1 /\ Fault # "NoMarker" THEN "other"
            ELSE IF Finding(k) THEN "refused" ELSE "rejoined"]
    /\ UNCHANGED <<keeper, saved, restored, next, lost>>

Next ==
    \/ Save \/ Join \/ Insert \/ Apply \/ Other \/ Leave \/ Restore
    \/ Close \/ Trim \/ Reuse \/ TryJoin \/ Return

\* The design accepts one gap. The epoch survives in the restored state, and
\* the lost number was used again and trimmed before the replica returned.
Gap == /\ saved.epoch # "none" /\ Known <= Newest(keeper)
       /\ ~keeper.log[Known].there /\ keeper.log[Known].id # replica.ids[Known]
\* Only a closure is lost that the process had seen, and somebody has closed
\* the epoch again before it looks.
Again == /\ replica.tried /\ saved.epoch = "open" /\ keeper.epoch = "closed"
         /\ Newest(saved) >= Known
Noticed == replica.phase = "rejoined" => ~lost \/ Gap \/ Again
NoAlarm == replica.phase = "refused" => lost
NoGapWitness == Fault # "GapProbe" \/ ~(replica.phase = "rejoined" /\ lost /\ ~Again)
NoAgainWitness == Fault # "AgainProbe" \/ ~(replica.phase = "rejoined" /\ lost /\ ~Gap)
NoCloseWitness == Fault # "CloseProbe" \/
    ~(replica.phase = "refused" /\ keeper.epoch = "closed" /\ saved.epoch = "open" /\ Known < Newest(keeper))
=============================================================================
