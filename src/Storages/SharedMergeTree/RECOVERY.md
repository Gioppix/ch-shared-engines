# `SharedMergeTree`: recovery after a loss of Keeper

This document extends `ARCHITECTURE.md` in the same directory. "Section" followed by a number means a section there. The layout constraints C1 to C13 in section 19 are what this design needs from the first format version.

**Status on 2026-12-31:** built for tables that are created with it, R1 to R6b and R9 in "Order of the work". New tables have it by default, and its format is frozen. This document also describes what does not exist:

- turning recovery on or off for a table that exists, and a move of parts between two tables if one of them has recovery. Both are refused and not planned, see "Interaction with garbage collection"
- lightweight updates, which the first table below names. They are refused
- joining from `segment` objects, see "Joining with many parts"
- `SYSTEM RESTORE REPLICA ... FROM DROPPED`, the way back after a `DROP TABLE` by mistake

Keeper with three nodes survives the loss of one. This document is about losing all of them, or getting an old snapshot back.

**What is promised**

| Data | After recovery |
|---|---|
| Inserts up to the recovery position | back, automatically |
| Inserts acknowledged after it, normally those of about the last 30 s | **not back by themselves.** The blobs are found and offered as detached parts, and the rows come back only when the operator attaches these parts (step 5 of "Operator procedure") |
| `DROP`, `TRUNCATE`, `DETACH`, `ATTACH`, `RESTORE`, `REPLACE`, `ALTER`, mutations, `KILL MUTATION`, lightweight updates and deletes, `DROP TABLE`, `OPTIMIZE` | an acknowledged statement is never undone. A statement that has waited for its mutation or merge returns when the object storage has the result, too |
| `MOVE PARTITION TO TABLE` | the same, and it happens in both tables or in neither |
| Merges and mutations of single parts after the position, if nobody has waited for them | run again, their sources are still there. With a function that is not deterministic, a repeated mutation can give another result than queries saw before |

**What it costs**

| Action | Additional cost |
|---|---|
| Insert of a part with one object, the normal case of packed storage | none |
| Insert of a part with several objects, for example with projections | 1 `PUT` for a manifest, unless the part has one anyway |
| `CREATE` of the first replica | 3 `PUT`, 3 `GET`, 1 `HEAD` and 2 `LIST`, nearly all one after the other. The first such table of a server process in each bucket also tests conditional writes, with 5 requests more |
| `DROP` of the last replica | 2 `PUT`, 4 `GET`, 4 `HEAD` and 2 `LIST` |
| A statement of the third row | 1 `PUT` and 1 `HEAD` before it returns, and the same again if it has waited for a mutation (`mutations_sync`, `alter_sync`, `lightweight_deletes_sync`) |
| A move between two tables | up to 2 deltas, 1 `op` object and 1 `GET` |
| In the background | 1 `PUT` and 1 `GET` for each period with commits, a base now and then, and 1 `PUT` for each period and `<root>` (`alive`) |
| Joining, and each new session of a process that writes deltas | 1 `LIST`, 1 `GET` for the newest delta or the head of the newest base |
| A server that commits, for each table | 2 `GET` in at most four minutes, for the end of the generation and for `end` |
| A further replica: `CREATE TABLE`, or `SYSTEM RESTORE REPLICA` that joins again | 1 delta, and the statement waits for it. A new server with 1,000 tables writes 1,000 |
| Marks, for each `<root>` and place, however many tables there are | 1 `PUT` in 30 seconds, and 1 more if the server has not seen the previous mark. For each server that has something to delete, 1 `LIST` and 3 requests to Keeper in five minutes |

**The 30 s are a schedule, not a limit.** While object storage throttles or fails, the recovery position falls behind. The delay is the age of the first entry that it lacks. It is shown as `recovery_delay` in `system.shared_merge_tree_epochs`, and the metric `SharedMergeTreeMaxRecoveryDelay` raises an alert. Both also show for how long the server knows that an object of the chain is damaged, because then the table cannot be recovered either. The log then grows, and beyond the limit of section 10 inserts are delayed and then rejected. Inserts never wait for the position, and no setting changes that. **A table that was created with a period of 0 has no recovery:** only the object `table` is written, and neither statements nor cleaning wait. Only the value at `CREATE` decides that.

## What is written

Objects under `<disk prefix>/recovery/<incarnation>/`. None is ever rewritten, except `alive`, which decides nothing.

| Object | Content | Written |
|---|---|---|
| `table` | `T`, `<root>`, `root id`, shards, creation time. This is the marker of section 4 | at `CREATE`, or by a recovery |
| `delta-<generation>-<from>` | the log entries after `from`, as they are in Keeper, up to the head at that time, or fewer if they have more than 8 MB. **Written once** | every period if there are new entries (`shared_merge_tree_recovery_period_seconds`, 30 by default, and 0 means no recovery), and by each statement of the third row above before it returns. The code waits after every commit, except where it says that this is an insert, a merge or a mutation of a part |
| `base-<generation>-<position>-<id>` | a later state, always at the last position of a delta: the `id` of the entry there, schema, names of live parts, detached parts, unfinished mutations, `next` and `altered` of `T/mutations`, tokens, epochs with their marks | after as many entries as a tenth of the live parts, but at least 1,000, or after 1,000 deltas, whoever has written them. By the replica that has written the newest state. The others only after twice as many, if they have written the last delta, so usually only one server does this work, and another one takes over if that one is gone or cannot do it. This only saves work: two that write at once do no harm. In a task of its own, because meanwhile the log has to be written. It reads at most 10,000 deltas at once |
| `segment-<generation>-<position>-<id>-<number>` | records of up to 1,000 parts. The name begins with the one of its base | before its base. Never used by another one |
| `predecessors` | all incarnations before this one. **Permanent** | by a recovery, before it copies anything |
| `generation-<generation>` | how this generation ended: `closed` or `disabled`. **Written once, permanent** | by a recovery, or when recovery is turned off |
| `attempt-<incarnation>` | the `root id` of the attempt: somebody tried to recover this incarnation as that one. **Permanent** | by a recovery, as its first object |
| `first-<generation>-<position>-<id>` | a **candidate** for the first state of a generation, with the content of a base. It never counts by itself | when recovery is turned on, or by a recovery |
| `start-<generation>` | the name of the one candidate that this generation starts with. **Written once, permanent** | when recovery is turned on, or by a recovery |
| `scratch-<id>` | the object that proves conditional writes. Nobody reads it later. It is deleted at once, or together with the incarnation if that fails. If the server is killed in between, and the table does not exist in Keeper yet, its 5 bytes stay for ever | before the first object that decides something, by `CREATE` only for the first table of a server process in the bucket |
| `end` | how this incarnation ended. **Written once, permanent** | by `DROP TABLE` or by a recovery |

A log entry describes its change completely (C1). A new base is folded from the last base and the deltas, not read from Keeper, so comparing the two is a real test. Only the first base of a generation is read from Keeper. The fold **removes the tokens inside a void range** when it applies the entry, so a base contains only valid tokens and needs no void ranges. It evicts old tokens **by their number only, in the order of the log**. The time limit of tokens depends on the clocks of hosts and is not used here. So a state also has tokens that Keeper has forgotten long ago, up to `replicated_deduplication_window` of them, and a recovery writes all of them as new ones. **After a recovery, an insert with the same rows as a much older one is taken for its repetition:** it returns without an error and adds nothing. That lasts until the cleaner removes the token, so for `replicated_deduplication_window_seconds` after the recovery, one hour by default, and longer in a table with few inserts. An insert that is really repeated is never added twice. The page for users says how to avoid this. A later version can add the time of a token as a key with `x-`, if that is worth it.

**Use of the resolved mark** (section 10). A base keeps, for every epoch the table ever had, whether it is closed, its highest mark for kind `i`, and the committed uids of kind `i` at or above that mark. All commits below the mark have earlier entries, so a state that contains the entry contains them too. The marks are separate for each kind because a merge can run for hours: with a common mark, every insert of those hours would be listed. An epoch needs one short line, which is never forgotten.

This closes a gap: the blob of an insert that was committed, dropped and cleaned can appear again when a delayed duplicate `PUT` lands. By then no removal record is left. But its counter is below the mark, or it is listed as committed, so recovery does not offer it.

An insert that was discarded at or above the mark is not recorded, so recovery may offer its blob if it still exists. That is allowed: it was never acknowledged, no statement removed it, and the operator decides. The opposite mistake, a mark that is too high, would hide an acknowledged insert, and I27 forbids it.

Any replica may write a delta, and no lease is needed: `T/recovery` itself says who does it. Every replica reads it together with the log, in the same request, and looks at its version a few times in each period, if it has applied entries that are not written yet. The one that wrote the last delta writes again when it has seen no change for a whole period, and the others only after a third of a period more. So they see a change with the next entry of the log before it is their turn, and another one takes over after at most two periods if the writer is gone. With the same time for all, two replicas that have written at once would do so again in each period, because both begin to wait when they have finished. **After 20 deltas the writer can change**, whenever the version of `T/recovery` can be divided by 20, which everybody sees. Otherwise one server would write for all tables that it has created or changed, as long as it lives. A hash of the table and this version decides whether it changes, in half of the cases: the last writer does not take part, so with a change each time, two servers would give all their tables to each other again and again. At a change the others come first, after two thirds of a period and a part of the last third that a hash of the table, the epoch and the position decides. So it is another server for each table and each change, without a request more, and the delta does not come later than usual. The one that wrote the last delta waits a third longer that time, but not if it came first itself at the change before, because nobody else did. So a table with a single replica waits longer only once after each start. A statement that waits for its delta writes it itself, and so it takes the table to its own server until the next change. A table that gets an insert less often than about every 15 seconds mostly stays with its writer, because the others see the last delta only with the next entry. The new states stay with the replica that has written the newest one (see the table above), because they are rare. **Only a join does not wait for the period:** in each new session, and after a statement has given up waiting, a server looks once whether the entries that are not written yet have a join, and then writes at once. If no entry has come since the last delta, a replica only finds out with the read before its own delta that another one was faster, and then it writes nothing. If two write at once, one of the requests is refused, and that does no harm. So a table in use costs two requests to Keeper in each period, no matter how many replicas it has: one reads the log, and one sets the position. For that, a delta ends with the newest entry that the writer knew when it began, and what comes meanwhile waits for the next period.

1. Read `T/recovery` with its version, and the entries after its position. **If `T/replaced` exists, write nothing.** It is read in the same multi-read as the last of these entries, so this costs no request. So no delta contains an entry from after that node: a replica that joins then closes its earlier epoch, and a recovery that is repeated must not see that. Write `delta-<generation>-<position>`, by a request that fails if the object exists. If it exists, another writer was faster: read it, compare it with the log as described below, and use its last position. One delta serves all statements whose entries it contains.
2. **Look** for `generation-<generation>`. If it says `closed`, somebody is recovering this incarnation: stop the whole table with `T/replaced`, see below.
3. One multi: check `table-<incarnation>`, and set `T/recovery` to the last position of the delta at the version from step 1.

**In a `Replicated` database**, the worker of the database waits instead of the statement, and reports the statement only after that, on every replica (section 7 of `ARCHITECTURE.md`).

**A delta ends after 8 MB of entries**, but it always has at least one, and the next one goes on from there, until every waiting statement has its entry. If the table has to stop before that, the statement throws `UNKNOWN_STATUS_OF_TRANSACTION` and says that its change was committed in Keeper. It must not throw an error that means "nothing was committed", because the statement or the client would do the same again. Deltas are written once, so they need a single `PUT` (see "Conditional writes are proven"), and that has a limit of size. After the object storage was away for some time, all entries up to the head can be more. Such a write would be refused each time: the position would stand still, and the statements would wait for good. Bases and segments decide nothing, so they need neither the condition nor a single `PUT`.

**If Keeper has lost an entry after the recovery position, the position stands still for good.** Nobody removes these entries, so this is only known from changes by hand. What comes before the hole is still written. Nothing is written over it: a recovery would bring back a table that lacks a change, and nobody would know. Instead, everybody learns about it. The delay counts from the first entry after the hole. A statement that waits ends with `UNKNOWN_STATUS_OF_TRANSACTION` and the name of the entry. `zookeeper_exception` in `system.replicas` has the same message. `DROP TABLE` refuses until the operator has made a copy and written `end` by hand, see "An entry of the log is missing" in `RUNBOOK.md`. A request for the next entries shows a hole only if a later entry is in it. So if a writer finds nothing although it knows a later entry, it asks Keeper to `sync`, and then reads the marker, `T/recovery`, `T/replaced` and the next entry in one request. If this is still the same table with the same position, the entry is lost. A statement also ends with this error if the delta that comes next is there already and is damaged, because this does not pass either.

**A base has its own segments.** Otherwise records could be lost: a slow writer decides to use a segment of the old base again, a faster one writes a newer base and deletes the old one with this segment, and then the base of the slow writer arrives at a later position and is the one that counts. No check before its `PUT` helps, because the `PUT` can be on its way for long. For the same reason nobody deletes a segment because no base names it: that base can be on its way. The name says where a segment belongs, and that decides. The price is that each base writes all records again, about 40 MB for 100,000 parts (*estimate*), once in 10,000 entries. The segments are copied one by one, so all records are never in memory at once.

**What is deleted after a new base:** every state, segment and delta **strictly below** the position of the state before it, and never above the state that the writer of this base has replaced. If there is none, nothing. Two newer bases of others can arrive while this writer works. If Keeper has started with an older copy meanwhile, the delta at the position of that copy has to stay, because only it shows which entries are lost: without it, a server could write this delta again with other entries (found by a model). The state that was replaced was there when its writer has read Keeper, so the base stops whoever has an older position than that. What stays goes with the next base. What lies below the newest base is ignored, also if it arrives late, so the order of the deletes does not matter, and a late object goes with the next base. **The state before the newest one and everything since then are a second copy.** If the newest base or one of its segments is damaged, an operator can take this base away, and then the chain begins with the older state and comes to the same entry. No reader does that by itself. Nothing at the same position is deleted. Two replicas can write a base there at the same time, the one with the smaller `<id>` counts, and that can be the later one. Between the durable base and the first delete there is a look for `closed`: whoever closes the generation later lists later, and finds the new base. The emergency brake `shared_merge_tree_delete_objects` also keeps these objects.

**There is only one chain.** What follows a position is decided by one object, like every other question here. But deltas are deleted one day, so the chain needs a floor that is never missing:

- **Which bases count.** The first state of a generation is the candidate that `start-<generation>` names. All other candidates are ignored for good, wherever their position is. A later base counts only at the last position of a delta of this chain. These positions are the same for everybody, because deltas are written once. So no base can lie in the middle of a delta and hide the rest of it. A base is written only after a read of `T/recovery`, in the same generation, has shown its position or a higher one. Otherwise the chain could end for good: a writer stops between its delta from 110 to 120 and the new position. Another process folds this delta into a base at 120 and deletes it. The next writer reads the position 110, and its new `delta-<generation>-110` succeeds, because the old one is gone. It lies below the base, so everybody ignores it, and nobody ever writes a delta from 120. But the position goes on, entries are trimmed and blobs are deleted. With the rule, the position is never below the newest base, so the delta at the position is never one that was deleted. **Whoever writes a base reads up to a fixed end:** first the position in Keeper, then the list. Each position that Keeper has shown is the end of a delta, and the list has everything up to it. Under load, others write deltas faster than one server can follow them, and without a fixed end no base would ever be ready (found by verify). The names show whether a base is due, before any delta is read.
- **Where the chain starts.** At the newest base that counts, or at the first state if there is none. Every state contains its position and the `id` of the entry there. An older state or delta is deleted only after two newer states are durable.
- **How it goes on.** From delta to delta. Each delta contains the `id` of the entry at its beginning, which has to equal the one where the chain has arrived. Deltas that begin below the start of the chain are ignored by everybody, also if a delayed request writes one again after it was deleted. Such a delta can end earlier than the deleted one, but also later, if its writer had read the log later. So it says nothing about a base. Its writer cannot do harm with it either: `T/recovery` has another version by then, so step 3 fails and no statement returns because of that delta.

All readers use one function for this: recovery, folding, joining from segments, audits and the system table. None of them chooses a state by its position alone. **Only a recovery reads to the real end,** after it has closed the generation, because nobody writes any more then. Everybody else can meet a table in use, and stops at the end of the first list, or before. The function ends with **a second list**: if the chain now begins with another object, it starts again. A base can replace the beginning while it is read, and a delayed writer can then create a deleted delta again, with an earlier end. An incomplete list proves nothing, so it throws. A list of several pages does not show one moment. So if a delta seems to be missing between others, one more list has to show the same beginning before this counts as damage. The same holds for a segment that is missing.

Whoever only needs the end, as each new session of a replica, does not read all deltas: the names in the list show which one is the last before the position in Keeper.

**If this last object before the position is damaged, the table goes on.** It is a delta that begins before the position, or a state at the position. Keeper only gets a position at which a delta ends, the next one begins there, and no name lies between. So the name alone proves that the chain goes that far, and only the `id` of the entry is unknown. If there is a next delta, its `from id` takes that place in the comparison. While the object is damaged:

- Queries, inserts, merges, new replicas, copies of partitions and `DROP TABLE` work, and deltas are written. So statements that wait for the object storage return.
- No base is written, because that reads the whole chain. So nothing older is deleted either. No sweep deletes objects that seem to belong to nobody.
- The delay grows from the moment when the damage was found, and the log names the object once in each session. The same if a writer of a base finds a damaged object that is older. The server looks at this object again every ten periods. When it is repaired or replaced, the server reads once everything that a recovery needs. If another object is damaged, the delay goes on growing, and the log names that one. **Only the server that has found the damage shows it, and only until it restarts or attaches the table again.** A new session reads nothing but the last object, and that can be a newer delta. Then the next writer of a base finds the damage again, which can take 2,000 entries. `system.shared_merge_tree_recoverable` reads everything, so it always shows whether the table can be recovered.

**A damaged delta that begins at the position of Keeper or after it stops the table.** It can have entries that Keeper has lost, and nobody can tell. The error says what an operator can do. **A missing object stops it, too:** then it can also be another or an older bucket, and the names prove nothing. The same for a damaged `start`, `generation` or `end`, because these decide something. They have a few known values, so an operator can write them by hand.

**The end of the chain is compared with Keeper**, by every process in every new session before it commits anything and before it asks Keeper about commits whose outcome is unknown, and by every join before it takes an epoch. Keeper would deny a commit that it has lost, and the replica would delete objects that the state in the object storage needs. `T/recovery` therefore also contains the `id` of the entry at its position. Other writers may make progress during the comparison, and the Keeper node may lag behind. So Keeper is judged only by what it shows **after** the end of the chain was seen:

1. Read the marker and `T/recovery` with its version.
2. Read the chain from this position to the end of the first list, position `P`. Others can write deltas faster than one server can follow them, so the real end would never come under load. If the second list shows another beginning, start again at 1.
3. In the same session `sync`, and then read the marker, `T/recovery` (position `K`) and **all entries of the log after `K` up to `P`**. If they do not fit into one multi-read, the last one contains the marker and `T/recovery` again. Entries read before this `sync` prove nothing if they are missing. A delta is written only from committed entries, so after the `sync` Keeper has to show all of them.
4. If the marker or the generation differs between 1 and 3, if the session changed, or if an object disappeared in step 2, nothing is proven: start again at 1. Otherwise judge by this table.

**A new position alone does not invalidate what was read.** Under load there is always a new one, and a server that began again each time had its table readonly for as long as the load lasted (measured: 42 s at 6 deltas per second). Whoever has moved the position in this Keeper has compared the delta at the old one with the log before, and the delta was still there, see "What is deleted after a new base". So if the version is higher in step 3, and the chain has the `id` that step 1 has shown at its position, only what comes after the new position `K` is left to compare. If `K` is above `P`, nothing is left. If `K` is at the end of a delta that was read, the table is judged by the `id` there and the entries after it. Everything else says nothing about Keeper, for example a base above the old position, and begins again at 1. The model `ValidateLoad` has this rule.

This comparison applies only while the state is `on` or `stopping`. While it is `starting`, `start-<generation>` may not exist yet. Then there is no chain, and a missing one is not a loss: whoever finds this goes on with turning recovery on. For a table that is created with recovery on, this happens before anybody joins.

| | Meaning | Action |
|---|---|---|
| `K = P`, same `id` | normal | go on |
| `K < P`, and all entries after `K` up to `P` are in the log with the ids of the deltas | normal: a writer stopped after its delta | look for `closed`, then set `T/recovery` to `P` at the version from step 3, like every writer |
| anything else. Also a base that counts and lies above `K` | Keeper went back in time. The entries after `K` cannot have been trimmed, so a missing or different one was lost. And `T/recovery` had already passed every base | the table stays readonly and has to be recovered |

So the old and the new history can never stand next to each other, and the difference is noticed even if no process remembers anything, as far as the lost entries had reached a delta. Entries that were trimmed are never needed for this.

**`T/replaced`: the whole table stops, not only one replica.** The replica that finds `closed` creates this node, which is never removed. The multi checks `table-<incarnation>` and that `T/recovery` still has the generation that was closed. So a delayed one cannot stop a new table at the same path, or a later generation. While recovery is on, **every commit checks that `T/replaced` does not exist**, except `DROP TABLE` and a join. A server that starts later still has to show the rows, so its replica joins, closes its own earlier epoch, and is readonly from the beginning. That is one more check in the multi and no request. All replicas watch it from the moment they have joined or have a new session, and become readonly.

**What is guaranteed, and what is not:**

- *Guaranteed:* after `T/replaced` exists, nothing is committed any more except by a join or a `DROP TABLE` (I34).
- *Limited:* a replica sends a commit only if it has **started** a successful look less than ten periods and less than four minutes ago, by its own monotonic clock. An operator waits five minutes before a recovery, whatever the period of the table is. The minute in between is needed because the two times do not begin together: `alive` can be 30 seconds older than the last look, or more if another server has to take over that task. If its last look is older, for example because the table was idle, it looks once before its next commit. That is one `GET` in four minutes for a replica that writes. If object storage does not answer, the commit is not sent, and the statement gets that error.
- *Not limited:* a commit that was sent in time can be carried out later, and its answer can arrive later still, if a process or a network is paused for long. No clock can prevent that. Such an insert is acknowledged by the old side, and its rows are only there. The table can still be read there, so the operator can copy them. **Only stopping all servers before a recovery rules this out**, and that is the first step of the operator procedure.

`T/recovery` is created with the table and never deleted. Turning recovery on or off changes its `state`, and turning it on raises its `generation`. So its version never starts again, and a delayed step 3 fails after any change of state, and after `DROP` and `CREATE`. The names of bases, deltas and `generation-<generation>` contain the generation.

The log is trimmed only up to `T/recovery`.

## One object for each decision

Every question that two sides could answer differently is decided by **one object that is written once**, by a request that fails if the object exists. Whoever writes it first wins, and everybody else reads what was decided. If a response is lost, the writer reads the object: if it has the own content, the write succeeded. No decision is ever taken back, so it has the same answer for every process, however long it was paused.

| Question | Object | Answers |
|---|---|---|
| May this generation still be used for a recovery, or was recovery turned off? | `generation-<generation>` | `closed` (by a recovery) or `disabled` (by the table) |
| Which state does a generation start with, after recovery was turned on or a table was recovered? | `start-<generation>` | the name of one candidate |
| How does the incarnation go on? | `end` | `dropped`, or `successor` with the new incarnation. Both with the `root id` of the side that decided |
| Can a table that was dropped still come back? | `after-drop`, only if `end` says `dropped` | `deleted`, written by the cleaner before it deletes the first object, or `successor` with the new incarnation. Both with the `root id` of the side that decided |

**`generation-<generation>` is also the fence** against the old side. Several recoveries may find `closed`, that is the same answer for all. The old side writes its state first and then looks for this object. A recovery writes `closed` first and then lists the states. Object storage is strongly consistent, so either the recovery sees that state, or the old side sees `closed` and does not act on it. So nothing is deleted that a recovery could still need. Once a generation is closed, the table stays readonly in the old Keeper, even if no recovery is ever completed. It then has to be recovered, or dropped.

**Real incarnations.** An incarnation from `CREATE` is real. One with `predecessors` is real only if the `end` of its direct predecessor names it. Otherwise it is a **lost attempt**: it is never listed as recoverable, cannot be recovered by naming it, and is only cleaned up.

The permanent objects stay also after everything else of the incarnation was cleaned: `predecessors`, `attempt-<...>`, `generation-<...>`, `start-<...>`, `end` and `after-drop`. They are small, because a decision only names what was decided. If such an object could be deleted, a request that is still on its way could write it a second time with another content. An old Keeper can come back after any time, with workers that go on where they stopped.

## Moves between two tables

`MOVE PARTITION TO TABLE` changes two tables in one multi, but their recovery positions advance separately. If only the source were durable, the rows would be in neither table after a recovery. If only the destination were, they would be in both. So when recovery is on for both tables, one object decides for both.

Every `<root>` has a random `root id`. It is stored in `<root>/id`, in `T/table-<incarnation>` and in the `table` object, since the configured path of `<root>` can be the same again after a loss of Keeper. Under `<disk prefix>/recovery_cross/<root id>/`:

| Object | Content |
|---|---|
| `op-<fence id>` | the log entries of both tables, with their sequence numbers |
| `closed` | empty. Written once, by the first recovery of any table of this root |
| `cut` | the ids of all moves that count. Written once, after `closed` |

**After the commit of a move**, before the statement returns, or later by any writer of deltas that meets its entry:

1. Write the deltas of both tables up to the entry just before the move. A normal delta never contains the entry of a move that has no `op` object.
2. Write `op-<fence id>`.
3. Look for `closed`. If it exists, stop: this Keeper has been replaced, and neither position ever passes the move. If not, the move is durable for both tables, and later deltas may contain its entries.

**Recovery** of any table of that root first writes `closed`, then lists the `op` objects, then writes `cut`, both with a condition that lets only the first writer win. Every recovery uses the `cut` that exists. So all tables of a root agree on which moves count. For each move in `cut`, a table whose state ends just before its entry applies that entry. If a writer saw no `closed`, its object was written before the list was taken, so the move is in `cut`. If it saw `closed`, the move may or may not be in `cut`, but it was never acknowledged, and both tables decide in the same way.

**Several moves at once.** Step 1 may meet the entry of an earlier move, also one between other tables. Its `op` object has to be written first, so the steps repeat for that move. This cannot go in a circle: both entries of a move are created in one multi, so all tables contain their common moves in the same order, and each step goes to a move that is strictly earlier. Two rules keep this true in the code:

- Any writer may finish any earlier move, whoever started it. All it needs is in Keeper.
- No lock is held while waiting for an earlier move.

An `op` object is deleted when the bases of both tables include its entries. After `closed` exists, no `op` object of this root is deleted any more, since a table that is recovered later may need it. `closed` and `cut` are **permanent**: a writer of the old Keeper may look for `closed` after any time. If only one of the tables has recovery on, there is no `op` object: rows are protected by the table they are in. Two tables on different disks can be moved between only if at most one has recovery on. The multi of the move checks the versions of both `T/recovery` nodes, so the mode cannot change in between. Until this is implemented, a move is refused if one of the two tables has recovery.

## Interaction with garbage collection

The rule in section 10 has one more condition: a part retired by entry `N` is deleted only when `T/recovery` is at or above `N`. **So every blob that the newest recoverable state names exists.** An older state alone may name deleted blobs. So recovery uses the newest one, or an older one only together with all entries since then. If the recovery objects cannot be written, cleaning stops and raises an alert. It does not continue without them.

**References.** The condition belongs to the table whose record is retired. A reference of a record is released only when that record is reclaimable, so only after the recovery position of **its** table has passed it and the generation of that table is not closed. If tables share blobs one day (section 7), this protects the blobs of the other table too.

**Recovery on or off** is a property of each table. `T/recovery` has four states: `off`, `starting`, `on` and `stopping`. A move between two tables commits only if both are `off` or `on`, which it checks in its multi. **Only the first point below is built.** So today a table is `off` for good, or it is `starting` and then `on` for good, and a move needs two tables that are `off`.

- *A table that is created with recovery on* is the simple case, and the first one to be built. `CREATE` puts the feature `recovery` into `T/format` and creates `T/recovery` as `starting` with generation 1, position 0 and the `id` of entry 0. So the `create` entry is the entry `E` of the steps below, and every epoch of the table begins after it. No epoch has to be replaced, and nothing is read from Keeper: the first state is the fold of entry 0 alone. **Whoever wants to join finds `starting` and does this first:** write the state as a candidate, then `start-1`, set `on` in a multi that also checks the marker `table-<incarnation>` by its `czxid`, and read the table again. If `start-1` exists, its state has to be at the position in `T/recovery`, and nothing else is read. **The position stays 0.** The object storage can have deltas already: then another replica was faster, and the multi fails, or Keeper has started with a copy of its data from before `on`. With the end of the chain as the position, the comparison before the join would find that everything fits, and the server would join an empty table. Nobody joins while the state that was read says `starting`, also not after a failed set. So **no epoch exists before `on`, and nothing can be committed**. Otherwise an insert could be acknowledged that no recovery ever finds, because a generation without `start` was never on. `CREATE` returns when the state is `on`. If it fails before that, the table exists without a replica, and the next `CREATE` at this path goes on, whoever sends it. If Keeper is lost between `start-1` and `on`, an empty table can be recovered, which does no harm. This is enough only because the state never goes back: when recovery can be turned off and on again for a table that exists, replicas have joined already, and every commit has to check the state.
- *Turning on* for a table that exists has to draw a line through the history, since entries from before may already be trimmed. It is the same for every generation:
  1. A commit sets `starting` with a new generation, raises the version of `epochs` and appends an entry `E` of the type `empty`. If the table never had recovery, it also adds the feature `recovery` to `T/format` by the rules of section 14. From then on no entry after `E` is trimmed before `T/recovery` covers it, and new epochs are opened only by servers that support recovery.
  2. **Every replica replaces its epoch.** This can happen one after the other, so the table stays available. The documentation of the setting has to say that it joins every replica again and cancels long merges. It ends or discards its open attempts, closes the epoch and joins again. An insert that was uploaded before is uploaded again under the new epoch, now with its tokens. A long merge is cancelled after a time limit. The epoch of a dead replica is closed by a cleaner as usual.
  3. When all epochs from before `E` are closed, the first base is read from Keeper at one position after the last of them was closed, in **one** multi-read: the names in `parts`, `detached`, `log`, `mutations`, `epochs` and `closed_epochs` with its list, `metadata`, `columns`, the content of `mutations` itself, and **with their content** all of `deduplication_hashes` and `block_numbers`. Keeper has a list request that returns names, content and stat together (`LIST_WITH_STAT_AND_DATA`), which recovery therefore requires. So tokens and void ranges come from the same moment, and a token inside a void range is left out of the base. Reading tokens by name later could return a newer token at the same path. Records of parts can be read later, because the record behind a name never changes (I7). If a part is gone by then, an entry after that position removed it, and this entry is still there. The base then moves forward: the entries up to that one are folded into it, as in a join (section 8). So the base always is the state at one position.
  4. In this state, every epoch that is closed by now gets the highest possible mark. Their inserts have no tokens and no manifest, so they must never be offered. Write this state as a candidate `first-<generation>-<position>-<id>`, then `start-<generation>` with its name. If `start-<generation>` exists already, another replica was faster: use the candidate it names, and forget the own one. Set `T/recovery` to `on` with the position and `id` of the candidate that counts, at the version that was read, if it still says `starting`.

  So nothing of an epoch from before is ever offered. Every epoch that is still open began after `E`, and all its commits and marks are in entries that are still there. A cleaner that decided while recovery was off had only parts retired before `E`, and the base does not contain them as live.
  **Every upload in an epoch that was opened after `E`** has its tokens and, with several objects, its manifest, also while the state is still `starting`. So it does not matter if Keeper is lost before the first delta: such an insert can be offered with its tokens like any other.
- *Turning off:* a commit sets `stopping`, so no new move can involve this table. Then **every earlier move of this table is made durable for both tables**, as described above. Only then write `generation-<generation>` with `disabled`, and set `off`. If the object says `closed`, a recovery was faster: stop, the table stays readonly.
- *`DROP TABLE`* of the last replica settles all earlier moves in the same way, after its first multi and before `end` is written. The other table may need entries that the drop removes.

Without this, turning recovery off and on again between the commit of a move and its `op` object would give one table a new base that contains the move, while the other has forgotten it.

## Recovery

`SYSTEM RESTORE REPLICA db.table`, on a readonly replica whose `T` does not exist, is an empty persistent node, or contains a `recovering-<...>` or `abandoning-<...>` node. **There is no way back after step 3:** the old table is readonly from then on, even if this recovery is never finished. The statement says so before it starts. Several servers may run it at once, and it can be stopped and repeated at any step. Steps 1 to 7 are preparation. **Only step 8 decides.**

**If a reservation exists,** its source and new incarnation are used, and the search in step 1 is left out. First read `end` of the source:

- It names this new incarnation with the own `root id`: the decision was made and its answer got lost. The tree is complete, since it is built before the decision. Go to step 9.
- It says anything else: this attempt is lost. **Give up** (see below) and throw.
- It does not exist: go on with step 3.

Otherwise start at the beginning:

1. **Find** the source: an incarnation whose `table` object names this `T`, that is real, has no `end`, and whose newest generation has `start-<generation>` and does not say `disabled`. A generation that has only candidates was never on. If there is not exactly one, throw and list the candidates. The statement can also name one, but only one that meets these conditions.
   **Does this version know the table?** Read its whole chain and apply it, and read all segments. If the state names a feature that this version does not know, or a delta has an entry of an unknown type, throw `UNKNOWN_FORMAT_VERSION`. If something is damaged or missing, throw as well. Until then nothing has been written, neither to Keeper nor to the object storage, so a newer server can still recover the table, and it goes on if its old Keeper comes back. Whoever goes on with the reservation of somebody else does this before step 3.
   **Is the old side alive?** While a Keeper works, one server for each `<root>` rewrites the object `recovery_cross/<root id>/alive` every 30 seconds, right after a successful write to Keeper. If that server cannot reach object storage, another one takes over the task, so that a healthy root does not look dead. Every server also writes it once when it starts. It never creates `<root>`: an empty Keeper would get a root without an `id`, in which nobody can create or recover a table. The bucket's lifecycle rule for old versions should cover `alive`, since it is rewritten about 2,900 times a day. If `alive` of the source's root, or the newest object `first-`, `start-`, `base-` or `delta-` of the source, is younger than five minutes, the statement **refuses**: the table is probably in use under another Keeper, and this server has the wrong configuration or takes part in a drill. The age is the difference of two times from the same response of the object storage. The first and the start objects and the states count because a table that another Keeper has recovered a moment ago has no delta yet. After a real loss of Keeper the operator only has to wait some minutes. **Both times are fixed and not a setting.** The period of a table is a local setting that nobody knows any more after a loss, and `alive` belongs to all tables of the root. If the root of this Keeper is the one of the source, only the nodes of the table are gone, and the message says that the sign comes from the servers of this same root. `SYSTEM RESTORE REPLICA ... FORCE` leaves out this check, here and in step 3, and nothing else. It is only a protection against mistakes: no decision depends on it.
2. **Reserve** the path. The multi follows all rules of `CREATE` in section 8 ("Finding a table at a path"), its fence under `<root>/creating` included. So a delayed reservation cannot take the path later, and the new incarnation is derived in the same way. The rules are: `T` does not exist or is still the same empty node, all ancestors are empty nodes without the names listed there, missing ancestors are created, and `T` does not overlap with `<root>`. It creates `recovering-<new incarnation>`, which contains the source, the new incarnation and the `root id`, **together with `T/format`** and the empty list `T/closed_epochs`. `T/format` names only the feature `recovery`, because the lost table can still get another one until step 3. Step 9 writes the whole list. So from the first moment the path is occupied for `CREATE` at `T` and also below it. `format` stays as part of the published table, or until the last multi of giving up. A repeated statement verifies the reservation and goes on with the same new incarnation. **Every later multi of the recovery checks this node by its `czxid`**, like every marker (section 5). It disappears when the table is published or the attempt is given up. So a worker that was paused can change neither a published table nor a later one at the same path.

   **A lost reply is resolved differently from `CREATE`.** Remove the fence, `sync`, and look at the path again:
   - It is reserved: go on with the incarnation that is found there, whoever has reserved it.
   - A table is there: if it is the successor of the source, the recovery is finished. Otherwise throw.
   - It is free: start again at step 1, later with a new incarnation.

   The registries say nothing here, because the new incarnation is in neither of them before step 9. **No object is deleted**, since another worker may have continued this reservation and written its objects already.
3. **Fence:** if this process has not read the source yet, check first that this version knows the table (step 1). Then write `generation-<generation>` of the source with `closed`. If it says `disabled`, recovery was turned off since step 1: go back to 1. There may be a newer generation. If there is none, **give up** (see below) and throw. What was found in step 1 is only a hint, this answer counts. If the object does not exist yet, look again whether the old side is alive: the reservation can be from an attempt that was interrupted long ago, and somebody can have started the old servers since.
4. **Announce** the attempt in object storage, before any other byte, in this order:

   1. `attempt-<new incarnation>` under the **source**. So everybody who can clean the source finds all its attempts with one `LIST`, also those of a Keeper that is lost,
   2. `predecessors` of the new incarnation,
   3. `table` of the new incarnation. A `table` object without `predecessors` therefore always belongs to a table from `CREATE`.

   Then look for `end` of the source. If it exists and is not the own one, the attempt is lost before it has copied anything: **give up** (see below) and throw.
5. **Read** the state of that generation: the start of the chain, and all deltas to its end, as described in "There is only one chain". Find what is newer, and check and copy it, see "Uncertain inserts" below.

   **Each run of a worker writes under a new epoch**, made as for a join, with the id of the session. Before it copies the first object, it creates `closed_epochs/<its epoch>` in a multi that checks `recovering-<...>` by its `czxid`. If the reply is lost or the node exists already, it takes another epoch, and never goes on with one that it finds. All copies have the kind `c`, those of inserts too. So if the new Keeper is lost as well, the next recovery does not offer the copies of a worker that has lost.

   **A part can also have blobs of another table**, the one before the source, if the source was recovered itself. If that owner is not in `<root>/dropped_tables` of this Keeper, nobody deletes its blobs. The registry is read before the candidate is written, and every multi of step 7 that creates such a reference checks that the owner is still not there. If the owner **is** there, for example because it was released, look for a reference in `<root>/refs/<owner uid>` whose content names the source:

   - There is one: refer to the blob like to any other, and check that node by its `czxid` in the multi that creates the new reference. Nobody releases it, because the generation of the source is closed, and the cleaner of dropped tables keeps every uid that has a reference.
   - There is none, because Keeper came back from an older snapshot: the blob can go at any moment, so the attempt is given up.

   The source itself is not looked up there, `end` decides: a drop writes `end` before it removes any record. If the drop was first, step 8 finds `dropped` and gives up. If the recovery was first, the drop finds a successor and deletes nothing.
6. **Fix the state:** write a candidate for generation 1, position 0 of the new incarnation. It names every part, old and copied. Then write `start-1` with its name. If `start-1` exists already, another worker was faster: **use the candidate it names**. The own one has lost. It stays until the incarnation is cleaned, or is deleted together with old bases, and nobody ever reads it. Then write the entry in the index by path. The candidate of a recovery also has the keys `created` and `replica`: when and by whom it was written.
7. **Build** the tree under `T` from that candidate and from nothing else. So tree and base cannot differ, whoever builds which part of it. A node that exists already was built by another worker of this attempt, since nobody else can create a table here. Its content is compared nevertheless, and a difference throws. No replica can join, because `table-<...>` does not exist. Set `metadata` until its version equals the recovered one, as `RESTORE REPLICA` of `ReplicatedMergeTree` does. Set `base` in `block_numbers/<partition>` above every known block number. Each part keeps its name and is a clone: a new uid, fixed in that base, with a reference to the old one. No blob is copied. The source record that a new reference needs is here the state that was read: the old side deletes nothing any more, and the new side deletes nothing of an incarnation that is not in `<root>/dropped_tables`. Unfinished mutations are created again with their old block numbers, and `T/mutations` gets the `next` and `altered` of the base. Without `altered`, a part that an `ALTER` has not reached, for example after a `KILL MUTATION`, would count as complete and could be copied with the values of the wrong column.

   **An exception to section 10 of `ARCHITECTURE.md`:** the tree has uids of an epoch that is closed already, and a sweep takes such uids as final. That is safe here, and only here, because no cleaner and no sweep of this incarnation runs before `table-<...>` exists, and then the tree is complete.

   **Every worker writes the same bytes, because nothing that this step writes comes from the worker:** no clock, no name of a replica, no random number and no epoch. Each node of the tree is a function of the candidate in `start-1` and of the reservation. What a worker needs for itself, its fence and its epoch, is not part of the tree. A test calls this function for two workers with different clocks, names and epochs and compares the bytes.

   **Entry 0 of a recovered table has the type `recovered`.** `id` is the one of the state. Its epoch, the author of the entry, is a **fresh epoch that never joins**, as for `CREATE`: whoever writes the candidate makes it up, so it is the same for all workers. Step 7 also creates `closed_epochs/<author>`, with `created` from the candidate, and compares it like every other node. The candidate also names the epoch of the worker that has written it. That worker has created `closed_epochs/<epoch>` with its own clock, so only the existence counts, and step 7 creates it if it is missing. Epochs of workers that have lost are in Keeper, but not in the state. An audit accepts them, and R6 takes the proof that an epoch is closed from Keeper. Without the node of the author, an audit or a replica would find an author that is neither open nor closed, and take it for lost writes of Keeper. It must not be the epoch under which a worker writes, because that one is still open. `epoch` is this author, `replica` and `created` come from the candidate, `metadata`, `columns` and `metadata version` from the state, and `first` is the name of the candidate. It does not list the parts and mutations, whoever needs them reads the tree or the candidate. It is no `create` entry, because that one says that the table begins empty: a fold or an audit that began with it would come to an empty table and not notice it. So a fold refuses to begin with `recovered`. The chain of the generation begins with the candidate at position 0, and the first entry that is folded is entry 1. Older servers never see the type, because the feature `recovery` in `T/format` keeps them away.
8. **Decide:** write `end` of the source with the new incarnation as `successor` and the own `root id`. If the object exists, compare **all** of it:
   - It is equal: the write had succeeded, by this process or another one. Go on.
   - It is different: this attempt is lost. **Give up** (see below) and throw with the content of `end`.
9. **Publish:** one multi replaces `recovering-<...>` with `table-<...>`, sets `T/format` to the features of the first state and adds the table to `<root>/tables`. So nobody can open the table before it has all its features. If Keeper has lost only the nodes of this table, `<root>/tables` still has the source, and the same multi removes it. The references of the source in `<root>/refs` stay until R6b. They only keep objects longer. It closes no epoch, because those of the workers were never open.

**Uncertain inserts.** A uid of kind `i` with blobs that is newer than the state becomes a detached part with the reason `unconfirmed` if its counter is at or above the **resolved mark** of its epoch in the state, and the state does not list it as committed. Whether that epoch is open, closed or unknown does not matter. One that the state does not know began after its position. In a closed one, such an insert has usually failed in a crash. But it can also be an insert that a returned old Keeper had forgotten when it closed the epoch, and nobody could tell the difference. So its reason is `unconfirmed-closed`, with the time of its newest object, and the operator decides. **The client can have repeated it long ago.** Its tokens show this only as long as they are in the window, so the documentation says that rows can appear twice if an old one is attached. A blob may also belong to an insert that failed, also if the client was told so: if the reply to its commit was lost together with the session, its blobs stay (section 6 of `ARCHITECTURE.md`). They are offered until a later entry of the same epoch has a resolved mark above them. Blobs of other kinds are never offered. They do not have to be: every statement that writes them waits for the recovery position before it returns. A `RESTORE` waits once at its end, not for each part.

- *Record.* Such a part has the optional key `unconfirmed` (section 20): a status and the time of the newest object. The status is `duplicate` if the state has all tokens of the insert (see *Tokens*). Otherwise it is `open` or `closed`, which is the state of the epoch as above, where an unknown epoch counts as open. `system.detached_parts` shows them as `reason` and `modification_time`. It is the only detached part with blobs of its own. If the new table is lost as well, the next recovery makes a clone like of every other part, with one `dep` and no blobs of its own, and the key stays. Only the status changes to `duplicate` if the state has all tokens by then, because the client has repeated the insert after the first recovery. An `ATTACH` drops it.
- *Name.* An insert that was never committed has no block. So the parts get new ones, above the last known block of their partition in the state, in the order of the time of their newest object and then of the uid, with level 0. The highest one goes into the line `partition` of the first state, so no later insert gets it. A partition that the state does not know gets a line. The part itself tells its partition. To read it, the server takes the schema of the lost state first, as the join would do later. If its engine or its keys differ, the statement refuses before anything is decided, because the first state is written only once.
- *One by one.* `ATTACH PARTITION`, also with `ALL`, leaves these parts out and writes that to the log. If there is nothing else to attach, it throws and names `ATTACH PART`. `DROP DETACHED PARTITION` takes them. **`ATTACH PART` needs a confirmation**, the setting `allow_attach_unconfirmed_parts`: the client can have repeated the insert, and the table recognizes that only as long as it has the tokens. It is needed with deduplication turned off, too. That can come from a profile, and then the table recognizes no repeated insert at all. No proof replaces the operator here, because Keeper evicts tokens by their time and the state by their number, and both without a trace.

- *Tokens.* While recovery is on, an insert also writes its tokens into the part, as the small file `insert_tokens.txt`. So recovery knows the tokens of each offered part. If the state has all of them, the part is offered with the reason `unconfirmed-duplicate`. Usually it is an unfinished attempt of an insert that was repeated, and the table has its rows. But the state evicts tokens by their number only, and Keeper also by time. So it can also be another insert of the same data, more than `replicated_deduplication_window_seconds` later. The tokens do not tell these two apart, and leaving the second one out would hide an acknowledged insert, which I27 forbids. A token whose block was dropped does not count, because the state does not have it any more. So an insert that was repeated after a `DROP PARTITION` is offered like any other. `ATTACH PART` restores the tokens of the part, so that a client can still retry safely. **If the table has one of them already, the statement is refused, with the confirmation too**: the client has repeated the insert, or it was another attempt of the same insert, of which both can be offered. If the table has only some of them, the part has rows of several asynchronous inserts, and the rows of the others can be only there. Then the message says not to drop it. A void token does not count, as for an insert. A part with the status `duplicate` is always refused, whether the table still knows the tokens or not. The message says that it can also be another insert of the same data, because the tokens that the table knows can be the ones of the first one. Whoever knows better can turn deduplication off for the statement (`deduplicate_insert = 'disable'`), in addition to the confirmation. Then the part is attached and gets only the tokens that the table does not have. See "Tokens after a recovery" below.
- *Copy.* The old side may have sent a delete for such a part that is still on its way, and no fence can call that back. So its blobs are copied to fresh keys, and only the copy gets into the base. The server opens the part from the old blobs first. So an insert that is left out, for example because it has not finished, is not copied at all. The server also writes the record of the part once before it goes on. A part that cannot become a record is left out with an error in the log, because otherwise it would stop each new attempt to recover the table. Nobody looks for it again, because the first state is written only once. So the statement warns the client with the number of the inserts that had finished and are not offered.
- *Schema.* An `ALTER` waits for its delta, but inserts with the new schema are acknowledged as soon as they are committed. If Keeper is lost in between, the recovered table has the old schema. Such a part is offered with its `metadata version`, which the table has not reached. `ATTACH` refuses it and names the reason, until the operator has repeated the `ALTER` and the columns match. Because this can be another `ALTER` than the lost one, every unconfirmed part needs all of its columns in the table, with types of the same names. It is never attached with columns that the table does not have. The same names of skip indexes, projections and statistics can have other expressions than before, nothing in the part shows that, and queries would miss rows. So the key `unconfirmed` of such a part also has the metadata version with which the table was recovered. If it is there, `ATTACH PART` makes a new part from the columns alone, as for a part of another engine, and says so to the client. A merge builds the indexes and statistics again. A part without a projection is only merged with others after `MATERIALIZE PROJECTION`. A later recovery keeps this version. The ones that it finds without it need none, because the table never goes back to an older version than the one of its recovery. The sorting key can be another one, too, and no file of the part shows it. So for such a part `ATTACH PART` reads the columns of the present sorting key, and refuses the part if its rows are not in this order. The way out is `MODIFY ORDER BY` without the new columns.
- *Completeness.* While recovery is on, an insert that writes **more than one object** also writes a manifest as its last object, in packed storage too, for example with projections. The keys are only numbers, so without it nobody could tell which file an object is, or whether one is missing. A part with one object must have a readable index that covers its whole size. A part with several must have its manifest, and every blob the manifest names with the size it names. This is checked on the copy, and the copy is opened like any part. An incomplete part is never offered. Usually it is an upload that has not finished, so the log mentions it only as information. If the manifest is there but an object that it names is not, the log has a warning with the key.

**Conditional writes are proven, not assumed.** Some S3-compatible services ignore the condition. So turning recovery on, `CREATE` with recovery on, and this statement before step 2 write a scratch object twice and require that the second request is refused. Otherwise recovery cannot be turned on, or the statement throws. `CREATE` does this only for the first table in each bucket (by the type of the service, its endpoint and the name of the bucket) and remembers a success until the server stops, because the test needs half as many requests as everything else that `CREATE` does for the recovery. This statement tests each time, because it is rare and decides who wins. All objects that decide something are small and always written with a single `PUT`, never as a multipart upload, because a service may check the condition for one and not for the other. The proof uses the same kind of request. If the settings of the disk or of the query do not allow a single `PUT` of that size, the write is refused. `CREATE` can then fail after the table exists in Keeper. The next plain `CREATE TABLE` at this path goes on, but a statement that also fills the table is refused until such a table was created and dropped with `SYNC`. **What this does not prove:** a service that checks the condition, but not atomically with the write, passes too, and two writers at the same moment could both succeed there. One proof with several writers would find this only sometimes. So the user documentation names the services that were tested with many writers at the same time (AWS S3 so far), and nobody should use recovery with another one before testing it like this.

**Giving up** is the same at every step, because another worker of the same attempt may have built more than the one that notices the loss:

1. One multi replaces `recovering-<new incarnation>` with `abandoning-<new incarnation>`. From then on every multi of a builder fails, since it checks the first node. `T/format` stays.
2. Remove the records of the tree, each in one multi with the references it holds in `<root>/refs`. Every multi checks `abandoning-<...>` by its `czxid`. Repeat until a listing finds nothing except this node and `format`. This is allowed although the attempt has lost, see the exception under "Who may delete".
3. The last multi removes `abandoning-<...>`, `format` and `T`.

This is how `DROP TABLE` removes a tree (section 7). After a crash nobody else knows about this tree, so whoever wants to use the path next finishes the work: `CREATE`, `SYSTEM RESTORE REPLICA` and a worker of the same attempt all start with step 2 if they find `abandoning-<...>`, and go on only when it is gone. Before that, they prove that the node was made by a recovery of this `<root>`: `incarnation` equals the one in its name, and `root` and `root id` equal the configured `<root>` and `<root>/id`. A node that somebody created as an ancestor has no such content. Otherwise they throw and remove nothing. The object `attempt-<...>` is not needed for this, because an attempt can fail before it is written.

**A crash at any step** leaves the reservation, and the same statement goes on, on any server. All objects of the steps are either written once, or have the same content for everybody.

**If the new Keeper is lost too:**

- *Before step 8 succeeded*, the source has no `end`. It is recovered again like the first time, under another new incarnation. If the first process was only paused, its step 8 fails later, and its attempt is lost.
- *After it*, the source is not recoverable any more, but the new incarnation is: it is real and has `start-1` with its candidate. It is recovered as an ordinary table, also if step 9 was never reached.

The other replicas then join as usual.

## Cleaning up after a recovery

The blobs of the old incarnation are not deleted at first, because the engine never deletes blobs of an incarnation that is neither in `<root>/tables` nor in `<root>/dropped_tables`. When the operator has looked at the unconfirmed parts, **`SYSTEM RELEASE LOST TABLE db.table`** on the recovered table **releases** the old ones. It adds each incarnation in its `predecessors` that still has a `table` object to `<root>/dropped_tables`, with its own `root id` and the key `foreign`, in a multi that checks `T/table-<own incarnation>`. After several recoveries, the newest table can still use keys of the first one, so all of them are released together. The statement can be repeated. It needs the rights `SYSTEM RESTORE REPLICA` and `DROP TABLE` on the recovered table. The cleaner of dropped tables then treats them like a dropped table with the same lifetime, which begins with the release: the brake of section 10 can still stop a release by mistake. A lost incarnation stays registered as long as the recovered table uses one of its blobs.

**What a release destroys:** everything that only the lost table has. That is what was inserted in the last seconds before the loss and was not offered as an unconfirmed part, and what servers have written that still use the old Keeper. So look at the table first.

**If the recovered table is dropped without a release**, nobody can name it in the statement any more. Then the cleaner registers its `predecessors` itself, as soon as `after-drop` says `deleted`, and each of them gets a lifetime of its own.

**A dropped table keeps its references to other tables.** Its registration has the key `returnable`: until `after-drop` says `deleted`, it can come back, and then it needs the blobs of its predecessors. So the `DROP` of a table with recovery releases only the references to its own blobs. A lost table cannot release anything at all. **Whoever cleans the owner removes these references**, in the multi that checks the registration of the owner and the `czxid` of the reference, if the holder is not in `<root>/tables` and one of these is true:

- `after-drop` of the holder says `deleted`,
- the holder has a successor or is a lost attempt, and it is registered in `<root>/dropped_tables` or its `table` object is gone. The successor has had references of its own since before the decision.

Both are permanent, so it does not matter how long ago they were read. A holder of which nothing is known keeps its references, for example because the prefix of the disk is wrong. An attempt that is still being built has a predecessor without `end`, or without `after-drop` if that one was dropped, so it keeps them too.

**A second recovery in the same root** can need blobs of an incarnation that was released or dropped. They exist for certain as long as the lost table has a reference to them. So the multi that creates a reference to such an owner also checks one that the lost table holds to the same uid, by its `czxid`. If there is none, the attempt is given up.

**`start-1` must never become optional.** A dropped table whose `recovery/<incarnation>/` has no object but `table` counts as one without recovery, and is cleaned without a look at `end` (section 7 of the architecture, `DROP TABLE`, step 4). So `start-1` is written before anybody can join a table with this feature, and it is never deleted. Without it, the data of a table that was recovered under another Keeper could be deleted by the old one.

**Who may delete.** Before a worker deletes a blob or releases a reference, it looks, after its last read from Keeper, whether it still has the right. It needs only permanent objects for that, so the right cannot get lost when something is cleaned up:

1. Start with the incarnation that owns the blob or the reference. If it is a lost attempt, start with its direct predecessor instead, because the `end` of that one decided. If that says `dropped`, only `after-drop` decides: until then, an attempt can still bring the table back. Otherwise a cleaner would take the attempt of a later `SYSTEM RESTORE REPLICA ... FROM DROPPED` for a lost one, and delete its objects while it is being built. That statement does not exist yet, so the unit test `CameBackAfterDrop` writes the objects of such an attempt by hand.
2. Follow `end` from successor to successor, until an incarnation has no successor. If `end` says `dropped`, `after-drop` can name a successor, too.
3. The side that has the right is the **root** of that last incarnation. It is the `root id` in the `end` that names it. If nothing names it, it is the `root id` in its own `end`, or in its `table` object, which exists as long as there is no `end`.
4. The worker may go on if this is its own root, **and** the last incarnation says `dropped` or its newest generation is not `closed`.
5. **If `after-drop` of the last incarnation says `deleted`, every root may go on.** The steps 3 and 4 protect a table that still uses these objects under another root, and here there is none, see "Tables that were dropped before the loss".
6. **Its Keeper has to know the last incarnation**, in `<root>/tables` or `<root>/dropped_tables`, unless `after-drop` says `deleted`. If Keeper starts with an older copy of its data, it has the same `root id`, but it can lack this incarnation and its references. Then all objects of the dropped table look unused, although the last one needs some (found by judge-opus). Its references are older than its registration, so a session that sees the registration sees them, too. No such rule is needed for the references of others that were given up: parts are copied between tables, so only incarnations of the same chain hold references to these objects.

If a look fails, or anything does not match, it does nothing.

**The one exception: undoing an own attempt that was never published.** The side that gives up an attempt has no right to clean, because it has lost. But the references it prepared are nodes in its own Keeper, and nobody else can reach them. So it may remove such a reference without the rule above, if all of this holds:

- the referrer is a record of this attempt, and both are removed in the same multi,
- the multi checks `abandoning-<...>` of exactly this attempt.

Nobody can depend on such a reference: the attempt was never published, and the marker proves that it never will be. The exception never allows deleting a blob, not even a copy that the attempt has made, removing a reference of a published table, or anything under another root.

Examples: A was recovered as B in a second Keeper, and B as C in a third one. X was another attempt to recover A, in a fourth Keeper, and lost.

| Worker | Follows | May it delete blobs of A? |
|---|---|---|
| in the first Keeper, for its table A | A, B, C | no, C belongs to another root |
| in the second Keeper, after releasing A | A, B, C | no, for the same reason, although it once had the right |
| in the third Keeper, after releasing B and A | A, B, C | yes, also after C was dropped and everything else of B and C is gone |
| in the first Keeper, after C was dropped and its `after-drop` says `deleted` | A, B, C | yes, like everybody |
| in the fourth Keeper, for its attempt X | A, B, C | no, neither blobs of A nor its own copies. It only removes its tree and the references in it |
| in the third Keeper, for the copies of X | A, B, C | yes |
| in the first Keeper, for a table D that was dropped there | D | yes, if D has no references in that Keeper |

**Lost attempts** need no statement. Whoever cleans an incarnation from `<root>/dropped_tables`, after an ordinary `DROP TABLE` too, lists its `attempt-<...>` objects, and registers each incarnation there that its `end` does not name in `<root>/dropped_tables`, with the key `foreign`. A worker may have died directly after it wrote `attempt-<...>`, so that `predecessors`, `table` or both are missing. That is no error, and nobody has to wait for them: a worker copies only after it has looked for `end`, and by now `end` names somebody else. If there are no blobs under the incarnation either, there is nothing to register. So it does not matter whether a recovery won or the drop, or whether the Keeper of the attempt still exists: the side that has the right finds the attempt. An attempt writes `attempt-<...>` and then looks for `end`, and the cleaner sees `end` and then lists the attempts. So either the attempt stops before it copies, or the cleaner finds it.

The node of an incarnation stays in `<root>/dropped_tables` until its lost attempts have no objects any more. Each of them has a node and a quiet period of its own. If a worker that was paused for even longer copies something after that, the audit finds it, because `attempt-<...>` is permanent. The release statement can be repeated for every incarnation that the own root has the right to clean.

### Tables that were dropped before the loss

The objects of a dropped table go a day after the `DROP`, and the registration in `<root>/dropped_tables` stays for a week more. If Keeper is lost meanwhile, nobody knows about them, and only the lost root would have the right. **`SYSTEM RELEASE DROPPED TABLES disk`** finds them in the index by path and shows them. With `EXECUTE` it registers them in this Keeper, with `foreign`, and the cleaner of dropped tables does the rest. The statement itself decides nothing and deletes nothing but its own `scratch-<id>`, which it needs for the time of the object storage, also without `EXECUTE`.

**Why this is safe without any look at the other Keeper.** Who can still need an object of such a table A?

| Who | Why not |
|---|---|
| A itself | its `end` says `dropped`, and that never changes. Where Keeper has started with an older copy, A is readonly for that reason |
| a table that goes on with A | only `after-drop` can name one. It is written once, and says `deleted` |
| an attempt to recover A | it was not published, and never can be, because `end` does not name it |
| another table | references lead only to earlier incarnations of the same chain. Copies between tables and backups have objects of their own |

The same is true for all incarnations before A. So `deleted` is the one step that decides, and **before it, nothing happens but the registration:** no reference is removed, no attempt and no predecessor is registered, and no object is deleted. After it, several roots may delete at the same time, because no key is ever written again. The model `Leftovers` checks this.

- **Who writes `deleted`:** the cleaner, directly after a look at the newest sign of the other root, `alive` or a mark. It has to be at least **seven days** old, by the clock of the object storage. This time is fixed, and nothing depends on it. If the other Keeper comes back, its operator has lost nothing but the chance to stop the deletion. Without any sign the objects stay. The object has the `root id` of `end`, because every version takes another one for damage, and the key `x-written by` with the root that has written it, for whoever looks for lost data later.
- **Only the last incarnation of a chain is registered,** as long as nothing is decided. The cleaner comes to the others afterwards. If `deleted` is there already, each one that is left is registered itself.
- **Tables that were dropped under the present root are left out.** They need no statement, and rule 6 takes a registration as the proof that this Keeper knows the references, too.
- **This is no part of a sweep.** A sweep belongs to a table and its own incarnation, and nobody here knows whether the other side has switched off the deletion. And it is needed only after a loss of Keeper, when an operator is at work anyway.

**Where the proof ends, and the objects stay:**

- *Tables without recovery* have no `end`. Whether such a table was dropped or lost, or is in use under another Keeper, looks the same, and its root need not leave any sign.
- *A table without `end`* was not dropped completely, also if the `DROP TABLE` without `SYNC` was confirmed: the server does the work some minutes later. It can be recovered, and then dropped.
- A table with a damaged object, or with one that this version does not know.
- *A table whose chain has an earlier incarnation in `<root>/tables` of this Keeper.* Example: this root has recovered A as B, a third one has recovered B as C and dropped C, and then its Keeper was lost, while this one is in use again. C is registered and gets `deleted`, but the cleaner cannot register B, so each round ends with `METADATA_MISMATCH` before it deletes an object.
- *What is left when the lost side was stopped between the entry in the index and `table`.* The statement finds tables only in the index. These records contain no rows.

**A rule for later:** if tables share objects one day, or a frozen copy refers to them, there has to be an object below `recovery/<owner>/` before the first reference. This version does not know its name and leaves the table alone. A feature in `T/format` is not enough, because that node goes with the `DROP`.

**When cleanup makes progress:** a Keeper of the side that has the right is available, one of its workers repeats conditional requests until they are answered, and no further Keeper is lost meanwhile. Without that, nothing is deleted, and nothing is lost.

Whatever a stalled old writer puts under `recovery/<incarnation>/` later, the side with the right may delete it at any time, except the permanent objects.

## Protection against silent mistakes

- **The entry in the index by path is written after the table exists, not before.** This is about ordinary tables. A recovery writes the entry of its attempt before the decision (step 6), because it hands the path over. Every replica of a table with recovery on writes it after its join and before its first commit. The content is always the same, so repeating it does no harm. If `CREATE` wrote it before its multi and then died, an incarnation that never existed would have an entry without `end`, and every later `CREATE` at this path would be refused for good. If a process dies after its multi and before the entry, the table has no data yet, and nothing can be lost.
- **`CREATE TABLE` over lost data.** Whenever the path is free, that is, `T` does not exist **or is an empty node**, `CREATE` lists the index by path in object storage. An empty node proves nothing, since anybody can create one after Keeper was lost. An entry of a **lost attempt** is no obstacle: if an incarnation has `predecessors`, and the `end` of its direct predecessor does not name it, it is not real (see "Real incarnations"), and its predecessor is examined in its place. A lost attempt never gets an `end` of its own, so without this rule it would block the path until it is cleaned up. For each real incarnation with this path, `CREATE` **follows `end` to the last successor**, also if that one was not in the list. If the last one says `dropped`, it is no obstacle. If it has no `end`, the table can be recovered or lives under another Keeper: `CREATE` throws and names the statement above. If an object that has to exist is missing or cannot be read, it throws as well. `CREATE` only sees the disk of the new table, so with another disk it does not notice the old one. The index has an entry for each table that was ever dropped at the path, so all entries are read in parallel, and of a dropped one nothing but its `end`.

  Following the successor is needed because a recovery hands the path over in two steps: first the index entry of the new incarnation, then the decision. Whoever has listed the index before the first step and reads the decision after the second would otherwise see neither. The search in step 1 of a recovery and `system.shared_merge_tree_recoverable` use the same function. With `{uuid}` in the path a new table has another path, so this cannot help. `system.shared_merge_tree_recoverable` lists everything that can be recovered on a disk, and lost attempts separately.
- **Keeper restored from an old snapshot.** The core notices this while a process remembers (section 8). In addition, every join and every new session compares the end of the chain with Keeper, which works also if all processes were restarted (see "What is written"). Only a loss of entries that had not reached a delta stays unnoticed then, normally those of the last period. So the runbook says: after restoring a snapshot, always recover from object storage.
- **A recovery by mistake.** See "Is the old side alive?" in step 1.

### If Keeper starts with an older copy of its data

It has the same `root id` as before, but it lacks what came later: entries, tables, replicas, references. Nothing in Keeper shows that. Three ways in which this led to a deletion were found one by one, so there is one rule for all of them.

**The rule (I35): a server deletes objects, or writes that a table was dropped (`end` with `dropped`) or deleted (`after-drop` with `deleted`), only after the object storage has proven in the same Keeper session that this Keeper is not older than what was written there. In doubt it deletes nothing, and says so.** An `end` or `after-drop` with a successor needs no proof: it is written once and deletes nothing.

**Marks.** For each `<root>` and each place in the object storage there is a sequence of marks. The place is the bucket and the prefix, **without the endpoint**: two servers can use two addresses of the same service, and an address can change. If two services have the same names, they share the node. Then a proof takes longer sometimes, but it is never wrong, because a server remembers what was proven for each address on its own. But a bucket must not have two names: they lead to two nodes and one sequence of objects, and then each side takes the other one for a newer Keeper.

- *Announce:* a server sets the node `<root>/marks/<place>` to the next number and a random id, with its version. The node also keeps the id before. The next mark may be announced only when the previous one is in the object storage. So whoever announces writes the previous one first, with the id from the node. That does no harm if it is there already.
- *Write:* then it writes `recovery_cross/<root id>/mark-<number>` with this id, **once**, like every object that decides something. If the object has another id, this Keeper is older.
- *When:* every 30 seconds, by one server, in turns like `alive`. **Every server takes part that has a table or cleans dropped tables in a place with marks,** also if none of its tables has recovery. Otherwise nobody would announce marks any more after the last table with recovery is gone, and the last mark would prove every Keeper that knows it. A statement that needs a proof (`DROP TABLE`, `SYSTEM RELEASE LOST TABLE`) does not wait for the turn and announces one itself.
- *Waiting for a mark:* whoever does that checks that it is the **newest** one in the list, not only that it is there. An older Keeper can write a number again that was deleted.
- *Old marks* are deleted after a proof, but never the newest one. `alive` stays an object of its own: an older Keeper cannot write marks any more, but a recovery has to see that its servers are still there.

A place has marks from its first table with recovery on, for ever. If a version without marks has dropped the last such table, the cleaner of dropped tables writes the first one. **Then the rule holds for all tables of this `<root>` there, also for those without recovery.** Without marks, tables without recovery are treated as before, because their object storage need not support conditional writes. **A place has no marks only if there is no node and a list from the beginning is empty.** An older copy can lack the node, and a list that starts at the number of the node can be empty although there is one.

**The proof:**

1. Read the node, in a new session after a `sync`. The number that it has at the first look in a session is remembered with this session.
2. List the marks, starting a little below the number of the node, and take the newest one. One request is enough, also if old marks cannot be deleted for weeks.
3. `sync`, and read the node again.

| The newest mark in the object storage | It means |
|---|---|
| is the last one or the one before in the node, with the same id, **and has a higher number than the node had at the first look in this session** | **proven** |
| has a higher number than the node, or a number of the node with another id, or there is a mark and no node | **this Keeper is older** |
| is from before this session, has a lower number than both in the node, there is none, or the object storage does not answer | nothing. Look again later, and delete nothing until then |

**Why the mark has to be from this session:** somebody can start first the wrong copy of Keeper and then the right one, which is newer. The first one knows an old mark, and a later one of the right copy can still be on its way. So a Keeper proves itself by writing a mark of its own that is the newest one (found by judge-opus-2). After a new session, that takes up to 30 seconds, and only the background waits for it.

The order matters: if the node was read only before the list, a mark that was announced in between would look like a proof that Keeper is older. Nobody sees older data in a session that goes on: a node that starts with an older copy ends it or refuses to join the others. So a proof belongs to its session. **That is the `zkutil::ZooKeeper` object, not the id of the session:** the counter of these ids is part of the data of Keeper, so an older one gives out the same ids again. The proof is repeated after five minutes nevertheless, because of a second Keeper with a copy of the data. So the cost is one `LIST`, one `GET` for the id of the newest mark and three requests to Keeper for each server, `<root>` and place in five minutes, only while there is something to delete, and however many tables there are.

**What the marks cannot show** is what Keeper has confirmed after the **announcement** of the newest mark that has arrived. That is up to two periods, and longer while the object storage cannot be written. So whatever a deletion depends on, and what the object storage does not show in another way, **has to be there before the statement answers**:

| What | How |
|---|---|
| `ALTER`, and what else waits for its delta | as before |
| **A name in `members` gets an owner that it did not have:** `CREATE TABLE` of a further replica, a server that takes over a name, `SYSTEM RESTORE REPLICA` that joins again | the join has an entry in the log: `close epoch` if it closes an epoch, otherwise `empty`. The statement waits for its delta, and then for one more reply from Keeper in the session of the join. A replica that joins again under its own name needs neither. **The server writes this delta at once, also in the next session,** and does not wait for the period: if the statement fails or the server stops while it waits, the replica has joined nevertheless, and works after that. A new replica of a `Replicated` database creates its tables without a query. Nobody gets an answer there, and nobody could end the wait, so it does not wait. Without recovery there is no delta, so such a replica is only protected by the next mark |
| How a table goes on after a loss or a drop | `end` and `after-drop`, written once |
| A reference to objects of another table | does not exist today, parts are copied between tables. If tables share objects one day, the statement has to wait for a mark that was announced after its commit: the cleaner of the owner compares only its own chain, and a delta of the other table does not help there |

**An `end` proves it too.** `DROP TABLE` sets a table to dropping before it writes `end`, and a recovery closes the generation first. So a Keeper in which the table is alive is older than an `end` in the object storage. Each comparison with the chain lists the objects anyway, so it looks for `end`, and so does `look`, with one more `GET`. Then the table is readonly here and says that it was dropped, or recovered as another one: nobody joins it, and nothing is written. Without this, a `CREATE TABLE` at the same path joined the dropped table, its inserts were confirmed, and the next recovery refused them all because of `end` (tried by judge-opus-2).

**Everything that deletes objects** (all callers of `removeObjects`, 2026-12-30):

| What | Before it deletes |
|---|---|
| The cleaner of a table in use | The proof, for each round. In addition, as before: each new session compares the log with the chain, and `lookBeforeDeletion` once for each batch, before its first deletion |
| The sweeps of a table in use | The proof, **and the comparison with the chain in each sweep**. A delta that was sent under the previous Keeper can arrive after the session has compared, and name an insert that this Keeper does not know. An orphan is at least one day old, and no request takes so long. In addition `lookBeforeDeletion` before each batch, and `T/replaced` with the last read of the marker. All places that can name an object are in section 10 of `ARCHITECTURE.md` |
| Old bases and deltas, old marks | The proof |
| `DROP TABLE` on the last replica in `members` | The proof and the comparison with the chain, **before** the table is set to dropping. If this Keeper is older, or the generation is closed, only the local table goes: nothing changes in Keeper, there is no `end`, and a table with recovery can be recovered. Without a proof the drop fails with the reason and is repeated |
| The end of a `DROP TABLE` that was cut off, also by `CREATE` | The proof, before `end`. A delta that does not match stops it too |
| The cleaner of dropped tables | The proof before each batch, before `after-drop`, and before it removes references of others. "Who may delete" stays as it is |
| `SYSTEM RELEASE LOST TABLE`, `SYSTEM RELEASE DROPPED TABLES` | The proof before anything is registered. Otherwise the statement fails |
| An insert, a merge or a mutation that has failed: its own objects | **Only if the commit was never sent, or if Keeper has refused each request with it in the session that has sent that request.** An insert can send its commit several times. If one reply was lost, that counts until the end, also if Keeper refuses a later request. The next session can tell the client that the insert has failed, but the objects stay for the sweep. This holds for tables without recovery too: if Keeper gets its data back, the table still needs them. No proof helps here: this Keeper can be older by just this insert, and a delta that names it can still be on its way (found by judge-opus). The objects of a merged part without rows can always go. Many lost sessions leave more orphans than before, and a sweep deletes nothing if it finds more than `shared_merge_tree_max_orphaned_parts_in_sweep` (1,000): the description of this setting has to say so |
| The object `table` of a `CREATE` that has failed | Only in the session in which Keeper has refused the table. Otherwise it stays and does no harm |
| Scratch objects | Nothing, no decision depends on them |

**The age of an orphan** is the `LastModified` of the newest mark minus the one of the object, where there are marks. Both are from one clock. The time of Keeper can be wrong by days if it starts from a copy on another machine, and then the first sweep would delete the inserts that this copy lacks. If marks are missing, the age is too small, which does no harm.

**What happens then.** Under an older Keeper, tables whose own log fits the chain can be read and written, but nothing is deleted any more in this `<root>` and place. It is shown as `last_cleaning_error`, for dropped tables in `system.shared_merge_tree_dropped`, and in the log of the server. The way out is the one of the runbook: start Keeper empty and recover the tables. Tables without recovery are lost by that, so somebody has to copy their rows under the old Keeper before. The new `<root>` has another `root id` and its own marks.

**What this does not protect:**

- Inserts that neither a delta nor a later mark shows, normally those of the last 30 to 60 seconds. Their objects look like orphans, and a sweep deletes them after `shared_merge_tree_orphaned_objects_lifetime`, at least one day. The same if a wrong copy of Keeper was in use for longer than that, and then a newer one is started that knows such inserts: their objects can be gone.
- A place without marks, so tables without recovery that have no table with recovery beside them. Nobody should drop anything there until all tables are compared, as `RUNBOOK.md` says.
- **Two Keepers with the same data that both run,** for example a test environment made from a copy with access to the same bucket. The first one that writes a mark stops the deletions of the other, but it can be the wrong one. Never give such a copy the right to write to the bucket.

If the copy is from the middle of a `DROP TABLE`, the table is in `dropped_tables`, and `SYSTEM RESTORE REPLICA` cannot bring it back there, because the references that would prove its objects are missing. Nothing is deleted, and an empty Keeper can recover the table.

The model `OldKeeper` checks the marks, the join and an insert whose reply was lost, with a Keeper that goes back twice, at any time.

## Joining with many parts

**Not built.** A replica reads all records from Keeper. Later, a joining replica may read `segment` objects instead of single parts: list the names in Keeper, take record and small files from the segments **by name**, and read only what is missing from Keeper and the parts. This is safe because the record behind a name never changes (I7) and Keeper alone decides which names are live. A missing segment is only a cache miss. At 100,000 parts this is about 100 `GET` requests instead of 100,000 (*estimate*).

## Operator procedure

1. Make sure Keeper cannot be repaired. Stop all servers that use the bucket. Wait five minutes. If a statement below refuses because the old side seems to be alive, find out why. Do not use `FORCE` to save time.
2. Start a new, empty Keeper, then one server.
3. Read `system.shared_merge_tree_recoverable`: position, time, rows, and whether other tables share blobs. Compare the list with the tables that you expect. A table whose disk was defined only in its statement (`disk = disk(...)`) is missing there if no server has the statement any more, because no server knows the disk. For such tables, first define a disk with the same endpoint and prefix in the configuration of the server.
4. For each table: `SYSTEM RESTORE REPLICA`. **If the servers still have their disks, their own definitions are used**, and nothing else is needed: the settings of a table are local, and each server has its own. If the local definition is lost too, first run the `ATTACH TABLE` statement from the column `attach_query` of that system table, after you have looked at it (see "The definition after a total loss"). `ATTACH` never creates anything in Keeper: the table is readonly until it is restored. `CREATE` would be refused by the check above.
5. Compare the row counts. **After a complete loss of Keeper, confirmed inserts of about the last 30 seconds come back only when you attach the offered parts:** look at `system.detached_parts` with a reason that begins with `unconfirmed`, and attach them one by one. Never drop one only because `ATTACH PART` was refused, see step 11 of "Keeper has lost data" in `RUNBOOK.md`.
6. Start the other servers.
7. Release the old incarnations with `SYSTEM RELEASE LOST TABLE`, one statement for each table.

### The definition after a total loss

Two kinds of information are lost with the disks of all servers, and they have different sources:

- **What all replicas share** (columns, keys, TTL, indexes, projections, the kind of merges and its columns) is in `metadata` and `columns` of the state. Only this is authoritative. A replica that joins takes it from Keeper in any case.
- **What is local** (name of the database and of the table, UUID, arguments of the engine, settings, comment) has no common truth, since `MODIFY SETTING` and `RENAME` are local. The state has it as a **proposal**: the key `definition` is the `CREATE` statement of the replica that has written the state, as its database has it at that moment. It can be older than the last `MODIFY SETTING` or `RENAME`, and it says nothing about the settings of the other replicas. In the first state, a table from `CREATE OR REPLACE` or `CREATE ... AS SELECT` still has its temporary name (`_tmp_replace_...`), so the operator has to know the right one. Every later state has it.

`attach_query` in `system.shared_merge_tree_recoverable` is made of both: the statement in `definition`, with everything that is shared replaced by the state (`applyMetadataChangesToCreateQuery`). It is empty if there is no `definition` or if it cannot be read, and then the operator writes the statement. **No decision depends on `definition`**, and nothing is executed by itself.

**Secrets of the statement.** `definition` is written with hidden secrets, as `SHOW CREATE TABLE` shows it, so credentials of a disk never get into the bucket. **This is not true for expressions**: the state has the columns with their defaults, the keys, the indexes, the projections, the constraints and the TTL in clear text, as Keeper has them, because a recovered table needs them. A key in `DEFAULT encrypt(...)` can be read by everybody who can read the bucket. With a disk that is defined inside the table (`disk = disk(...)`), the operator has to fill them in, and `attach_query` shows where.

## Invariants of recovery

| ID | Statement |
|---|---|
| I21 | Every blob named by the newest recoverable state of a real incarnation without `end` exists. The same holds for the state that a successor was made from, until the successor no longer needs the blob. |
| I22 | The recoverable state equals the fold of the log up to its position, without tokens inside void ranges. The position never decreases within a generation. Nothing is trimmed or deleted because of a position of another generation or incarnation. |
| I23 | An acknowledged statement other than an insert is contained in the recoverable state. |
| I24 | `generation-<...>`, `start-<...>` and `end` are written at most once, never change and are never deleted. An incarnation has at most one successor, and never both a successor and `dropped`. A generation is never both closed and disabled. Only real incarnations are published, listed or recovered. |
| I25 | Recovery attaches only what the state contains. Everything else is offered as detached, comes from an insert that the state shows neither as committed nor as below the mark, and was not removed by any acknowledged statement. It may be an insert that failed. |
| I26 | `CREATE` with a path that can be recovered fails instead of creating an empty table. |
| I27 | Completeness: each acknowledged insert that is not in the state, and whose rows no acknowledged statement removed, is offered, whether its epoch is open, closed or unknown in the state. |
| I28 | After recovery, a move between two tables with recovery has happened in both or in neither. An acknowledged move has happened in both. |
| I31 | A worker deletes a blob or releases a reference only if the chain of `end` leads to its own root, or ends with `deleted`. The only exception are references that an unpublished attempt has prepared, removed together with their record while the attempt is given up. Before `deleted`, at most one root has this right for a blob. After it, nobody can need the blob, and several may delete at the same time. The right can always be proven from permanent objects. |
| I33 | At any time there is exactly one chain for a generation that is on. It has at most one continuation at each position, and every state in it equals the fold of everything before it. If Keeper does not have the history that this chain describes, no process writes a delta or a base, or deletes anything. |
| I34 | After `T/replaced` exists, nothing commits in this incarnation but `DROP TABLE` and the join of a replica, which can close its own earlier epoch. No delta contains such an entry. |
| I35 | Where there are marks, objects are deleted, and `end` with `dropped` and `after-drop` with `deleted` are written, only after a proof in the same Keeper session that this Keeper is not older than the newest mark in the object storage. Whatever such a decision depends on, and what the object storage does not show in another way, is there before its statement answers. |
| I32 | The tree of a recovery equals the candidate in `start-1` when it is published. Only `closed_epochs` can have more: the epochs of workers that have lost. |

**Not protected:** loss of the bucket. Inserts that servers with a returned old Keeper still acknowledge, see "What is guaranteed, and what is not": they stay in the old incarnation and can be read there. Inserts that a returned old Keeper has forgotten, if nobody notices for 3 days that it was restored: the objects of an insert that no entry names are deleted then as orphans (section 10). A Keeper that has lost more than the last delta is noticed in the next session, and where a later mark has arrived, nothing is deleted. So normally only inserts of the last 30 to 60 seconds can be concerned. `CREATE` with recovery and `MODIFY SETTING` refuse to set this time (`shared_merge_tree_orphaned_objects_lifetime`) to less than one day. A table that is loaded can still have less, from the configuration of its server or from an `ATTACH` with a definition. Then a sweep takes one day.

## Changes to the core

| Section | Change |
|---|---|
| 1 | recovery requires an object storage that refuses a second conditional write. To turn it on for a table that exists, Keeper also needs the feature flag `LIST_WITH_STAT_AND_DATA` |
| 4, 20 | while recovery is on, an insert writes `insert_tokens.txt` into the part, and a manifest if the part has several objects |
| 20 | an `attach` entry may have `token` lines, and a token may name a part of the kind `c` or an epoch of an earlier incarnation, see "Tokens after a recovery" |
| 5, 8 | `T/format` is also created by the reservation of a recovery. A free path, empty node included, is searched in the index of object storage before `CREATE` |
| 6 | while recovery is on, every commit except `DROP TABLE` checks that `T/replaced` does not exist |
| 17 | M15 is marked **Model**: the models of the write-once objects, of several losses and of who may delete have to pass before it is merged |
| 5 | `T/recovery` gets the states `starting`, `on` and `stopping`, and the key `id` of the entry at its position. Both belong to the feature `recovery` in `T/format`. A table has this feature if it was created with recovery on or if recovery was turned on later, and keeps it |
| 7, `MOVE PARTITION TO TABLE` | allowed if both tables are `off` or `on`, with an `op` object if both are `on` |
| 7, `DROP TABLE` | three steps directly after the first multi, see below |
| 10 | an entry is drained only at or below the recovery position. The one function that deletes blobs and releases references follows `end` |
| 11 | joining may read `segment` objects |
| 13 | `SYSTEM RESTORE REPLICA`, a statement that releases old incarnations, `system.shared_merge_tree_recoverable`, and the check in `CREATE` |

**`DROP TABLE` of the last replica, after its first multi** and before anything else is removed:

1. Settle earlier moves to and from other tables, as described above.
2. While recovery is on, write the last delta from what the log still has, up to the entry before the first multi of the drop. The first multi closes the last epoch, so no entry can follow.
   If the object storage has another entry at one of these positions, Keeper had lost something. Then nothing more is written, but the drop goes on: the user wants to have the table removed.
3. Write `end` with `dropped`. If the object exists and names a successor, a recovery has taken over the table: stop for good, release no reference and delete nothing.

Step 2 is for a `DROP TABLE` by mistake. The keys of the objects do not say which parts were live, and the records are deleted with the tree. With the last delta, the chain describes the whole table at the moment of the drop, also the inserts of the last seconds. As long as the objects are kept, their rows can be brought back into a new table. If the object storage does not answer, the drop waits, as for `end`. Whoever finishes a drop that was interrupted does these steps first: a `CREATE` at the same path, or the cleaner of dropped tables, because the server that has dropped the table may never come back. The cleaner does not have the table, so it first compares the object `table` with the registration. Two services can have the same names, and nobody would find an `end` in the wrong one. All of them can be repeated, also by two processes at the same time. For a table without the feature `recovery`, steps 2 and 3 are left out: nobody can recover it.

The statement is acknowledged only after that. So a table whose drop was acknowledged can never be recovered, and a table that was recovered can never be dropped by the old side.

**A table that existed before this feature** has a `table` object and `T/recovery` in the state `off`. Turning recovery on writes its entry in the index by path and follows the four steps above. No existing part has to be converted: inserts from before are in the first base, and only inserts after the recovery position need `insert_tokens.txt` and the manifest.

## Formats of recovery

The general rules of section 20 apply. In `predecessors`, `base`, `first`, `segment` and in the index by path the last line is `end`, without a colon. Their other last lines are repeated ones, so without it an object that was cut at the end of a line would be a valid shorter one. A reader refuses an object without this line, and also one whose size is not the one in its metadata. A delta needs no such line, because its first lines contain the size of everything that follows.

**Every object has a checksum.** After a loss of Keeper it is the only copy, and a changed byte could give another name of a column or another value without an error (found by verify). The checksum is one line directly before `end`, or the last line if there is no `end`: `sipHash128String` of all bytes before this line, with the version, in the form of `metadata hash`. In SQL that is `lower(hex(reverse(sipHash128(...))))`. It is compared before anything else is read, and only the size of the object comes before that.

- **In `first`, `base`, `segment` and `delta`** the key is `checksum`, and it is required. Only tables with the frozen formats have these objects.
- **In `table`, `end`, `after-drop`, `start`, `generation`, `attempt`, `predecessors`, `mark` and in the index by path** the key is `x-checksum`. It is always written, and compared if it is there. It is not required, because older versions and tables without recovery have these objects without it, and older versions ignore a key with `x-`. If a letter of the key itself has changed, it is another key with `x-`, and the object is accepted. All the rest is as it was written then.
- `alive` and `scratch` have none, because nobody reads them. The nodes in Keeper have none, because Keeper has its own.

An object with a wrong checksum is damaged (`CORRUPTED_DATA`), and the error names it. If its first line has another version, the error is `UNKNOWN_FORMAT_VERSION`, because another version can end in another way. **No reader leaves out a damaged object:** nobody would know which rows are missing. "An object of the recovery is damaged" in `RUNBOOK.md` says what an operator can do.

**Two faults at once: Keeper is lost, and a delta after the newest base is damaged.** If the bucket has no earlier version of this object, this version cannot recover the table. It refuses, changes nothing, and nothing of the table is deleted. The state before the damaged delta is not enough: parts that it names can have been merged and deleted since (see "Interaction with garbage collection"), and their rows are in parts that this delta or a later one has added. The same is true for a damaged `first` as long as there is no base.

A later version could still recover such a table if the operator asks for it explicitly. The formats leave room for that. The name of the next delta says which entries are missing. Each later delta has the complete records of the parts that it added. All other objects are still in the bucket, and their parts could be offered as detached ones. This version accepts `unconfirmed` only for parts of inserts, so such a recovery has to name another feature in the `T/format` of its reservation and of the table.

**Whoever compares a decision with the own one compares the keys above, and not the whole record.** A later version can have added a key with `x-` to `end`, and it is still the same decision.

| Object, after the disk prefix | Content |
|---|---|
| `recovery/<incarnation>/<name>` | names as above, generations with 10 and positions with 20 digits |
| `recovery/<incarnation>/end` | `decision` (`dropped` or `successor`), `root id` of the side that decided. For `successor` also `successor` (incarnation) |
| `recovery/<incarnation>/after-drop` | `decision` (`deleted` or `successor`) and `root id`. For `successor` also `successor` (incarnation), and the `root id` is the one of the side that decided. For `deleted` it is the one in `end`, also if another root has decided that in its place. Then `x-written by` has the id of that one |
| `recovery/<incarnation>/generation-<generation>` | `decision` (`closed` or `disabled`) |
| `recovery/<incarnation>/attempt-<incarnation>` | `root id` of the attempt |
| `recovery/<incarnation>/start-<generation>` | `first`: the name of the candidate |
| `recovery/<incarnation>/scratch-<id>` | anything. `<id>` is random, 32 hex digits, also in the names of `first` and `base` |
| the file `insert_tokens.txt` of an inserted part | repeated `token`: the tokens of its log entry. None if the insert was not deduplicated |
| the last object of an inserted part that has several | a manifest as in section 20. With packed storage it names all other objects of the part that still belong to a file, as the record does, and has no `file`. The record does not name this manifest. It has the highest number, and `own blobs` and `own bytes` count it |
| `recovery/<incarnation>/predecessors` | repeated `predecessor`: incarnation, `root id`, shards. The last one is the direct predecessor |
| `recovery_cross/<root id>/<name>` | `op-<fence id>`, `closed`, `cut`, and `alive` (empty, only its time matters) |
| `recovery_cross/<root id>/mark-<number>` | `id`: 32 hex digits, random. The number has 20 digits and begins with 1 |
| node `<root>/marks/<place>` | `number` and `id` of the last mark that was announced, and `previous id`, which is missing for the first one. `<place>` is `sipHash128` of the bucket and the prefix, without the endpoint, which the hash of `<root>/alive/<hash>` has |
| `recovery/<incarnation>/delta-<generation>-<from>` | `from id` (the id of the entry at `from`), `to`, repeated `entry` (number, size in bytes). After an empty line the texts of the entries, one after the other, byte by byte as they are in Keeper |
| `recovery/<incarnation>/base-<generation>-<position>-<id>` and `first-<generation>-<position>-<id>` | see "The format of a state" |
| `recovery/<incarnation>/segment-<generation>-<position>-<id>-<number>` | the first three as in the name of its state, then a number beginning with 0. Repeated `part` (uid). Each is followed by the lines of its record as in `T/parts`, without the version, and by an empty line, like `add` in an entry of the log. `small files` is optional there too |
| node `T/replaced` | `generation` |
| `recovery_index/<crc32(T)>/<incarnation>` | `path` (`T`), then the line `end`. The hash has 8 hex digits. Readers compare the content, since hashes can collide |
| node `T/recovering-<incarnation>`, and `T/abandoning-<incarnation>` with the same content | `source`, `incarnation`, `root`, `root id`, `shards` |

**The format of a state.** All keys are required unless something else is said. Each repeated key is written in the order of the log or, where the log says nothing, by its first column.

| Key | Content |
|---|---|
| `incarnation`, `generation`, `position` | where the state belongs to |
| `feature` | repeated: all features of `T/format`, at least `recovery`. The recovered table gets this list. A reader checks it before all other keys, in the same way as `T/format`, and throws `UNKNOWN_FORMAT_VERSION` for one that it does not know. **An entry whose commit adds a feature has to show that,** by its type or by a key, so that the fold adds the feature to the list. A new type is better: a version that does not know it says so, and takes an unknown key for damage |
| `id` | the id of the entry at `position` |
| `metadata version`, `metadata`, `columns` | the schema, as in the last entry that has one |
| `definition` | optional, a proposal for the operator: the `CREATE` statement of the replica that has written the state, with hidden secrets |
| `created`, `replica` | only in the first state of a recovery, required there: when and by whom it was written. Entry 0 takes both from here |
| `next`, `altered` | as in `T/mutations`. `altered` is optional |
| `token window` | the value of `replicated_deduplication_window` that the writer has used. That setting is not the same on every replica, and whoever repeats the calculation needs it |
| `segments` | how many segments the state has. Missing if there is none |
| `mutation` | repeated: id, text. All that are not forgotten |
| `partition` | repeated: id, the highest block number that any entry has shown: in the name of an added part, in a void range or in a mutation. The version in the name of a patch part counts for its original partition |
| `part` | repeated: name, uid, number of the segment |
| `detached` | repeated: uid, name, segment |
| `token` | repeated: hash, name, uid and block of the inserted part, the oldest one first |
| `epoch` | repeated: epoch, `open` or `closed`, the mark of the kind `i`. All epochs that have written or closed something. The author of entry 0 is `closed`. An author of a `close epoch` entry that never joined (section 7) is `open`, because the entry does not show that its commit has closed it. It has no inserts, so this decides nothing, and an audit must not compare it with the epochs in Keeper |
| `committed` | repeated: the uid of a committed insert at or above the mark of its epoch |

**Keys that begin with `x-`** belong to the state at its position, also in `T/recovery`. Whoever applies an entry, moves the position or begins a recovered table leaves them out, because it does not know whether they are still true.

If two bases have the same position, either may be read. Everybody takes the one with the smaller `<id>`.

A removal that is not cleaned yet has no key: after a recovery the old incarnation is cleaned as a whole.

**Tokens after a recovery.** The core allows a token only for an inserted part. In a table with the recovery feature there are two more cases, and the feature in `T/format` keeps servers away that do not know them:

- *Tokens of the recovered state* are taken over unchanged, with the name, the uid and the block that they have there. Names and blocks of parts do not change in a recovery, so a later drop voids them correctly. The uid has an epoch of an earlier incarnation, which the new one does not know, and after several recoveries not always one of the direct predecessor. Its kind is `i`, or `c` if the token came from an attached unconfirmed part in one of them (next point). An audit accepts that only if the incarnation has `predecessors`.
- *An unconfirmed part that is attached* gets a new block. Its `attach` entry therefore has the `token` lines, and the token names the **attached** part: its uid of the kind `c`, its new name and its new block. With the old block, a later `DROP PARTITION` would not void the token, and a retried insert would be taken for a duplicate although its rows are gone.

**Identity after a release.** An incarnation of an older root is listed under `dropped_tables` of the current root. That node has the key `foreign: 1` in addition to the keys of section 20, and keeps the old `root id`. For it, an audit requires that the `root id` equals the one in its `table` object, as long as that exists, and that the rule "Who may delete" gives the right to the current root. Without `foreign`, the strict equality of section 20 applies.

## Audit

**The end of the cleanup.** When no blob of a dropped or released incarnation is left and the quiet period has passed, its recovery objects are deleted step by step:

| Step | Deleted | What an audit can still compare afterwards |
|---|---|---|
| 1 | the entry in the index | everything else |
| 2 | bases, deltas, segments, first states, and a `scratch-...` that was left behind. The directory is listed again until none is left | the node with `table` and the permanent objects |
| 3 | `table`. A real incarnation has an `end` by now, a lost attempt has none | the node with the permanent objects |
| 4 | the node | the permanent objects |

An object of an earlier step that still exists after one of a later step is missing was written by a stalled old writer. The audit reports it as **late**, and the side with the right deletes it. Any other object of an incarnation without a node is an orphan, unless the incarnation is **waiting**: it is real, has a `table` object and no `end`, or its `end` names a successor and it was not released yet, or it is a lost attempt that was not released yet.

- `generation-<...>` and bases exist only for generations up to the one in `T/recovery`.
- The live set that a base describes at its position has to equal the fold of the log to that position. This compares two independent sources, because only the first base of a generation is read from Keeper.
- An incarnation that is waiting is complete if its newest state names only blobs that exist.

## Order of the work

| | Content | Waits for |
|---|---|---|
| R1 | Codecs and one class for the objects that are written once: a condition, a single `PUT`, a lost reply is resolved by reading, the proof with a scratch object | nothing |
| R2 | Pure functions: `delta`, `base`, `first`, `segment`, the fold, reading a chain with the second list | nothing |
| R3 | Tables that are **created** with recovery on: `T/recovery`, the feature, `start-1`, `T/replaced` in each commit, `insert_tokens.txt` and the manifest. `MOVE` between two such tables is refused | R1, R2 |
| R4 | In three parts, each of which can be used alone. The writer of deltas, the comparison with Keeper, statements that wait, `T/replaced`, the look of the cleaner before it deletes ("Who may delete"). Then bases and segments, without which the number of deltas grows. Then the last delta and `end` in `DROP TABLE`, and the entry in the index by path | R3, section 10 |
| R5 | `SYSTEM RESTORE REPLICA`, uncertain inserts, the check in `CREATE`, `system.shared_merge_tree_recoverable`, a drill in the tests that wipes Keeper. **Before the statement exists:** the writer of `alive` | R4 |
| R6a | Cleaning up a table that was dropped and never recovered: `end` says `dropped`, and there is no `predecessors` and no `attempt-...`. Everything else stays | R4, dropped tables (M7) |
| R6b | Cleaning up after a recovery: the release, lost attempts, references of the recovered table, `foreign`. For the way back after a `DROP TABLE` by mistake: `after-drop`, and the key `returnable` in `dropped_tables`, which keeps older versions away. The statement for it (`SYSTEM RESTORE REPLICA ... FROM DROPPED`) can come later, because it needs no other format. | R5, M8, sweeps (M7), `DETACH` and `ATTACH` (M10) |
| R7 | Turning recovery on and off for a table that exists, and `op` objects for moves. **Not planned:** a new table with recovery can take over the parts with `ATTACH PARTITION ALL FROM` | R4, features in `T/format` (M14), moves (M10) |

**The formats are frozen, and recovery is on by default** (`shared_merge_tree_recovery_period_seconds` = 30). A change needs another feature in `T/format` from now on. R7 and the statement for the way back after a `DROP TABLE` by mistake need no change of what is there. This version follows `after-drop` to a table that came back, so `CREATE` does not make an empty one over it, and that table can be recovered again. But an attempt to bring a dropped table back has to name another feature in the `T/format` of its reservation: this version would give the attempt up, because `end` says `dropped`. And this version does not know the state `stopping` and the objects `op-<fence id>`, `closed` and `cut`, so R7 needs another feature.

While the formats were not complete, the feature had the name `recovery draft`. A server that knew only a part of them would have taken the rest for damage, for example the tokens in an `attach` entry of a recovered table (found by judge-opus). No version with the draft has ever named `recovery` as supported, so all of them refuse the tables of this version, and this version refuses theirs. The states of the draft have no checksum, so after a loss of Keeper this version says that they are damaged.

**The setting decides only in `CREATE`, then the table does.** So a table without recovery stays as it is after the update, although the default says something else. Between the start of a server and the first look at the table, only the setting is known. A server that does not know it better waits for the object storage before it reports a statement, which is never wrong.

## Open questions

1. The period of 30 s and the size limits for bases are guesses. They need measurements with a realistic number of tables.
2. The behaviour of conditional writes in each supported object storage has to be tested, not assumed.
3. Whether joining from segments is needed for speed (section 18, question 3).
