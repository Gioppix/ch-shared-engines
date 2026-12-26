# `SharedMergeTree`: recovery after a loss of Keeper

This document extends `ARCHITECTURE.md` in the same directory. "Section" followed by a number means a section there. The layout constraints C1 to C13 in section 19 are what this design needs from the first format version.

**Status on 2026-12-26:** design only. It must be merged before any change enables the deletion of blobs in a table that can be recovered, which means a table where `T/recovery` is not `off`. It becomes milestone M15.

Keeper with three nodes survives the loss of one. This section is about losing all of them, or getting an old snapshot back.

**What is promised**

| Data | After recovery |
|---|---|
| Inserts up to the recovery position | back, automatically |
| Inserts acknowledged after it, normally those of about the last 30 s | the blobs are found and offered as detached parts. The operator decides |
| `DROP`, `TRUNCATE`, `DETACH`, `ATTACH`, `REPLACE`, `MOVE`, `ALTER`, mutations, lightweight updates and deletes, `DROP TABLE` | an acknowledged statement is never undone. Each waits for one more `PUT` and one `GET` before it returns |
| Merges after the position | lost without effect, their sources are still there |

**The 30 s are a schedule, not a limit.** While object storage throttles or fails, the recovery position falls behind. The delay is shown in `system.replicas` and raises an alert. The log then grows, and beyond the limit of section 10 inserts are delayed and then rejected.

An insert costs no additional request. A move between two tables costs up to two deltas and an `op` object. A period of 0 turns recovery off for a table: only the objects `table` and `dropped` are written, and neither statements nor cleaning wait.

## What is written

Objects under `<disk prefix>/recovery/<incarnation>/`. None is ever rewritten.

| Object | Content | Written |
|---|---|---|
| `table` | `T`, `<root>`, `root id`, shards, creation time. This is the marker of section 4 | at `CREATE` |
| `delta-<generation>-<from>-<to>-<id>` | the log entries after `from` up to `to`, as they are in Keeper | every period if there are new entries (`shared_merge_tree_recovery_period_seconds`, 30 by default), and by each statement in the third row above before it returns |
| `base-<generation>-<position>-<id>` | state at `position`: schema, names of live parts, detached parts, removals not yet cleaned, unfinished mutations, tokens, epochs with their marks | when the deltas exceed a tenth of the live parts, or 1,000 objects |
| `segment-<id>` | records of up to 1,000 parts and the small metadata files of each | with a base. Reused while at least half of its parts live |
| `predecessors` | all incarnations before this one, after a recovery | by recovery |
| `claim-<n>` | the incarnation that recovered this one. **Permanent** unless aborted | by recovery |
| `dropped` | empty | by `DROP TABLE`, always, also when recovery is off |
| `disabled-<generation>` | empty | when recovery is turned off. Ends this generation |

A log entry must therefore describe its change completely: `ALTER` contains the new schema, a mutation its commands and block numbers, a drop its void ranges, an insert its tokens. A new base is folded from the last base and the deltas, not read from Keeper, so comparing the two is a real test. Only the first base of a generation is read from Keeper. The fold **removes the tokens inside a void range** when it applies the entry, so a base contains only valid tokens and needs no void ranges. It evicts old tokens **by their number only, in the order of the log**. The time limit of tokens depends on the clocks of hosts and is not used here: restored tokens count as new, so a repeated insert may be suppressed a little longer than usual after a recovery, never shorter.

**Use of the resolved mark** (section 10). A base keeps, for every epoch the table ever had, whether it is closed, its highest mark for kind `i`, and the committed uids of kind `i` at or above that mark. All commits below the mark have earlier entries, so a state that contains the entry contains them too. The marks are separate for each kind because a merge can run for hours: with a common mark, every insert of those hours would be listed. An epoch needs one short line, which is never forgotten.

This closes a gap: the blob of an insert that was committed, dropped and cleaned can appear again when a delayed duplicate `PUT` lands. By then no removal record is left. But its counter is below the mark, or it is listed as committed, so recovery does not offer it.

An insert that was discarded at or above the mark is not recorded, so recovery may offer its blob if it still exists. That is allowed: it was never acknowledged, no statement removed it, and the operator decides. The opposite mistake, a mark that is too high, would hide an acknowledged insert, and I27 forbids it.

Any replica may write a delta. Normally the holder of the cleaning lease does:

1. Read `T/recovery` with its version. Write the delta that starts at its position.
2. Read whether a `claim` object exists. If yes, this incarnation has been replaced: the replica becomes readonly for good and deletes nothing.
3. One multi: check `table-<incarnation>`, and set `T/recovery` to the new position at the version from step 1.

`T/recovery` is created with the table and never deleted. Turning recovery on or off changes its `state`, and turning it on raises its `generation`. So its version never starts again, and a delayed step 3 fails after any change of state, and after `DROP` and `CREATE`. The names of bases, deltas and `disabled` objects contain the generation. Recovery uses only the newest generation.

The log is trimmed only up to `T/recovery`.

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

An `op` object is deleted when the bases of both tables include its entries. After `closed` exists, no `op` object of this root is deleted any more, since a table that is recovered later may need it. `closed` and `cut` are **permanent**: a writer of the old Keeper may look for `closed` after any time. If only one of the tables has recovery on, there is no `op` object: rows are protected by the table they are in. Two tables on different disks can be moved between only if at most one has recovery on. The multi of the move checks the versions of both `T/recovery` nodes, so the mode cannot change in between. Until this is implemented, a move between two tables with recovery is rejected.

## Interaction with garbage collection

The rule in section 10 has one more condition: a part retired by entry `N` is deleted only when `T/recovery` is at or above `N`. **So every blob that the newest recoverable state names exists.** An older state may name deleted blobs. That is why recovery uses only the newest one, and why old bases and deltas are deleted after a newer base is durable. If the recovery objects cannot be written, cleaning stops and raises an alert. It does not continue without them.

**Blobs shared between tables.** The condition belongs to the table whose record is retired. If table B uses a blob of table A, then `refs/<A's uid>/<B's uid>` is removed only when B's record is reclaimable, which needs the recovery position **of B** and B's look at its own claim. If B was claimed, the old side of B stops and its references stay for good. So A keeps the blob, whatever A's own position is.

**Recovery on or off** is a property of each table, and both kinds may share blobs, because the rule above needs only references. `T/recovery` has four states: `off`, `starting`, `on` and `stopping`. A move between two tables commits only if both are `off` or `on`, which it checks in its multi.

- *Turning on* has to draw a line through the history, since entries from before may already be trimmed. It is the same for every generation:
  1. A commit sets `starting` with a new generation, raises the version of `epochs` and appends an entry `E`. From then on no entry after `E` is trimmed before `T/recovery` covers it, and new epochs are opened only by servers that support recovery.
  2. **Every replica replaces its epoch.** It ends or discards its open attempts, closes the epoch and joins again. An insert that was uploaded before is uploaded again under the new epoch, now with its tokens. A long merge is cancelled after a time limit. The epoch of a dead replica is closed by a cleaner as usual.
  3. When all epochs from before `E` are closed, the first base is read from Keeper at one position after the last of them was closed: `parts`, `detached`, `log`, `mutations`, `metadata`, `columns`, `deduplication_hashes`, `epochs` and `closed_epochs` with its list, all in one multi-read. This is more than a join reads. A token that is gone when its content is read was evicted, and is left out.
  4. `T/recovery` is set to `on` with that position.

  So every epoch from before is known as closed, and nothing of it is ever offered. Every epoch that is still open began after `E`, and all its commits and marks are in entries that are still there. A cleaner that decided while recovery was off had only parts retired before `E`, and the base does not contain them as live.
- *Turning off:* a commit sets `stopping`, so no new move can involve this table. Then **every earlier move of this table is made durable for both tables**, as described above. Only then write `disabled-<generation>`, look for a claim and for `closed`, and set `off`. With a claim or `closed`, stop.
- *`DROP TABLE`* of the last replica settles all earlier moves in the same way, after its first multi and before the object `dropped` is written. The other table may need entries that the drop removes.

Without this, turning recovery off and on again between the commit of a move and its `op` object would give one table a new base that contains the move, while the other has forgotten it.

Steps 1 and 2 above also protect against a Keeper that was believed lost and comes back. Recovery first creates the claim and then lists the states. The old side first writes its state and then looks for the claim. Object storage is strongly consistent, so at least one of them sees the other: either recovery uses the newer state, or the old side stops before it deletes anything based on it.

## Recovery

`SYSTEM RESTORE REPLICA db.table`, on a readonly replica whose `T` does not exist, or contains a `recovering-<...>` node:

1. **Find** the incarnation whose `table` object names this `T`, without `dropped`, without a claim that was not aborted, and without `disabled` for its newest generation. If there is not exactly one, throw and list the candidates. The statement can also name one.
2. **Reserve** the path: one multi creates `T` with `recovering-<new incarnation>`, which contains the source incarnation and the `root id`. From now on `CREATE` at this path fails, and the new incarnation is fixed.

   **Claim** the source: write `claim-1` with this new incarnation and `root id`, by a write that fails if the object exists. If the response is lost or the object exists, read it. If it names the incarnation in `recovering-<...>`, the claim is ours, whichever process wrote it. Otherwise another recovery was faster: remove the reservation and throw. **So one incarnation cannot be attached twice, and a crash after the claim loses nothing**: the statement finds the reservation and goes on.

   Before the claim, the statement proves with a scratch object that the service really refuses the second write, because some S3-compatible services ignore the condition. After the claim, look for `dropped` and `disabled` **again**. If one exists, write `claim-1-aborted` and throw. `DROP TABLE` writes first and then looks for the claim, recovery claims first and then looks for `dropped`, so they cannot both continue.
3. **Read** the newest base and all following deltas without a gap.
4. **Prepare** the tree under `T`. No replica can join, because `table-<...>` does not exist. Set `metadata` until its version equals the recovered one, as `RESTORE REPLICA` of `ReplicatedMergeTree` does. Set `base` in `block_numbers/<partition>` above every known block number.
5. **Attach** each part under its old name as a clone: a new uid with a reference to the old one. No blob is copied. The source record that a new reference needs is here the claimed state: the claim stops all deletes of the old side, and the new side deletes nothing of an incarnation that is not in `<root>/dropped`. Unfinished mutations are created again with their old block numbers.
6. **Offer** what is newer than the state: a uid of kind `i` with blobs becomes a detached part with the reason `unconfirmed` if its epoch was not closed in the state, its counter is at or above the **resolved mark** of that epoch, and the state does not list it as committed. An epoch that the state does not know began after its position. A blob may also belong to an insert that failed.

   While recovery is on, an insert also writes its tokens into the part, as the small file `insert_tokens.txt`. So recovery knows the tokens of each offered part. It recognizes a retried insert exactly, marks it, and restores the token when the operator attaches the part, so that a client can still retry safely.

   **Such a part is checked and copied before it is offered.** The old side may have sent a delete for it that is still on its way, and a claim cannot call that back. So its blobs are copied to fresh keys, and only the copy gets a record. While recovery is on, an insert that writes **more than one object** also writes a manifest as its last object, in packed storage too, for example with projections. The keys are only numbers, so without it nobody could tell which file an object is, or whether one is missing. A part with one object must have a readable index that covers its whole size. A part with several must have its manifest, and every blob the manifest names with the size it names. An incomplete part is reported, never offered.
7. **Publish.** Write the objects `table`, `predecessors` (see below) and the first base of the new incarnation. Then look for a higher claim on the source. If there is one that was not aborted, stop for good. Otherwise one multi replaces `recovering-<...>` with `table-<...>`.

A crash in between leaves the reservation. The same statement continues from there on any server, and every step can be repeated.

**If the new Keeper is lost too:**

- *After step 7 wrote the base*, the new incarnation is an ordinary table that can be recovered. It is the one to recover, not its source.
- *Before that*, the operator names the failed incarnation, and the statement writes `claim-2` on the source in the same way as `claim-1`. Then it looks for a base of the failed incarnation. If there is one, it writes `claim-2-aborted` and says which incarnation to recover instead.

  The earlier process may only be paused and continue in its own Keeper. It writes its base first and then looks for a higher claim. The second recovery writes its claim first and then looks for that base. So at least one of them sees the other and stops, and they never both publish.

The other replicas then join as usual. The blobs of the old incarnation are not deleted, because the engine never deletes blobs of an incarnation that is neither in `<root>/tables` nor in `<root>/dropped`. When the operator has looked at the unconfirmed parts, a `SYSTEM` statement releases the old incarnation: it writes the object `dropped` for it, so that every released incarnation looks the same to an audit, and adds it to `<root>/dropped` with the key `successor`. It refuses while another table that is not yet recovered refers to those blobs.

**If tables share blobs** (not in the first version, see section 7), the same statement handles **owners that were dropped before the loss**. A recovered table may use blobs of a table that no longer existed, for example after a clone. Nobody recovers that table, so nobody would ever delete its blobs. The statement therefore also adds each such incarnation, which has the object `dropped`, to `<root>/dropped` with the key `foreign`, under the same condition.

## Fences are permanent

An old Keeper can come back after any time, with workers that go on where they stopped. What makes them stop must therefore never be deleted, however old it is and whatever else was cleaned: a claim that was not aborted, and `closed` and `cut` of a root. They are a few small objects for each recovery.

That a table owns no blobs is no reason to delete its claim. It may hold references to blobs of others. If the claim were gone, an old worker that resumes a `DROP TABLE` would release these references in the old Keeper, and the old owner's cleaner would delete blobs that the recovered table uses.

**Rule:** every worker that is about to delete a blob or to release a reference follows the claims, after its last read from Keeper. It starts with the incarnation that owns the blob or reference, and goes from each claim that was not aborted to its `successor`, until an incarnation has none. It goes on only in one of two cases:

- the first incarnation has no such claim, or
- **the chain ends at its own side**: the last claim has the `root id` of its own `<root>`, and its own node `<root>/dropped/<incarnation>` names a `successor` of this chain.

If a look fails, or anything does not match, the worker does nothing.

**Several losses.** Table A was recovered as B, and B as C. C can still use blobs with keys of A. The object `predecessors` of an incarnation lists all incarnations before it, with their number of shards and `root id`. The statement that releases B in the newest Keeper therefore also registers A, under the same condition. A cleaner there follows A to B to C, finds its own root at the end, and may delete. A cleaner of the Keeper in between, if that comes back, follows the same chain and ends at a foreign root, so it stops, although it once had the right to clean A.

A claim also keeps its use for cleaning: whatever a stalled old writer puts under `recovery/<incarnation>/` later, the side at the end of the chain may delete it at any time, except the claims.

## Protection against silent mistakes

- **`CREATE TABLE` over lost data.** When `T` does not exist, `CREATE` lists an index by hash of `T` in object storage. If a table with this path can be recovered, it throws and names the statement above. With `{uuid}` in the path a new table has another path, so this cannot help. `system.shared_merge_tree_recoverable` lists everything that can be recovered on a disk.
- **Keeper restored from an old snapshot.** At join, a position in object storage above the head of the log proves that Keeper went back in time. The table stays readonly. This cannot detect a loss of only the last seconds, so the runbook says: after restoring a snapshot, always recover from object storage.

## Joining with many parts

A joining replica may read `segment` objects instead of single parts: list the names in Keeper, take record and small files from the segments **by name**, and read only what is missing from Keeper and the parts. This is safe because the record behind a name never changes (I7) and Keeper alone decides which names are live. A missing segment is only a cache miss. At 100,000 parts this is about 100 `GET` requests instead of 100,000 (*estimate*).

## Operator procedure

1. Make sure Keeper cannot be repaired. Stop all servers that use the bucket.
2. Start a new, empty Keeper, then one server.
3. Read `system.shared_merge_tree_recoverable`: position, time, rows, and whether other tables share blobs.
4. For each table: `SYSTEM RESTORE REPLICA`. If the local definition is lost too, first run `ATTACH TABLE` with the full definition from that system table. `ATTACH` never creates anything in Keeper: the table is readonly until it is restored. `CREATE` would be refused by the check above.
5. Compare the row counts. Look at `system.detached_parts` with the reason `unconfirmed` and attach or drop them.
6. Start the other servers.
7. Release the old incarnations.

## Invariants of recovery

| ID | Statement |
|---|---|
| I21 | Every blob named by the newest recoverable state of an incarnation that is not dropped exists. |
| I22 | The recoverable state equals the fold of the log up to its position, and the position never decreases within a generation. Nothing is trimmed or deleted because of a position of another generation or incarnation. |
| I23 | An acknowledged statement other than an insert is contained in the recoverable state. |
| I24 | At most one incarnation takes over another and is published. A claim that was not aborted is never deleted. After a claim, the old side neither deletes a blob that the recovered state names nor releases a reference it needs. |
| I25 | Recovery attaches only what the state contains. Everything else is offered as detached, comes from an insert that the state shows neither as committed nor as below the mark, and was not removed by any acknowledged statement. It may be an insert that failed. |
| I26 | `CREATE` with a path that can be recovered fails instead of creating an empty table. |
| I27 | Completeness: each acknowledged insert that is not in the state, and whose rows no acknowledged statement removed, is offered. |
| I28 | After recovery, a move between two tables with recovery has happened in both or in neither. An acknowledged move has happened in both. |

**Not protected:** loss of the bucket. Inserts that servers with a returned old Keeper accept before they see the claim: they stay in the old incarnation and can be read from its blobs.

## Changes to the core

| Section | Change |
|---|---|
| 5 | `T/recovery` gets the states `starting`, `on` and `stopping` |
| 7, `MOVE PARTITION TO TABLE` | allowed if both tables are `off` or `on`, with an `op` object if both are `on` |
| 7, `DROP TABLE` | three steps directly after the first multi, see below |
| 10 | an entry is drained only at or below the recovery position. The one function that deletes blobs and releases references looks for a claim |
| 11 | joining may read `segment` objects |
| 13 | `SYSTEM RESTORE REPLICA`, a statement that releases an old incarnation, `system.shared_merge_tree_recoverable`, and the check in `CREATE` |

**`DROP TABLE`, after its first multi** and before anything else is removed, in this order:

1. Settle earlier moves to and from other tables, as described above.
2. Write the object `dropped`.
3. Look for a claim. If there is one, a recovery has taken over the incarnation: stop, release no reference and delete nothing, until that recovery is marked as aborted.

**A table that existed before this feature** has a `table` object and `T/recovery` in the state `off`. Turning recovery on writes its entry in the index by path and follows the four steps above. No existing part has to be converted: inserts from before are in the first base, and only inserts after the recovery position need `insert_tokens.txt` and the manifest.

## Formats of recovery

The general rules of section 20 apply.

| Object, after the disk prefix | Content |
|---|---|
| `recovery/<incarnation>/<name>` | names as above, generations with 10 and positions with 20 digits |
| `recovery_cross/<root id>/<name>` | `op-<fence id>`, `closed`, `cut` |
| `recovery_index/<crc32(T)>/<incarnation>` | `T`. Readers compare the content, since hashes can collide |
| `recovery/<incarnation>/claim-<n>` | `successor` (the new incarnation), `root id` (of the new root) |
| `recovery/<incarnation>/predecessors` | repeated `predecessor`: incarnation, `root id`, shards |
| node `T/recovering-<incarnation>` | `source` (the claimed incarnation), `incarnation`, `root`, `root id`, `shards` |

**Identity after a release.** The identity rules of section 20 have one exception. After a recovery, the operator releases the old incarnation, and it is then listed under `dropped` of the **new** root. That entry has the key `successor` and keeps the old `root id`. The audit then requires that this `root id` equals the one in the old `table` object, that the chain of claims leads through the `successor` to the id of the current root, and that the successor is or was a table of this root. Without `successor`, strict equality applies. The node `<root>/dropped/<incarnation>` then has the key `successor` in addition to the keys of section 20.

**Owners that were dropped before the loss** have no successor and no claim. Their node under `dropped` of the new root has the key `foreign: 1` instead, and keeps the old `root id`. The audit requires that this `root id` equals the one in the old `table` object, that the object `dropped` exists as long as step 5 below was not reached, and that there is no claim that was not aborted. A node has `successor` or `foreign`, never both.

## Audit

**The end of a dropped incarnation.** When no blob is left and the quiet period has passed, its recovery objects are deleted step by step, and the node `<root>/dropped/<incarnation>` goes last:

| Step | Deleted | What an audit can still compare afterwards |
|---|---|---|
| 1 | the entry in the index | everything else |
| 2 | bases, deltas, segments, `disabled-<generation>`, `predecessors` | the node with `table`, and with the claim if there is a `successor` |
| 3 | `table` | the node, and the claim if there is a `successor` |
| 4 | for each aborted claim: first `claim-<n>`, then `claim-<n>-aborted` | as before |
| 5 | `dropped` | as before |
| 6 | the node | nothing |

An object of an earlier step that still exists after one of a later step is missing is an error. A `table` object without `dropped` never belongs to a dropped table. After step 6 any object with this incarnation is an orphan, with one exception: a claim that was not aborted stays forever, and next to it `dropped` is allowed, because a worker of an old Keeper may write it before it sees the claim. If such a worker also wrote a delta or a base, the audit reports it as **late**, and the side at the end of the chain deletes it.

- `disabled-<generation>` and bases exist only for generations up to the one in `T/recovery`.
- The live set that a base describes at its position has to equal the fold of the log to that position. This compares two independent sources, because only the first base of a generation is read from Keeper.
- An incarnation in the state **waiting** (section 7) is complete if its newest state names only blobs that exist.

## Open questions

1. The period of 30 s and the size limits for bases are guesses. They need measurements with a realistic number of tables.
2. The behaviour of conditional writes in each supported object storage has to be tested, not assumed.
3. Whether joining from segments is needed for speed (section 18, question 3).
