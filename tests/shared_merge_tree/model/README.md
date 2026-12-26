# Checking the fault environment

[Environment.tla](Environment.tla) separates a process failure, Keeper session expiry, service execution and delivery of the reply. [FailureWindows.tla](FailureWindows.tla) uses a single-use reservation and one reader to test those distinctions. It does not specify the engine's part layout, log or GC algorithm.

## Run

Use Java 21 and [TLC from TLA+ 1.8.0](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0). The tested jar reports revision `cc8aa01`. From the repository root, with the release's `tla2tools.jar` in `tmp/tlc/`, run

```sh
echo '9b36e67cd0e1200c7c9cb7cb33ee3b23ace9df55d15e90a9a939f04a5a771ea1  tmp/tlc/tla2tools.jar' | sha256sum --check
tests/shared_merge_tree/model/run.sh tmp/tlc/tla2tools.jar tmp/tlc/build
```

The runner uses one worker and a 768 MiB Java heap. It prints a unique directory with the exact modules, configs and a log per run. It requires a complete baseline search and the expected TLC exit code **and** named violation for each negative control. A parse error or resource limit fails the run.

## Scope of the checks

The callback probes require three reachable states. After a Keeper reconnect, the surviving upload worker receives the S3 reply and publishes on the new session. A separate probe requires the upload to land after the writer stops. After a process restart, the old reply can still be queued. `CallbackRouting` checks that only the surviving worker can receive it. The probes negate the target states so TLC prints a trace for each.

The [configuration](FailureWindows.cfg) has two nodes, one upload, one publication and at most two reconnects of the writer. There is one clock tick with up to one tick of skew in either direction per observation. Any node, packet or reply can stall indefinitely. The one fairness assumption is that a continuously enabled sweep eventually runs. This checks eventual collection after release, with no bound on elapsed time. The fixture has terminal states by design, so deadlock detection is off.

The correct fixture checks that active data and live pins have bytes, a resumed reader never consumes a missing object, an acknowledgement implies publication, and released data is eventually absent. The following broken variants check that the corresponding schedules are reachable. IDs refer to the [failure catalogue](../failure_scenarios.md).

| Variant | Counterexample | Expected violation |
| --- | --- | --- |
| `RevokeAck` | R2. The writer stops after acknowledging publication. Recovery revokes the active part. | `AckWasPublished` |
| `LostWorker` | K2. Reconnecting to Keeper blocks an upload callback in a surviving process. | `CallbackRouting` |
| `ExpiredCommit` | K2. The commit accepts an expired session's ownership proof. | `SessionWasLive` |
| `Rollback` | R2. Publication succeeds, its reply is lost and timeout triggers deletion. | `ActiveHasBlob` |
| `Unfenced` | K2. A new session revokes the reservation and GC runs before an old commit arrives. | `ActiveHasBlob` |
| `FastClock` | F11. The collector's clock advances past a deadline while a reader still owns a pin. | `PinHasBlob` |
| `StaleReader` | F11. A paused reader loses the session, then tries to use its cached snapshot after deletion. | `NoMissingRead` |
| `OneSweep` | S2. A delayed upload lands after the only sweep of a revoked reservation. | `EventuallyCollected` |

## Limits of this fixture

`Pin`, `Revoke` and `Drop` are atomic Keeper decisions. `Sweep` combines the eligibility check and object deletion. In a protocol model, separate those operations so other actors can intervene. The example reader handles a missing key by failing the read. It does not need to know if its session is still live.

The fixture uses current Keeper state. It cannot catch a missing `sync` on a stale follower. A model checking read barriers must supply the history and each session's observed position. Requests have at most one delivery per transmission. Lost responses, explicit retries and delays do not model regression of Keeper state. Expiry is independent of the clock. Each observation of a wall clock is within `Skew` of model time.

## Composing a protocol with the environment

- Supply an immutable request record with `session = Session(node)` and a distinct identity per transmission, even for retries of one logical operation. For S3, the session identifies when the worker captured the request. A later Keeper reconnect does not cancel its work. Channels are sets. For example, the fixture uses the operation name because each is sent at most once.
- Couple `Respond` to all effects of one service operation, including the decision to reject it. Check Keeper preconditions there. A client timeout does not remove a pending request. A reply is separately received or lost. The environment permits reordering, so a model that pipelines requests must impose any required per-session ordering.
- Keep acknowledgements and returned rows in a separate history that survives process failure.
- Couple `Crash` to loss of volatile state. A process can open a fresh session before its old one expires. Couple `Expire` to removal of ephemeral rights in the same step, including when the client has yet to notice.
- Keep cached views in the protocol. Schedule the reader independently from publication and cleanup. Use `ClockReadings` for a local wall clock and `now` for elapsed model time.

## Coverage by milestone

The [design](../../../src/Storages/SharedMergeTree/ARCHITECTURE.md) requires model checks before M4, M7 and M10 can merge. A green run covers individual races at the bounds below. It does not by itself clear a milestone.

| Milestone | Default checks | Still needed |
| --- | --- | --- |
| M1 and M2, disk and Keeper records | Models assume the specified storage and commit primitives. | Verify key routing, record codecs, transactional guards and version handling against real services. |
| M3, create and join | `Join`, `ReadFence`, `ReplicaLog`, `LastReplica`, `TakeName`, `EpochReuse`, `AttachName`, `GuardIdentity`, `Unopened`, `CreateFence`, `LogAuthor`, `LostMarker` | Compare the actual join and restart paths with a consistent log prefix. |
| M4, sessions and uncertain outcomes | `FailureWindows`, `Recovery`, `Discard`, `LogIdentity`, `MultiFence`, `PositionOrder`, `EpochLife`, `EpochClose` | Compare recovery from unknown outcomes with the real commit builders. |
| M5, deduplication | `Partition`, `VoidRange`, `TokenRead`, `TokenSwap` | Several tokens in one asynchronous insert and expiry by count or time. |
| M6 and M9, merges and mutations | `MergeGap`, `Assignment`, `Reconnect`, `PatchOrder`, `MutationOrder`, `Partition`, `Recovery`, `ReplicaLog` | TTL, whole mutation queues, cancellation and schema changes. |
| M7, cleaning | `LastReplica`, `DropTable`, `Ownership`, `OpenSweep`, `PartEpoch`, `SweepJoin`, `IdleMark`, `CleanSession`, `LogIdentity`, `Drain`, `CleaningSet`, `PositionOrder` | Combine positions with replacement of an epoch in flight. Test the real deletion path with the audit. |
| M8, references | `Ownership`, `DropTable`, `Drain`, `CleanSession` | Multi-owner parts and mixed copied and referenced files. |
| M10, partition operations | `PatchTransfer`, `Partition`, `VoidRange`, `MergeGap`, `ReplicaLog`, `DropMissing`, `MultiFence` | Chunked drops, full attach and replace, cross-table moves with copies and stale reads. |
| M11 and M12, patches and deferred reads | `PatchOrder`, `PatchTransfer`, `ReplicaLog`, `ReadFence`, `Drain` | Patch-part dependencies, cache and deferred-switch behavior under load. |
| M13 and M14, compatibility and operations | `Join` checks the format feature barrier. | Backup, restore, conversion and rolling upgrade tests. |
| M15, recovery from lost Keeper | Separate experimental suite below | More than one concurrent compaction, reservation races with nested tables and full recovery drills. |

`FailureWindows`, `Recovery` and `MultiFence` use the shared fault environment. The other models isolate specific interleavings. A combined check of those protocols under process failures, lost replies, session expiry and slow workers remains open.

## Protocol checks

The runner explores independent, finite models. Each fixes all behaviors outside its stated scope. For instance, the partition check assumes an atomic Keeper transaction for each change. The job recovery check examines the gap between that transaction and its reply. The numbers refer to design invariants. `Ownership`, `DropTable` and `Takeover` also exercise proposed sharing across tables. Version 1 copies between tables.

The models of recovery after losing Keeper run separately, including the six older experiments `Takeover`, `ResolvedMark`, `EnableRecovery`, `Move`, `MoveOrder` and `MoveMode`. To run all recovery experiments and their controls, use

```sh
tests/shared_merge_tree/model/run.sh tmp/tlc/tla2tools.jar tmp/tlc/build --recovery-only
```

These results do not authorize recovery in layout version 1. The default `Recovery` model concerns a commit with an unknown outcome, even when Keeper remains intact.

### Keeper-loss experiments

The first three checks follow [the recovery rules at `b4e14c11548`](https://github.com/Gioppix/ch-shared-engines/blob/b4e14c11548/src/Storages/SharedMergeTree/RECOVERY.md). The next eight follow [the earlier proposal at `07875ce1572`](https://github.com/Gioppix/ch-shared-engines/blob/07875ce1572/src/Storages/SharedMergeTree/RECOVERY.md). The six older models retain their original hypotheses. In particular, `Takeover` uses claims that have since been replaced by permanent decisions.

| Model | Bounds and questions |
| --- | --- |
| [ActivateChain](ActivateChain.tla) | Two workers took snapshots at 10 and 11 before activation. Entry 12 drops a row. Can a late candidate hide a delta from 10 to 12, restoring the row (I22)? |
| [ValidateChain](ValidateChain.tla) | One session validates an intact Keeper history with up to three entries. A base at 2 can replace the first delta while a delayed shorter write arrives. Can the chain fall behind the confirmed position (I22)? Can a healthy history be rejected? |
| [DelayedStop](DelayedStop.tla) | A delayed request to create `T/replaced` can reach a new table or a directory with the old marker name and version. Does the multi check the original marker and generation? A different generation of the original table is also supplied as an inconsistent input to this guard. |
| [Successor](Successor.tla) | A is being recovered as B by two workers with different candidates. A second loss starts C, which must recover A or B according to the first decision. Earlier workers can resume. A can disable recovery, drop or receive an insert outstanding when a worker creates `T/replaced`. Each conditional decision on generation, first base and successor can lose its response. Is a closed source barred from deleting until the decision? Is every selected successor eventually published with the correct base (I24, I31, I32, I34)? |
| [Abandon](Abandon.tla) | Two delayed record writes, a competing winner and a worker that undoes the losing attempt. The losing root may remove a prepared reference with its exact record under the abandoning marker. It may delete no blob. Can the path always be used again (I10, I31)? |
| [AttemptCleanup](AttemptCleanup.tla) | One losing attempt can stop at any point in its announcement. A copy can arrive before, during or after a sweep. Is every copy found by the winning root or reported by the audit? A copy after the quiet period can require operator action. |
| [CreateFollow](CreateFollow.tla) | Up to two handovers can overlap the index listing, decision reads and index cleanup. Can a creator miss a successor absent from the initial list (I26)? |
| [FirstBase](FirstBase.tla) | An outstanding lower counter pins an old epoch's mark. Can a late duplicate upload of an already dropped and trimmed insert be offered if the epoch is left open during activation (I25)? This checks one candidate snapshot. |
| [Replaced](Replaced.tla) | One replica detects a closed generation while another can still send a commit. Does the commit check the marker in its own multi (I34)? The path stays in one incarnation. |
| [DeltaFloor](DeltaFloor.tla) | Fold the first delta into a base, trim it, allow a late duplicate and restore a Keeper snapshot. A different id at the same stored position is an explicit bad input. Does checking just the listed deltas miss a conflicting log entry (I33)? |
| [DeltaWrite](DeltaWrite.tla) | The old delta request can arrive after a new session saw an empty slot. Can both histories win, or can the writer advance the position after reading back a different id (I33)? |

`ValidateChain` assumes one generation, immutable ids and a log with all entries after the durable position. A successful position change increments the version. An unchanged version lets the reader compare the end it observed with the log after `sync`. Validation must finish under weak fairness because the writer has finitely many steps. `EarlyFold` is checked twice. Confirming a new delta that begins below the base can advance Keeper beyond the recoverable history. Independently, the base can make a healthy table look damaged. `DeltaFloor` tests actual rollback and mismatched ids separately.

`Successor` checks permission to start a delete. The data plane and revocation of a delete already sent are outside that model. A failed conditional write and a lost successful reply both require reading the permanent decision. The model assumes atomic conditional creation and collapses repeated reads into one eventual read.

The first worker for B can stop after writing `end`, even before receiving the reply. The second can arrive after this decision. If it sees its own attempt in `end` it continues with the already selected base and finishes publication. `StopOnDecision` stops on any decision and can leave B unpublished. The second worker for B and the sole worker for C remain available. Weak fairness for worker steps, at most one further loss and finitely many old requests give eventual publication and permission to clean.

`Abandon` requires a worker to resume the rollback. `AttemptCleanup` assumes that listing, completion of the quiet period, a final sweep and audit eventually run when continuously enabled.

### Core checks and earlier experiments

| Model | Bounds and safety questions |
| --- | --- |
| [Partition](Partition.tla) | One empty partition or three existing parts. Three competing insert attempts with the same token, two partition drops, a delayed cleaner, mutation or detach of the middle part and merge selection. Compare the live blocks to the expected rows independently of the part names. Does publication validate every input (I2–I4, I6), the token creation and the version of the void ranges (I14, I19)? |
| [Ownership](Ownership.tla) | One physical key and two tables. A reader joins either one. Can the reader or a clone acquire a reference after a cleaner has proved the object unreachable? Can a scan miss the transition from a log removal to a retired record (I1, I9, I10)? |
| [DropTable](DropTable.tla) | Both table paths can be dropped, cleaned and recreated. Can an outstanding clone or an epoch sweep confuse two incarnations? Does the dropped owner's key survive as long as a live clone needs it (I1, I10, I16)? |
| [Recovery](Recovery.tla) | One job, an already durable output, two Keeper sessions, two log entries and a possible successor job. May a delayed request commit after revocation, lose its evidence to trimming or race an epoch closure (I1, I5, I13, I20)? A cleaner must observe inactivity through the cutoff. The same server can replace its epoch while a request and the old session are still live. The probe requires that race, and `IgnoreEpoch` permits a late commit after replacement. Each reconnect invalidates the earlier observation, even if the second session has also expired by the closing transaction. For `NoScanSync`, a new session can read a stale prefix before observing the log. This tests the assumption that an unsuccessful fence removal alone gives no read barrier. |
| [ReplicaLog](ReplicaLog.tla) | Two rows, one lower outstanding block, a mutation cutoff, one merge, one drop and a follower deferring its merge switch. Compare the live and replayed records with a fold of the single-use identities in the log, including the exact input set when a merge is deferred (I11, I12, I15). |
| [Takeover](Takeover.tla) | One key initially required by two recoverable tables. Each publishes either a retirement or a drop. Can an old cleaner, even after an arbitrary pause, delete bytes needed by recovery (I21, I24)? Conditional claims have one winner by assumption. In `ForgetClaim`, cleanup removes a recovered clone’s claim before its old drop resumes. |
| [ResolvedMark](ResolvedMark.tla) | Two insert counters, one durable checkpoint, optional removals and a late duplicate upload. Does compaction remember dropped inserts above the mark? Is an acknowledged insert beyond the checkpoint still offered (I25, I27)? |
| [EnableRecovery](EnableRecovery.tla) | One retirement, an activation, the first base and a cleaner that can pause across activation. Can an older base name deleted data (I21)? |
| [Move](Move.tla) | One move between two recoverable tables, starting with durable prefixes through both preceding entries. Two recoveries race each other and the writer, including loss of volatile observations at any point. Do both restorations agree, including after an acknowledgement (I28)? The first conditional write of the cut wins. |
| [MoveOrder](MoveOrder.tla) | Three moves in one Keeper order, either a triangle or a return move followed by a third transfer. Writers can help preceding moves in any order. Is the winning cut a valid prefix on every table (I28)? Under weak fairness of persistence, can a cycle block progress before closure? |
| [VoidRange](VoidRange.tla) | Drop a merged part containing two tokens. Can either retry be suppressed after a cleaner removes tokens or the void range (I14, I19)? |
| [OpenSweep](OpenSweep.tla) | One counter in a continuously open epoch. The sweep lists the candidate before reading the mark. A delayed duplicate upload can arrive after deletion. Is every scheduled deletion safe (I1, I9)? A discarded object must eventually stay absent given weak fairness for mark publication and repeated sweeps (I18). |
| [PartEpoch](PartEpoch.tla) | An open author adds two parts while an earlier epoch closes. Can a sweep delete a blob owned by either new part (I1)? |
| [CleaningSet](CleaningSet.tla) | Two cleaners overlap after a lease change. Can one lose a uid from `cleaning` during deletion, leave an unbacked uid there or finish against a new table at the old path? |
| [Join](Join.tla) | An older binary tries to register while the final replica leaves, a new format feature is enabled or the path is reused (I16). |
| [LastReplica](LastReplica.tla) | Two original replicas leave and one name may be reused by a different table. Does the last replica drop the table in the same multi, and do the other departures check the parent child version? A delayed second step races a join, insert and administrative removal of the replacement. Its session can reconnect after observation. A closed owner is represented by its last epoch, and a replacement always changes its stat. |
| [TakeName](TakeName.tla) | Two servers observed the same closed registration. A new owner takes it in place or recreates it at version zero. Does the losing server test both version and creation id? |
| [EpochReuse](EpochReuse.tla) | One generated epoch id may be a repeat. Can a join miss a closure moving from its own node into the compacted list? |
| [AttachName](AttachName.tla) | A local restart races removal of its name and a replacement with the same server or the same table UUID. Can `ATTACH` restore a removed registration or mount a different table? |
| [EpochLife](EpochLife.tla) | Can an observer take a replica name or drop a table despite a sign of life, a brief reconnect or a change of its own session? Can an uninterrupted observation of a dead owner succeed? |
| [EpochClose](EpochClose.tla) | Can a local `DETACH` or a subsequent `ATTACH` let the cleaner delete a part while a query still uses its old snapshot? |
| [GuardIdentity](GuardIdentity.tla) | After a drop, nested paths recreate a guard and target at version zero. Can a delayed position write, table operation or cleanup batch affect those paths (P0)? The guard is respectively the epoch, live marker or dropping marker. |
| [MultiFence](MultiFence.tla) | Two block numbers and a separate attempt fence. A drop can revoke a single block. Test publication, timeout, lost messages, expiry and recovery with two possibly overlapping sessions (I5, I19). A retained log is scanned in one step. |
| [DropMissing](DropMissing.tla) | A partition may be missing, present or restored with a nonzero block base. Can an acknowledged row survive `DROP PARTITION` if a stale node reports absence, including across reconnect (I19)? |
| [PositionOrder](PositionOrder.tla) | A position request can arrive after a new session reads the position and writes again. Entry 1 merges without changing rows, entry 2 drops the output. The replica can keep serving the inputs. A query may retain either part across the switch. Can a cleaner lose a pin or an unresolved outcome (I1, I12, I13, I20)? |
| [Unopened](Unopened.tla) | Two readable parts surround a third added at entry 1 and removed at entry 2. One query takes a snapshot and one merge selector examines its input range. Can a failed or delayed object read change the part set, omit a row, block log application or hide a gap (I3, I12, I17)? |
| [CreateFence](CreateFence.tla) | Two competing creators with identical random draws, one retry under a new incarnation, one path, outstanding requests, expiry and lost replies. Can an earlier send take effect after a retry succeeded and its table was dropped? Can one creator delete another's marker? |
| [LogAuthor](LogAuthor.tla) | An administrator closing an epoch chooses an author without joining. An existing closure can be compacted concurrently. Can a collision with an open writer cause a sweep to delete its pending upload before commit (I1)? |
| [LostMarker](LostMarker.tla) | Another server can continue a creation or recovery reservation after the reply was lost. Keeper can return to an earlier snapshot. Can a negative read cause deletion of the only table object identifying a recoverable state? |
| [MergeGap](MergeGap.tla) | Two new allocations above base 10. Can a merged range span an unresolved block (I3)? A probe requires a successful merge after cancellation. |
| [Assignment](Assignment.tla) | Three singletons. Two rival jobs can each reserve one pair containing block 2. Does the selector assign inputs already taken or consumed? Can an outdated reservation cross a committed part? Probes require cancellation followed by reassignment, a commit between the list and the content read, and a cancellation overtaken by a different merge. |
| [Reconnect](Reconnect.tla) | One session owns the marker, another has sent a replacement and a third is reconnecting on a lagging Keeper node. Can the old request displace the acknowledged owner? Can a stale read suggest a lost write or let a merge span an outstanding block (I3, I30)? |
| [PatchOrder](PatchOrder.tla) | One row, an update at 11 and a mutation at 12, optionally preceded by a mutation at 10. Can the assignment miss an update fenced as `Update` or `Unknown`, or apply it out of order? Probes cover a split around a patch, progress below an open fence, retry after a refusal and a cancelled update. |
| [PatchTransfer](PatchTransfer.tla) | One prepared patch sets a row from 2 to 99. A move or detach transfers only materialized bytes. Can a transfer miss a patch published first? If the transfer wins, can the patch erase its void range? Probes require refusal, a successful transfer after a conflict and a patch published after transfer. |
| [MutationOrder](MutationOrder.tla) | Two writers in one partition, with a possible retry after a version conflict. Can a mutation be committed below a version already applied? The probe requires the second writer to release 11 after losing to 12 and succeed at 13. |
| [Discard](Discard.tla) | After proving absence, can the writer both discard and resend the same uid (I5)? A second run of that fault checks for a delete landing after the new commit. |
| [SweepJoin](SweepJoin.tla) | A new writer joins and publishes during the sweep, or an older detached part exists before the sweeper joins. Can relying on a cached set of detached parts lose data (I1)? The two legacy controls also accept absence as evidence of closure and either list keys late or read a stale epoch list. |
| [IdleMark](IdleMark.tla) | Two counters, the higher discarded, one late upload and two sweeps per quiet period. Can the mark stall or the sweep stop early while the lower counter finishes (I18)? Resolution, enabled publication and sweeps have weak fairness. The upload must land before the quiet period ends. |
| [Drain](Drain.tla) | A follower and a delta writer replay two removals. One input has a reference, the other may be pinned. Can a partially rewritten entry change the result of replay (I11)? Does deletion wait for both readers and the durable position (I1, I21)? |
| [MoveMode](MoveMode.tla) | A source resets its recovery generation or performs its last drop while the destination stays enabled. Does a move missing from the cut disappear on only one side (I28)? |
| [ReadFence](ReadFence.tla) | A two-entry log with trimming after epoch closure. Can a stale read, checking the epoch separately or serving a query after learning of closure return a stale result (I29)? The final multi-read is the query’s linearization point. |
| [CleanSession](CleanSession.tla) | One retired owner and one possible clone. Loss of either confirmed position writes or applied entries must block cleaning. After a reconnect, reusing proof from the first session lets a stale read miss the reference (I1, I30). The table marker stays present. |
| [TokenRead](TokenRead.tla) | A retry overlaps a drop or starts after it. A duplicate answer requires a barrier before reading the token and its void range (I14). A subsequent local read must wait for the observed entry. |
| [TokenSwap](TokenSwap.tla) | Two retries read the same void token. The cleaner may remove it. Can both writers publish a row, or can one acknowledge an insert that never happened (I14)? |
| [LogIdentity](LogIdentity.tla) | A Keeper snapshot can lose the tail of a three-entry log. New writes may reuse lost sequence numbers. When the applied and acknowledged positions differ, does comparing both entry identities detect loss before cleaning resumes (I30)? Entries required for comparison are retained here. |

`EpochLife` starts with one open epoch. The owner and observer timeouts are three and six ticks, in either order. The observer reads both versions after `active` disappears and waits for the longer timeout plus one third of the owner's timeout. This models taking a name or dropping a table. It leaves out the cleaner and its separate rule for replicas that lag too far behind. The observer can lose its session once and must then repeat the observation. The final transaction checks the epoch's child version and the version of `alive`. A sign or a brief reconnect can race the transaction after the last read. A reconnect followed by expiry increments the child version twice. An owner that stays active already prevents removal of its epoch.

`EpochLife` counts changes to `active` separately from writes to `alive`. In ClickHouse Keeper a `set` of `alive` also increments the parent’s `cversion`. The model gives the observer less evidence. `SkipSign` demonstrates the need for the second check when the counters are independent. In Keeper the `cversion` check alone catches that sign.

The sign is due every third of the owner's timeout. A tick can represent absence, a refused sign, a short session, a pause after a refused allocation, an ordinary connection or a brief reconnect. A due sign is the table's first request even in a short session. A refusal of the sign itself gives no evidence. The model permits a whole observation without an accepted request. It abstracts the retry delay and assumes the owner gets a chance to send when scheduled.

`LastContact` requires a whole owner timeout since the last contact before takeover. It counts every tick when Keeper could accept a sign, including ticks when none is due, and every brief reconnect. It excludes a refusal of the sign itself. The model starts `sinceSeen` at zero, allowing the owner to have been connected right at the start of observation. The check is strict in ticks. Contact in tick `m` can last until just before tick `m + 1`. At the start of tick `n` the counter `sinceSeen` is `n - m`, so only `sinceSeen - 1` complete ticks without contact are certain. This is why `LastContact` requires `sinceSeen > owner`.

With an owner timeout of six ticks and an observer timeout of three ticks, the first sign is due at tick two. An owner that loses contact just before that sign can still have been present in tick one. At tick eight the owner has been out of contact for at least six complete ticks. `BoundaryProbe` requires this takeover to be reachable. The controls remove the extra period, shorten the wait by one tick, use the observer's period or delay the sign for half, one or two owner timeouts.

`Protected` checks accepted evidence. `SignsDue` rules out a takeover after missing a due opportunity. `FullInterval` checks that the current observer session covers both timeouts. `Quiet` requires a decision on an undisturbed interval to succeed. It makes no fairness claim about reaching a decision. `QuietProbe` requires a successful takeover after disappearance and an observer restart.

`EpochClose` isolates a local shutdown before any remote timeout. It has a reader, a merge replacing its part, a cleaner and one possible reattachment in the same data directory. Stopping admission and checking for readers must happen in that order. The removal of `active` leaves a pinned position in force. A refused close can leave the epoch open too. The model relies on `DatabaseAtomic::assertDetachedTableNotInUse` for the local guard. It checks both the case of a pinned reader after `DETACH` and reclamation after release and reattachment. It omits network partitions and forced closure by a remote cleaner.

`CleaningSet` starts after the entry has drained. It removed uids 1 and 2. Only 2 has a reference, which can disappear during the run. A separate retired uid 3 lets the cleaners work on different records. Each worker can stop at any point and retry a version conflict once. Each uid owns two objects deleted separately. The model checks safety through the entire deletion interval, including after the last object disappears and before the record goes. There is no fairness assumption or progress guarantee. Two probes reach a successful retry and cleanup of a uid first transferred to `retired`.

`Kept` excludes a referenced uid from both the published list and deletion. `Listed` requires a uid whose deletion has started to remain on the list while its record exists. `Tracked` requires every uid with any objects left to have a log entry or a retired record. This covers losing track of the last object of a partially deleted part as well as forgetting to retire a part that still has a reference. Tracking stops at path reuse, where the model discards the old table’s records.

The stale final transaction in `NoFinishVersion` is restricted to the race on the same entry. One cleaner saw a reference to 2, the other published both uids for deletion. If the first cleaner retires 2, it clears the list just as the second starts deleting 2. The marker controls reuse the path with the same log name at version zero and the same cleaning version as an old observation.

`Read` samples the list and references together. The implementation must read the list first and references second in one session. The model omits entries where every uid still has a reference. Processing such an entry takes no uid out of the list. The model also omits a separate lost reply, which requires the same fresh read as a version conflict.

`PartEpoch` checks the epoch of every new uid in a multi, including the second one. Each candidate owns an old enough blob. The table stays in place, the author stays open and the sweep sees a consistent set of owners. The model omits borrowed blobs. `OnlyFence` checks only the author's fence. `FirstOnly` allows an upload from the earlier epoch in the second record and delays deletion until after commit. `LastOnly` allows one in the first record and forces deletion before commit. Separate probes require a successful commit and a sweep that deletes an unclaimed object.

`TokenSwap` starts after the drop, with the void range unchanged for the rest of the run. There is no expiry of valid tokens. The writers replace the old node by removing and creating it in one multi after checking its creation transaction id. `Set` preserves that id. `VersionOnly` compares the data version, zero for both old and new nodes. Either lets the second writer publish as well. If the cleaner gets there first, a failed replacement is no evidence of a duplicate. Both retries must read again. Two probes reach completion after contention with and without a cleaner.

In `Recovery` and `MultiFence` the resolver may open a new session before the old one expires. Expiry removes only the fences of the expiring session. `AssumeExpired` skips removal on reconnect. A scan can then miss a commit still on its way from the first session. `Recovery` treats the replica as active for the cleaner while either session is alive. It does not model a gap during transfer of the liveness marker.

`FenceLifetime` checks that an attempt fence cannot outlive its original session. While the client is still preparing its request and that session is live, the fence must still exist. A partition drop can revoke an individual block number. `CurrentOwner` assigns expiry to the current session after a reconnect, and `AnyExpiry` removes the fence when either session expires.

In `Recovery` a worker reads the log in two steps after it tries to remove the job fence. A replacement can close its epoch and allow trimming in between. `SkipFinalEpoch` trusts a negative scan even after closure. `BlindScan` treats a missing batch as proof of absence. Its two checks show both the wrong discard decision and the later deletion of committed data. In `Partition`, a retry must add a row when no previous attempt remains in the expected history. `IgnoreVoid` suppresses the retry after a partition drop.

`Reconnect` isolates the transfer of `active` between sessions. A fresh read observes the child version before the replacement multi. Reusing the path after the epoch closes changes its creation id. An old request may arrive after the current session takes ownership. In separate checks, treating `ZNODEEXISTS` as success or ignoring the child version first loses ownership, then lets another server take over after expiry. Two probes require a successful retry and a late delivery after successful replacement. `OldLoop` lets the superseded session retry a failed replacement with a fresh child version. Even the conditional write then displaces the current owner. The current session stays alive. Keeper retains the full log throughout. The stale prefix lacks both a previously applied entry and the fence for block 11.

`Assignment` checks reservation and selection up to the multi that creates a job. The selector has its own id. Each rival target serves as a unique id and the number of ids issued gives the parent version. Reads observe a prefix of one ordered history. In `LateContent`, a job commits after the second snapshot, so its node disappears while both inputs still appear free. The exact-input check at commit would reject this duplicate work. `Targets` adds a job's target to the second snapshot and can produce crossing ranges before the version check. `MergeGap` checks block allocation separately, including an older fence list and a stale second snapshot.

`PatchOrder` uses commands whose order matters. Starting at zero, mutation 10 adds one, patch 11 sets the value to four, and mutation 12 doubles it and adds one. With a committed patch the result must be nine, even if the patch commits after the job. A single job that runs the patch before both mutations produces eleven. The selector can stop at 10 while an update at 11 is outstanding. The value at 10 must already be one, since a later patch could hide a skipped command. A refused selection can restart with new snapshots. The mutation at 10, if present, is known from the start. This model omits killing mutations, multiple sources and changes to the schema. `MutationOrder` treats the number of committed mutations as a version and checks allocation and retry separately.

`PatchTransfer` tests the shared version on the node for the original partition. The moving worker reads the version before applying the log and looking for pending updates. The patch worker preserves the content when setting the node. If the patch commits first, the moving worker must see it, lose the version race or find a changed input. If the transfer commits first, a late patch concerns no remaining row and must keep the new void range. Each commit and its acknowledgement are one step. The destination and the data copy are outside this model.

In `PositionOrder`, the timeout leaves the first write outstanding. `NoCAS` lets it overwrite a newer position after trimming. One check catches a position below an already trimmed entry. Another catches a pin on an entry that is gone. An older atomic snapshot that lacks a needed pin would also have a lower applied position, which still blocks deletion. `SplitLock` instead samples the pins before applying the removal and the position afterwards. This can delete bytes still in use. `NoDeferredPin` omits the protection needed while the replica still serves the merge inputs.

An unresolved attempt in `PositionOrder` keeps both entries above the floor, even if the second entry would be trimmed first. Its resolved mark must stay at zero until resolution. `EarlyMark` advances that mark after the first apply.

`Unopened` assumes no cleanup and weak fairness of log application and query completion, including the query timeout. It gives no fairness to opening the part. A query whose snapshot needs it may time out with an exception. It can return a row only after a successful open, even if a previous attempt returned `404`. Only the gap and readability checks at merge selection are modeled.

`CreateFence`, `LogAuthor` and `LostMarker` follow [the design at `e9277a5fd14`](https://github.com/Gioppix/ch-shared-engines/blob/e9277a5fd14/src/Storages/SharedMergeTree/ARCHITECTURE.md). The first assumes unique sequential numbers under one root, distinct derived identities and successful writes of the table objects. A definite refusal allows deleting the object. A lost reply leaves it in place, even after an apparently negative lookup. Another server may already have joined, dropped and collected the table. After the quiet period, collection first removes the object, then the registration. `Marker` checks presence before that deletion and absence afterwards. `EarlyRetry` allows a retry before resolution. `NoOverlap` catches the outstanding request that can still win, and a separate run checks the later delivery after a drop. The test for `NoRevoke` checks both the earlier request's eligibility and an actual late delivery. `LostMarker` rolls Keeper back after another worker makes a table recoverable. One snapshot predates allocation. Another restores the creation fence, so removing it succeeds despite the earlier commit. Both paths must retain the marker. `LostMarker` also checks an unpublished reservation that has no registry entry yet.

The default configurations of `CreateFence` and `LogAuthor` include `AfterDrop` and I1. Three controls run again with just those invariants, so an earlier failure of `OneAttempt` or `Fresh` cannot hide the later consequences. `SampleOnly` makes a cleaner trust an observation without proof that the writer closed.

The searches omit simultaneous crashes during chains of moves, multiple generation resets, premature local application, exact time bounds on cleanup, marker storage failures and C++ implementation behavior. The environment fixture, `OpenSweep` and `IdleMark` check eventual collection under weak fairness. Finite terminal schedules are allowed.

Each `check` in [run.sh](run.sh) names an expected finding. For example, `NoFloor` publishes the current position while an outcome remains unresolved, `ReverseScan` lists retired records before the log, and `SplitAllocation` lets a second caller publish a resolved mark between counter allocation and registration. Each case must fail at its own invariant.
