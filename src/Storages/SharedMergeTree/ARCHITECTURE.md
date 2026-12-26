# `SharedMergeTree`: architecture

This document is the design of the `SharedMergeTree` engine family. Implementers, reviewers, the TLA+ model, the reconciler and the tests all work from it. A change of protocol changes this file in the same pull request.

**Status on 2026-12-25:** design only. No engine code exists yet, and no performance figure here is measured unless it says so. Sizes marked *estimate* are arithmetic.

Contents: [1 Goals](#1-goals-and-non-goals) · [2 Overview](#2-overview) · [3 Class structure](#3-class-structure) · [4 Parts in object storage](#4-parts-in-object-storage) · [5 Keeper layout](#5-keeper-layout) · [6 Commit protocol](#6-commit-protocol) · [7 Operations](#7-operations) · [8 Discovery and consistency](#8-discovery-and-consistency) · [9 Merge and mutation assignment](#9-merge-and-mutation-assignment) · [10 Garbage collection](#10-garbage-collection) · [11 Read path](#11-read-path) · [12 Costs](#12-costs) · [13 SQL surface](#13-sql-surface) · [14 Operations and compatibility](#14-settings-observability-and-compatibility) · [15 Invariants](#15-invariants) · [16 Rejected alternatives](#16-rejected-alternatives) · [17 Milestones](#17-milestones) · [18 Open questions](#18-open-questions) · [19 Recovery](#19-recovery-after-a-loss-of-keeper) · [20 Formats](#20-formats)

## 1. Goals and non-goals

- Every replica reads and writes the same parts in object storage. A part is stored once, whatever the number of replicas.
- ClickHouse Keeper holds the set of live parts. A node with an empty disk needs only Keeper and the bucket to serve the table.
- An acknowledged insert survives the loss of every compute node.
- Replicas are equal. There is no leader whose loss stops inserts, reads or merges.

Not in the first version: `MergeTree` transactions, unique keys, several disks in one storage policy, `TTL ... TO DISK` or `TO VOLUME`, `MOVE PARTITION TO SHARD`, Apache ZooKeeper. Each is rejected with an exception, never ignored.

**Required of Keeper:** the feature flags `MULTI_READ`, `CHECK_NOT_EXISTS`, `CREATE_IF_NOT_EXISTS` and `CHECK_STAT`. The engine checks them when a table is created or attached.

**Trust.** Object storage is strongly consistent for reads after writes, and an acknowledged `PUT` is durable. Keeper is linearizable for writes, and for reads after `sync`. Clocks of different hosts are never compared.

## 2. Overview

```
INSERT on replica A                                        SELECT on replica B
  1. write blobs under a new uid  ----> object storage <----  4. read blobs (through the cache)
  2. one Keeper multi: part record + log entry
                 |                                                    ^
                 v                                                    |
              Keeper: parts/, log/  ---- 3. watch on next entry ------+
```

Four ideas carry the design:

1. **The commit is one Keeper multi.** Blobs are uploaded first, under keys that nothing else uses. The multi then makes the part live, or nothing happened.
2. **A log for discovery, a set for truth.** `parts` holds the live set and decides conflicts. Each commit also appends one `log` entry, so a replica learns about a change by reading that entry and never lists `parts` again after it joined.
3. **Every attempt has a fence.** The commit consumes an ephemeral node whose path never recurs. Whoever removes that node first decides, once and for all, whether this send is committed or can never be.
4. **Blobs are deleted by proof, not by age.** Replicas publish which removed parts they still use. A blob is deleted when no replica holds or can ever again acquire it.

### Terms

| Term | Meaning |
|---|---|
| `T` | Keeper path of the table, the first engine argument |
| incarnation | random UUID of one life of the table, from `CREATE` to `DROP` |
| epoch | random UUID chosen by a replica process for one table when it joins; never reused |
| uid | `<epoch>-<kind><counter>`, the identity of one attempt to write one part |
| part record | the content of `parts/<name>`: `uid`, `deps`, header, manifest |
| manifest | map from the files of a part to blobs |
| `deps` | other uids whose blobs the manifest uses |
| fence | the ephemeral node that a commit consumes. It has its own identity: a new fence never has the path of an earlier one, even when the same uid is sent again |
| position | the log sequence number up to which a replica has applied the log |

## 3. Class structure

```
IStorage
 └─ MergeTreeData
     ├─ StorageMergeTree
     ├─ StorageReplicatedMergeTree
     └─ StorageSharedMergeTree            new, src/Storages/StorageSharedMergeTree.{h,cpp}
          ├─ SharedMergeTreeKeeper        layout, records, building and resolving commits
          ├─ SharedMergeTreePartsUpdater  applies the log, mounts parts, owns the position
          ├─ SharedMergeTreeSink          insert, attach
          ├─ SharedMergeTreeJobs          assignment and fences of merges and mutations
          ├─ SharedMergeTreeCleaner       garbage collection, sweeps, old tokens and mutations
          └─ SharedMergeTreeSession       join, liveness, epoch, readonly state
```

All classes except the storage live in `src/Storages/SharedMergeTree/`.

`StorageSharedMergeTree` derives directly from `MergeTreeData`. It does **not** derive from `StorageReplicatedMergeTree`: that class is built around a queue per replica, fetches between replicas and local copies, and most of its overrides would have to be disabled.

**Reused as is:** part formats, `MergeTreeData::Transaction`, part states, merge selectors and `MergeTreeDataMergerMutator`, `MergeTask`, `MutateTask`, `DistributedMergePredicate`, `getCommittingBlocks`, `EphemeralLockInZooKeeper` and `EphemeralLocksInPartitions`, `ReplicatedMergeTreeTableMetadata`, `ReplicatedMergeTreeMutationEntry`, `AsyncBlockIDsCache`, `PatchPartsLock`. Keeping the `block_numbers` layout of `ReplicatedMergeTree` is what makes most of these usable unchanged.

**Seams in existing code**, all small:

| File | Change |
|---|---|
| `DiskObjectStorage::wrapWithMemoryMetadata`, `MetadataStorageFromMemory` | accept a function that maps a path to an object key (today the generator takes no path) |
| `MergeTreeData` | `getStoragePolicy` is already virtual; add a way to add and retire a given list of parts, taken from `loadNewlyAppearedParts` |
| `registerStorageMergeTree.cpp` | the `Shared` prefix: engine names, path and replica arguments, default settings |
| `IStorage::isSharedStorage` | returns `true` for the new engine. The callers already exist |
| `castStorage<StorageReplicatedMergeTree>` sites | `TCPHandler`, `ReplicasStatusHandler`, `StorageSystemReplicas`, `SelectStreamFactory` with `ReadFromRemote`, `projectionsCommon`, `SYSTEM SYNC / RESTART / DROP REPLICA`, `ServerAsynchronousMetrics` need an equivalent branch |
| `DDLAdjustingForBackupVisitor`, `extractZooKeeperPathFromReplicatedTableDef` | recognise the `Shared` prefix |

The build flag `CLICKHOUSE_CLOUD` stays `0`. Code under it refers to headers that the public tree does not contain.

## 4. Parts in object storage

### Overlay disk

The table takes the disk of its storage policy, which must be backed by object storage, and wraps it with `DiskObjectStorage::wrapWithMemoryMetadata`. The result shares the object storage, its cache and its limits with the original disk, but has a private file tree in memory. The metadata of the original disk (`local`, `plain_rewritable`) is never used, so any existing S3 disk works without new configuration.

- **Mounting** a part creates its directory in that tree from the manifest. After that, all code that reads parts works unchanged.
- Mounted files are marked as shared (`ref_count > 0`). `MetadataStorageFromMemory` never releases the blobs of such a file. So no local cleanup path of `MergeTreeData` can delete shared data. Only `SharedMergeTreeCleaner` deletes blobs, by key.
- Mounting inserts all files of a part in one call, already marked. `incrementBlobRefCount` is not used: it scans the whole tree for each blob and assumes that a blob has one path. Here a blob may have several, so each record carries its own mark. `createHardLink`, which throws today, adds a second marked record.
- Files written by this server are marked after the upload and **before** the commit is sent. From then on, removing them locally deletes nothing, and discarding a failed attempt is an explicit delete by key.
- `supportZeroCopyReplication` is already `false` for this metadata type, so zero-copy code stays inactive.

### Keys

```
<disk prefix>/<shard>/<incarnation>/<epoch>/<kind><counter>/<blob number>
```

`<kind>` is `i` for an insert, `u` for a lightweight update, `m` for a merge or mutation and `c` for a clone. It is part of the uid, so the origin of a blob is known without Keeper (section 19). Blob numbers of a uid are dense from 0.

`<shard>` is a hash of the uid modulo a small constant (16 by default, fixed at `CREATE`), so that load spreads over key prefixes and a sweep needs one `LIST` for each shard. The part name is not in the key. A part therefore gets its name at commit, and allocating a block number can overlap with the upload.

A key is written by one attempt with one content. It is never rewritten and never used again after a delete. Caches keyed by object key can never be stale.

### Formats

Packed storage below `min_bytes_for_full_part_storage_on_object_storage` (1 GiB by default), full storage above it. No new format is added.

- **Packed**: one blob. Its small metadata files, marks and primary index follow the archive index at the head. The record stores two lengths: up to the end of the small metadata files, and up to the end of marks and primary index. So a replica opens the part with **one** `GET` of exactly that range. The read must not be widened to a cache segment: measured on 2026-12-25 with a local S3 server, opening a packed part takes 9 `GET` requests without a cache, and one with the filesystem cache, but that one loads 4 MiB to use about 6 KB.
- **Full**: one blob for each file. The manifest is large, so it is a blob itself, together with the small files. It is written last and the record points to it. This is also one `GET`.

A manifest is stored inside the record while it is at most 1 KiB, which holds for packed parts.

### Checks when a replica joins

`CREATE` writes a small marker object that contains the incarnation. A joining replica must read the same marker through its own disk. A replica with a different bucket or prefix is refused instead of reporting missing data later.

## 5. Keeper layout

Everything is under `T`, except references between parts, which are global so that tables can share blobs. `<root>` is a server setting, `/clickhouse/shared_merge_tree` by default. It is stored in the table and compared at join.

| Path | Kind | Content |
|---|---|---|
| `T/table-<incarnation>` | persistent | marker of this life of the table. `DROP` replaces it with `T/dropping-<incarnation>` |
| `T/format` | persistent | format version and required features |
| `T/metadata`, `T/columns` | persistent | as in `ReplicatedMergeTree`. The version of `metadata` is the metadata version |
| `T/parts/<name>` | persistent | record of each **live** part |
| `T/log/log-<seq>` | persistent sequential | one entry for each commit |
| `T/block_numbers/<partition>` | persistent, never deleted | `base` (0, except after a recovery) and `void`, a list of block ranges whose rows were removed by a statement |
| `T/block_numbers/<partition>/block-<n>` | ephemeral sequential | fence of an insert, a mutation or a partition operation |
| `T/jobs/<partition>` | persistent, never deleted | its version serializes assignment |
| `T/jobs/<partition>/<fence id>` | ephemeral | fence of a merge or part mutation: `{uid, target, inputs, replica}` |
| `T/attempts/<fence id>` | ephemeral | fence of any other commit |
| `T/mutations/<n>` | persistent sequential | as in `ReplicatedMergeTree` |
| `T/deduplication_hashes/<hash>` | persistent | `{part name, uid, block number}` |
| `T/replicas/<replica>` | persistent | current epoch, host |
| `T/epochs` | persistent | its version is raised by every join |
| `T/epochs/<e>` | persistent | `{replica, server, supported format}`. Exists while the epoch is open. An epoch without this node is closed for good |
| `T/epochs/<e>/active` | ephemeral | liveness |
| `T/epochs/<e>/position` | persistent | `{applied, in_use: [seq...], resolved}` |
| `T/detached/<uid>` | persistent | record of a detached part |
| `T/retired/<uid>` | persistent | retired parts whose blobs are still referenced |
| `T/cleaning` | persistent, never deleted | uids whose blobs may already be partly deleted |
| `T/recovery` | persistent, never deleted | `{generation, state, position}`: how far the table can be recovered from object storage (section 19) |
| `<root>/id` | persistent, never deleted | random `root id`, created with `<root>` |
| `<root>/refs/<owner uid>/<referrer uid>` | persistent | blob sharing between parts |
| `<root>/tables/<incarnation>` | persistent | every existing table: `T`, bucket and prefix, number of shards |
| `<root>/dropped/<incarnation>` | persistent | the same data for dropped tables whose blobs are not all deleted |

A fence id is `<epoch>-f<counter>`. Each kind of an epoch has its own counter.

**Block numbers.** The number of a block is `base` plus the suffix of its node. Allocation, the merge predicate, mutations, lightweight updates and drops use only this number. One class converts it, and the node path is kept separately for removing the fence. `getCommittingBlocks` and `EphemeralLockInZooKeeper` return the suffix today, so they get the base as a parameter.

**Rule P0.** A path that a commit checks or removes either never recurs, or is never deleted during the incarnation, or is compared by `czxid` with `CheckStat`. A znode version alone is not enough, since a recreated node starts at version 0 again. A multi that relies on the second case also checks `epochs/<e>` or `table-<incarnation>`.

**Log sequence numbers are dense.** Keeper takes the suffix from a counter of the parent that only creates advance, and a failed multi leaves it unchanged (`KeeperStorageImpl.cpp`). Only sequential children are ever created in `log`. So entry `N + 1` either exists, does not exist yet, or was trimmed after all replicas had passed it.

### Size

*Estimate* for 100,000 live parts, 100 replicas and packed storage:

| Item | znodes | Bytes |
|---|---|---|
| `parts` | 100,000 | about 40 MB at 400 bytes for each record |
| replicas and epochs | 400 | below 0.1 MB |
| `deduplication_hashes` | up to 10,000 (default window) | about 1.5 MB |
| `log` | commit rate times the slowest replica's lag | about 1 KB for each entry |
| watches | 1 for each replica and table on the next log entry | |

The overhead of Keeper for each znode is not included and has to be measured.

## 6. Commit protocol

### The multi

A commit is one multi. Operations that do not apply are left out.

1. `check T/epochs/<e>`: the writer is not fenced off, and this is the same incarnation.
2. `remove` the fence of this attempt.
3. `check T/metadata` at the version the part was written with (inserts).
4. `remove T/parts/<s>` for **every exact input** `s`.
5. `create T/parts/<new>`.
6. `create T/deduplication_hashes/<hash>`.
7. For each `d` in `deps(new)`: `create <root>/refs/<d>/<uid>`. The same multi must remove or check a source record, `parts/<s>` or `detached/<s>`, whose uid is `d` or whose `deps` contain `d`. If `s` belongs to another table, it also checks `table-<incarnation>` of that table, because the records of a dropped table exist for a while longer.
8. `create T/log/log-`, sequential: type, epoch, uid, added records, removed records.

Before it is sent, all blobs and the manifest are durable, and the creation of the fence was confirmed.

### Outcomes

| Response | Meaning | Action |
|---|---|---|
| `ZOK` | committed | apply the log through the own entry, return |
| user error, and no earlier send of this attempt is unresolved | not committed | handle by operation, see section 7 |
| connection loss, timeout, session expiry | unknown | resolve |

**Resolving an unknown outcome:**

1. From a live session, one multi checks `T/table-<incarnation>` and removes the fence. The check matters because block numbers start again when the path is reused. If it fails, go to 4.
2. The removal succeeded: this send can never commit. The outcome is **absent**.
3. `ZNONODE`: it was committed, or the fence was lost through session expiry or `DROP PARTITION`. Either way it cannot commit later. `sync`, then read each log entry from the **floor** of the attempt to the head. The uid is there: committed, even if the part was merged or dropped since. It is not there: **absent**.
4. A gap in that range, a closed epoch or another incarnation: the evidence is gone. Throw `UNKNOWN_STATUS_OF_INSERT` and leave the blobs to the sweep.

**After "absent", one of two, never both:** send the same uid again under a new fence, or **discard** it. Discarding is final: it is recorded in memory before the first delete is sent, and a discarded uid is never sent again. Otherwise a delete that is still on its way could hit a part that was committed later. Only the process that owns the epoch makes this choice. If it dies, the epoch is closed and nobody can send the uid again.

**Floor.** Before it sends a multi, an attempt records the applied position in memory. A replica publishes the minimum of its applied position and all floors of unresolved attempts. The commit lands above the floor, so its entry is not trimmed before the attempt is resolved.

Cancelling the query or reaching its deadline does not skip these steps. Resolution then continues in the background, and the client gets `UNKNOWN_STATUS_OF_INSERT`. **Without the outcome "absent" and a discard, no code path deletes a blob of an attempt.**

### Lost responses of object storage

A `PUT` whose response was lost is repeated with the same key and content, which is harmless. An attempt that gives up during the upload never sent a multi, so it can be discarded at once. A `PUT` that lands after the delete is found by a sweep (section 10), also while the writer is healthy.

## 7. Operations

| Operation | Fence | Inputs removed | Added |
|---|---|---|---|
| insert, for each partition | block number | none | part, tokens |
| merge, TTL merge | job | all sources | merged part, `refs` for shared blobs |
| part mutation | job | the part | new version, `refs` for unchanged files |
| `DROP / TRUNCATE PARTITION` | block number `W` | all parts below it | void range 0 to `W - 1` |
| `DROP PART` | attempt | the part | void range of its blocks |
| `DETACH` | block number or attempt | the parts | `detached/<uid>` with a new uid and `refs`, void ranges |
| `ATTACH PART` | block number | the detached record | part with a new uid and `refs` |
| `REPLACE / ATTACH PARTITION FROM` | block numbers | replaced parts | clones with `refs`, void ranges of replaced parts |
| `MOVE PARTITION TO TABLE` | block numbers in both tables | source parts | clones, void ranges in the source, one log entry in **each** table, one multi (recovery: section 19) |
| `ALTER` | attempt | none | `metadata`, `columns`, mutation if needed |
| `ALTER ... UPDATE / DELETE` | block numbers | none | `mutations/<n>` |

A `uid` has one life. `DETACH` and `ATTACH` create a new uid that refers to the blobs of the old one. A reader that still holds the part from before the `DETACH` then stays protected by the ordinary rule for the old uid.

### Insert

1. Split the block by partition, compute tokens, choose a uid, upload.
2. Allocate a block number, with a check of `epochs/<e>` and that the token does not exist. This may overlap with step 1.
3. Commit.

- **Token exists.** Read the token and `block_numbers/<partition>` in one multi-read. Same uid: it is our own commit. Block number inside a void range: the token is void, and the retry replaces it, checking the `czxid` of the token and the version of `block_numbers/<partition>`. Otherwise the block is a duplicate and the insert succeeds without adding rows. Before it returns, the replica applies the log to the head in the session that read the token. This includes the entry of the original insert, so a following query on this node sees its rows. A cache may suggest a duplicate, but only Keeper decides.
- **Async inserts** carry one token for each source insert. On a conflict only the duplicate rows are filtered and the part is written again, as in `ReplicatedMergeTree`.
- **Metadata changed.** Apply the log up to the change, then retry. If the change affects how the block is written, the insert throws a retryable exception.
- **Committed, but the replica cannot catch up**, for example because an earlier part cannot be opened. The commit stays, and nothing is rolled back. After the time limit of the insert the client gets `UNKNOWN_STATUS_OF_INSERT` with a message that says the data is committed. The message advises a retry only if deduplication is on, and names its limits: the retry is recognized as a duplicate while the token is kept (by default the last 10,000 tokens and one hour). Later it would insert the rows again.
- **Quorum.** The commit is durable without any other replica, so `insert_quorum` is satisfied by the commit itself.

### Void ranges

A token suppresses an insert as long as its rows are in the table. A statement that takes rows out of the table must therefore void their tokens **in the same multi**, as `ReplicatedMergeTree` does for `DROP PART`. A part covers the blocks from its first to its last, also when it was merged. All these blocks are resolved, and their rows are in this part or were removed before. So the range of the part is added to `void` in `block_numbers/<partition>`, at the version that was read, and `ZBADVERSION` means read again. No other block is affected.

- This applies to `DROP`, `TRUNCATE`, `DETACH`, `REPLACE` and the source of `MOVE`. It does not apply to merges, mutations, deletes and TTL, where a repeated insert stays suppressed.
- Adjacent ranges are joined. The cleaner of old tokens removes a range when no token of the partition has a block in it. No new one can appear, because all its blocks are resolved.
- The log entry contains the ranges, so that recovery voids the same tokens.

### `DROP PARTITION`

Exact for all blocks below its own number:

1. Read the version of `block_numbers/<partition>` and allocate block number `W`. While this fence exists, the merge predicate refuses a range that spans `W`.
2. Remove each fence below `W` whose operation can add a part: inserts, attached and cloned parts, lightweight updates. Each removal is a multi that checks `table-<incarnation>`. Inserts and clones take a new number above `W` and retry without another upload. A lightweight update runs again, since the rows it read are going away. Fences of mutations and of other drops stay: they add no part, and step 4 decides between drops.
3. `sync` and apply the log to the head. The list of live parts below `W` is now complete and only merges can change it.
4. Commit: remove those parts, the patch parts that belong to them, and the fence. Add the void range 0 to `W - 1` at the version from step 1. `ZNONODE` for a part: a merge won, go to 3. `ZBADVERSION`: another drop won, go to 1.

A large multi delays every other client of the same Keeper. Measured on 2026-12-25 with 3 Keepers on one busy machine, median: 22 ms for 1,000 removes and 125 ms for 10,000, during which small writes of other clients waited about as long. So the statement is atomic up to 10,000 parts, well above the default `parts_to_throw_insert` of 3,000 for a partition. Above that it drops in chunks from the oldest block, each with its own void range, and is not atomic. The user documentation has to say so.

### Mutations and `ALTER`

The entry in `mutations` holds a block number for each affected partition, allocated under fences as in `ReplicatedMergeTree`, and every create of a mutation sets `mutations` at the version that was read. Both commits also append a log entry. Every replica therefore applies parts, schema and mutations in one order, and a part never becomes visible before the schema it was written with.

A mutation is done when no live part and no fence below its number is left in the affected partitions. Each part is mutated once for the whole table, so functions that are not deterministic are allowed.

`alter_sync = 2` waits until the position of every active replica has passed the entry. A replica publishes its position at once after such an entry.

### Lightweight updates and deletes

Same protocol and paths as `ReplicatedMergeTree` (`lightweight_updates/lock`, `lightweight_updates/in_progress`). Patch parts are ordinary parts in their own partitions. Their commit also checks that the block number of the update is still fenced.

### `BACKUP`, `RESTORE`, `FREEZE`

A backup holds its parts in memory on the replica that reads them, and that replica reports them in `in_use`. `RESTORE` attaches parts through ordinary commits. `FREEZE` is rejected at first. Later it creates `refs` whose referrer is the frozen copy.

### `DROP TABLE`

`DROP TABLE` on one replica waits until no local query uses the table, closes its epoch and removes `replicas/<replica>`. Losing a node never drops anything: its `replicas/<replica>` stays until `SYSTEM DROP REPLICA`.

If no replica is left, the table itself is dropped:

1. **One multi** removes the nodes `replicas` and `epochs`, which fails if either still has children, replaces `table-<incarnation>` with `dropping-<incarnation>`, and moves `<root>/tables/<incarnation>` to `<root>/dropped/<incarnation>`. From here on no replica can join, since a join creates nodes under both. No epoch is open, not even one of an earlier process that lost its connection, and no other table can clone a part. Then earlier moves to and from other tables are settled (section 19). Then, **in this order**, the object `dropped` is written for this incarnation (section 19), and the replica looks for a claim. If there is one, a recovery has taken over the incarnation: stop, release no reference and delete nothing, until that recovery is marked as aborted.
2. **Release references to other tables.** For each record in `parts`, `detached`, `retired` and the log: one multi removes `refs/<d>/<uid>` for its `deps` together with the record. Many records share a multi. This is safe at once, because no epoch is open that could read them.
3. **Remove the rest of `T`.** The last multi removes `dropping-<incarnation>` and `T`. Until then `CREATE` at the same path waits. `DROP TABLE ... SYNC` returns after this step.
4. **Delete blobs in the background**, from `<root>/dropped/<incarnation>` alone: `LIST` the prefix of the incarnation and delete each uid without children in `<root>/refs/<uid>`. Uids that another table still uses stay until their last reference is gone. The node is removed when no blob is left and the quiet period of section 10 has passed.

Every multi in steps 2 and 3 checks `dropping-<incarnation>`, so a delayed one cannot touch a new table at the same path. After a crash, any server that uses the same `<root>` continues from `<root>/dropped`.

**For the reconciler:** `<root>/tables` and `<root>/dropped` together list every incarnation that may own objects. An object whose key contains any other incarnation is an orphan, unless that incarnation still has a `table` object: then it waits for recovery or release (section 19), and the audit reports it as **waiting**, never as something to delete. `<root>/refs` lists all sharing.

## 8. Discovery and consistency

### Applying the log

A replica reads entries after its position in batches with multi-read until `ZNONODE`, and applies them **in order**. Then it calls `exists` with a watch on the next entry. Keeper sets the watch and answers in one step. If the entry exists by now, the replica goes on reading at once instead of waiting, so no commit can be missed between the read and the watch. An entry contains the added records, so the only other read is one `GET` to open each new part. If a part cannot be opened, the position does not advance: the replica retries and reports the error.

- **Read-your-writes on one node.** A statement returns after its replica has applied the log **through its own entry, without a gap**. Applying only the own entry first would be faster, but shows states that never existed: another replica drops a row, this one inserts it again, and a query would see both.
- **Snapshots.** A query takes its part list, schema and mutations under the parts lock. They equal the state at exactly one position.
- **Other replicas** are eventually consistent. The delay is one watch notification, one Keeper read and one `GET`.
- **`select_sequential_consistency = 1`** and **`SYSTEM SYNC REPLICA`**: `sync`, read the log to the head, apply it, then take the snapshot. The result contains every commit acknowledged before the statement started. The existing `shared_merge_tree_sequential_consistency_*` settings bound the retries.

### Joining

All in one session. If the session changes, start again.

1. **One multi:** check `table-<incarnation>` and the version of `format`, raise the version of `epochs`, create `epochs/<e>` with `active` and a conservative `position`, and create or take over `replicas/<replica>`. A taken over replica name closes its earlier epoch in the same multi. So a join either comes before a `DROP TABLE` or a new format, and is seen by it, or fails.
2. Read `parts`, `detached`, `log`, `mutations`, `metadata` and `epochs/<e>` in one multi-read. Keeper executes the reads of a multi-read under one lock, so they show one state.
3. Read the records in batches and mount the parts.
4. Apply the log to the head.
5. Serve queries when every part that was listed but gone in step 3 is explained by an applied entry, and the epoch is still open.

The newest log entry is never trimmed, so step 2 always sees the head.

### Losing the session

The replica becomes readonly, but still answers ordinary queries from its last position, as `ReplicatedMergeTree` does. After reconnecting it creates `epochs/<e>/active` again. If the epoch was closed meanwhile, it discards its state and joins as new.

## 9. Merge and mutation assignment

Every replica selects work **for itself** when it has a free slot. No coordinator exists, so there is no single point of failure, and load follows free capacity.

The order of these steps matters. It is the order of `ReplicatedMergeTreeZooKeeperMergePredicate`, whose proof is in `DistributedMergePredicate`.

1. Apply the log to the head and keep this part set as `before`.
2. Read the version of `jobs/<partition>`, then its jobs, then the fences in `block_numbers/<partition>`, as block numbers with the base added.
3. Apply the log to the head again. This part set is `now`.
4. Select with the existing selectors and `DistributedMergePredicate`. Only parts that are in `before` **and** in `now` are candidates. Inputs of listed jobs count as taken. A range is refused if a fence or a part of `now` lies in a gap of it.
5. One multi: check `epochs/<e>`, `set jobs/<partition>` at the version from step 2 and `create jobs/<partition>/<fence id>`.

Without step 1, two blocks could be allocated after the fences were listed, and the higher one could become a candidate in step 3 while the lower one is still open and invisible.

Two replicas that choose overlapping inputs also conflict on the version, so only one assignment succeeds. Two things protect the data, and the reservation is neither of them: the commit removes its **exact inputs**, and the **gap check** in step 4 proves that no block can appear later inside the merged range. A gap that was free once stays free, since new blocks get higher numbers. The reservation only avoids duplicate work.

- **A crashed worker** loses its session. Its jobs disappear and other replicas take the parts.
- **A worker that only lost its session** keeps working. If it already sent its commit, it first resolves that outcome (section 6). Only when the commit is proven absent does it take a new fence with a new id, in the same way as above, if its inputs are still live and free. The uid and its blobs stay the same. A long merge survives a short Keeper outage.
- **Contention.** Replicas try partitions and block ranges in the order of a rendezvous hash. `shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range` limits how many compete for the same range.
- `shared_merge_tree_disable_merges_and_mutations_assignment` stops background assignment. `OPTIMIZE` still works.

## 10. Garbage collection

### Removed parts

A log entry with removed records is itself the work item. No other list can get out of step with it.

`reclaimable(uid, N)` for a part retired by entry `N`:

- every open epoch has `applied >= N` and does not list `N` in `in_use`, and
- `<root>/refs/<uid>` has no children, and
- `T/recovery` has a position at or above `N`, if recovery is on for this table (section 19).

The cleaner evaluates this in one session, and reads positions and refs only after it saw entry `N` in that session. Under these conditions the observation proves that the uid is **unreachable**: no open epoch holds the part or can acquire it, and no new reference can appear. The reasons:

- A replica removes `N` from `in_use` only after its local part left memory through the `Deleting` state, under the parts lock. No query can take it after that.
- A replica that joins later registers before it reads `parts`, and so never sees the part.
- A new reference needs a source record, live or detached, that uses the blobs, checked in the same multi. With the owner retired and no references left, no such record exists.

**Fail closed.** Every decision to delete ends by reading `T/table-<incarnation>` in the same session. If it is missing, or any listed node is missing, nothing is deleted. An empty or reused path is never taken as proof that nobody uses a blob.

Being unreachable is permanent. So a cleaner may pause for any time between the check and the delete. The lease on cleaning avoids duplicate work and has no role in safety.

**A log entry never changes.** It is deleted as a whole or not at all, because replicas and the writers of deltas replay it. An entry `N` is **drained** when every open epoch has `applied >= N` (which includes the floors of unresolved attempts), none lists it in `in_use`, and `T/recovery` is at or above `N` if recovery is on. Only a drained entry is processed:

1. Divide its removed uids into those with references and those without.
2. Record the uids without references in `T/cleaning`, with one versioned write. Exactly these, never a whole log entry, so that an audit still protects every other uid.
3. Delete the blobs of these uids, the manifest last.
4. **One multi:** create `retired/<uid>` for each uid with references, remove `refs/<d>/<uid>` for each `d` in the `deps` of the deleted ones, and remove the log entry.

A `retired` node is checked again later. When its last reference is gone, its uid goes through steps 2 to 4 alone. Each step can be repeated after a crash. Entries without removed records are deleted once they are drained.

**The newest entry always stays**, also when it has removed records and they are reclaimable, because joining needs the head. If such an entry stays the newest, the cleaner appends an empty entry and then processes it.

**Deleting carefully.** A bulk delete can report success and still fail for single keys, so each key is checked before its record goes. Incomplete listings delete nothing. A table deletes at most a set number of objects for each period, and an unusual volume raises an alert. The runbook recommends bucket versioning with a short retention, as a net under bugs of the engine itself.

**Cost of positions.** A replica writes its position node, at most once in each period with jitter, if entries wait for cleaning and its answer changed, **or if a discard is pending**. For each kind, the replica remembers the highest counter it discarded, until a position write or log entry with a mark **above** that counter is confirmed. While it is pending, each progress of the mark is a reason to write. One write is not always enough: if attempt 1 is discarded while attempt 0 is still open, the mark stays at 0 and passes 1 only after 0 is resolved. Without this, a late `PUT` of attempt 1 on an idle table would never become final. An idle table without a pending discard causes no writes.

### Slow replicas

A replica that is alive but does not advance keeps log entries and blobs from being cleaned. This is bounded:

- A replica that is more than `shared_merge_tree_max_log_entries` (100,000) behind closes its own epoch and joins again from the part set.
- If the log still grows beyond that number, because positions or recovery objects cannot be written, inserts are first delayed and then rejected, with the reason in the message. Nothing is trimmed or deleted instead.

### Lost and paused replicas

A cleaner reads `active` of an epoch together with the `cversion` of `epochs/<e>`. If `active` is missing, and after the whole cutoff (`shared_merge_tree_inactive_replica_cutoff_seconds`, where 0 means two session timeouts, on the cleaner's own monotonic clock) nothing has changed, one multi:

1. checks that `cversion` of `epochs/<e>` is still the one read at the beginning, with `CheckStat`. Any reconnect in between, even a short one, creates `active` and changes it,
2. removes `epochs/<e>/position` and `epochs/<e>`,
3. appends an `epoch closed` entry.

From then on nothing written under that epoch can be committed, and cleaning no longer waits for the replica.

**A reader that was paused for longer than the cutoff** may resume after its blobs were deleted. Since keys are never used again, it reads either the right bytes or gets 404. A 404 on a part fails the query with an exception. **It never makes a part look empty, broken or lost, and never causes a write to Keeper.** The limit of the contract: a query on a replica that is cut off from Keeper for longer than the cutoff can fail. It cannot return wrong data.

### Orphans

Orphans are blobs that no record names: of failed attempts, and of a `PUT` that landed after its key was deleted. The second kind also appears under a healthy writer whose epoch stays open for months. So the sweep does not depend on closed epochs alone.

**Resolved mark.** For each kind, the mark of a process is the lowest counter it has given out whose attempt is neither committed nor discarded. An attempt enters this set in the same critical section that gives out its counter, and an attempt with unknown outcome stays in it. The marks are in every log entry and in the position node.

If no attempt is open, the mark is the next counter that will be given out.

A uid is **final** if its epoch is closed or its counter is below the mark of its epoch and kind. No commit of a final uid can still succeed. The order of a sweep matters: **candidates first, owners afterwards.**

1. `LIST` a batch of keys under the prefix of the incarnation. Only the uids of this batch are candidates.
2. In one session: `sync`, then read `epochs` with all marks. A candidate whose epoch has no node belongs to a closed epoch, because the node of an epoch is created before its first key is written.
3. Apply the log to the head. The live set now contains every live part of every final candidate.
4. List `detached`, then `log`, then `retired`. All three are read from Keeper here and never taken from memory, because a detached part can be older than the join of this replica. Records only move from live or detached to the log and then to `retired`, so a final candidate that is in none of these places has no owner, now and forever. If one of the lists cannot be read, nothing is deleted.
5. Read `T/table-<incarnation>` in the same session. If it still exists, delete the final candidates without an owner. If not, stop: a `DROP TABLE` may have removed records that step 4 did not see, and its own cleanup, which consults `<root>/refs`, takes over.

With the owners read first, a replica could join afterwards, insert and acknowledge. Its key would then be listed, but its epoch and its part would be missing from the older view.

A sweep runs once a day while the table is written to, and for a quiet period of 7 days after the last commit, found orphan, or published mark that passed a discard. It costs one `LIST` for each 1,000 objects of the table. Dropped tables are swept the same way through `<root>/dropped`. A bucket lifecycle rule should abort incomplete multipart uploads. The reconciler, a separate tool, compares the whole bucket with Keeper.

## 11. Read path

| Step | Design |
|---|---|
| Open a part | one ranged `GET` of the head (packed) or of the manifest (full) |
| Many parts at once | own pool for IO. Its size does not depend on CPU threads |
| Prune before opening | the record holds rows, bytes, partition value and min/max of the partition key |
| Primary index | loaded on first use from the cached head. Loading for many parts runs in parallel on the same pool |
| Data | the filesystem cache of the disk, prefetching and range reads as for any S3 disk |
| Restart | heads and manifests come from the filesystem cache on local disk, if it survived |

**After a merge.** The merged part is a new blob, and cold on every replica. Today this includes the replica that merged, unless the disk **and** the default profile of the server enable write-through. `SharedMergeTree` decides this itself through a table setting: the writer fills its cache while writing, without depending on the profile. For the others, a replica may apply a merge entry late: it keeps reading the sources, warms the merged part, then switches. Meanwhile it reports the entry in `in_use`, so nothing is deleted. This is allowed only if the merge kept every row (no TTL, and no engine that combines rows), only while no later entry consumes the merged part, and for a limited time. A read with a fence (`SYSTEM SYNC REPLICA` or sequential consistency) switches first. It is a later milestone.

**Many replicas reading.** `isSharedStorage` lets parallel replicas and distributed index analysis treat all nodes as holding the same data.

## 12. Costs

Counts from the design, for one partition and a packed part. To be verified by counters in tests.

| Action | Object storage | Keeper |
|---|---|---|
| Insert | 1 `PUT` (multipart when large) | 2 writes, of which 1 after the upload |
| New part on another replica | 1 `GET` | 1 notification, 1 read, 1 `exists` with a new watch |
| Merge | reads of the sources, 1 `PUT` | 1 assignment, 1 commit |
| Position of a replica | 0 | at most 1 write for each period, only if entries wait for cleaning or a discard is pending |
| Cleaning cycle | bulk deletes, 1 `GET` with recovery | 1 write, and 1 multi for each group of entries |
| Recovery, for each period with commits | 1 `PUT`, 1 `GET` | 1 write |
| Sweep, once a day | 1 `LIST` for each 1,000 objects | a few reads |
| Remove a merged source | 1 key in a bulk delete | shares 1 multi for each log entry |
| Hot query | 0 | 0 |
| Insert, select or merge commit | 0 `LIST`, 0 `HEAD` | |

An insert returns after its replica has applied all entries before its own. With many writers on other replicas it therefore also waits until their latest parts are opened, about one `GET`. This has to be measured.

Joining a table with 100,000 parts: about 40 MB from Keeper and 100,000 `GET` requests. *Estimate:* about 5 s with 512 requests in flight at 26 ms each. If measurements miss the target, the next step is a checkpoint object with the heads of many parts. It would only be a cache, so it does not affect the protocol.

## 13. SQL surface

- **Engines:** `SharedMergeTree` and the `Replacing`, `Summing`, `Aggregating`, `Collapsing`, `VersionedCollapsing`, `Coalescing` and `Graphite` variants, for example `SharedReplacingMergeTree`.
- **Arguments:** `('path', 'replica'[, engine arguments])` or only the engine arguments. The defaults come from `default_replica_path` and `default_replica_name`. Macros are the same as for `ReplicatedMergeTree`.
- **Databases:** `Atomic` and `Replicated`. In a `Replicated` database the arguments are filled in as for `ReplicatedMergeTree`. `ON CLUSTER` needs nothing special. `RENAME TABLE` changes only local metadata.
- **`system.replicas`**, `SYSTEM SYNC / RESTART / DROP REPLICA` and `/replicas_status` work. Commands that only make sense with copies on each replica (`FETCH` from a replica) throw. `SYSTEM RESTORE REPLICA` recovers a table after a loss of Keeper (section 19).
- **Conversion** from `MergeTree` or `ReplicatedMergeTree`: `ATTACH PARTITION FROM` or `RESTORE` with `restore_replicated_merge_tree_to_shared_merge_tree`. Data is copied by the object storage when both tables use the same service, otherwise through the server. There is no conversion in place.

**Test suite.** `--replace-replicated-with-shared` changes only the engine prefix, so it works with this syntax. `--replace-non-replicated-with-shared` writes invalid SQL for engines with arguments: `ReplacingMergeTree(ver)` becomes `SharedReplacingMergeTree(('/…', '1')ver)`. The replacer in `tests/clickhouse-test` has to be fixed first.

## 14. Settings, observability and compatibility

**Settings.** Many `shared_merge_tree_*` settings are already declared. Where the meaning fits, the engine uses the declared one and its documentation is corrected. Settings for mechanisms this design does not have are accepted and documented as having no effect. New settings are added only for: key shards, quiet period of sweeps, period of positions, time limit for warming a merged part.

**Introspection.** `system.replicas` reports the position, the head and the delay. `system.virtual_parts` lists live parts and the jobs that consume them. `system.shared_merge_tree_garbage` lists what waits for deletion **and which replica it waits for**, since that is the first question in an incident. `system.part_log`, `system.merges` and `system.mutations` work as usual. The declared `SharedMergeTree*` profile events and metrics are used where they fit.

**Alerts worth having:** age of the oldest entry waiting for cleaning, difference between head and position, unresolved attempts, open epochs without `active`, objects found by sweeps.

**Behaviour under stress**

| Condition | Behaviour |
|---|---|
| Object storage throttles | client backoff. Inserts slow down, positions lag, nothing is dropped |
| Object storage is down | inserts fail before the commit. Hot reads work |
| Keeper is down | readonly. Reads continue at the last position. Running merges finish and commit later |
| Cache is full or lost | reads go to object storage |
| Too many parts | the existing delay and throw limits, counted on the live set |

**Versions.** `T/format` holds a version and a list of required features. A server that does not know a listed feature refuses to attach the table and names the feature. Every epoch publishes the format its server supports. A new feature is written only after it was added to `T/format`, which requires that all open epochs support it **and** that an operator or a setting allows it. The multi that adds it checks the version of `epochs` from before the epochs were read. A join raises that version and checks the version of `format`, so no old server can slip in between. Until then a downgrade is possible. Records and entries start with their own version, and unknown optional fields are kept.

**Loss of Keeper.** Without the live set the blobs are not a table. Section 19 describes how the engine keeps a recoverable copy of it.

## 15. Invariants

The numbers are permanent. A dropped invariant leaves a gap.

| ID | Statement |
|---|---|
| I1 | Each blob in the manifest of a part that is live, detached, retired, or in use by an open epoch exists with the recorded size. |
| I2 | An acknowledged insert is live, or covered by a chain of commits that starts from it, until a delete, drop or TTL removes it. |
| I3 | Each inserted row is in at most one live part. Live parts of a partition have disjoint block ranges. |
| I4 | A uid is created at most once and retired at most once. It has at most one record among `parts`, `detached`, `retired` and removals in the log. |
| I5 | Each send of a commit is either committed or absent, and this never changes. A uid is committed at most once. A discarded uid is never sent again, and only a discarded uid is deleted as a failed attempt. |
| I6 | A merge or mutation commits only if exactly its inputs are live at that moment. |
| I7 | Part names never recur in an incarnation. Object keys never recur at all. |
| I8 | A blob is deleted only if its uid is reclaimable, or discarded, or final and without owner, or belongs to a dropped incarnation and has no reference. |
| I9 | "Unreachable" and "final and without owner" are permanent, and observing `reclaimable` as described in section 10 implies unreachable. |
| I10 | A uid whose blobs another part uses has a reference from that part. No reference outlives its referrer. |
| I11 | The live set equals the fold of the log to the head. |
| I12 | A snapshot equals the fold of the log to one position, apart from merges that keep every row and are applied late. |
| I13 | Entries above the position of an open epoch are never trimmed. |
| I14 | A token and its part appear in one commit. A token suppresses an insert only if its rows were committed and no statement has taken them out of the table since. |
| I15 | A block number below the number of a mutation is committed, still fenced, or never usable. |
| I16 | No commit from a closed epoch or an old incarnation succeeds. No epoch is open after the last drop, and every open epoch supports the format of the table. |
| I17 | An error while reading, 404 included, never changes shared state. |
| I18 | Liveness: when faults have healed and no request arrives later than the quiet period, every orphan and every reclaimable blob is deleted. |
| I19 | After `DROP PARTITION` with number `W`, no live part of the partition has a block below `W`, and none can appear. No live part contains a row of a block inside a void range. The range in the name of a merged part may still span such a block. A void range is removed only when no token of the partition is inside it. |
| I20 | The log evidence of an unresolved attempt is not trimmed. |

## 16. Rejected alternatives

| Alternative | Why not |
|---|---|
| `ReplicatedMergeTree` with zero-copy replication | Every replica still has its own part set, log and metadata. Ownership of blobs is spread over locks for each replica and part, and upstream does not recommend it for production |
| Subclass or copy of `StorageReplicatedMergeTree` | Queue, fetches and part checks assume local copies. A copy would have to follow upstream forever |
| Disk with metadata in Keeper, one node for each file | Hundreds of nodes for a wide part, and the commit of a part becomes many file operations |
| `MergeTree` with `leader_election` on shared storage | One writer at a time |
| Commit log in object storage with conditional writes, no Keeper | Each commit costs a `PUT` round trip and conflicts under concurrent inserts. Liveness and assignment still need a coordinator |
| Discovery by listing `parts` | About 3 MB for each change and replica at 100,000 parts |
| Leaders that relay the part set to other replicas | Not needed while the cost for each commit is one small entry. Can be added later as an optimisation |
| Block number assigned inside the commit | Saves one Keeper write, but breaks reuse of the merge predicate, mutations and lightweight updates, which rely on the order of allocation |
| Counter for each blob | An increment or decrement that is applied twice loses data or leaks. A reference with a name can be repeated safely, and shows who holds the blob |
| Deleting after a time | Needs a bound on query time and on clocks. A slow query loses its data |
| Asking replicas over HTTP before deleting | Cleaning would depend on the network between replicas. Keeper is enough |
| One elected coordinator for merges | Fewer conflicts, but one more role that can fail. To be reconsidered if measured conflicts are high |

## 17. Milestones

Each item is one or a few pull requests, leaves `master` working, and brings its tests. Three tracks: **S** storage and commit, **B** background work, **C** cleaning. The reconciler runs at the end of every test from M3 on.

| # | Track | Content | Depends on |
|---|---|---|---|
| M1 | S | Seams: path-aware keys and mounting in the overlay disk, adding and retiring a given list of parts | |
| M2 | C | Keeper layout, records and log entries with versions, commit builder | |
| M3 | S | **Thin slice:** create, join with an epoch, insert, select on a second replica, `SYSTEM SYNC REPLICA`, restart, drop. No merges, no deduplication. Packed parts only. An unknown outcome throws and keeps the blobs. Nothing is deleted except by `DROP TABLE` | M1, M2 |
| M4 | S | Sessions and faults: readonly state, reconnecting, resolving unknown outcomes, fences and discards, failpoints at every step | M3 |
| M5 | S | Deduplication, sync and async | M4 |
| M6 | B | Jobs, merges, `OPTIMIZE`, TTL | M4 |
| M7 | C | Positions, cleaning, closing epochs, sweeps, dropped tables. Tested with real merges | M4, M6, **gate** |
| M8 | C | References: full storage, hard links in mutations | M7 |
| M9 | B | `ALTER`, mutations, lightweight deletes, `KILL MUTATION` | M6; full parts are copied until M8 |
| M10 | C | Partition operations: drop, truncate, detach, attach, then replace and move between tables | M8 |
| M15 | C | Recovery after loss of Keeper (section 19), and joining from the same objects | M7, M8, M10, **gate** |
| M11 | B | Lightweight updates | M9 |
| M12 | S | Speed: overlapped allocation, one `GET` to open a part, parallel index loading, switching to merged parts when warm | M6, measurements |
| M13 | S | `Replicated` databases, `BACKUP` and `RESTORE`, conversion | M10 |
| M14 | all | Introspection, settings, user documentation, runbook, upgrade and downgrade tests | grows from M3 |

- **Gate:** no change that deletes blobs is merged before the reconciler runs in the tests, understands the formats of section 20, and has shown in a test that it finds a missing blob and an orphan.
- **In parallel from the start:** M1 and M2 touch different directories. After M3, the tracks work in different files of `src/Storages/SharedMergeTree/`. The common file is `StorageSharedMergeTree.cpp`, so M3 creates all its overrides, with `NOT_IMPLEMENTED` where the feature is missing.
- **Between M6 and M7 merged sources are not deleted**, so tables only grow. The engine is documented as unfinished until M10.
- **Independent of the engine:** the fix of the replacer in `tests/clickhouse-test`, the TLA+ model and the reconciler.

## 18. Open questions

1. The limit of 10,000 parts for an atomic `DROP PARTITION` rests on one measurement on a busy machine without network delay. It has to be repeated on separate hosts.
2. Real size of 100,000 records in Keeper, and the load of 100 watches on each commit at high insert rates.
3. Answered by section 19: joining can read many parts from one object. Whether it is needed for speed has to be measured.
4. Answered by section 19.
5. Should small manifests and heads travel in the log entry? It saves the `GET` but every replica then loads them from Keeper.
6. Encrypted disks: the overlay has to be placed below `DiskEncrypted`.
7. How long inserts wait for earlier entries of other replicas (section 12). To be measured at p99 with a slow writer, several waves of new parts, and throttled object storage: one `GET` for each part does not bound this wait. If it matters, the wait can move from the insert to the next query on the same node.
8. Joining when segments cover only a part of the live set, and hot reads on a replica that did not merge. The local figures so far do not show that the speed of ClickHouse Cloud is reached.

## 19. Recovery after a loss of Keeper

Keeper with three nodes survives the loss of one. This section is about losing all of them, or getting an old snapshot back.

**What is promised**

| Data | After recovery |
|---|---|
| Inserts up to the recovery position | back, automatically |
| Inserts acknowledged after it (default: at most about 30 s) | the blobs are found and offered as detached parts. The operator decides |
| `DROP`, `TRUNCATE`, `DETACH`, `ATTACH`, `REPLACE`, `MOVE`, `ALTER`, mutations, lightweight updates and deletes, `DROP TABLE` | an acknowledged statement is never undone. Each waits for one more `PUT` and one `GET` before it returns |
| Merges after the position | lost without effect, their sources are still there |

An insert costs no additional request. A period of 0 turns recovery off for a table: nothing is written, and neither statements nor cleaning wait.

### What is written

Objects under `<disk prefix>/recovery/<incarnation>/`. None is ever rewritten.

| Object | Content | Written |
|---|---|---|
| `table` | `T`, `<root>`, `root id`, shards, creation time. This is the marker of section 4 | at `CREATE` |
| `delta-<generation>-<from>-<to>-<id>` | the log entries after `from` up to `to`, as they are in Keeper | every period if there are new entries (`shared_merge_tree_recovery_period_seconds`, 30 by default), and by each statement in the third row above before it returns |
| `base-<generation>-<position>-<id>` | state at `position`: schema, names of live parts, detached parts, removals not yet cleaned, unfinished mutations, tokens, epochs with their marks | when the deltas exceed a tenth of the live parts, or 1,000 objects |
| `segment-<id>` | records of up to 1,000 parts and the small metadata files of each | with a base. Reused while at least half of its parts live |
| `claim-<n>` | the incarnation that recovered this one. **Permanent** unless aborted | by recovery |
| `dropped` | empty | by `DROP TABLE`, always, also when recovery is off |
| `disabled-<generation>` | empty | when recovery is turned off. Ends this generation |

A log entry must therefore describe its change completely: `ALTER` contains the new schema, a mutation its commands and block numbers, a drop its void ranges, an insert its tokens. A new base is folded from the last base and the deltas, not read from Keeper, so comparing the two is a real test. The fold **removes the tokens inside a void range** when it applies the entry, so a base contains only valid tokens and needs no void ranges. It also evicts old tokens by the limits of the table, in log order and by the `created` times of the entries.

**Use of the resolved mark** (section 10). A base keeps, for **every** epoch the table ever had, whether it is closed, its highest mark for kind `i`, and the committed uids of kind `i` at or above that mark. All commits below the mark have earlier entries, so a state that contains the entry contains them too. The marks are separate for each kind because a merge can run for hours: with a common mark, every insert of those hours would be listed. An epoch needs one short line, which is never forgotten.

This closes a gap: the blob of an insert that was committed, dropped and cleaned can appear again when a delayed duplicate `PUT` lands. By then no removal record is left. But its counter is below the mark, or it is listed as committed, so recovery does not offer it.

An insert that was discarded at or above the mark is not recorded, so recovery may offer its blob if it still exists. That is allowed: it was never acknowledged, no statement removed it, and the operator decides. The opposite mistake, a mark that is too high, would hide an acknowledged insert, and I27 forbids it.

Any replica may write a delta. Normally the holder of the cleaning lease does:

1. Read `T/recovery` with its version. Write the delta that starts at its position.
2. Read whether a `claim` object exists. If yes, this incarnation has been replaced: the replica becomes readonly for good and deletes nothing.
3. One multi: check `table-<incarnation>`, and set `T/recovery` to the new position at the version from step 1.

`T/recovery` is created with the table and never deleted. Turning recovery on or off changes its `state`, and turning it on raises its `generation`. So its version never starts again, and a delayed step 3 fails after any change of state, and after `DROP` and `CREATE`. The names of bases, deltas and `disabled` objects contain the generation. Recovery uses only the newest generation.

The log is trimmed only up to `T/recovery`.

### Moves between two tables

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

### Interaction with garbage collection

The rule in section 10 has one more condition: a part retired by entry `N` is deleted only when `T/recovery` is at or above `N`. **So every blob that the newest recoverable state names exists.** An older state may name deleted blobs. That is why recovery uses only the newest one, and why old bases and deltas are deleted after a newer base is durable. If the recovery objects cannot be written, cleaning stops and raises an alert. It does not continue without them.

**Blobs shared between tables.** The condition belongs to the table whose record is retired. If table B uses a blob of table A, then `refs/<A's uid>/<B's uid>` is removed only when B's record is reclaimable, which needs the recovery position **of B** and B's look at its own claim. If B was claimed, the old side of B stops and its references stay for good. So A keeps the blob, whatever A's own position is.

**Recovery on or off** is a property of each table, and both kinds may share blobs, because the rule above needs only references. `T/recovery` has four states: `off`, `starting`, `on` and `stopping`. A move between two tables commits only if both are `off` or `on`, which it checks in its multi.

- *Turning on:* a commit sets `starting` with a new generation and appends an entry `E`. From then on the condition for cleaning applies. The first base must have a position at or above `E`. A cleaner that decided while recovery was off had only parts retired before `E`, and that base does not contain them as live. The state becomes `on` with the first base.
- *Turning off:* a commit sets `stopping`, so no new move can involve this table. Then **every earlier move of this table is made durable for both tables**, as described above. Only then write `disabled-<generation>`, look for a claim and for `closed`, and set `off`. With a claim or `closed`, stop.
- *`DROP TABLE`* of the last replica settles all earlier moves in the same way, after its first multi and before the object `dropped` is written. The other table may need entries that the drop removes.

Without this, turning recovery off and on again between the commit of a move and its `op` object would give one table a new base that contains the move, while the other has forgotten it.

Steps 1 and 2 above also protect against a Keeper that was believed lost and comes back. Recovery first creates the claim and then lists the states. The old side first writes its state and then looks for the claim. Object storage is strongly consistent, so at least one of them sees the other: either recovery uses the newer state, or the old side stops before it deletes anything based on it.

### Recovery

`SYSTEM RESTORE REPLICA db.table`, on a readonly replica whose `T` does not exist:

1. **Find** the incarnation whose `table` object names this `T`, without `dropped`, `disabled` or a claim. If there is not exactly one, throw and list the candidates. The statement can also name one.
2. **Claim** it: create `claim-1`, with the new incarnation as content, by a write that fails if the object exists. Before that, the statement proves with a scratch object that the service really refuses the second write, because some S3-compatible services ignore the condition. **So one incarnation cannot be attached twice.** After the claim, look for `dropped` and `disabled` **again**. If one exists, write `claim-1-aborted` and throw. `DROP TABLE` writes first and then looks for the claim, recovery claims first and then looks for `dropped`, so they cannot both continue.
3. **Read** the newest base and all following deltas without a gap.
4. **Create** `T` with `recovering-<new incarnation>` instead of `table-<...>`, so no replica can join. Set `metadata` until its version equals the recovered one, as `RESTORE REPLICA` of `ReplicatedMergeTree` does. Set `base` in `block_numbers/<partition>` above every known block number.
5. **Attach** each part under its old name as a clone: a new uid with a reference to the old one. No blob is copied. The source record that a new reference needs is here the claimed state: the claim stops all deletes of the old side, and the new side deletes nothing of an incarnation that is not in `<root>/dropped`. Unfinished mutations are created again with their old block numbers.
6. **Offer** what is newer than the state: a uid of kind `i` with blobs becomes a detached part with the reason `unconfirmed` if its epoch was not closed in the state, its counter is at or above the **resolved mark** of that epoch, and the state does not list it as committed. A blob may also belong to an insert that failed. Parts with equal checksums are marked, since they can be a retried insert.

   **Such a part is checked and copied before it is offered.** The old side may have sent a delete for it that is still on its way, and a claim cannot call that back. So its blobs are copied to fresh keys, and only the copy gets a record. A packed part must have a readable index and matching sizes. A full part must have its manifest, which is written last, and every blob the manifest names. An incomplete part is reported, never offered.
7. **Write** the first base of the new incarnation. Then one multi replaces `recovering-<...>` with `table-<...>`.

A crash in between leaves the claim and `recovering-<...>`. The same statement continues from there on any server. If the new Keeper is lost too before step 7, `claim-2` is allowed only when the operator names the failed incarnation.

The other replicas then join as usual. The blobs of the old incarnation are not deleted, because the engine never deletes blobs of an incarnation that is neither in `<root>/tables` nor in `<root>/dropped`. When the operator has looked at the unconfirmed parts, a `SYSTEM` statement adds the old incarnation to `<root>/dropped` with the key `successor`. It refuses while another table that is not yet recovered refers to those blobs.

The same statement handles **owners that were dropped before the loss**. A recovered table may use blobs of a table that no longer existed, for example after a clone. Nobody recovers that table, so nobody would ever delete its blobs. The statement therefore also adds each such incarnation, which has the object `dropped`, to `<root>/dropped`, with the same condition.

### Fences are permanent

An old Keeper can come back after any time, with workers that go on where they stopped. What makes them stop must therefore never be deleted, however old it is and whatever else was cleaned: a claim that was not aborted, and `closed` and `cut` of a root. They are a few small objects for each recovery.

That a table owns no blobs is no reason to delete its claim. It may hold references to blobs of others. If the claim were gone, an old worker that resumes a `DROP TABLE` would release these references in the old Keeper, and the old owner's cleaner would delete blobs that the recovered table uses.

**Rule:** every worker that is about to delete a blob or to release a reference looks for a claim of its incarnation after its last read from Keeper. If the look fails, it does nothing.

### Protection against silent mistakes

- **`CREATE TABLE` over lost data.** When `T` does not exist, `CREATE` lists an index by hash of `T` in object storage. If a table with this path can be recovered, it throws and names the statement above. With `{uuid}` in the path a new table has another path, so this cannot help. `system.shared_merge_tree_recoverable` lists everything that can be recovered on a disk.
- **Keeper restored from an old snapshot.** At join, a position in object storage above the head of the log proves that Keeper went back in time. The table stays readonly. This cannot detect a loss of only the last seconds, so the runbook says: after restoring a snapshot, always recover from object storage.

### Joining with many parts

A joining replica may read `segment` objects instead of single parts: list the names in Keeper, take record and small files from the segments **by name**, and read only what is missing from Keeper and the parts. This is safe because the record behind a name never changes (I7) and Keeper alone decides which names are live. A missing segment is only a cache miss. At 100,000 parts this is about 100 `GET` requests instead of 100,000 (*estimate*).

### Operator procedure

1. Make sure Keeper cannot be repaired. Stop all servers that use the bucket.
2. Start a new, empty Keeper, then one server.
3. Read `system.shared_merge_tree_recoverable`: position, time, rows, and whether other tables share blobs.
4. For each table: `SYSTEM RESTORE REPLICA`. If the local definition is lost too, first run `ATTACH TABLE` with the full definition from that system table. `ATTACH` never creates anything in Keeper: the table is readonly until it is restored. `CREATE` would be refused by the check above.
5. Compare the row counts. Look at `system.detached_parts` with the reason `unconfirmed` and attach or drop them.
6. Start the other servers.
7. Release the old incarnations.

### Invariants of recovery

| ID | Statement |
|---|---|
| I21 | Every blob named by the newest recoverable state of an incarnation that is not dropped exists. |
| I22 | The recoverable state equals the fold of the log up to its position, and the position never decreases within a generation. Nothing is trimmed or deleted because of a position of another generation or incarnation. |
| I23 | An acknowledged statement other than an insert is contained in the recoverable state. |
| I24 | At most one incarnation takes over another. A claim that was not aborted is never deleted. After a claim, the old side neither deletes a blob that the recovered state names nor releases a reference it needs. |
| I25 | Recovery attaches only what the state contains. Everything else is offered as detached, comes from an insert that the state shows neither as committed nor as below the mark, and was not removed by any acknowledged statement. It may be an insert that failed. |
| I26 | `CREATE` with a path that can be recovered fails instead of creating an empty table. |
| I27 | Completeness: each acknowledged insert that is not in the state, and whose rows no acknowledged statement removed, is offered. |
| I28 | After recovery, a move between two tables with recovery has happened in both or in neither. An acknowledged move has happened in both. |

**Not protected:** loss of the bucket. Inserts that servers with a returned old Keeper accept before they see the claim: they stay in the old incarnation and can be read from its blobs.

## 20. Formats

Text, in the style of the log entries of `ReplicatedMergeTree`: the first line is `format version: 1`, then one `key: value` for each line. Strings are escaped as in `TSV`. Binary values are lower-case hex. An unknown key is an error unless it starts with `x-`; those are kept. The formats are a draft until M2 is merged.

**Rules for a parser**

- A line is split at the first `": "`. A value with several fields separates them by one tab. Since strings are escaped, a raw tab or newline is always a separator.
- A repeated key is a list in the order of the lines. A list without lines is empty.
- A missing required key, a second line for a key that is not a list, or an unknown version makes the record invalid. An invalid or unreadable record makes an audit incomplete. It never counts as "no reference".
- A uid matches `^[0-9a-f]{32}-[iumc](0|[1-9][0-9]*)$`. A fence id has the kind `f`. Each kind of an epoch has its own counter.

| Kind | Origin | Own blobs |
|---|---|---|
| `i` | insert | at least 1 |
| `u` | lightweight update (patch part) | at least 1 |
| `m` | merge, TTL merge, mutation | 0 or more |
| `c` | clone, attach, detach, recovery | 0 or more |
| `f` | fence, never a part | none |

**Part record**, in `parts/<name>`, `detached/<uid>` and segments:

| Key | Value |
|---|---|
| `uid` | `<epoch>-<kind><counter>`, the epoch as 32 hex digits |
| `name` | part name; in `detached` the original name |
| `rows`, `bytes`, `uncompressed bytes` | integers |
| `metadata version` | version of the schema it was written with |
| `partition`, `minmax` | serialized partition value and min/max of the partition key |
| `checksum` | total checksum of the part |
| `created` | Unix time, only for information |
| `storage` | `packed` or `full` |
| `head` | two lengths: end of the small metadata files, end of marks and primary index |
| `own blobs` | number of blobs of this uid, the manifest included |
| `blob` | repeated: object key without the disk prefix, size, file name |
| `manifest` | object key, size; instead of `blob`. Format below |
| `dep` | repeated: uid, incarnation and `own blobs` of another owner |

Required: all except `minmax` (absent without a partition key), `blob` and `manifest` (exactly one kind of them), and `dep`.

**Log entry:** `type`, `epoch`, `id` (uid or fence id of the commit), `resolved` (four fields: the marks for `i`, `u`, `m` and `c`), `replica`, `created`, all required, then as needed:

| Key | Value |
|---|---|
| `token` | repeated: deduplication hash |
| `void` | repeated: partition, first block, last block |
| `cross` | fence id of a move between two tables, incarnation of the other table |
| `metadata`, `columns`, `metadata version` | the full new schema |
| `mutation` | id and the full content of the mutation entry |
| `remove` | repeated: part name, uid, `own blobs`, then three fields for each `dep`: uid, incarnation and `own blobs` |
| `detach` | repeated: like `add`, but the value is the uid and the record goes to `detached` |
| `add` | repeated: the part name. The lines of the part record follow, without `format version`, up to an empty line. Its `name` has to be equal |

A removal needs no manifest: the keys of the uid are its prefix and the blob numbers from 0 to `own blobs` - 1. That keeps the entry of a merge with 100 sources at about 15 KB (*estimate*).

**Object keys**, after the disk prefix:

| Object | Key |
|---|---|
| Blob | `<shard>/<incarnation>/<epoch>/<kind><counter>/<number>` |
| Recovery object | `recovery/<incarnation>/<name>`, names as in section 19, generations with 10 and positions with 20 digits |
| Decision about moves | `recovery_cross/<root id>/<name>` |
| Index by path | `recovery_index/<crc32(T)>/<incarnation>`, content `T`. Readers compare the content, since hashes can collide |

Incarnations and epochs are 32 lower-case hex digits. `<shard>` is `crc32(uid) % shards` as two lower-case hex digits, `crc32(T)` has eight. Both use the CRC-32 of zlib over the UTF-8 text.

**`retired/<uid>`** needs only what is left to do, and is built from the `remove` line alone: `uid`, `name`, `own blobs`, repeated `dep` (uid, incarnation, `own blobs`).

**Whose keys a record names**

- The `blob` lines, in the record or in its manifest, name **every** object that holds data of the part, whoever owns it. A clone or a mutation therefore lists the keys of other uids too.
- A manifest is itself an object of the uid that wrote it. It is written last and has the highest number, `own blobs` - 1. It is counted in `own blobs`, but no `blob` line names it.
- A clone needs no manifest of its own. Its record may point to the manifest of another uid and then has `own blobs: 0`. The `uid` line inside a manifest is the uid that wrote it, which can differ from the uid of the record.
- For each key, the manifest's included, the owning uid is either the uid of the record or one of its `dep` lines. Each `dep` owns at least one of these keys. Anything else is an error in an audit.

**Manifest object:** `format version`, `uid`, the `blob` lines, one `file` line (name, size) for each small file, one empty line, then the bytes of the small files in the same order without separators.

`position`: `applied`, and `in use` for each entry. `resolved` as in log entries. `cleaning`: repeated `uid`. Uids without a record mean nothing and are dropped at the next write. `block_numbers/<partition>`: `base`, repeated `void` (first block, last block). `recovery`: `generation`, `state` (`off`, `starting`, `on`, `stopping`), `position`. `refs/<owner>/<referrer>`: `incarnation` and `T` of the referrer, and `own blobs` of the owner, all required. `tables/<incarnation>` and `dropped/<incarnation>`: `T`, `incarnation`, `root id`, `object storage` (type, such as `s3`), `endpoint` (without the bucket), `bucket`, `prefix`, `shards`, all required.

**Identity records.** All use the general rules of this section, so each starts with `format version`. All keys are required, and none of these records ever changes.

| Record | Keys |
|---|---|
| `<root>/id` | `root id` (32 hex digits) |
| `T/table-<incarnation>`, and `T/dropping-<incarnation>` with the same content | `incarnation`, `root` (the path of `<root>`), `root id`, `shards` |
| `<root>/tables/<incarnation>`, `<root>/dropped/<incarnation>` | see above |
| object `recovery/<incarnation>/table` | `incarnation`, `T`, `root`, `root id`, `shards`, `created` |
| object `recovery/<incarnation>/claim-<n>` | `successor` (the new incarnation), `root id` (of the new root) |
| `<root>/dropped/<incarnation>` after the release of a recovered table | as above, and `successor` |

An audit compares them: `incarnation` equals the one in the path or key, and `T`, `root`, `root id` and `shards` are equal wherever they occur. Any difference is an error, because it means that two tables or two Keepers use the same place.

There is one exception. After a recovery, the operator releases the old incarnation, and it is then listed under `dropped` of the **new** root. That entry has the key `successor` and keeps the old `root id`. The audit then requires that this `root id` equals the one in the old `table` object, that a claim which is not aborted names the same `successor` and the id of the current root, and that the successor is or was a table of this root. Without `successor`, strict equality applies.

**What must exist**, for an audit with no traffic: each blob of a live, detached or retired record and of a removal in the log, except uids listed in `T/cleaning`, whose blobs may be missing; a reference for each `dep` of those records; a referrer for each reference. A node that disappears while the audit reads means that the audit has to start again.

- **The blobs of a uid live and die together.** They are never deleted one by one. So as long as `<root>/refs/<uid>` has a child, all blobs of the uid from 0 to `own blobs` - 1 must exist. The number is in each reference, so this can be checked even when the owner's table was dropped and only removals refer to the uid. The numbers in all references to one uid have to be equal.
- **The `table` object** exists for every incarnation in `<root>/tables`, also when recovery is off.
- **The end of a dropped incarnation.** When no blob is left and the quiet period has passed, its recovery objects are deleted step by step, and the node `<root>/dropped/<incarnation>` goes last:

  | Step | Deleted | What an audit can still compare afterwards |
  |---|---|---|
  | 1 | the entry in the index | everything else |
  | 2 | bases, deltas, segments, `disabled-<generation>` | the node with `table`, and with the claim if there is a `successor` |
  | 3 | `table` | the node, and the claim if there is a `successor` |
  | 4 | for each aborted claim: first `claim-<n>`, then `claim-<n>-aborted` | as before |
  | 5 | `dropped` | as before |
  | 6 | the node | nothing |

  An object of an earlier step that still exists after one of a later step is missing is an error. A `table` object without `dropped` never belongs to a dropped table. After step 6 any object with this incarnation is an orphan, with one exception: a claim that was not aborted stays forever, and next to it `dropped` is allowed, because a worker of an old Keeper may write it before it sees the claim.
- **Gaps in the log.** Entries are deleted one by one when they are drained, so an old entry can stay while newer ones are gone, for example while a long query uses its parts. Let `L` be the lowest `applied` of all open epochs, and of `T/recovery` if recovery is on. Every entry after `L` up to the newest exists, without a gap. If such an entry adds a part that is not live, a later entry in the log removes it. For entries up to `L` nothing can be concluded from a missing entry or part.
