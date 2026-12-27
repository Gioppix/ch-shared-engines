# `SharedMergeTree`: architecture

This document is the design of the `SharedMergeTree` engine family. Implementers, reviewers, the TLA+ model, the reconciler and the tests all work from it. A change of protocol changes this file in the same pull request.

**Status on 2026-12-25:** design only. No engine code exists yet, and no performance figure here is measured unless it says so. Sizes marked *estimate* are arithmetic.

Contents: [1 Goals](#1-goals-and-non-goals) · [2 Overview](#2-overview) · [3 Class structure](#3-class-structure) · [4 Parts in object storage](#4-parts-in-object-storage) · [5 Keeper layout](#5-keeper-layout) · [6 Commit protocol](#6-commit-protocol) · [7 Operations](#7-operations) · [8 Discovery and consistency](#8-discovery-and-consistency) · [9 Merge and mutation assignment](#9-merge-and-mutation-assignment) · [10 Garbage collection](#10-garbage-collection) · [11 Read path](#11-read-path) · [12 Costs](#12-costs) · [13 SQL surface](#13-sql-surface) · [14 Operations and compatibility](#14-settings-observability-and-compatibility) · [15 Invariants](#15-invariants) · [16 Rejected alternatives](#16-rejected-alternatives) · [17 Milestones](#17-milestones) · [18 Open questions](#18-open-questions) · [19 Constraints from recovery](#19-constraints-from-recovery) · [20 Formats](#20-formats)

## 1. Goals and non-goals

- Every replica reads and writes the same parts in object storage. A part is stored once, whatever the number of replicas.
- ClickHouse Keeper holds the set of live parts. A node with an empty disk needs only Keeper and the bucket to serve the table.
- An acknowledged insert survives the loss of every compute node.
- Replicas are equal. There is no leader whose loss stops inserts, reads or merges.

Not in the first version: `MergeTree` transactions, unique keys, several disks in one storage policy, `TTL ... TO DISK` or `TO VOLUME`, `MOVE PARTITION TO SHARD`, Apache ZooKeeper. Each is rejected with an exception, never ignored.

**Required of Keeper:** the feature flags `MULTI_READ`, `CHECK_NOT_EXISTS`, `CREATE_IF_NOT_EXISTS` and `CHECK_STAT`. The engine checks them when a table is created or attached.

**Trust.** Object storage is strongly consistent: a read or a `LIST` after an acknowledged `PUT` or `DELETE` sees it, and an acknowledged `PUT` is durable. Keeper is linearizable for writes, and for reads after `sync`, and **it never loses an acknowledged write**. The last point is broken when an older snapshot of Keeper is restored. Section 8 describes how this is noticed. Clocks of different hosts are never compared.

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
| incarnation | identifier of one life of the table, from `CREATE` to `DROP`: 128 bits, written like a UUID. It never repeats, because a number that Keeper gives out once is part of it (section 8) |
| epoch | identifier chosen by a replica process for one table when it joins (section 8); never reused |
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
| one small interface, implemented by both replicated engines, for the `castStorage<StorageReplicatedMergeTree>` sites | `TCPHandler`, `ReplicasStatusHandler`, `StorageSystemReplicas`, `SelectStreamFactory` with `ReadFromRemote`, `projectionsCommon`, `SYSTEM SYNC / RESTART / DROP REPLICA`, `ServerAsynchronousMetrics` use it instead of a second cast |
| `DDLAdjustingForBackupVisitor`, `MutationsInterpreter::validateNonDeterministicMutationsForStorage` | recognise the `Shared` prefix |
| `DropReplicaCommands::restoreDatabaseFromKeeperPath`, `SYSTEM DROP REPLICA ... FROM ZKPATH` | remove a name from our tables without creating them (section 7) |

The build flag `CLICKHOUSE_CLOUD` stays `0`. Code under it refers to headers that the public tree does not contain.

## 4. Parts in object storage

### Overlay disk

The table takes the disk of its storage policy, which must be backed by object storage, and wraps it with `DiskObjectStorage::wrapWithMemoryMetadata`. The result shares the object storage, its cache and its limits with the original disk, but has a private file tree in memory. The metadata of the original disk (`local`, `plain_rewritable`) is never used, so any existing S3 disk works without new configuration.

- **Mounting** a part creates its directory in that tree from the manifest. After that, all code that reads parts works unchanged.
- Mounted files are marked as shared (`ref_count > 0`). `MetadataStorageFromMemory` never releases the blobs of such a file. So no local cleanup path of `MergeTreeData` can delete shared data. Only `SharedMergeTreeCleaner` deletes blobs, by key.
- Mounting inserts all files of a part in one call, already marked. `incrementBlobRefCount` is not used: it scans the whole tree for each blob and assumes that a blob has one path. Here a blob may have several, so each record carries its own mark. `createHardLink`, which throws today, adds a second marked record.
- **Every record is marked when it is created**, also for files that this server is writing. Whoever chooses the keys owns the deletion, so this belongs to the function from path to key. No local removal ever releases a blob, before or after the commit, and no caller can forget to set the mark.
- A failed upload still deletes its own blobs: `DiskObjectStorageTransaction::undo` uses its list of written blobs and does not look at the mark. The attempt is then discarded and its uid is never used again. After the disk transaction was committed, a failed attempt is discarded explicitly by key.
- Blob numbers are given out one after the other. A file that is written twice within one attempt leaves its first blob behind, which no record names. So `own blobs` counts the numbers given out, and deletes go through all numbers, not through the manifest. An attempt with a number whose object was not written must not be committed: the sink compares the numbers given out with the objects written. For each number that no record of the part names, it sends one `HEAD`: if the object is missing, the attempt is discarded, and if it exists, it counts in `own blobs` and `own bytes`. Without a file that is written twice there is no such number, so an ordinary insert sends none.
- A file that is stored inline takes no number. The path decides what is inline, not the setting `inline_file_max_bytes` (`SharedMergeTreePartDirectories::getMaxInlineBytes`): the files that are read to open a part (`IMergeTreeDataPart::getCommonMetadataFiles`, `minmax_*.idx` and `invalidated_system_columns.txt`) at any size, because they go into the manifest, and of all others only an empty one. So the limit for those is 1 and not 0 (`WriteBufferInlineOrBlob`): with 0, a key would be taken as soon as the file is opened. Appending is never inline, so the engine does not append to files. **`data.packed` is never inline**, however small it is, since it is none of the files above. Otherwise the offsets of `head` would not point into an object, and a part could not be opened with one ranged `GET`.
- `supportZeroCopyReplication` is already `false` for this metadata type, so zero-copy code stays inactive.
- **Outside of the directories of parts there is one writer:** a part write that spills buffered data to the disk of the part (`createPartDiskTemporaryDataScope`, a directory `tmp_data_*`). It does that when the temporary storage of the server is full, or with the setting `serialization_spill_to_part_disk_only`. Each of these directories has an attempt of its own, which is never committed and is discarded when the directory is removed. So the numbers of its objects do not count in `own blobs` of the part, and after a crash they are ordinary orphans. Its kind is `m` also for an insert, because a recovery offers unknown objects of the kind `i`. A new writer of this sort throws until somebody gives it an owner, too.

### Keys

```
<disk prefix>/<shard>/<incarnation>/<epoch>/<kind><counter>/<blob number>
```

`<kind>` is `i` for an insert, `u` for a lightweight update, `m` for a merge or mutation and `c` for a clone. It is part of the uid, so the origin of a blob is known without Keeper (section 19). Blob numbers of a uid are dense from 0.

`<shard>` is a hash of the uid modulo a small constant (16 by default, fixed at `CREATE`), so that load spreads over key prefixes and a sweep needs one `LIST` for each shard. The part name is not in the key. A part therefore gets its name at commit, and allocating a block number can overlap with the upload.

A key is written by one attempt with one content. It is never rewritten and never used again after a delete. Caches keyed by object key can never be stale.

### Formats

Packed storage below `min_bytes_for_full_part_storage_on_object_storage` (1 GiB by default), full storage above it. No new format is added.

- **Packed**: one blob. Its small metadata files, marks and primary index follow the archive index at the head. The record stores two lengths: up to the end of everything that is read to open the part, and up to the end of marks and primary index. **The first one includes one marks file**, from which the loader always takes the index granularity: `data.cmrk*` of a compact part, the one of the first column of a wide part. The writer puts it directly after the small metadata files and the `minmax` files (`getPreferredFileOrder`). So a replica opens the part with **one** `GET` of exactly the range up to the first length, or with none if the log entry has these bytes. A projection has an archive of its own and costs one more. The range up to the second length is worth it only if the other marks and the primary index are taken from memory before it is freed. By default the index is loaded by the first query (`primary_key_lazy_load`), and then it would be read twice. So this belongs to M12. The read must not be widened to a cache segment: measured on 2026-12-25 with a local S3 server, opening a packed part takes 9 `GET` requests without a cache, and one with the filesystem cache, but that one loads 4 MiB to use about 6 KB. Without background downloads for metadata files of packed parts it still loads 1.8 to 3.4 MB, and without any background downloads 1 MiB (measured on 2026-12-26).
- **Full**: one blob for each file. The manifest is large, so it is a blob itself, together with the small files. It is written last and the record points to it. Opening the part takes 2 `GET` requests and 1 more for each projection: the manifest, and then the marks file of the first column of the part and of each projection, from which the loader takes the index granularity (measured on 2026-12-26: 3 for a part with one projection). With the manifest in the log entry it takes one less. Full storage is for large parts, so there are few of them. **Later (M12) the manifest contains the number of rows of each mark**, for the part and for each projection. Then opening takes one request, for a part of any size. The loader needs nothing else from the marks file: it reads two offsets for each mark and drops them (`MergeTreeDataPartWide::loadIndexGranularityImpl`). The marks file itself does not belong there, it grows with the rows (measured by perf on 2026-12-26: up to 3.5 bytes for each mark, so calculated between 0.1 and 4 MB for a part of 100 GB, depending on the width of the rows). The rows for each mark are nearly always three numbers and a flag, as in `MergeTreeIndexGranularityConstant`: the rows of all granules but the last, those of the last one, the number of marks without the final one, and whether there is a final mark, which has no rows. Only with rows above 1,280 bytes the granules follow `index_granularity_bytes` and differ, then it is a list. It is an extension key of the manifest, `x-granularity`, once for the part and once for each projection. Every version that knows manifests keeps such keys and reads the marks if it does not understand them (section 20), so no feature in `T/format` is needed, and parts with and without it can stand next to each other. The sum has to be the number of rows in the record, and for a projection the number in its `count.txt`, which is in the manifest too. Otherwise the part is damaged. **It is the first extension key that depends on the content of the part.** So such a key is kept only together with the same files, as in a copy, and never taken over into the manifest of a part that was rewritten. A wrong list with the right sum would make a read by the index return other rows without an error. So `MergeTreeMarksLoader` compares it when it loads the marks for a query: it reads the rows of each mark from the file anyway and drops them today. That costs no request, and a wrong list throws at the first read. The audit compares it with the marks file too.

A manifest is stored inside the record while it is at most 1 KiB, which holds for packed parts.

### Damaged metadata

The files that are read to open a part are not all covered by a checksum: `checksums.txt` does not contain `columns.txt`, and nothing covers `checksums.txt` before it is parsed. Two changed bytes in `columns.txt` ended in a logical error on every replica that opened the part (tested by judge-fable on 2026-12-26). So the record has a hash of these bytes, and **it is compared before anything parses them**. A difference is `CORRUPTED_DATA` with the name of the part and the key of the object. Only queries that need the part fail, and it can be dropped or detached.

**The writer calculates the hash from the bytes that it writes**, in memory, and never from what it reads back: otherwise the hash would confirm damage that happened on the way. For the manifest these are the bytes of the object. For `data.packed` they are the beginning of the archive, also if it is longer than what goes into the log entry, and also for merges, which put nothing into the entry. So every part has the hash, without another request. The writer has checked the keys in the manifest before (`checkOwnKeys`), and the hash says that a reader has the same text, so the reader does not repeat this check.

The bytes can come from the filesystem cache of this server. So an attempt that finds a difference removes the object from the cache (`IObjectStorage::removeCacheIfExists`), and the next attempt reads the object itself, past all caches. Without the removal, every later open of the part on this server would fail once. If the next attempt succeeds, only the cached copy was damaged, which goes into the log of the server.

**The small files in a log entry are only a copy**, and the one field of an entry that a replica can do without. So the codec checks their size and hash when an entry is written, before the commit is sent, but not when it is read. Then a defect of the writer fails one statement, and a copy that is damaged later does not stop the log. If it did, no replica could apply a later entry, no new one could join, and `DROP TABLE` would refuse the entry too, although the object is good (impl-c). When a part is opened, a wrong size or hash of the copy counts as if the entry had no small files: nothing parses them, the object is read, and the log of the server names the entry. This has to be visible, because it can be a defect. The audit compares the copies with the objects.

It costs about 50 bytes in each record, 5 MB for 100,000 parts. **A projection of a packed part has an archive of its own**, whose head is read when the part is opened, so its damage would end in the same logical error on every replica. So the record names each projection with the end of these files and their hash (`projection`, section 20). The end is needed because nothing may parse the archive before the comparison, and with it the head is read by one request of the right size. The audit compares all these hashes with the objects. With full storage the manifest covers projections too. **The other files** are compressed, and each compressed block has a checksum that is compared when it is read. The exception is a table with `compress_marks = 0` or `compress_primary_key = 0`: these files have only their hash in `checksums.txt`, which `CHECK TABLE` compares and a query does not, so a damaged primary index can leave out rows without an error. This is the same in `MergeTree`. Both settings are on by default. Refusing the other value would not fit the tests, which choose it at random. So the engine compares such a file with its hash in `checksums.txt` when it loads it: it is read as a whole anyway, and with the hash above `checksums.txt` can be trusted. That is a small change of its own and comes with M14. **A damaged block of a data file** in the cache fails the query, as in `MergeTree`, and is not read again past the cache. The runbook names `SYSTEM DROP FILESYSTEM CACHE` as the first step.

### Checks when a replica joins

`CREATE` writes a small marker object that contains the incarnation. A joining replica must read the same marker through its own disk. A replica with a different bucket or prefix is refused instead of reporting missing data later. **A different `endpoint` is no reason to refuse:** two servers can reach the same bucket through different addresses, for example inside and outside of a private network. The registry entry names the endpoint of the server that ran `CREATE`, for the operator. The marker object proves that it is the same storage, since its incarnation never repeats. **One setup is not covered by that proof:** a bucket that is replicated between two services under one name. Both have the marker, but each server would read late or not at all what the other one writes, and this design needs object storage that is strongly consistent. So a replica writes a warning to the log when its own endpoint differs from the one in the registry, and the user documentation names this setup as unsupported. Code that compares a registry entry with an earlier copy of the same entry may include the endpoint, because the entry never changes.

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
| `T/jobs/<partition>` | persistent, never deleted | its version serializes assignment. Created together with `block_numbers/<partition>`, by the first multi that needs the partition. A partition `patch-<...>` has both nodes too: a patch part takes its own block number there, and patch parts are merged there. The `UPDATE` holds a second number, in the original partition, which becomes the mutation in the name of the patch part |
| `T/jobs/<partition>/<fence id>` | ephemeral | fence of a merge or part mutation: `{type, uid, target, inputs, created}`. The replica follows from the epoch in the fence id |
| `T/attempts/<fence id>` | ephemeral | fence of any other commit |
| `T/mutations` | persistent, never deleted | `next`: the id of the next mutation. `altered`: the metadata version of the last `ALTER` that had a mutation (section 7). The key is missing before the first one, which counts as 0 |
| `T/last_cleaning` | persistent, never deleted | `finished`, `replica`, `error`: the end of the last round of cleaning. Written by the cleaner after each round, also after one that has stopped. Only for people and metrics, no decision depends on it |
| `T/mutations/<n>` | persistent | as in `ReplicatedMergeTree`. `<n>` has 10 digits, but it is not a sequential node, see section 7 |
| `T/deduplication_hashes/<hash>` | persistent | `{part name, uid, block number}` |
| `T/members/<replica>` | persistent | the last epoch under this name, open or closed, its server and table UUID, and the replica of its `Replicated` database |
| `T/epochs` | persistent, empty | its version is raised by every join |
| `T/epochs/<e>` | persistent | `{replica, server, supported format}`. Exists while the epoch is open |
| `T/closed_epochs` | persistent, never deleted | list of closed epochs that were compacted |
| `T/closed_epochs/<e>` | persistent | proof that the epoch was closed, until it is in that list |
| `T/epochs/<e>/active` | ephemeral | liveness |
| `T/epochs/<e>/alive` | persistent, empty | its version is raised by a sign of life while there is no `active` (section 8) |
| `T/epochs/<e>/position` | persistent | `{applied, in_use: [seq...], resolved}` |
| `T/detached/<uid>` | persistent | record of a detached part |
| `T/retired/<uid>` | persistent | retired parts whose blobs are still referenced |
| `T/cleaning` | persistent, never deleted | uids whose blobs may already be partly deleted. Each has a record in `log` or `retired` (section 10) |
| `T/cleaner` | ephemeral | the lease on cleaning, only while somebody cleans. No role in safety (section 10) |
| `T/recovery` | persistent, never deleted | `{generation, state, position}`, with the state `off` (section 19) |
| `<root>/id` | persistent, never deleted | random `root id`, created with `<root>` |
| `<root>/creating` | persistent, never deleted | created with `<root>` |
| `<root>/creating/create-<number>` | ephemeral sequential, empty | fence of a `CREATE` or of the reservation of a recovery. The incarnation is derived from its number (section 8) |
| `<root>/refs/<owner uid>/<referrer uid>` | persistent | blob sharing between parts |
| `<root>/tables/<incarnation>` | persistent | every existing table: `T`, bucket and prefix, number of shards |
| `<root>/dropped_tables/<incarnation>` | persistent | the same data for dropped tables whose blobs are not all deleted |

A fence id is `<epoch>-f<counter>`. Each kind of an epoch has its own counter.

**No node directly under `T` or `<root>` is called `replicas` or `dropped`.** By these names `ReplicatedMergeTree` recognizes its own tables, and it would destroy ours:

- `SYSTEM DROP REPLICA ... FROM ZKPATH` takes a path with `replicas` for one of its tables. It protects a replica only if it finds `is_active`, which does not exist here. With the name of the only replica it would remove all of `T` recursively, while the table is in use.
- `CREATE` with `ReplicatedMergeTree` at the same path would add its replica under `replicas`. With a node `dropped`, it would take the rest for leftovers of an incomplete drop and remove it recursively.

With other names both statements fail and change nothing. A check in new code would not be enough, because servers of older versions can use the same Keeper. The rules for paths and replica names in section 8 ("Paths must not overlap") keep the two names away from the ancestors of `T` and from the nodes that users name.

**Block numbers.** The number of a block is `base` plus the suffix of its node. Allocation, the merge predicate, mutations, lightweight updates and drops use only this number. One class converts it, and the node path is kept separately for removing the fence. `getCommittingBlocks` and `EphemeralLockInZooKeeper` return the suffix today, so they get the base as a parameter.

**Rule P0.** A path that a commit checks or removes either never recurs, or is never deleted during the incarnation, or is compared by `czxid` with `CheckStat`. A znode version alone is not enough, since a recreated node starts at version 0 again. A multi that relies on the second case also checks `epochs/<e>` or the marker.

**Marker and own epoch are always checked by identity.** Their names contain random identifiers, but after a `DROP` the path `T` belongs to everybody, and a later `CREATE` below it, or another program, can create a node with exactly such a name as an ordinary ancestor. So wherever this document says that a multi checks or removes `table-<incarnation>`, `dropping-<incarnation>` or the own `epochs/<e>`, it also contains `CheckStat` with the `czxid` of that node. The process has read this `czxid` together with the content, and has verified the content. If the check fails, the process knows nothing about the path any more and looks at it again from the start (section 8, "Finding a table at a path").

**Limits of the numbers.** Suffixes are `Int64`. They are read as numbers, may have more than 10 digits, and are never compared as strings. Block numbers end at `MergeTreePartInfo::MAX_BLOCK_NUMBER`, which is 2^31 - 1. An allocation above it throws. With 100 inserts a second into one partition that is after about 8 months, so a warning comes at half of it. The way out is a new table and `ATTACH PARTITION FROM`, which gives new numbers. It copies every blob in the first version, so there has to be enough time for it after the warning. Mutation ids have 10 digits, and `next` has to fit too. So the last id that is given out is 9,999,999,998. After that, a statement that needs a mutation, an `ALTER` included, throws `LIMIT_EXCEEDED` and changes nothing. An `ALTER` without a mutation still works. At 100 mutations a second this takes 3 years.

**A lost reply to an allocation** leaves a fence that nobody knows. The client ends its session after every lost reply (`ZooKeeper::multiImpl` and `ZooKeeperImpl`, on each timeout and hardware error), so the node disappears with the session. **One case is left to our code:** the reply has arrived, but a local exception, such as a memory limit, comes before the name of the node was taken over. The session goes on, and the node would stay as long as the server runs. It would hold back merges, mutations and drops of the partition. So whoever creates a sequential fence (`block_numbers`, `creating`) keeps such an exception from happening: `LockMemoryExceptionInThread` with `VariableContext::Global`, so that it includes the limit of the server, covers the send and the lines until the name is stored, and the name is moved, not copied. Only as a last resort, for example after a `std::bad_alloc`, and only for `block_numbers`, our code ends the session itself (`ZooKeeper::finalize`). A forgotten node under `creating` is empty, nobody waits for it, and its number is never used again, so it may stay until the session ends. That is expensive, because a server has one session for all its tables: each of them becomes readonly for a moment and loses its open fences. Under memory pressure it would happen again and again, so it must not be the ordinary answer to a memory limit. An error that Keeper has answered does not need this, because nothing was created. Until then it only holds back merges across this gap. The writer takes a new session and allocates again with the same uid.

**Releasing a fence that is not needed any more** (`block_numbers`, `jobs`, `attempts`): one multi checks the marker by its `czxid` and removes the node. Never a plain remove, also if the name contains an id that never recurs: after a drop the whole path can belong to somebody else, and a delayed remove would hit their node (rule P0). The release runs under the same `LockMemoryExceptionInThread`, from building the request on. `ZNONODE` and `ZBADVERSION` are good answers: the fence is gone, or the table is, and then its drop removes the rest. After any other failure the node may still be there and hold back merges, so the owner ends the session **that created the fence**, if it is still alive. Keeper does not refuse this multi when it is short of memory, because it only removes. An owner that gives up an attempt with an unknown outcome releases the fence in the same way, since that is the first step of resolving it (section 6). A fence under `creating` or `attempts` holds nothing back, so no session is ended for it.

**A commit is sent only in the session that created its fence.** Resolving an unknown outcome is different, it removes the fence from any live session in which the replica has joined (section 6). Whoever hands a fence over, for example from the assignment of a merge to its commit, hands over that session with it. If the replica has a newer session by then, the commit is refused before anything is sent, the old fence is released in its own session if that is still alive, and the attempt takes a new fence with the same uid (section 9, "A worker that only lost its session"). Otherwise a failed release could end the wrong session, which has all tables of the server, and leave the fence behind.

**Ephemeral nodes are created directly in the session, never through `ZooKeeperWithFaultInjection`.** With fault injection on, that class remembers every ephemeral node it has created, and removes them by their bare path when it injects a fault, which breaks rule P0. The owner of a fence keeps the real session and releases the fence there, also when the wrapper already counts as expired. All other requests can go through the wrapper.

**What the counters of a node mean.** The `cversion` of a node grows with every create and remove of a child, **and in ClickHouse Keeper also with every `set` of a child** (`KeeperStorageImpl.cpp`, unlike ZooKeeper). `pzxid` changes when a child is created, never by a `set`, and other than in ZooKeeper not when a child is removed. So an unchanged `pzxid` means that no child was created, not that the children are the same. A comparison of `cversion` is right where any activity may refuse a multi, which is then read again and repeated. Where only a new child counts, compare `pzxid`. `CheckStat` can check both. `TestKeeper` compares `pzxid` but never sets it, so there such a check never fails. It has to be changed before the cleaner is tested with it (M7).

**Keeper short of memory.** Above its soft memory limit, Keeper answers `ZOUTOFMEMORY` to each request that seems to need more memory (`checkIfRequestIncreaseMem`), before it does anything. It counts the bytes of the request and not the real change: creates and the whole data of every `set` add, each remove subtracts the size of its own request, which is little more than its path. So a `set` that makes a node smaller is refused too. So nothing was written. But the client counts this answer as a hardware error and ends the session, and with it the one of all tables of the server (`isHardwareError`). A commit treats it like any lost reply and resolves it, which is right, only more work. The danger is repetition: a new `active`, a position, a lease and most steps of cleaning are such requests, so each attempt of one table would take the session away from all others again. **Therefore all tables of a server share one pause after this answer**, which starts at one second and doubles up to one minute, and nobody sends such a request before it is over. **Then one request goes first**, and the others wait for its answer. If it is accepted, all go on. If it is refused, the next pause begins, and the session was lost once and not once for each table. The pause belongs to one Keeper cluster, since a server can use several. The pause binds only the tables of this engine. `ReplicatedMergeTree`, `Replicated` databases and the queue of `ON CLUSTER` statements use the same session and can still lose it for all. Everybody who sees the answer reports it, inserts and merges too. They need not ask before they send, because their table is readonly until it has its new `active`. Until Keeper accepts writes again, the tables stay readonly, answer queries from their last position, and show with a request that Keeper still accepts that they are alive (section 8). Reads and requests that only remove still work.

**Log sequence numbers are dense.** Keeper takes the suffix from a counter of the parent that only creates advance, and a failed multi leaves it unchanged (`KeeperStorageImpl.cpp`). Only sequential children are ever created in `log`. So entry `N + 1` either exists, does not exist yet, or was trimmed after all replicas had passed it.

### Size

*Estimate* for 100,000 live parts, 100 replicas and packed storage:

| Item | znodes | Bytes |
|---|---|---|
| `parts` | 100,000 | about 40 MB at 400 bytes for each record |
| replicas and epochs | 400 | below 0.1 MB |
| `deduplication_hashes` | up to 10,000 (default window) | about 1.5 MB |
| `log` | commit rate times the slowest replica's lag, at most 100,000 entries (section 10) | for an insert 0.5 KB without small files. With them 2 KB for 2 columns and 13 KB for 41 columns in wide parts (measured on 2026-12-26). At most about 200 MB for the table with 41 columns with the default limit of 16 KiB for each part, because a long log gets no more small files (section 8) |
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

**All uids that a commit adds belong to the epoch of step 1.** That check proves only that this epoch is open. A sweep treats the uids of a closed epoch as final (section 10) and can have chosen their blobs already. So a replica whose epoch was closed, and that has joined again, never commits a finished upload from before, neither an insert nor a merge or a copy. It writes the part again under a new uid. The codec refuses an entry that breaks this rule (section 20).

### Outcomes

| Response | Meaning | Action |
|---|---|---|
| `ZOK` | committed | raise the **acknowledged minimum** of this replica to the number of the entry, *then* return. Queries on this node wait for it (section 8). Other statements than inserts also wait until the replica has applied the entry |
| user error, and no earlier send of this attempt is unresolved | not committed | handle by operation, see section 7 |
| connection loss, timeout, session expiry | unknown | resolve |

**Resolving an unknown outcome:**

1. **From a live session in which the replica has joined**, one multi checks `T/table-<incarnation>` and removes the fence. A session counts only after the comparison of section 8, for every kind of commit. A Keeper that was restored from an older snapshot can have the fence again, although the entry was committed and lost. Removing it would look like a proof of "absent", and the blobs of a commit that others have applied would be deleted. The comparison finds the loss only if the snapshot is older than something else that this replica has confirmed. If the lost commit is the first thing after the snapshot, Keeper looks exactly as if it had never arrived, and nobody can tell. The check of the marker matters because block numbers start again when the path is reused. If it fails, go to 4.
2. The removal succeeded: this send can never commit. The outcome is **absent**.
3. `ZNONODE`: it was committed, or the fence was lost through session expiry or `DROP PARTITION`. Either way it cannot commit later. `sync`, then read each log entry after the **floor** of the attempt up to the head. The uid is there: committed, even if the part was merged or dropped since. It is not there: **absent**.
4. A gap in that range, a closed epoch or another incarnation: the evidence is gone. Throw `UNKNOWN_STATUS_OF_INSERT` and leave the blobs to the sweep.

**The entry can be applied while its outcome is still unknown**, because the log arrives independently of the reply. So from the moment before the first request is sent, the log decides whether the part of this attempt is live, on this server too. If the task gives up, for example because its query was killed, it deletes no blob and does not take the part object away from the updater: the first would lose data, the second would hide rows on this server. Only "absent", a definite refusal, the complete state that a new join has read, or step 4 ends this. After step 4 the updater forgets the part object, but no blob is deleted. If the entry appears after all, the part is read from its blobs like one of another server.

**Giving up only means that nobody waits for the answer any more.** The task hands its attempt to the table, together with the commit, its floor and its fence, and a background task of the table resolves it. If the uid appears in the log that this replica applies, it is committed, and nothing has to be asked. Otherwise the steps above are repeated in every session in which the replica goes on with the same epoch, until one gives an answer. If step 4 finds that the evidence is gone, there is nothing to repeat. This happens only after the epoch was closed or the table was dropped, because the floor of an open epoch keeps the log, or if the log is damaged. Then the attempt ends without an answer: the background task logs it once, releases the floor, and leaves the blobs to the sweep. After "absent" the attempt is discarded, never sent again, because the one who wanted the result is gone. This must not be left to the next join: until then the floor would hold back the log, the fence would hold back merges, and `DROP TABLE` would wait (section 7).

**After "absent", one of two, never both:** send the same uid again under a new fence, or **discard** it. Discarding is final: it is recorded in memory before the first delete is sent, and a discarded uid is never sent again. Otherwise a delete that is still on its way could hit a part that was committed later. Only the process that owns the epoch makes this choice. If it dies, the epoch is closed and nobody can send the uid again.

**Which fence.** A commit with exactly one block number uses that node as its fence. A commit with several block numbers or none (mutations, `UPDATE`, `REPLACE`, `MOVE`, `ALTER`, `DROP PART`) also creates `attempts/<fence id>`, and that node alone decides its outcome. The block numbers are removed in the same commit.

**What counts as evidence.** Finding the uid or fence id in the log proves the commit. Nothing else has to be checked, because ids never recur and entries never change. Not finding it proves something only if all of this holds: the session has passed the comparison of section 8, after `sync`, the entries from floor + 1 to the head were read without a gap, and *after* that read, `table-<incarnation>` and the own `epochs/<e>` still existed.

**Floor.** Before it sends a multi, an attempt records the applied position in memory. A replica publishes the minimum of its applied position and all floors of unresolved attempts. The commit lands above the floor, so its entry is not trimmed before the attempt is resolved.

Cancelling the query or reaching its deadline does not skip these steps. Resolution then continues in the background, and the client gets `UNKNOWN_STATUS_OF_INSERT`. **Without the outcome "absent" and a discard, no code path deletes a blob of an attempt.** The only other case is a merge that leaves no rows: its entry does not name the part, so the blobs are deleted after "committed" too (section 9).

### Lost responses of object storage

A `PUT` whose response was lost is repeated with the same key and content, which is harmless. An attempt that gives up during the upload never sent a multi, so it can be discarded at once. A `PUT` that lands after the delete is found by a sweep (section 10), also while the writer is healthy.

## 7. Operations

| Operation | Fence | Inputs removed | Added |
|---|---|---|---|
| insert, for each partition | block number | none | part, tokens |
| merge, TTL merge | job | all sources | merged part, `refs` for shared blobs. Nothing if no row is left (section 9) |
| part mutation | job | the part | new version, `refs` for unchanged files |
| `DROP / TRUNCATE PARTITION` | block number `W` | all parts below it | void range 0 to `W - 1` |
| `DROP PART` | attempt | the part | void range of its blocks |
| `DETACH` | block number or attempt | the parts | `detached/<uid>` with a new uid and `refs`, void ranges |
| `ATTACH PART` | block number | the detached record | part with a new uid and `refs` |
| `REPLACE / ATTACH PARTITION FROM` | block numbers | replaced parts | copies (from another table) or clones with `refs` (within the table), void ranges of replaced parts |
| `MOVE PARTITION TO TABLE` | block numbers in both tables | source parts | copies, void ranges in the source, one log entry in **each** table, one multi (see also C10 in section 19) |
| `ALTER` | attempt | none | `metadata`, `columns`, mutation if needed |
| `ALTER ... UPDATE / DELETE` | block numbers | none | `mutations/<n>` |

A `uid` has one life. `DETACH` and `ATTACH` create a new uid that refers to the blobs of the old one. A reader that still holds the part from before the `DETACH` then stays protected by the ordinary rule for the old uid.

**Between two tables the first version copies.** `REPLACE`, `ATTACH PARTITION FROM` and `MOVE` copy the blobs inside the object storage to new keys, and commit after that. These statements then take time in proportion to bytes, but no data passes through the server. While a copy runs, the data exists twice, and `MOVE` and `REPLACE` free the old copy only after cleaning. The user documentation has to state both costs. In return no blob is ever shared between tables, which keeps `DROP TABLE`, cleaning and audits simple. Within one table, mutations, `DETACH` and `ATTACH` share blobs through references.

The layout already allows sharing between tables: references are global and carry the incarnation. The rules for it in this document stay, are used within one table, and are checked everywhere. Sharing itself would be a feature in `T/format`, added only if copying is measured to be too slow.

**References must stay worth their space.** The blobs of a uid live and die together. So a mutation that keeps one small file of an old part would keep all of the old part. A mutation therefore refers to another uid only if the new part uses at least half of the bytes of that uid (`own bytes`). Otherwise it copies the files it needs inside the object storage. So a part never holds more than about twice its own size. The extra bytes are shown in `system.shared_merge_tree_garbage`, and `OPTIMIZE ... FINAL` on the partition removes them.

### Insert

1. Split the block by partition, compute tokens and ask Keeper once whether they exist. This read is only a hint: a miss proves nothing and the insert goes on, a hit leads to the check under "Token exists". It saves the upload when a committed insert is repeated. Then choose a uid and upload.
2. Allocate a block number, with a check of `epochs/<e>` and that the token does not exist. This may overlap with step 1.
3. Commit.

- **Token exists**, seen by the hint or by the commit. Only a fresh view decides: in one session `sync`, then one multi-read of the token, `block_numbers/<partition>`, `table-<incarnation>` and the own `epochs/<e>`. Without the `sync`, a Keeper node that lags could show a token whose rows were dropped by an acknowledged statement, and the insert would succeed without storing anything. If the read fails or the session changes, start again. That never proves a duplicate. For async inserts the same view decides which rows are filtered. Same uid: it is our own commit. This look comes only after each request was refused or is proven absent (section 6), so then Keeper contradicts itself. The insert throws a logical error, deletes nothing, and does not say that nothing was inserted. Block number inside a void range: the token is void, and the retry replaces it in the multi of its own commit, so the new token has the `czxid` of its log entry like every other one. This multi also checks the `czxid` of the void token and the version of `block_numbers/<partition>`, **removes the node and creates it again**. It is never changed with `set`, because its `czxid` would stay the same, and another retry that has read the old content would not notice the new owner. If this multi is refused, nothing is decided yet: another retry can have won, or the cleaner can have removed the old token. Start again with a fresh view, and never take the refusal itself for a duplicate. Otherwise the block is a duplicate and the insert succeeds without adding rows. Before it answers, the replica reads the log forward from its position to the head **in the same session**, and raises the acknowledged minimum to the last entry it read. That entry is not older than the view, so a following query on this node sees the rows of the original insert. The replica has to read these entries anyway, knows their ids from it, and never lists `log`. A cache may suggest a duplicate, but only Keeper decides.
- **Async inserts** carry one token for each source insert. On a conflict only the duplicate rows are filtered and the part is written again, as in `ReplicatedMergeTree`.
- **Metadata changed.** Apply the log up to the change, then retry. If the change affects how the block is written, the insert throws a retryable exception.
- **Committed.** The insert answers with success as soon as the commit is proven. **Nothing after that proof may turn it into an error**, or the client repeats an insert whose rows are there. So from handing the part to the updater until the answer is decided, the thread runs under `LockMemoryExceptionInThread(VariableContext::Global)`: until the entry is acknowledged **and** the attempt is marked as committed, or until the attempt is in the list of the table **and** the exception for the client is built. What the answer does not need (log lines, `system.part_log`, caches) comes after that **without** this lock, and an exception there is caught and logged: if memory is short, such work is skipped and not forced. The same holds for the commit of a merge, and for the way of an unknown outcome to the list of the table: there the client has to get `UNKNOWN_STATUS_OF_INSERT` and no other error. It does not wait for object storage. It first waits up to one second for its replica to reach the own entry, so that system tables usually show the part, but it succeeds in any case. Later queries on this node see the rows, because they wait (section 8).
- **Keeper is away for a moment.** An insert does not fail because of that. It follows the settings that `ReplicatedMergeTree` uses (`insert_keeper_max_retries` and its pauses, and the time limit of the query), and its upload is not repeated as long as the epoch stays open. **One rule comes before all others: as long as a request of the insert is unresolved, each exception that ends it is `UNKNOWN_STATUS_OF_INSERT`, and nothing is discarded**, whatever the reason is, also `KILL QUERY`, the time limit, and a reason for which somebody has to act. A definite error is only for an insert of which no request can have been committed, and then the attempt is discarded.
  - *No session, before anything was sent:* wait until the replica has taken its `active` back, then go on with the same uid. The upload can have begun in an earlier session, but not in an earlier epoch. An insert that has not begun its upload waits for a new epoch too.
  - *It waits only for what ends by itself:* a lost session, an error of Keeper that is worth a retry, the common pause, the first join after a start, and an observation (section 8). In every other case somebody has to act, and it gives up at once, with `TABLE_IS_READ_ONLY` if nothing is unresolved. For example, the name was removed or belongs to somebody who is alive, another table is at the path, Keeper has lost writes, the definition does not fit, or the table is shut down. `ReplicatedMergeTree` waits in these cases as well, for more than two minutes with the default settings.
  - *The request was sent:* resolve the outcome first (section 6). "Absent" is final for that request, so the same uid is sent again under a new fence, with a new block number and a new look at the token.
  - *The epoch was closed meanwhile, and no request of this attempt can have been committed*, because none was sent, or each one is proven absent or was refused: the attempt is discarded, and the insert throws `TABLE_IS_READ_ONLY`, which a client can repeat.
  - *The epoch was closed while a request that was sent is still unresolved:* the resolution is tried all the same, because two answers are still certain. If the fence can be removed, the request is absent, and if the uid is in the log, it is committed. As always, this is asked only in a session in which the replica has joined (section 6, step 1). Otherwise the evidence is gone (section 6, step 4). The insert throws `UNKNOWN_STATUS_OF_INSERT`, and **nothing is discarded**: the part can be in the log, and only the state that the next join reads shows it.
  - *The retries or the time limit end, and no request of this attempt can have been committed:* the attempt is discarded, and the insert throws a definite error that can be repeated (`KEEPER_EXCEPTION`, "was not inserted"). A client without deduplication must not repeat after "unknown", so it is never said when the answer is known.

  Without this, each restart of a Keeper node would fail the inserts that end at that moment, which `ReplicatedMergeTree` survives.
- **Outcome not known in time.** If a request that was sent is still unresolved when the insert ends, for example because Keeper cannot be reached until its time limit, the client gets `UNKNOWN_STATUS_OF_INSERT`. The background resolution then ends in "committed", or in "absent" and a discard. It never sends again. A request that was sent before can still have been committed, so rows may appear after this error. That is what "unknown" means. The message advises a retry only if deduplication is on, and names its limits: a retry is recognized as a duplicate while the token is kept (by default the last 10,000 tokens and one hour). Later it would insert the rows again.
- **Quorum.** The commit is durable without any other replica, so `insert_quorum` is satisfied by the commit itself.

### Void ranges

A token suppresses an insert as long as its rows are in the table. A statement that takes rows out of the table must therefore void their tokens **in the same multi**, as `ReplicatedMergeTree` does for `DROP PART`. A part covers the blocks from its first to its last, also when it was merged. All these blocks are resolved, and their rows are in this part or were removed before. So the range of the part is added to `void` in `block_numbers/<partition>`, at the version that was read, and `ZBADVERSION` means read again. No other block is affected.

- This applies to `DROP`, `TRUNCATE`, `DETACH`, `REPLACE` and the source of `MOVE`. It does not apply to merges, mutations, deletes and TTL, where a repeated insert stays suppressed.
- Adjacent ranges are joined. The cleaner of old tokens removes a range when no token of the partition has a block in it. No new one can appear, because all its blocks are resolved. This needs a complete list of the tokens and never what the cleaner remembers: if it misses a token, the range goes, the token suppresses inserts again, and a retry is taken for a duplicate although its rows were dropped.
- **The ranges are read before the tokens.** In one session: `sync`, then `block_numbers/<partition>` with its version, then the names of all tokens, then their contents. The removal sets the node at that version, and after `ZBADVERSION` the next round tries again. In the other order, an insert and a `DROP PART` of its part could both commit between the two reads. The new range would then seem to have no token, although it has one. In the right order, a token that appears later does no harm: its block was not resolved when the ranges were read, so it is in none of them. Only `ZNONODE` means that a token is gone. After any other error, or if a token cannot be parsed, no range is removed.
- Such a round is also due when a range was written since the last one, even if no token was created.
- The log entry contains the ranges.

### Old tokens

Tokens grow with the number of inserts and not with the data, so they have to be removed as soon as inserts create them, and not only when cleaning exists (M7). This deletes no blob and needs none of the proofs of section 10. Nothing else depends on an old token either: the outcome of a commit is read from the log (section 6). What is old is decided as in `ReplicatedMergeTree`, by `replicated_deduplication_window` and `replicated_deduplication_window_seconds`, for sync and async inserts together.

- **The age** is the difference between the `ctime` of the token and that of the newest one. Both come from the leader of Keeper, so no clock of a ClickHouse server is used. After a change of the leader the window can move by the difference of two clocks, as in `ReplicatedMergeTree`. The last tokens of an idle table stay, and it needs no rounds.
- **The removal** is a multi that checks the marker and each token by its `czxid`. A remove by the bare path could hit the new token with which a retry has replaced a void one, and the next retry would insert the rows a second time. The version does not help, because it is 0 in both nodes. If a check fails, these tokens are read again.
- **The cost.** A token is created in the same multi as its log entry, so both have the same `czxid` and `ctime`. A replica that applies the log knows all new tokens from it, without a request. Only for the ones from before, it lists `deduplication_hashes` once and reads their stats in multi-reads. What it remembers can be out of date, which is harmless because of the check.
- **One replica at a time** does this, under the lease `T/cleaner` (section 10), at most once in each `cleanup_delay_period`, and only if tokens were created since the last round.

### `DROP PARTITION`

Exact for all blocks below its own number:

1. Read the version of `block_numbers/<partition>` and allocate block number `W`. While this fence exists, the merge predicate refuses a range that spans `W`. If `W` is 0, with `base` added, nothing can be below it: release the fence and succeed without a commit. After a recovery the first suffix is 0 as well, but `W` is not, and the drop goes on.

   If the partition has no node in `block_numbers`, there may be nothing to drop, or this Keeper node may lag behind. Only a fresh view decides: `sync`, then read the partition node, `table-<incarnation>` and the own epoch in one multi-read of the same session. If the node is still missing, succeed without creating it. If the session changes, start again. `TRUNCATE` lists the partitions in the same way, after `sync`.
2. Remove each fence below `W` whose operation can add a part: inserts, attached and cloned parts, lightweight updates. Each removal is a multi that checks `table-<incarnation>`. Inserts and clones take a new number above `W` and retry without another upload. A lightweight update runs again, since the rows it read are going away. Fences of mutations and of other drops stay: they add no part, and step 4 decides between drops.
3. `sync` and apply the log to the head. The list of live parts below `W` is now complete and only merges can change it.
4. Commit: remove those parts, the patch parts that belong to them, and the fence. Add the void range 0 to `W - 1` at the version from step 1. `ZNONODE` for a part: a merge won, go to 3. `ZBADVERSION`: another drop won, go to 1.

A large multi delays every other client of the same Keeper. Measured on 2026-12-25 with 3 Keepers on one busy machine, median: 22 ms for 1,000 removes and 125 ms for 10,000, during which small writes of other clients waited about as long. So the statement is atomic up to 10,000 parts, well above the default `parts_to_throw_insert` of 3,000 for a partition. Above that it drops in chunks from the oldest block, each with its own void range, and is not atomic. The user documentation has to say so.

### Mutations and `ALTER`

The entry in `mutations` holds a block number for each affected partition, allocated under fences as in `ReplicatedMergeTree`, and every create of a mutation sets `mutations` at the version that was read. **The order is fixed:** read `mutations` with its version, *then* allocate the block numbers, then send the multi. If the version has changed, release the block numbers and start again with new ones. So a mutation with a lower block number is never committed after one with a higher number, and none can appear below a mutation that is known already. With the version read after the allocation, a part could be mutated to 12 while mutation 11 is still being created, and 11 would be skipped for good. The id is taken from the content of `mutations` and written by the same multi. A sequential node would get its id only during the commit, and the log entry could not contain it. Both commits also append a log entry. Every replica therefore applies parts, schema and mutations in one order, and a part never becomes visible before the schema it was written with.

A mutation is done when no live part and no fence below its number is left in the affected partitions. A part that cannot be opened keeps it unfinished, and `system.mutations` then names the part and the error, as a query does. Each part is mutated once for the whole table, so functions that are not deterministic are allowed.

`alter_sync = 2` waits until the position of every active replica has passed the entry. A replica publishes its position at once after such an entry.

**`KILL MUTATION`** of a mutation that belongs to no `ALTER` of the schema always succeeds: the parts that it has not reached keep their data. The mutation of an `ALTER` is different, because readers and merges learn from it how to read a part that it has not reached. Without it, a renamed column would be read as defaults, and the next merge would write them down for good. After `DROP COLUMN c` and `ADD COLUMN c` the old values would come back. **So the `KILL` is refused while a live part, patch parts included, has a metadata version below the one of this `ALTER`**, unless all commands of the mutation are on the list of those that are harmless to forget: the change of a type (`READ_COLUMN`), because readers go by the type in the part, for skip indexes too (`isPartTypeCompatibleImpl`), and what only builds something (`MATERIALIZE TTL`). It is a list of what is allowed, so a command that nobody has thought of is refused. `DROP INDEX` is not on it: a part finds the files of an index by its name, so they could be taken for those of a new index with the same name.

- *The metadata version decides, not the data version.* The result of a merge has the commands behind it, although its data version is still below the number of the mutation.
- *The replica applies the log to the head before it looks*, so that it does not refuse because of old parts that are gone. The multi needs no check for this: once no live part is below the version, none can be added any more, because inserts, copies and attached parts are checked against `altered`, and the sources of a merge are live parts.
- *The exception names the part and the ways out:* to wait, or to detach the part if its mutation fails each time. That is possible if one `ALTER` has a `RENAME COLUMN` and the change of a type that one value does not survive. The way to the rows of the detached part is a table with the old schema.
- *After the `KILL` of the change of a type*, the parts that it has not reached stay below `altered`. They can be read, but not copied, attached or backed up, although no mutation is left that could be named. The exception of these statements says so. The way out is another `MODIFY COLUMN`, for example back to the old type: its mutation brings every part up to its own version. A merge of these parts converts the values too, so it fails like the mutation.

`ReplicatedMergeTree` allows the `KILL` always.

### `ALTER` of the schema

**Keeper has the schema, the definition on each server is a copy.** An `ALTER` is committed once for the table. Each replica takes the new schema from the log, or from Keeper when it joins.

**Which statements this is about.** `MODIFY SETTING`, `RESET SETTING` and comments, of the table and of columns, stay local on each server, as in `ReplicatedMergeTree` (`AlterCommands::areNonReplicatedAlterCommands`). The routing of `ON CLUSTER` statements relies on it. Everything else is an `alter` entry. Its text of the columns contains the comments of the server that wrote it, and they replace the ones of the other servers, as in `ReplicatedMergeTree`.

**The statement:**

1. It applies the log to the head, after `sync`. If the metadata version is not the one against which the interpreter has validated the commands (`getInMemoryMetadataPtr` with the cache of the query), it throws `CANNOT_ASSIGN_ALTER`, and the client can repeat it. Several `ALTER` statements at the same time are rare, and commands must not be applied to a schema for which nobody has checked them.
2. It calculates the new schema and checks it like the one of a `CREATE`, so an `ALTER` cannot bring in what the engine refuses there.
3. The commit has a fence of the kind `attempt`. One multi: the checks of every commit, `set metadata` at the version from step 1, `set columns`, and the entry with the full schema and the new version. If the `ALTER` needs a mutation, the entry and the multi contain it too (see above). `ZBADVERSION` for `metadata`: `CANNOT_ASSIGN_ALTER`. Inserts and merges that are committed in between are no conflict.
4. **It releases the lock for `ALTER` and the `DDLGuard` before it waits for anything**, then waits as `alter_sync` says.

An unknown outcome is resolved like that of every commit (section 6). The statement keeps its locks meanwhile, which stops other DDL of this table on this server and nothing else. If it stays unknown, the error is `UNKNOWN_STATUS_OF_TRANSACTION`.

**A replica applies an `alter` entry in memory, in the order of the log**, before the next entry. So no part is visible before the schema it was written with. The new version has to be the current one plus one, anything else is damage.

- **It waits for no lock of a statement.** An `ALTER` holds the `DDLGuard` and the lock for `ALTER` while it waits in step 1 for exactly this position. If the entry of another `ALTER` needed one of these locks, both would wait until the time limit, and every query that waits for a later entry with them. So only one short mutex protects the change in memory: read the current metadata, change it, publish it. **The local statements (settings, comment) take the same mutex**, and calculate their result from the current metadata inside it. Otherwise they would publish a schema from before the entry. **The order of the locks:** first this mutex, then the lock of the parts, which publishing takes for a moment (`setPropertiesAndResetSerializationHints`), never the other way round. The updater holds none of its own locks for its state meanwhile.
- **The definition on disk is written later**, by a task of its own that takes the `DDLGuard` and writes the newest state in memory, and repeats this until it has succeeded. The log does not wait for it. **It never waits for the guard without an end:** `DETACH` and `DROP` hold the guard while they stop the table and wait for its tasks. So it takes the guard with `DatabaseCatalog::tryGetDDLGuardForStorage`, whose `is_alive` turns false when the table begins to stop. That function also follows a `RENAME`. Until the file is written, `SHOW CREATE TABLE` on this server can show the old schema, and a `BACKUP` could store it together with newer parts, so a `BACKUP` compares both and fails if they differ (below). The statement itself waits for the file of its own server, unless `alter_sync` is 0. If the server stops before the file is written, the next join corrects it.
- **What depends on local settings is added on each server**: implicit statistics and implicit minmax indexes (`auto_statistics_types`, `add_minmax_index_for_numeric_columns`) are not in the text in Keeper. Applying an entry adds them again inside the mutex, and a local `MODIFY SETTING` can change them without a new version. So every comparison of schemas (only added, equal at `CREATE` and `ATTACH`, same TTL) uses the text of Keeper and never the metadata in memory. Otherwise servers with other settings would come to other answers.
- If a server cannot read the new schema, for example because it does not know a function in it, it stays at the position before, says so in `system.replicas`, and tries again. It never skips the entry. Its inserts are refused as long as this lasts, and their error names this reason. `T/format` prevents the ordinary case, an older version (section 14).

**A join takes the schema with the state.** `metadata` and `columns` belong to the multi-read that decides about the position, so the parts and the schema are from one moment.

- *`CREATE`*: the definition has to be equal, otherwise it throws, as today.
- *`ATTACH`, a restart, and a join after a closed epoch*: the replica may have missed an `ALTER`. What no `ALTER` can change has to be equal (`checkImmutableFieldsEquals`), otherwise the table stays readonly with the reason. Everything else is taken from Keeper, in memory and before the parts. If only comments differ (`ColumnsDescription::operator==` ignores them), nothing is taken, or each restart would undo a local comment. If this server cannot read the schema, the table stays readonly with this reason. The file is written by the task, not by the join: `ATTACH TABLE` holds the `DDLGuard` while it waits for the first join, and the two would wait for each other.

**Inserts.** The commit checks the version of `metadata` with which the part was written. If it is refused, the replica applies the log to the head. What has happened since decides, **not the difference between the first and the last schema**: `DROP COLUMN c` and `ADD COLUMN c` leave the same schema, but the mutation of the first one has a higher metadata version than the part. Readers and merges apply every such mutation to a part while they read it (`getOnFlyMutationCommandsForPart`), so the values of the insert would disappear, and after a `RENAME` there and back they would be read from the wrong column. **So one number decides, the metadata version of the last `ALTER` with a mutation.** It is in Keeper, in the content of `mutations` (`altered`), and the multi of such an `ALTER` sets it together with `next`. A replica reads it when it joins and knows it from the log afterwards. An `ALTER` without a mutation does not count, whatever it changes, because no part is rewritten or converted for it. Every older part stays as it is too. This includes the change of a type that old parts are only converted for while they are read (`MutationStageDecision::lazy_settings`): that goes by the type in the part and not by a version.

- *The version of the part is not below this number, and every TTL, also of a column, is the same in both schemas*: the part is as good as every older part. It may lack a new column or index, like the others. A constraint that was added is not checked for it, and where the insert did not name a column, it has the old default. `MergeTree` does the same for an insert that is running. It is committed as it is, under a new fence. The multi checks the **new** version, and the record keeps the version **with which the part was written**. So `ADD COLUMN` does not fail the inserts that are running.
- *Everything else*, for example after a column was dropped or renamed, or with another TTL: the attempt is discarded, and the insert throws `METADATA_MISMATCH`, which can be repeated. A mutation does not reach such a part, because its block number is above the one of the mutation. A dropped column would come back with old values as soon as somebody adds one with this name, and rows would be deleted by the old TTL.

**Parts that were not written in this table at this version** (`ATTACH`, `REPLACE`, `MOVE`). Readers convert a part by the version in its record, so this has to be a version of **this** table, and nothing may be missing in the part that the version claims. The number of another table means nothing here. With a too high one, a later `RENAME` would not be applied to the part, queries would show defaults, and the next merge would write them down for good.

- *A copy from another table* gets the metadata version of the destination at which the two schemas were compared. The commit checks `metadata` at this version, as for an insert. **Its level is kept only if both tables merge in the same way** (`getLevelForAdoptedPart`), otherwise it is 0. `FINAL` takes a single part with a level above 0 as merged already, and would return the duplicates of a part from a `MergeTree` table in a `ReplacingMergeTree` table (found by judge-fable-2).
- **The schema of the source, its `altered` and its parts are taken from one position of its log**, and no part may have a version above that schema. Otherwise a part that was inserted after an `ADD COLUMN x` in the source would be copied with a file that the destination does not know, and its old values would appear when somebody adds a column `x` there. A query may ignore what it does not know, a copy may not. If the source moves on before the parts are taken, the statement compares again.
- *Whatever the source*, each part has to be complete there: its version is not below the `altered` of the table it comes from. A part that still waits for the mutation of an `ALTER` is not copied, and the statement names the mutation. The same holds for a clone within the table. A `MergeTree` or `ReplicatedMergeTree` source has no `altered`. There, no conversion may be left for the part (`getAlterConversionsForPart` is empty).
- *A detached part* has the same question as a running insert, and the same answer: it is attached as it is only if its version is not below `altered`. Otherwise the mutation that it has missed may be forgotten already, and the statement is refused with the name of the `ALTER`. The way to its rows is a table with the old schema. This does not concern a partition that is detached after the mutation is done.
- *A part from a backup* is treated like a copy from another table, also if it comes from the same one. `BACKUP` takes only complete parts, so no version has to be stored ("`BACKUP`, `RESTORE`, `FREEZE`" below).

**The metadata version of the result of a part mutation** depends on what was done:

- *A rewrite* gets the version with which it was written. It has read its source with every conversion up to that version, like a merge.
- *A clone, and a job that only calculates the TTL again,* get exactly the higher one of the version of the source and of the last `ALTER` whose mutation the part has behind it. **Never more, above all not the version at which the job began:** a job can end before a later mutation, for example a `RENAME`. With its version, readers would skip the conversion for that one, queries would show defaults, and the next merge would write them down for good.

The lower side matters as well. `MutateTask` keeps the version of the source in two cases that belong to an `ALTER`: a change of a type to `Nullable`, or a `Variant` that gets more types, if it needs no rewrite, after which the part is cloned, and a TTL that is only calculated again. With that version, the part would stay below `altered` for good, and could never be copied or attached again, although the mutation is behind it. (A `DROP COLUMN` is no such case: it counts as touching every part, also one without the column.) **Is the higher version safe?** For the TTL yes, nothing is converted at reading for it. After the change of a type the files keep the old type, and as long as `MergeTree` knows the mutation, it applies a command at reading that makes it ignore skip indexes of this column (`AlterConversions`). When the mutation is done and forgotten, it reads such a part by its own type and without this command. The higher version only brings that state forward. This is an argument from the code and not a test, so M9 needs one: a skip index over a column that became `Nullable` without a rewrite, and one over a `Variant` that got more types, read after the mutation has passed the part. If it fails, such a part is rewritten and not cloned. Mutations reach a part in the order of their numbers, so every earlier `ALTER` is behind it too. So "below `altered`" means for every live part that a mutation has not reached it yet, and a detached part carries the answer with it.

**The record decides about the version**, not the file `metadata_version.txt` in the part, which neither a copy nor such a mutation rewrites.

**Merges and mutations that are running** are committed with the version of their beginning, without a check, except after a TTL (section 9). The mutation of the `ALTER` reaches their result, because it covers only blocks below it.

**After Keeper has lost an `ALTER`,** a process that has applied it notices, since the entry is missing (section 8). After a restart nobody does: the join takes the older schema and the file is overwritten. That is the same limit as for lost inserts. The runbook says to compare the definitions on the servers with Keeper before they are started again.

**Queries** take the schema first and the parts later, as in `ReplicatedMergeTree`. A part can be newer than the schema of the query, and columns that the query does not know are not read. A query directly after an `ALTER` on another server may not know a new column. `alter_sync = 2` is for that.

### `Replicated` databases

ClickHouse recognises the engine there by its prefix `Shared` or by `supportsReplication`, so most of it works as for `ReplicatedMergeTree`: the path and the replica name come from `default_replica_path` and `default_replica_name`, all replicas give the table the same UUID, and a statement that changes data runs on one replica of a shard. These are the rules for the rest.

**One Keeper cluster.** The next rule puts nodes of the database and of the table into one multi. So `CREATE` refuses a table whose path names another Keeper cluster (`zookeeper_name`) than its database, with `BAD_ARGUMENTS`. An existing one is loaded, but every statement that needs the rule is refused.

**A statement commits together with the entry of the database.** The database gives its operations to the statement (`ZooKeeperMetadataTransaction`): the entry is committed and finished, and this replica has executed it (`executed`). **They belong into the multi that makes the statement effective**, after our own operations. Otherwise a server that dies between the two leaves an entry that looks as if nobody had executed it. Another replica executes it again, and `UPDATE ... SET v = v + 1` adds 2. They are taken out of the transaction (`moveOpsTo`) and sent in the session of our commit (section 6), not with the client of the database. **Together they also stop a second execution** after an unknown outcome: both multis create `executed`, so only one of them can be committed, whichever arrives first.

- This holds for every statement that finds such a transaction in its context: `ALTER` of the schema and `TRUNCATE` always, and with several shards also mutations, lightweight `UPDATE` and `DELETE` and `MOVE PARTITION` (`shouldReplicateQuery`). An `ALTER` that only attaches, drops, replaces or freezes partitions never goes through the database.
- **A statement should be one commit.** `TRUNCATE` may need several and takes the operations into the last one: removing the parts again does no harm. Where a repetition would do harm, there is only one commit:
  - *A lightweight `UPDATE`* commits all its patch parts with one `update` entry ("Lightweight updates and deletes" below). One commit for each part would not do, not even with one partition, because a large `UPDATE` writes several parts for a partition. If a server died between them, the repetition would add twice to the rows of the first one (found by judge-fable-2 and judge-fable-3).
  - *Several commands for partitions in one `ALTER`* (`MOVE PARTITION ... , ATTACH PARTITION ... FROM ...`) are refused if there is a transaction, before the first one is executed. Commands of several kinds, like `UPDATE ..., ADD COLUMN ...`, are refused in every `Replicated` database already (`validateReplicatedDatabaseSegments`). A change of the schema with its own mutation is one commit.
- A statement that finds nothing to do commits nothing. Then the database commits its operations itself (`DDLWorker::tryExecuteQuery`).
- **The operations can be sent again** after a definite refusal, for example `ZBADVERSION`, because the client copies every request of a multi (`ZooKeeperMultiRequest`). So an `UPDATE` can repeat its commit as in any other database. `ReplicatedMergeTree` gives them away and has to throw. After an unknown outcome they are sent again only when the commit is resolved as not executed (section 6).
- If one of these operations is refused, for example because the entry was cancelled in the meantime, nothing was executed. The attempt is discarded, and the exception names the node of the database.

**`ALTER` of the schema.** The database has a copy of the definition in Keeper, `metadata/<table>`, for its new replicas. The multi of the `ALTER` sets it too, calculated from the definition of this server and the new schema (`applyMetadataChangesToCreateQuery`). Settings and comments stay local, but the database executes a statement for them on every replica (`taskShouldBeExecutedOnLeader`), and it changes the copy itself (`commitAlterTable`).

- **The task that writes the definition** also has to correct the checksum of all definitions of this server (`digest`). Otherwise the database takes the replica for a lost one at the next start. So the task calls `IDatabase::alterTable` with a transaction of its own that is not the one of an initial query, on the Keeper client of the database. It does so only while `canExecuteReplicatedMetadataAlter` is true, and does not hold the `DDLGuard` while it waits for that. **This function must not wait.** It takes `ddl_worker_mutex`, which `stopReplication` holds while it waits for the worker of the database. If the worker executes a `DROP` that waits for our task, all three would wait for each other, and the server would not stop (found by judge-fable-3). So it uses `try_lock` and answers false if it does not get the mutex. The queue of `ReplicatedMergeTree`, which asks the same function, tries again too.
- If the reply is lost, the file and the checksum can differ. The task repeats both. If the server stops before, the database recovers the replica at the next start, which does not touch our tables (below).

**A `CREATE` that the database repeats** (`LoadingStrictnessLevel::SECONDARY_CREATE`), from its log or while it recovers a replica, can be older than the schema of the table: a slow replica executes the `CREATE` when others have already executed an `ALTER` after it. So for this mode the join takes the schema as for `ATTACH`: what no `ALTER` can change has to be equal, the rest comes from Keeper. The file and the checksum are then older than the schema in memory from the beginning, so the task that writes the definition runs after such a join too. Every other `CREATE` still throws if the definition differs. If the table does not exist any more, because all others have executed a later `DROP` already, it is created again, empty, and the `DROP` that follows removes it.

**Recovery of a database replica** (`recoverLostReplica`) compares our tables only by their UUID, and renames them if needed. It never closes an epoch and never removes a name. A table that the database does not have any more is moved to the database `<name>_broken_replicated_tables`. **It keeps its name in our table, and with it all data in the object storage**, until somebody drops it there. With `database_replicated_drop_broken_tables` it is dropped at once, and if it is the last replica, the data with it. That is right, since the others have dropped the table. **`storesDataOnDisk` therefore has to stay true for our engine**, also on a server without any local data. With false, the recovery would drop the table instead of moving it.

**A server that was replaced** by a new one with the same replica name finds each name with the epoch of the old server. If that one is still open, each `CREATE` observes it first (section 8), up to 40 seconds with the default session timeout. The recovery creates tables in parallel, but with hundreds of tables this still takes long. The runbook says to run `SYSTEM DROP REPLICA` for the whole server on another replica first: it observes all tables at once.

**A replica that never comes back** keeps the data of every table that is dropped later, because it is still a replica of it. So the runbook says to use `SYSTEM DROP DATABASE REPLICA` first.

**`SYSTEM DROP DATABASE REPLICA ... WITH TABLES`** goes through the local tables if the database exists on this server. They are the ones of its own shard, since the path contains `{shard}`. For a replica of another shard it would remove nothing and still succeed, and the data of those tables would be kept for good (found by judge-fable-2). For a database that exists only in Keeper it creates all `ReplicatedMergeTree` tables in a temporary database, removes the replica from them, and drops them again (`restoreDatabaseFromKeeperPath`). **This must never happen with our tables.** Creating one would join it, and if the dead replica was the only other one, the `DROP` that follows would come from the last replica and delete the data in the object storage. With `ReplicatedMergeTree` that data was on the dead server.

- So the statement always, also for a local database, takes the path of each of our tables from its definition in the metadata of the database in Keeper (`extractZnodeInfoFromReplicatedTableDef`), without creating it, and removes the names of the replica there like `SYSTEM DROP REPLICA` from a process that has not joined. The entry in the log has the removed name as its `replica`. `{shard}` is the one of the replica in the statement, not of this server. If another macro has a different value there, the path can be the one of another table. So a name goes only if it belongs to a table with the UUID from the definition. Another UUID can also mean that the table was dropped and created again at an explicit path while the replica was dead. Then the old name stays, and with it the data. The statement says so in the log, and `SYSTEM DROP REPLICA ... FROM ZKPATH` removes that name.
- It looks at all tables before it changes anything, and refuses if the replica of the database is active: then its server is alive, and a table that is only detached there would lose its name. The request that removes a name checks this too, because a server that had only lost its session can have come back during the wait. Only for a table in another Keeper cluster than its database, which `CREATE` refuses, the statement can do no more than look directly before.
- A table that has no replica left keeps its data. The statement names such tables in the log of the server. They are removed with `CREATE` at the same path and `DROP TABLE`. It also names the tables in which it did not find the replica, so that a wrong macro shows. The names are removed from the tables first and the replica of the database last, so the statement can be repeated.
- **The name in a table is never computed.** The config of a server can have another value for `{replica}` than the name of its replica in the database, and then the computed name can be the one of another replica of the same table. So `members/<name>` says which replica of a database it belongs to (`database replica`). Each join writes the record from what is true at that time, with the key in a `Replicated` database and without it elsewhere. The statement reads all names of the table and takes every one with this value: there can be two, if a server got another `{replica}` in its config and has created its table again. If a record cannot be read, the statement is refused before the first change, because it can be the one.
- If the config of the dead server had another value for `{shard}`, the path is a different one, and nothing is found. The statement says so in the log with the path that it has used, and goes on, because after a partial run the names are gone too. `SYSTEM DROP REPLICA ... FROM ZKPATH` removes such a name.
- A table that the others dropped while the replica was dead is not in the definitions any more, so its name and its data stay. The reconciler lists the tables whose only names belong to no living epoch.
- `SYSTEM DROP REPLICA ... FROM ZKPATH` uses the same function if the path has our marker `format`. It does not know the UUID of the table.

**Mutations with functions that are not deterministic, or with a subquery,** are refused unless `allow_nondeterministic_mutations` is set, as for `ReplicatedMergeTree`, also outside of a `Replicated` database. The reason is another one: each part is rewritten only once here, but nobody knows on which server. `DELETE WHERE id IN (SELECT id FROM local_table)` would use the local table of whichever server takes the part. `validateNonDeterministicMutationsForStorage` looks for the prefix `Replicated` today, so the check is missing.

**Tests:** the integration tests of `Replicated` databases with the engine replaced, and the stateless tests with `--replicated-database`. New ones for what is different: a server that dies between the commit and the reply of an `UPDATE` with two shards (the value changes once), the same between two patch parts of one `UPDATE`, a `CREATE` that is repeated after an `ALTER`, and `SYSTEM DROP DATABASE REPLICA ... WITH TABLES` for the only replica of a database that is not on this server (the data is still there) and for a replica of another shard (its name is gone from each table).

### Lightweight updates and deletes

Same protocol and paths as `ReplicatedMergeTree` (`lightweight_updates/lock`, `lightweight_updates/in_progress`). Patch parts are ordinary parts in their own partitions. Their commit also checks that the block number of the update is still fenced.

- **All patch parts of one `UPDATE` are committed together**, when the last one is written, with one `update` entry. So an `UPDATE` becomes visible at once and as a whole, which it does not in `ReplicatedMergeTree`. The multi has the checks and the `set` of `block_numbers/<partition>` once for each original partition. There can be several patch parts for a partition, since the sink gets blocks of `min_insert_block_size_rows`. The limit is 1,000 patch parts. Each of their records is in the multi twice, in `parts` and in the entry, so this is one request of 1 to 2 MB (*estimate*). The records together are also limited to 4 MB. Whether it holds up other clients has to be measured before M11, as for the removes of `DROP PARTITION` (section 18). Above it the statement throws before anything is committed, and names `ALTER TABLE ... UPDATE` as the way out.
- A patch part has no tokens. So its removal needs no `void` range, and a partition `patch-<...>` never has one.
- `DROP PARTITION` and the destination of `REPLACE` remove the patch parts of the partition in the same commit.
- **Patch parts never move.** A patch refers to rows by the names and block numbers of their parts, and its version decides which mutations come after it. Under another block number it would be skipped or applied to the wrong rows. So `DETACH PART` and `ATTACH` of a patch part are refused, and no `detach`, `attach`, `replace` or `move in` entry adds one.
- `DETACH`, `MOVE` and copying from a partition are refused while a patch concerns one of the parts and is not applied yet, as in the existing engines (`assertNoPatchesForParts`). Otherwise the update would be lost.
- **An update can still commit after that look**, and would be missing in the detached or moved copy although it was acknowledged. So the commit of a patch part also sets `block_numbers/<partition>` of the **original** partition at the version it has read, with the same content. `DETACH` and `MOVE` read this version first, **then apply the log to the head**, then look for patches, all in one session. Their commit sets the same node for the void range at that version. Without applying the log, the version could be new and the part set old, and an acknowledged patch would be missed. If an update comes in between, they get `ZBADVERSION` and start again with the version. If the update gets `ZBADVERSION`, it only reads the node again and repeats its commit with the content found there. It does not have to run again: an update that commits after a `DETACH` counts as executed after it, and its patch concerns no row any more. This costs one more operation in the multi of an update and no new node. Copying from a partition does not need it, since the source and its patches stay.
- **`BACKUP` is refused in the same case**, for the parts of its snapshot, and names the partition. The existing engines do not do that: they save only the ordinary parts, both statements succeed, and the restored table has the values from before the update. `ALTER TABLE ... APPLY PATCHES` before the backup is the way out. The user documentation has to name the price: a table that is updated all the time has no backup until the patches have caught up. `RESTORE` refuses patch parts before it writes anything.
- Patch parts that no part needs any more are removed by a `drop` entry without a `void` range.

### `BACKUP`, `RESTORE`, `FREEZE`

**A backup contains nothing of our formats**, only the files of the parts, as with `MergeTree`: `data.packed`, or each file of a part with full storage, small files included. So it can be restored into a table of another engine, and the backup of another engine into ours.

**`BACKUP`.** With `ON CLUSTER`, every replica of the table takes part. `ReplicatedMergeTree` collects the parts of all replicas and leaves out what another part covers. **We do not:** if one replica has applied a `REPLACE PARTITION` and another one has not, neither the old nor the new parts cover the others, and the backup would contain both. So the list comes from one replica and one position of its log.

1. Each replica applies its log to the head after `sync`. So its state contains everything that was acknowledged before the `BACKUP` began.
2. It takes its records of that position and keeps them, without opening a part, and reports them in `in_use` as soon as they are removed. It registers in the coordination of the backup (`IBackupCoordination`) with its position, its name, the version of the schema at this position (`metadata`), and the path of its data in the backup. This is a new kind of entry, like the one with which `EmbeddedRocksDB` elects who writes the data (`addRocksDBTable`).
3. In its post task, when all have registered, the replica with the highest position, and of those the one with the greatest name, writes the data. All others release their parts. Only this one opens the parts.

Copies inside one object storage service need no data to go through the server. So one replica is enough for the first version. Sharing the list between the replicas is possible later, since each of them can read every part. **This holds only with `allow_checksums_from_remote_paths`** (the default): `data.packed` is not in `checksums.txt`, so with 0 the replica reads every archive as a whole to calculate its checksum.

**It takes only parts that are complete**, as when they are copied to another table ("Parts that were not written in this table"):

- A part that still waits for the mutation of an `ALTER`, or to which a patch still has to be applied (see above), makes the `BACKUP` fail, with the name of the `ALTER` or of the partition. In the backup nothing could complete it: `RESTORE` ignores the mutations that the other engines store there. After a `RENAME COLUMN` the values of the column would be lost. The same holds for a part that stays below `altered` after a `KILL MUTATION` ("Mutations and `ALTER`"): then there is nothing to wait for, and the `BACKUP` fails at once.
- **A mutation that changes rows** (`UPDATE`, `DELETE`, lightweight `DELETE`, and `MATERIALIZE COLUMN`, which also replaces stored values) **and has not reached a part of the backup yet makes the `BACKUP` fail too**, with its name. With `mutations_sync = 0` the client was told that it is accepted. The source table loses the rows by itself, but the restored one would have them for good, since no mutation is restored (found by judge-fable-2). The way out is to wait, or `KILL MUTATION`. A mutation that only builds something (`MATERIALIZE INDEX`, `PROJECTION`, `STATISTICS`, `TTL`) does not matter.
- **The price has to be in the user documentation:** a table has no new backup while such a mutation runs, which can take hours on a large table. And one such table makes a `BACKUP DATABASE` or `BACKUP ALL` fail as a whole. So before it fails, the `BACKUP` waits for the mutation or the patch, up to a limit that is a new setting of the table (10 minutes by default). It reads its position again after the wait.
- **The definition has to fit the parts.** The collector reads it before it asks for the data, and an `ALTER` can come in between. So each replica compares the definition that the collector has stored for it (a new function of `BackupEntriesCollector`) with the schema of its position, like `CREATE`. If they differ, it throws `INCONSISTENT_METADATA_FOR_BACKUP`, and the user can repeat the statement. The collector itself repeats only the part before. The definition it compares comes from the memory: the engine puts its schema into the query in `applyMetadataChangesToCreateQueryForBackup`, as `ReplicatedMergeTree` does. So a file that is not written yet is no reason to fail. A `Replicated` database does not call this function, it has the definition in its own nodes, and the `ALTER` sets them in its multi.
- **The definitions of all replicas have to be the same.** With `ON CLUSTER` each host stores its own, and `RESTORE` takes the first one that it finds, not the one of the replica that has written the data. Without this rule, replica A could register before an `ALTER` and replica B after it. Each definition would fit its own position, and a `RESTORE` would combine the old schema with the new parts (found by impl-a). So the post task of every replica throws `INCONSISTENT_METADATA_FOR_BACKUP` unless all registered versions are equal, and every path in `getReplicatedDataPaths` has a registration. The latter finds a host on which the table does not exist yet: it stores a definition, but nobody there can compare it.

**A long backup delays cleaning**, but only of the parts that it contains. The log entries that removed them stay as long, at most one for each part of the backup. If the replica loses its epoch meanwhile, its parts can be deleted. Then a copy finds no object and the `BACKUP` fails. It never succeeds without a file.

**`RESTORE`** creates the table like any `CREATE`. One replica restores the data (`acquireInsertingDataIntoReplicatedTable`), the others get it from the log.

- Before it asks whether the table is empty, the replica applies the log to the head.
- **Each part is an attempt of the kind `c`**, and the temporary directory of the part is the one of the attempt. Otherwise the overlay disk gives out no key. This needs a virtual function of `MergeTreeData` that returns the directory and an owner for it, since `RestoredPartsHolder` makes a `TemporaryFileOnDisk` today. Our owner discards the attempt if the statement fails. The attempt stays open until the part is loaded, because `loadPartRestoredFromBackup` still writes a file into the directory (`invalidated_system_columns.txt`).
- Large files are copied inside the object storage where the service is the same. The files that belong into the manifest are read and written by the server, because a copied object would be one more `GET` whenever the part is opened. A part from another engine keeps its form, so a small one can have an object for each file until it is merged.
- The hash of the metadata (section 4) is calculated from what was read from the backup. Damage that the backup had already is found only where `MergeTree` finds it.
- **The schema of the backup is compared with the one of the table** at one position, as for a copy from another table, and the parts get this metadata version. With `allow_different_table_def` the schemas may differ, but every column of the backup has to exist in the table. Otherwise the statement is refused with the name of the column, since nobody can tell whether it was dropped or renamed. The partition key and the sorting key may not differ, because the parts are named and sorted by them. A column with another type is refused too, because its values would be converted by every query, which can throw each time. So what may differ are additional columns, defaults, indexes, TTL, settings and the engine. No numbers of versions are needed for that, because every part of our backup is complete for its definition.
- **A backup of another engine can contain parts that are not complete.** Its `mutations` directory shows that. If one of these mutations drops, renames or changes a column, the statement is refused. Patch parts are refused too. Both are checked before anything is written.
- **Its definition need not fit its parts either.** The other engines read the definition first and collect the parts later, without a comparison. After a `RENAME COLUMN a TO b` in between, the backup has a definition with `a`, parts with `b`, and no unfinished mutation. The restored table would show defaults for `a`, and the next merge would write them down for good (found by judge-fable-3). So `RESTORE` compares `columns.txt` of every part with the schema of the table, and a column that the table does not have, or has with another type, refuses the statement, with the name of the part and the column. With another type, every query would convert the values with `_CAST`, which can cut them without an error. It reads these files anyway.
- When all parts are uploaded, they are attached in the order of their first block, one commit for each, with new block numbers, without tokens, and without a mutation in the name. The level is kept only if the table merges like the one in the backup (`reset_level` in `restorePartsFromBackup`), otherwise it is 0. If this fails in the middle, some parts are there and others are not, as in the other engines. The exception says how many. The way out is `TRUNCATE` and a new `RESTORE`.
- `restore_broken_parts_as_detached` is refused in the first version.

**The definition in a backup must not lead back to the living table.** `adjustCreateQueryForBackup` turns the UUID in the path back into `{uuid}` and removes the default arguments, but only for engines whose name begins with `Replicated`. It has to do the same for `Shared`. Otherwise a `RESTORE TABLE t AS t2` in the same cluster would contain the path of `t` and **join** it. A path that was written by hand stays as it is. So `RESTORE` refuses a table that it has just created itself if there is data at its path already, also with `allow_non_empty_tables`: that setting is only for a table that this server had before. Else a server that is no replica yet would join the living table and attach all rows a second time.

**The same or another cluster makes no difference.** `RESTORE` needs nothing of the source: no Keeper, no bucket, no incarnation. The new table has its own incarnation, epochs, block numbers and object keys, and the number of shards of its own settings. The disk or policy in the definition has to exist there, as for every engine. The object storage copies the data itself if it can read the backup and write the disk with the same credentials, otherwise it goes through the server.

**Never by reference.** The setting `experimental_lightweight_snapshot` stores only the keys of the living objects. Nothing would protect them here, so `BACKUP` and `RESTORE` refuse it for our tables before they write anything. A part that uses objects of other uids (a clone) is copied by the keys in its record or manifest, whoever owns them. Its log entry in `in_use` keeps the references, and so the objects.

**A backup never stops inserts.** Each part of the backup that is merged meanwhile holds back a log entry, and the position node lists all of them. So the small parts are copied first, because they are merged first, and each part is released as soon as it is copied. If the backup still holds back more than 10,000 entries, it fails and says so. That is far below the limit at which inserts are delayed.

**What is not in a backup:** detached parts, tokens, void ranges, mutations, and everything under `recovery/`. A part gets no `ttl hash` in `RESTORE`, so `MATERIALIZE TTL` is needed before large parts are dropped by their TTL.

**With recovery.** A backup and the recovery are two different nets. The restored table has recovery on or off by its own setting, and `RESTORE` waits for the recovery position once, at its end. If the path belongs to a table that can be recovered, `CREATE` refuses it (`RECOVERY.md`), and so does `RESTORE`. The message names both ways: recover that table, or restore under another path. In an incarnation that was replaced (`T/replaced`) a `BACKUP` works, since it only reads. This is a good way to save rows that only the old side has.

**A part of another engine can contain data that was calculated from a column that is gone**, for example a skip index or a projection after `DROP COLUMN a` and `ADD COLUMN a`. Nothing in the part shows that, and queries would give wrong results. So `RESTORE` leaves skip indexes, projections and statistics out if the definition in the backup does not have our engine. Indexes and statistics are built again by merges, or at once by `MATERIALIZE INDEX` and `MATERIALIZE STATISTICS`. **Projections are not built by merges by default** (`materialize_projections_on_merge` is 0), and parts with different sets of projections are never merged with each other (`DistributedMergePredicate`). So the copied parts would stay apart from the new ones for ever, and a `SharedReplacingMergeTree` would not replace rows between them. After a conversion of a table with projections, `MATERIALIZE PROJECTION` is needed, or `materialize_projections_on_merge = 1` and `OPTIMIZE ... PARTITION ... FINAL` before new rows are inserted. The user documentation says so (found by impl-c). For full storage this means not to copy these files and to write `checksums.txt` without them. A packed part has them inside its archive, and nearly every one has statistics by default. So the server reads it file by file and writes a new archive without them. Packed parts are small by definition. `ATTACH PARTITION FROM` and `REPLACE` from a table of another engine follow the same rule (found by impl-c).

**The range of `_block_number` is stored too** if `part_minmax_index_columns` is `with_block_number_offset`. A part that gets a new block number (`ATTACH`, `REPLACE`, `MOVE`, `RESTORE`) must not keep the old range of `_block_number` and `_block_offset`, neither in its record nor in its files or in memory. Otherwise a query with a condition on them, and an `UPDATE`, would pass over the part (found by impl-c).

**A `RESTORE` that is killed** leaves the objects of every part that it has uploaded and not attached. If these are more than `shared_merge_tree_max_orphaned_parts_in_sweep`, the sweep deletes none of them and names that setting (section 10). The documentation of `RESTORE` says so.

**`FREEZE`** is rejected at first. Later it creates `refs` whose referrer is the frozen copy. These references must not carry the incarnation of the table, or `DROP TABLE` would release them and delete the frozen copy.

**Tests:** `BACKUP ON CLUSTER` while one replica has not applied a `REPLACE PARTITION` (the rows are there once), an `ALTER` between the definition and the data, an `ALTER` between the registrations of two replicas, a `RENAME COLUMN` whose mutation is stopped, a merge and a cleaner during a slow backup, a `RESTORE` that is killed (the audit finds no object without an owner after the sweep), and a backup of each engine restored into the other one. `RESTORE TABLE t AS t2` beside the living `t`, on a server that has `t` and on one that has not, with the default path and with one written by hand. A `RESTORE` into a cluster with another Keeper and another bucket, after the first ones were wiped. A lightweight `UPDATE` that is not applied (the `BACKUP` waits and then fails). A part of `MergeTree` with a skip index over a column that was dropped and added again (the restored table gives the right rows). A backup during many merges, whose held entries go down as it copies.

### `DROP TABLE`

`DROP TABLE` on a replica first waits until no local query uses the table and no attempt is open. Then it leaves the table. The last replica leaves **and drops the table in the same multi**. There is never a table that a second step would still have to drop, so nothing can be repeated late against replicas that joined meanwhile.

1. **Read** `members` with its children and `cversion`, and `members/<replica>`. Decide whose name it is, see below.
2. **Other replicas exist.** One multi: check `table-<incarnation>`, compare the `cversion` of `members` with `CheckStat`, close the own epoch (remove `active`, `alive`, `position` and `epochs/<e>`, create `closed_epochs/<e>`, append a `close epoch` entry), and remove `members/<replica>`.
3. **No other replica exists.** If `epochs` has a child that belongs to no name, a drop can never succeed, and trying again would not help. Names and epochs are created and removed together, so this is damage: if the multi fails with `ZNOTEMPTY`, and one multi-read then shows the same marker, the same `cversion` of `members` and such an epoch, throw and name it. Otherwise: one multi: the same without the comparison, and in addition everything from step 1 of "the table itself is dropped" below. It removes the nodes `members` and `epochs`, which Keeper refuses if a join has added a child.
4. If the multi fails because something changed, start again at 1. Each multi is built only from what step 1 has read: `active` is removed only if it was there, since it is missing after a lost session until the replica has reconnected. Otherwise the same multi would fail again and again.

If two replicas leave at the same time, one of them changes `cversion`, the other fails, reads again and finds that it is the last one. A join of an existing name changes it too (section 5), so a replica that leaves meanwhile only reads again and repeats. The node `members` exists as long as the incarnation, so its `cversion` never starts again.

**Whose name is it?** `members/<replica>` always names the **last** epoch of this name, open or closed, with its server and the UUID of the table there. Closing an epoch does not change it, only a join does.

- **It names the own epoch.** Go on. If the epoch is closed already, for example by a cleaner, the multi leaves out closing it, and compares `czxid` and `version` of `members/<replica>` with `CheckStat` instead.
- **It names another epoch, or does not exist.** Somebody else has joined under this name since, or the name was removed, or this replica has left before a crash. Only the local table is dropped, and nothing in Keeper is touched. The one exception is a found epoch, see below: a table that was loaded after a restart does not know its own epoch. A name that is missing gives no right to drop the table.

**A copy of this server has the same server and table UUIDs**, and may be using the table right now. Leaving in its place could drop the table under it. So the UUIDs alone never decide. A loaded table remembers two things (section 8, "A closed epoch"): its **own** epochs, which it has tried to create, and the one it has **found** under the name at its first look, with its own UUIDs.

- **The name has an own epoch.** Leave. This epoch is the author of its `close epoch` entry, and the multi also removes its `active`.
- **It still has the found epoch.** Then nobody has joined since the first look, this process included, because a name never goes back to an earlier epoch. This is the ordinary case after a restart in the middle of a `DROP TABLE`, also if a join has failed since. The epoch can be the own one from before the restart, or the one of a copy. Leave only if nobody is alive under it (section 8, "Is anybody alive under an epoch?"), with a fresh epoch as the author. If somebody is alive, only the local table is dropped. The multi never removes an `active`, with one exception: the data directory proves that the earlier process has ended.
- **It has any other epoch.** Somebody else has joined. Only the local table is dropped. The one exception is an epoch with the own data directory (section 8): it comes from a late join of the earlier process and is treated like the found one.

The multi is bound to the epoch on which the decision was made. If the name has another one by then, decide again.

The UUID of the table is part of the identity because a new table can use the same path and name on the same server while the old one still waits to be dropped. Every table has a UUID, because databases without UUIDs are refused (section 13). A UUID of zeros proves nothing and never counts as equal.

**Who writes the entry then?** Such a process has no open epoch, but the `close epoch` entry needs an author. It takes a **fresh epoch that never joins**, with the fence id `<fresh>-f0`, and creates `closed_epochs/<fresh>` **in the same multi**. The checks against repetition are those of a join (section 8), and in addition `CheckNotExists` for `epochs/<fresh>`, before anything is removed. A join does not need the last one, since it creates that node itself. Without it, a repeated random value that equals an **open** epoch would mark that epoch as closed, and a sweep could delete the blobs of its running uploads. At most one such multi succeeds, because it removes `epochs/<e>` and `members/<replica>` with their `czxid`. After a lost reply the process reads both again, and takes another fresh epoch if it has to send again. If the earlier epoch is closed already, there is no entry and no author.

**The rule for every log entry:** its author is an epoch that is open or proven closed, so nothing looks like lost writes of Keeper. The multi that appends the entry does one of three things:

- It checks the own open epoch by `czxid`, like every commit. A process that has joined always does this, also for `SYSTEM DROP REPLICA`, so it cannot write after its epoch was closed.
- It opens the author's epoch itself. This is a join that closes the earlier epoch of its name: the author is the **new** epoch, whose `epochs/<e>` the same multi creates.
- It creates `closed_epochs/<author>` for a fresh epoch that never joins, with `CheckNotExists` for `epochs/<author>` and the other checks against repetition. In the multi of `CREATE` they hold by themselves, because the tree is new. This is for a process without an open epoch: `CREATE` with entry 0, the end of a drop after a restart, and `SYSTEM DROP REPLICA` from a table that is not joined. The epoch with which `CREATE` joins afterwards is another one, because an epoch that is proven closed can never join.

**`SYSTEM DROP REPLICA`** for a replica that is gone removes its name with step 2, also if it is the only one. It refuses if anybody is alive under its epoch (section 8): at once if `active` exists, and otherwise after an observation, since the owner can be connected without `active` and only give signs. After a clean shutdown or `DETACH` the epoch is proven closed, and there is nothing to wait for. After a crash the statement takes up to one and a third session timeouts, **also for many tables**: `SYSTEM DROP REPLICA ... FROM DATABASE` and the form for the whole server look at all tables first, wait once, that is for the longest of their observations, and then remove the names, each with its own check in the multi. A `DROP TABLE` that has to observe a found epoch does not wait on the thread that drops tables either. `DatabaseCatalog` drops up to 16 at a time and begins the next ones only when the slowest is finished, so one such table would hold back those of all engines. The drop throws instead, with the time that is left, and is repeated by the catalog. This is no error, so it must not fill the error log every few seconds. The catalog logs every exception of a drop with its stack and waits for a fixed time, for all engines, so it needs a small change: an exception that names the time that is left is logged as information, and the table comes back after that time. The observation belongs to the table object and goes on meanwhile. Only the query that asked for `SYNC` waits. The word of the operator does not replace this: they cannot see such an owner either, and it would lose its unresolved inserts and the protection of the parts that its queries read. To remove a replica that is alive, drop the table there or stop the server. The statement never drops the table. A table without replicas can still be joined, and is dropped by joining it and then dropping it. Losing or removing compute nodes, even all of them, never drops a table.

**An epoch is open or proven closed.** Leaving, `SYSTEM DROP REPLICA` and joining read `epochs/<e>` of the name together with `closed_epochs/<e>` and the list in `closed_epochs`, in one multi-read. If the epoch is in neither, Keeper has lost writes, because every multi that removes the first creates the second. Then the statement throws and changes nothing.

**Closing the epoch of somebody else** (`SYSTEM DROP REPLICA`, a join that takes over a name, a cleaner) never removes `active`. If the owner has reconnected in the meantime, `epochs/<e>` has the child `active` again, and Keeper refuses to remove it. So a replica that is alive always wins. A sign of life counts like a reconnect, because the multi also checks the versions from the beginning of the observation (section 8, for the cleaner section 10). Only a replica that closes its own epoch removes its own `active`.

**The table itself is dropped:**

1. **The multi of the last replica** also removes the nodes `members` and `epochs`, replaces `table-<incarnation>` with `dropping-<incarnation>`, and moves `<root>/tables/<incarnation>` to `<root>/dropped_tables/<incarnation>`. From here on no replica can join, since a join creates nodes under both. No epoch is open, not even one of an earlier process that lost its connection, and no other table can clone a part.
2. **Release references to other tables.** For each record in `parts`, `detached`, `retired` and the log: one multi removes `refs/<d>/<uid>` for its `deps` together with the record. Many records share a multi. This is safe at once, because no epoch is open that could read them.
3. **Remove the rest of `T`.** Ephemeral nodes that are left, such as fences and the lease `T/cleaner` (section 10), go like all others. No new one appears, because each is created together with a check of the marker or of an open epoch. The last multi removes `dropping-<incarnation>` and `T`. `DROP TABLE ... SYNC` returns after this step. If the process stops before that, whoever comes next goes on: a repeated `DROP TABLE`, a cleaner, or `CREATE` at the same path, which finishes steps 2 and 3 itself instead of only waiting. This is safe for several processes at once, and it deletes no blob.

   **The parent with the UUID.** The default path is `/clickhouse/tables/{uuid}/{shard}`, so a dropped table would leave the node with its UUID. When `T` is gone, `DROP TABLE` also removes the ancestors of `T` from the component with `{uuid}` on, as `ReplicatedMergeTree` does (`TableZnodeInfo::dropAncestorZnodesIfNeeded`). Keeper removes only a node without children, so a table of another shard keeps it. A `CREATE` at the same time checks its ancestors in its multi, is refused and reads again. A repeated drop tries the ancestors again. If somebody else removes the end of the tree, a cleaner or a `CREATE` at the same path, the empty node stays, which does no harm.

   **Whoever goes on first proves what it found.** In one session, after `sync`, one multi-read returns `dropping-<incarnation>` with its `czxid`, `T/format`, `<root>/id` and `<root>/dropped_tables/<incarnation>`. Incarnation, `T`, `root`, `root id` and `shards` have to agree wherever they occur (section 20), and `root` has to be the configured one. If something is missing or different, throw and remove nothing.

   **Rules for removing the tree**, for the first process and for everybody who goes on:

   - `dropping-<incarnation>` and `format` stay until the last multi. So whoever goes on can see the version and the features first. It throws if it does not know one of them.
   - The **names** of the children of each parent are listed once and completely, as a join does. That is about 10 MB for 100,000 parts and needs no further feature flag of Keeper: a list with `max_results` has no position to go on from. **Reading the records and removing the nodes** happens in batches of limited size. Every multi, the last one included, checks `dropping-<incarnation>` with the `czxid` from that proof. There is no recursive removal.
   - One list is enough, because nothing is added any more: **every multi that creates a node under `T` checks `epochs/<e>` or `table-<incarnation>`**. Nodes can only disappear, by another process that does the same work, or because the session of an old fence ends. If a batch fails with `ZNONODE`, it is read again and sent without the missing nodes. If the check of `dropping-<incarnation>` fails, somebody else has finished, and the path may already belong to others. The process then stops removing, forgets its list, and looks at the path again from the start.
   - `CREATE` stops at the time limit of its query with an exception that names the incarnation. The next one goes on from there.
   - **Only records in `parts`, `detached`, `retired` and the log are read before they are removed**, because only they can hold references, which go in the same multi. All other nodes are removed without reading them, so a damaged token or position does not matter. Until M8, a record with `dep` cannot exist, so finding one throws, and nothing of it is removed.
   - **A damaged record does not stop the drop.** If one of these four kinds is not valid (`CORRUPTED_DATA`), it is removed like the others, its references stay, and the log of the server gets an error with its path, its size, the reason and its first 1 KB, escaped. Not more, since an entry can have several 100 KB. Nothing can be deleted by mistake that way: a reference that stays only keeps blobs. Step 4 releases the ones inside the dropped table. One to another table (a later feature) stays until the audit names it as a reference without a referrer. If the drop stopped instead, the table could never be removed, and all its data would stay.
   - **A record of an unknown version (`UNKNOWN_FORMAT_VERSION`) stops the drop**, because a newer server has written it and knows more about it. A newer server can go on. The same holds for a proof that fails. The table stays as `dropping-<incarnation>`.
   - **`SYNC` ends with such an error.** The catalog of the server repeats a failed drop every few seconds, and a statement that waits for it would hang for ever. So the statement gets the exception if it is not one that passes by itself (Keeper, network, an observation that is still running). The catalog learns this from the engine: whether an exception passes by itself, and when it is worth trying again. That is the same small change that an observation needs ("`SYSTEM DROP REPLICA`" above), and it applies only to engines that answer the question. The catalog goes on trying until the cleaner looks after dropped tables (C7). From then on, the local drop ends when the replica has left the table.
   - The last multi removes `format`, `dropping-<incarnation>` and `T`. Keeper refuses it if anything else is left.
4. **Delete blobs in the background**, from `<root>/dropped_tables/<incarnation>` alone: `LIST` the prefix of the incarnation and delete each uid without children in `<root>/refs/<uid>`. A reference names the incarnation of its referrer (section 20). If that is literally the one of this dropped table, it does not count and is released here, never by a guess from the epoch in the uid. One that cannot be read is never released. This happens once `T/dropping-<incarnation>` is gone: no record of that table exists any more. Uids that another table still uses stay until their last reference is gone. The node is removed when no blob is left, the quiet period of section 10 has passed, and `T/dropping-<incarnation>` is gone, because step 3 needs it as proof.

Every multi in steps 2 and 3 checks `dropping-<incarnation>`, with its `czxid`, so a delayed one cannot touch a new table at the same path, or nodes of others. After a crash, any server that uses the same `<root>` continues from `<root>/dropped_tables`.

**For the reconciler:** `<root>/tables` and `<root>/dropped_tables` together list every incarnation that may own objects. An object whose key contains any other incarnation is an orphan, unless that incarnation still has a `table` object. Then Keeper may have been lost, and the audit reports the incarnation as **waiting**, never as something to delete. One case is harmless: its `root id` equals the one in `<root>/id`, and there is no other object under the incarnation. This is an **unfinished `CREATE`**, see section 8, and only a note. With any other object it is waiting. `<root>/refs` lists all sharing.

## 8. Discovery and consistency

### Applying the log

A replica reads entries after its position in batches with multi-read until `ZNONODE`, and applies them **in order**. Each multi-read also reads its own `epochs/<e>`. Then it calls `exists` with a watch on the next entry. Keeper sets the watch and answers in one step. If the entry exists by now, the replica goes on reading at once instead of waiting, so no commit can be missed between the read and the watch.

**The task that applies the log waits for nobody but Keeper, and no other task of the background schedule pool waits for it**, because it needs a thread of the same pool. So the selection of merges applies the log in its own thread. If another thread has been doing that for more than 5 s, the selection gives up and is scheduled again. A query always waits for the task: its memory limit or its end must not stop it in the middle of an entry. The directories of old parts are deleted by a task of its own. The position is written after that, or after 10 s, and then it names the parts that are left as used.

**Applying an entry needs nothing but the entry.** The position never waits for object storage. An entry contains the records of the added parts and, up to a size limit, also their small metadata files (`small files`, by default up to 16 KiB for each part and 256 KiB for the whole entry, counted before they are escaped, which can double them in the worst case; what exceeds this is left out). **While the log has more than 10,000 entries, nobody writes small files into it.** They save a request for replicas that are close to the head, but they stay in Keeper as long as the slowest replica holds back the log. **The price:** while one replica is more than 10,000 entries behind, every other replica needs one `GET` for each new part, and sees it some 26 ms later. For a replica that has died, this ends with its epoch, 600 s after its last contact. For one that is only slow it can last for hours, until it catches up or is 100,000 entries behind. So it has to be visible: a profile event counts the entries without small files for this reason, and the introspection of M14 names the replica with the lowest position. Without this rule, one replica that lags could make Keeper hold more than 1 GB for one table with many columns. The limit needs no additional setting and no exact number: a replica reads `numChildren` of `log` in the multi-read that brings it new entries and its own epoch, so without a request of its own. Before M7 nothing trims the log, so a table gets no small files any more after its first 10,000 entries. Whoever measures before M7 sees one `GET` for each new part then. With them the part is **opened** at once. Otherwise it is added as **unopened**, and a background pool opens it with one `GET`, as often as necessary. An unopened part is in the part set like any other:

- A query first prunes by the records (partition, min/max). If it needs an unopened part, it waits until its time limit and then throws an exception that names the part and the error. It never skips the part.
- `DROP`, `DETACH` and `REPLACE` need only the record. So an unreadable part can be removed.
- Merges and mutations do not select it. `system.virtual_parts` shows it with the last error (section 14).

So one unreadable part costs the queries that need it, and nothing else.

- **At the head** is only a replica that saw `ZNONODE` for the next entry **and** its own open epoch in the same multi-read. A replica without an open epoch may be missing entries that were trimmed, so its `ZNONODE` means nothing. If the same read shows a later entry behind a missing one, the log is damaged: throw, and never take the hole for the head.
- **Read-your-writes on one node.** Every acknowledged commit and every duplicate insert raises the acknowledged minimum before the client gets the answer. A query takes that number when it starts, and waits until the position has reached it, or throws at its time limit. The log is always applied without a gap. Applying the own entry first would show states that never existed: another replica drops a row, this one inserts it again, and a query would see both.
- **Snapshots.** What a query reads has to equal the state at one position, apart from merges that are applied late (section 11). `MergeTreeData` takes the schema, the parts and the mutations one after the other, and a replica that catches up can apply many entries in between. So the order is fixed: the schema, then the wait for the position, then the mutations (one pointer to an object that never changes), then the parts.
  - *A mutation that is done and forgotten after that* is still known to the query. With the parts before the mutations, it could take a part from before and miss its `RENAME`. The time for which a done mutation is kept (5 minutes) is for clients that wait for it, and is no protection here, because a replica that lags applies both entries at once.
  - *A mutation that is added after that* belongs to an `ALTER` that is newer than the schema of the query, which ignores it, or nobody had acknowledged it on this server when the query began.
  - *A part can be newer than the schema of the query.* After a `RENAME COLUMN a TO b` it has no `a`, and the query would read defaults. So the query throws, and can be repeated, if one of its parts has a higher metadata version than its schema, and `altered`, read after the parts, is above this schema too.
  - Patch parts come from the same list as the parts, and not from a second look.
- **Other replicas** are eventually consistent. The delay is one watch notification and one Keeper read, and one `GET` if the small files are not in the entry.
- **`select_sequential_consistency = 1`** and **`SYSTEM SYNC REPLICA`**: `sync`, read the log until the replica is at the head as defined above, then take the snapshot. The result contains every commit acknowledged before the statement started. The existing `shared_merge_tree_sequential_consistency_*` settings bound the retries.

### Finding a table at a path

`CREATE` and `ATTACH` read, in one session, `sync` and then the children of `T`:

| `T` | `CREATE` | `ATTACH` |
|---|---|---|
| does not exist | the path is free. The multi **creates** `T` and fails if somebody else was faster | the table is **missing**, see below |
| exists without any children | Somebody may have created it as an ancestor or by hand. If it is persistent and its data is empty, the path is free, and the multi requires that `T` is still the same node (`CheckStat` on `czxid`, `version` and `cversion`). Otherwise it belongs to something else: throw, because `DROP TABLE` would remove it one day | the table is **missing**, see below |
| exactly one `table-<incarnation>` | a table. Read marker, `format`, registry entry and `metadata` in one multi-read, compare the identity records (section 20), then join | the same |
| exactly one `dropping-<incarnation>` | finish the drop (section 7), then look again | readonly, changes nothing |
| `recovering-<...>` or `abandoning-<...>` | reserved for recovery. A server that does not support recovery throws and changes nothing | readonly, changes nothing |
| anything else, also several markers | not a table of this engine, or damaged: throw. The message names the children. Only for those that were verified as persistent, without data **and without children of their own**, it adds that they can be left over from the path of a dropped table, and that they can be removed one by one, not recursively, after making sure that nobody uses them. It never suggests this for a node with children, since a whole table can lie below | readonly, changes nothing |

**`ATTACH` never creates a table in Keeper.** If it finds the table, it joins, which writes to Keeper like every join and may close the previous epoch of the same replica. **In every other case it writes and removes nothing there.** It also does not fail because of what it finds, since one damaged table must not stop a server from starting. The table is then loaded readonly and reports the reason. "Missing" may mean that Keeper has lost its data. To create an empty table instead would hide that. From there, only `DROP TABLE`, which then drops just the local table, and `SYSTEM RESTORE REPLICA` (M15) go on. If the table was loaded at `dropping-<incarnation>`, `DROP TABLE` also finishes the drop in Keeper (section 7), like `CREATE`. After a restart in the middle of a drop, nobody else may ever come.

**`ATTACH` joins only under its own name.** `members/<replica>` has to exist with the own server and table UUID. If the name is missing or belongs to somebody else, the replica was removed by `SYSTEM DROP REPLICA`, or the table was dropped and another one was created at the same path. The table is then loaded readonly with this reason, as it stays readonly while a process runs (see "A closed epoch"). To join by itself would undo a decision of the operator, or show the rows of another table under the old name. The way back is `DROP TABLE`, which drops only the local table, and `CREATE`. No data has to be copied. **Not in a `Replicated` database:** there `DROP TABLE` goes to all servers, and the last one deletes the data. The way back is `DROP DATABASE` on this server, which is not replicated, and `CREATE DATABASE`. It drops the other tables of the database here too, so it is right only if another server has a replica of the same shard. If there is none, `CREATE TABLE` at the same path with another name, in a database of another engine, gives access to the rows. The reason that the table shows says which of the two ways is the right one.

**`CREATE` has a fence, like every other attempt** (section 6). Several servers often run it at the same time, for example with `ON CLUSTER`, and all but one lose. And a multi whose reply was lost can arrive much later, even after another `CREATE` has succeeded and its table was dropped again. Without a fence it would then occupy the free path with an empty table.

1. Create the ephemeral **sequential** node `<root>/creating/create-<number>`. This is the fence. Keeper never gives out a number twice, because the parent is never deleted (section 5).
2. **The incarnation** is `sipHash128` of the `root id`, this number and a fresh random UUID, written as 32 hex digits. So two attempts never have the same one, also if their random generators repeat, as in cloned virtual machines that run the same `ON CLUSTER` statement. The random part covers a Keeper that went back in time and gives out a number again.
3. Write the object `recovery/<incarnation>/table`. Its key belongs to this attempt alone. A `PUT` or `DELETE` that arrives late can therefore hit nobody else.
4. Send the multi that creates the table. It also **removes the fence**. An incarnation goes into at most one such multi, and is never sent again.

- *It succeeded:* go on with the join.
- *The server refused it:* the table of this incarnation will never exist. Delete the object, remove the fence, and look at the path again with a new incarnation.
- *The reply was lost:* never send it again, but resolve it, in a new session. Remove the fence.
  - That succeeds: a multi that is still on its way can never be committed any more. The registries do not have to be read. This says nothing about the past: after a restored snapshot, the fence can be back although the multi was committed once.
  - The fence is gone: `sync`, and read `<root>/tables/<incarnation>` and `<root>/dropped_tables/<incarnation>` in one multi-read. If one of them exists, the table was created: look at the path, with the proof of identity as always. If there is none, no registration was found, and a multi that is still on its way can never be committed either, because its fence is gone. The table may still have existed: during a long pause another replica can have joined it, dropped it, and cleaned it up completely.

  Without a table, start the whole search of the path again, the one in the recovery index included, and take a new incarnation. **The object stays in all these cases.**

**The object is deleted only after a definite refusal, or if the multi was never sent**, for example because the path was taken after the last look. The code sets a mark directly before it sends the multi, and an exception before that mark counts as never sent. Then no proofs of section 10 are needed, like for the blobs of a discarded attempt: nobody else has this incarnation, nothing else can exist under it, and it is never used again. After a lost reply, Keeper alone is not enough to prove that the table never existed. The multi may have been committed, another replica may have joined and turned recovery on, and then Keeper came back with an older snapshot. The object is what a recovery needs to find this table. What stays behind is one small object, which an audit reports as "unfinished `CREATE`" (section 7) if nothing else exists under the incarnation. A crash can leave the same. Nothing removes these objects, so such notes do not go away. The documentation of the audit has to say so.

If the reply to step 1 is lost, nothing was written yet: the process starts again, and the unknown node disappears with its session. The reservation of a recovery uses the same kind of fence, but is resolved in its own way (`RECOVERY.md`).

**`CREATE` confirms its join before the local definition is written**, as `ReplicatedMergeTree` does in its constructor. In the other order, a process that dies in between would leave a table that no restart can repair, because `ATTACH` would not find its name. If the process dies after the join, the name stays in Keeper with the server and the table UUID. A repeated `CREATE` with the same UUID, as in a `Replicated` database, takes it at once. Any other takes it like "anyone else" below, after an observation. The server alone is not enough as proof, and neither is a missing `active`: it only says that nobody is connected.

**Paths must not overlap.** All of these are refused with `BAD_ARGUMENTS` at `CREATE`:

- `T` is `<root>`, inside it, or an ancestor of it.
- `T` is inside another table, **ours or one of `ReplicatedMergeTree`**, or inside a `Replicated` database. Whoever drops it removes everything below. So the multi that creates the table contains, for **every ancestor** `A`:

  - If `A` exists: it was read, its data is empty, and `CheckStat` on `czxid` and `version` proves that this is still so. The root of a `Replicated` database contains `DatabaseReplicated` until it is removed. **The names of children alone are not enough**: such a database removes `replicas` first, and everything else in a second step.
  - If `A` exists: `CheckNotExists` for `A/format` (ours), `A/replicas` and `A/dropped` (`ReplicatedMergeTree`, which replaces the first with the second in one multi), and `A/max_log_ptr` (a `Replicated` database of a very old version, whose root is empty). The last one only helps to detect such a database. It is no proof, because a removal by the client deletes the children one after the other. Such trees need separate paths.
  - If `A` does not exist: the multi creates it, and fails if somebody else was faster.

  Checking or creating ancestors beforehand would leave time for others. The exception names the node and what was found there. The opposite case, a table that would contain an existing one, is found by the table above, since `T` has children but no marker, and by comparing `cversion` if both are created at the same time. `ReplicatedMergeTree` and `Replicated` databases fail in this case too, because they have to create `A` themselves.

  **What this cannot do:** other engines keep trees in Keeper too, such as queue tables, and not all of them can be recognized. A path below the path of another object is a mistake that is not always detected. The user documentation has to say so. The usual paths, `/clickhouse/tables/{uuid}/{shard}` (built in) and `/clickhouse/tables/{database}/{table}` (the shipped `config.xml`), put tables next to each other and are not affected. With the second one, a table or database that is itself called `replicas` or `dropped` needs an explicit path.
- A component of `T` is called `format`, or begins with `table-`, `dropping-`, `recovering-` or `abandoning-`. Its parent would look like a table. Safety does not depend on this rule, because other programs do not know it (see "Marker and own epoch" in section 5).
- A component of `T` is called `replicas` or `dropped`. **Safety does depend on this.** For `T` = `/a/replicas/r`, the statement `SYSTEM DROP REPLICA 'r' FROM ZKPATH '/a'` would remove the whole table.

**The same rules hold for `<root>`**, in the multi that creates it, and for the reservation of a recovery. **A replica must not be called `replicas` or `dropped` either**, since its name becomes a node under `T/members`. All other names of nodes are made by the engine and cannot be one of the two.

**`T/format` shows that a path is occupied.** The first multi that takes a path creates it, and only the last one that frees the path removes it, for a recovery too. So there is no moment in which a nested `CREATE` could slip in.

`<root>` is in the same Keeper as `T`, also for auxiliary Keepers (`name:/path`). Each Keeper has its own `<root>` with its own `root id`.

### Joining

All in one session. If the session changes, start again.

1. **One multi:** check `table-<incarnation>` and the version of `format`, raise the version of `epochs`, create `epochs/<e>` with `active`, `alive` and a conservative `position`, and create `members/<replica>` or set it to the new epoch. If the name has an open epoch, the same multi closes that one. Who may take a name that exists:

   - The same table on the same server (server and table UUID are equal, and the UUID is not zeros), after a restart or `ATTACH`, if nobody is alive under the epoch in the name, see below. Otherwise the table stays readonly, says which host has the name, and tries again.
   - Anyone else, only by `CREATE`, for example a new server with an empty disk that replaces one that is gone:
     - `active` exists: fail at once with `REPLICA_ALREADY_EXISTS`. Usually this is a second table with the same path and name. The message names the server and says that `CREATE` can be repeated one session timeout after it is gone.
     - No `active`, and the epoch is open: observe it as described below, so that an owner can reconnect. Then read the name again. If it still names the same epoch, take it, also if a cleaner has proven that epoch closed meanwhile. If it names another epoch, open or closed, somebody else has taken the name during the wait: fail like above, as if `active` had appeared. If the name is gone, for example after `SYSTEM DROP REPLICA`, it is unused, and the join creates it. If the epoch is still open, the multi of the join checks the versions from the beginning of the observation. So a short reconnect that no read has seen counts as well.
     - The epoch is proven closed: take the name at once. A name is left with a closed epoch only after a cleaner has seen no `active` for the whole cutoff. Waiting again would prove nothing new.

   Whoever takes a name whose epoch is **closed** compares `czxid` and `version` of `members/<replica>` with `CheckStat` in the same multi. If the epoch is open, removing it already has this effect. So if two servers take the same name at the same time, exactly one succeeds.

   **The new epoch** is made for each join as `sipHash128` of the incarnation, the id of the Keeper session that sends the join, and a fresh random UUID, written as 32 hex digits like any other. **The session id makes sure that two processes never try the same epoch**, also if their random generators repeat, as in cloned virtual machines: Keeper gives out each id once, and the client never resumes a session. This matters because a process treats every epoch that it has tried to create as its own, and after a lost reply it cannot tell its own success from that of a copy. The random part covers two attempts in one session, and a Keeper that went back in time and gives out session ids again. The incarnation is part of it because `<root>/refs` is global and has no incarnation in its paths. So two tables get different epochs also if the random part repeats, as far as identifiers of 128 bits can be relied on at all. Within one table the following checks find a repetition. The multi also contains `CheckNotExists` for `closed_epochs/<e>`, the list that was read must not contain it, and the version of `closed_epochs` must be the one that was read. The last check is needed because the cleaner may move a node into the list in between, and then neither of the other two would see it. This is meant for a Keeper that went back in time. In that case the replica takes another UUID.

   So a join either comes before a `DROP TABLE` or a new format, and is seen by it, or fails.
2. Read `parts`, `detached`, `log`, `mutations`, `metadata`, `columns` and `epochs/<e>` in one multi-read. Keeper executes the reads of a multi-read under one lock, so they show one state.
3. Read the records in batches and add the parts as unopened. Opening them runs in parallel, so a part that cannot be read does not stop the join.
4. Apply the log to the head.
5. Every part that was listed but gone in step 3 has to be explained by an applied entry. Then write the position once, also if nothing waits for cleaning. So `applied: -1` exists only during a join, and a new replica of an idle table does not hold back anything.
6. Serve queries if that write has succeeded. It checks that the epoch is still open. In this order a replica that answers queries never has `applied: -1`, which would count as too far behind when somebody wants to close its epoch (section 10).

The newest log entry is never trimmed, so step 2 always sees the head.

### Is anybody alive under an epoch?

A name can be taken, and a table dropped, only if nobody uses the epoch in the name. A copy of this server has the same UUIDs, so they prove nothing. The rule is the same for a join after a restart or `ATTACH`, for a `CREATE` that takes a name, for `DROP TABLE` with a found epoch, and for `SYSTEM DROP REPLICA` (section 7), where the second proof never applies. **Each of three things proves that nobody is alive:**

1. **The epoch is proven closed.** A clean shutdown or `DETACH` closes the own epoch, so the next start has nothing to wait for, also on another machine. This happens after the attempts are resolved or discarded, as far as that succeeds in time. One that is still unresolved ends as unknown: the client gets `UNKNOWN_STATUS_OF_INSERT`, and the blobs stay for the sweep. That is safe, because nothing can be committed under a closed epoch. **No local query may use the table any more**, as for `DROP TABLE`: the `in_use` of an open epoch is what keeps the parts of a running query from being cleaned. `DETACH` does not wait for queries, so if one still runs, only `active` is removed, and the epoch stays open until somebody else closes it: a cleaner after its cutoff, or a join that takes the name and `SYSTEM DROP REPLICA` after one observation, because a detached table gives no signs of life. That is meant: whoever detaches a table and then gives its name away does not wait for its last queries. Such a query can fail with a 404 from M7 on, and never returns wrong rows (section 10). The table cannot be attached again in the same process while such a query runs: `DatabaseAtomic::assertDetachedTableNotInUse` refuses that, and every database that can hold a table of this engine is based on it. So no join of the own process closes the epoch under a query. It is one multi: the own epoch by `czxid`, the removal of `active` if a read in this session has just shown it, of `alive`, `position` and `epochs/<e>`, the proof, and a `close epoch` entry with the own epoch as author. The name stays. It is only a help, so it never holds up the shutdown: if it does not succeed within a few seconds, or while the common pause of section 5 lasts, only `active` is removed. A `DROP TABLE` does not close first, because leaving does it.
2. **The earlier process ran in the same data directory, and has ended.** This counts only if server and table UUID are the own ones too. With another table UUID, the epoch can belong to a second table of this same server that uses the same path and name and is alive. The record of each epoch has the key `data directory`: `sipHash128` of the boot id of the machine (`/proc/sys/kernel/random/boot_id`) and of the device and inode of the data directory of the server. A server holds an exclusive lock in this directory as long as it runs (`StatusFile`). So if the value equals the own one, the process that wrote it does not exist any more, or it is this one, and then the table was detached before and nobody uses it any more (`DatabaseAtomic::assertDetachedTableNotInUse`). Commits that it still has on their way are refused, because the multi closes their epoch. This is the ordinary restart, also after `kill -9` or the OOM killer, and it costs no wait. Its `active` can still exist, and the multi removes it. A copy on another machine or in another directory has another value. If the boot id cannot be read, the key is left out, and a missing key proves nothing. A value of only zeros is invalid, because the same constant on two servers would be a wrong proof. The proof holds for every epoch that the name has, not only for the one of the first look: a join of the killed process can still arrive after it, and a living copy cannot have written the own value. **It needs a boot id that belongs to one running kernel.** A machine that was cloned together with its memory keeps the boot id, so it is not supported there, also if the server is started anew in the clone.
3. **Observation**, within one live session of this server, in two steps:
   - If `active` exists, wait up to one session timeout until it disappears. If it stays, somebody is alive. A `CREATE` with other UUIDs and `SYSTEM DROP REPLICA` do not wait here and fail at once.
   - **Then** read the `cversion` of `epochs/<e>` and the version of `epochs/<e>/alive` in one multi-read, and wait for one full session timeout **and one period of the sign of life** (a third of the owner's session timeout, see below), also if `active` was missing from the beginning. If `active` appears or one of the two versions changes, somebody is alive. The multi that follows checks both.

   The order matters, because the removal of `active` raises the `cversion` too. If the own session changes, start again. **The session timeout is the longer one of the own and that of the owner**, which the record of the epoch names (`session timeout`), since two servers can be configured differently. **Both are the values that Keeper has granted to the sessions, not the configured ones:** Keeper raises or lowers what a client asks for to its own limits, and `active` lives as long as the granted time. `zkutil::ZooKeeper::getSessionTimeoutMS` returns the configured one. A later session of the same epoch can be granted another time, because each Keeper node has its own limits. The record keeps the first one, and that is safe: the period of the sign and the wait both come from the record, and an `active` that lives longer only makes the observation refuse. An owner **without** `active` in such a session is observed for the recorded time only. That is safe too: it cannot commit, and a query that loses its objects says why (section 10). **The period on top** gives an owner without `active` the same time as one with it. An owner can be connected while no sign is due yet, and lose Keeper just before the next one is. That contact leaves no trace, so without the period it would count as gone after two thirds of its timeout. With it, the last contact is at least one whole timeout ago: a contact that was a period or more after the last sign, or after the loss of `active`, would have sent a sign.

**The sign of life.** A table can be connected and have no `active`. After a new session it has none for a moment, and while Keeper is short of memory it can stay like that for as long as the shortage lasts, with pauses of up to a minute between two attempts (section 5). Another server may be able to write at the same time, since each node of Keeper decides about the shortage by its own memory. So a table without `active` shows that it is alive by a multi that checks its own `epochs/<e>` by `czxid` and sets `epochs/<e>/alive` to empty data again. Keeper accepts it also when it is short of memory, because neither operation counts there, so it does not wait for the common pause. A table that only gives signs writes nothing else: its position comes after `active` was created again (section 10).

- **This needs a Keeper of version 26.8 or newer.** Older ones count the whole request of a `set` within a multi (`checkIfRequestIncreaseMem`, compared on the release branches on 2026-12-26). There is no feature flag for it, so the engine learns it only from a sign that is refused, and during an upgrade the nodes of one cluster can differ. **A refused sign counts like every other refused request:** the common pause begins, and the signs of all tables of this server wait for it and go one after the other, until one is accepted again. An accepted sign does not end the pause, because it says nothing about requests that grow. The signs wait only after one was refused, and the log and `system.replicas` name the reason. Otherwise each table would end the session of the whole server every few seconds. With such a Keeper, an owner that is refused for longer than an observation counts as gone. The user documentation names the version from which the protection is complete.
- **The period belongs to the table, not to the session.** A sign is due when a third of the session timeout in the record has passed since `active` was lost, or since the last sign that Keeper has accepted, whatever the sessions did in between. A sign that is due is the first request of the table in a new session, before anything that Keeper could refuse. On a server that also has `ReplicatedMergeTree` tables, their refused requests can end every session after less than a second, and a period that began anew each time would never end. The other way round, a sign at the beginning of every session would be too much for a server with many tables.
- Only what Keeper has accepted counts. A connection alone shows nobody that the table is alive.
- The node belongs to one epoch, so signs of other replicas do not disturb an observer.

**What this costs.** The ordinary restart on the same machine costs no wait. After a crash of the machine, or when a volume has moved to another machine without a clean shutdown, neither the data directory nor a closed epoch proves anything. Then the tables of this server can answer queries only after the observation, up to two and a third session timeouts. `ReplicatedMergeTree` can answer from its local parts in that time.

**What this does not cover:** a server that cannot reach Keeper for longer than one session timeout counts as gone, as everywhere in this document.

### Losing the session

The replica becomes readonly, but still answers ordinary queries from its last position, as `ReplicatedMergeTree` does. After reconnecting it takes `epochs/<e>/active` over: it calls `sync` and reads `epochs/<e>` with its `cversion` and `active`. Then one multi checks the own epoch by its `czxid` **and this `cversion`**, removes the old `active` if it is still there, and creates the new one. The `cversion` is needed because such a multi of an earlier session can arrive late. Without it, the late one would replace the `active` of the current session by one that belongs to a dying session. The old node belongs to the earlier session of the same process and can outlive it for a while. Nobody else has this epoch, so replacing it is safe. **Only a success counts.** If the multi is refused, read again and repeat it. There is one such loop for each table, and it belongs to one session: as soon as the table has a newer session, the loop of the older one ends. Otherwise it could read the new `cversion` and take `active` back for a session that is about to end. Until then the replica stays readonly, because an old `active` would soon disappear and the replica would look dead. **This is the first thing it does in the new session.** A server has one session for all its tables, so the rule is one for each table. Code takes the session only from the place that has done this write (`SharedMergeTreeSession`), never from the server. A session reads its own writes, so from then on its Keeper node has caught up with everything this replica has seen before. The check for a Keeper that went back, the assignment of merges and the resolution of attempts rely on that. A part of the code that cannot rely on this write calls `sync` first, which gives a fresh view, but no ownership.

**A closed epoch.** A replica watches its own `epochs/<e>`. When the node is gone, or when it applies a `close epoch` entry for itself, it stops answering queries at once and discards its state. What follows depends on `members/<replica>`:

- It still names the own epoch: a cleaner closed it. The replica joins again.
- It names another epoch, or does not exist: the name was taken or removed. The replica stays readonly, reports which server has the name, and does **not** join by itself. Otherwise two servers with one name would close each other forever.

**Before it knows.** Between the closing of its epoch and the moment in which the replica learns of it, an ordinary query can still be answered from the last position. That is allowed, as for any replica that lags behind: the result is a state that the table once had, it contains all inserts that this replica has acknowledged, and it is complete or an exception, because a blob that was deleted meanwhile gives a 404 and never a wrong row (section 10). Three rules limit it:

- **A fenced read never succeeds in this time.** `select_sequential_consistency = 1` and `SYSTEM SYNC REPLICA` read the own epoch in the same multi-read as the head of the log. So they contain every acknowledged insert, or they throw.
- **An insert never succeeds either**, since its commit checks the epoch.
- **It ends at the first hint.** With a session, that is the watch on `epochs/<e>`, or any request of this table that finds the epoch missing, whichever comes first, so usually milliseconds. Whoever sees it makes the table unreadable at once, and no later query gets an answer. Without a session the replica cannot learn of it. It goes on answering, as `ReplicatedMergeTree` does without Keeper, and `system.replicas` shows since when. Who needs a limit for this uses `max_replica_delay_for_distributed_queries` or fenced reads.

**The UUIDs are not enough for this decision.** A copied server has the same server and table UUIDs as the original. So a loaded table remembers each epoch that it tries to create, **before** it sends the join, since the reply can be lost, and takes the name back only from one of these. At its first look after a start or an `ATTACH` it knows none, and goes by the UUIDs. It remembers the epoch that it has **found** there, and can join from this one too, as long as the name still has it and nobody is alive under it. But a found epoch is never an own one, which matters for `DROP TABLE` (section 7).

**What this means for a copied server.** A copy that is started next to the original stays readonly, and `DROP TABLE` on it removes only the local table. The original does not notice anything. But the copy keeps trying, because a server whose volume has moved to another machine must be able to take over. So if the original is away for longer than the observation, or was down when the copy started, the copy gets the name like any successor. **From then on it is the owner, and `DROP TABLE` there drops the table with its data.** The user documentation has to say how a copy is removed: stop it, never drop its tables, and then start the original again or attach its tables again.

**A copy of the memory of a running server is not supported**, such as a snapshot of a virtual machine that goes on next to the original. Both would have the same open epoch and the same counters, and would write different data to the same keys before Keeper could refuse either of them. The user documentation has to say so. The same holds for a server that is started anew in such a clone, because the boot id is a part of the memory. A copy of the disks alone, in a machine that has booted by itself, is the case above.

**Keeper went back in time.** Only the replica writes its own position node, and every write raises a number in it. On each new session the replica compares the node with the last write that was confirmed, and the log with what it knows: the highest entry it applied and the highest one it acknowledged, which can be larger, since an insert does not wait until its entry is applied. For both it remembers the number **and the `id`**. The newest entry must not have a smaller number, and the entry with that number must still have that `id`. **The order matters:** first the replica takes the two entries from its memory, then it calls `sync`, then it reads them. Without the `sync`, an insert that was confirmed late in the old session would look like a loss on a Keeper node that lags. If this entry is there, both are answered, so the log is listed only if it is missing, and last, because an entry that was trimmed in between has a later one. A list has up to 100,000 names, and after a restart of a Keeper node it would be sent for all tables at once. The number alone is not enough: other replicas may have committed new entries under the lost numbers. While the own epoch is open, these entries cannot have been trimmed unless the position node says so. If anything differs, Keeper has lost writes. An entry that was trimmed because all positions had passed it is no difference: the confirmed position of this replica covers it. The replica then becomes readonly, reports it, and neither writes nor cleans until an operator decides. This includes the end of the process: a shutdown or `DETACH` closes the epoch only if this comparison has succeeded in the same session. The session of the join counts too, because the join has read the state itself. After a finding, or if the comparison was interrupted, it removes only `active`. A closed epoch makes its uids final, and a sweep of another replica, which may have noticed nothing, could then delete the blobs of the lost inserts. **This only gains time.** The blobs are safe as long as the process runs and keeps `active`. After its end, a cleaner closes the epoch after the cutoff, 600 s by default, and the next start of this server closes it at once, because the new process knows nothing of the loss. From then on only the age of 3 days protects them (section 10). So the message and the runbook say: switch cleaning off first, then stop servers. `DROP TABLE` closes the epoch also after a finding: whoever drops the table on this server has decided to give up what this replica knows. The message names it next to `DETACH` and `ATTACH`. A cleaner needs a successful check in its session before it deletes anything.

**The same check belongs to every attempt to join, in the session of that attempt**, as long as the process has had an epoch before. Once is not enough: Keeper can go back between the look that found the epoch closed and the join that is confirmed. It comes before anything else is concluded from the name, so also if the process cannot join because its name is missing or belongs to somebody else: then the loss is the reason to report, not the missing name. Otherwise a Keeper that comes back from before this epoch would look like an epoch that somebody has closed: the replica would join again, nobody would report the lost inserts, and each query would wait for an acknowledged entry that the log does not have. In one session, after `sync`, and only if the marker is still the same node (`czxid`), Keeper has lost writes if one of these holds:

- **The last epoch whose join was confirmed is neither open nor proven closed**, in `closed_epochs/<e>` or the list (section 7). A proof is kept as long as the table, so this is certain. An epoch that was only tried proves nothing, since it may never have existed.
- An epoch that this process has seen proven closed is open again.
- The newest entry has a smaller number than the highest one that was applied or acknowledged.
- The entry with that number has another `id`.

An entry that is **missing while newer ones exist** is no finding here, other than with an open epoch: after the close nothing held it, and it may have been trimmed. So one case is not noticed: Keeper goes back to a moment within the life of the epoch, somebody closes the epoch then, and the lost numbers are used again and trimmed before this replica returns. The rule "open again" has a gap of its own: if somebody closes that epoch a second time before this replica looks, only the proof is seen. If Keeper has lost something that this replica has applied or acknowledged as well, the comparison of the entries still shows it, except in the case above. If not, nothing that it knows is missing, and it joins as after any close.

After a finding the replica does not join, so it writes nothing and closes nothing. It answers no queries, because its epoch does not protect its parts any more, and it looks again from time to time, in case Keeper gets its data back. The message names the first entry that is missing and says that acknowledged inserts are lost, that their objects still exist, and that a recovery (`RECOVERY.md`) has to come **before** anything else. `DETACH` and `ATTACH` accept the loss, since the new process does not know what was there.

This works while at least one process remembers. If all servers were restarted too, only epochs that Keeper does not know give a hint (section 10). So the runbook says: after restoring a snapshot of Keeper, start with cleaning switched off, run the reconciler, and only then switch it on. It also says that nobody repairs the log by hand: Keeper raises the counter of the parent with every create, so an entry that is removed and created again leaves a hole behind it, and the table reports a damaged log.

### Who waits for whom

**No task on a shared pool waits without a time limit for another task of the same pool.** Otherwise the pool can stand still for ever, and with it the background work of all engines, for example after a restart with many tables (found by verify and impl-b, 2026-12-27). One type of task alone cannot do that in a pool of normal size: `background_schedule_pool_max_parallel_tasks_per_type_ratio` gives each type at most 80 % of the threads (409 of 512), so the others still apply the log. impl-b has measured this with 40 tables on 8 threads, without a standstill. **But two types that wait are enough at every size**, and a very small pool may need only one. The guard counts types and knows nothing about who waits for whom, so it does not replace the rule. **It does not protect against starving either.** The selection of merges is one type for all engines of the `MergeTree` family. verify has measured it with 1,000 tables on a pool of 16 threads, with constant inserts and without the fix (2026-12-27): 12 threads waited in the selection for up to 31 s each, only 301 tables had merged on one server after 4 minutes, and a `MergeTree` and a `ReplicatedMergeTree` table on the same server did not merge for minutes. With mutations as a second type, one server stood still.

So there are three levels, and waiting goes only downwards:

1. **The pool of our own**, with a server setting for its size: the session of a table (join, reconnect, signs of life), the updater (it applies the log), and the task that starts the opening of parts. Others wait for these. A task here waits for no task of any pool. It may wait for Keeper, for a mutex whose holder does the same, and for threads that belong to its table (the opening of parts).
2. **The common schedule pool and the pool for merges:** the selection of merges and mutations, the task that finds finished mutations, the cleaner with its sweep, the cleaner of dropped tables, the task that resolves commits, the one that writes the definition, and merges and mutations themselves. A refreshable view, a `Buffer` or a consumer that inserts or reads in the background is here too.
3. **Threads of queries.** They may wait for all of them.

| Who waits | For what | Level | Limit |
|---|---|---|---|
| selection of merges and mutations, finished mutations | the head of the log | 2 for 1 | it applies the log in its own thread, and gives up after some seconds if somebody else holds the lock |
| the task that deletes the directories of old parts | the threads that delete them | 2 for 2, other pool | none, and nobody waits for it on a thread |
| sweep of orphans | the head of the log | 2 for 1 | one minute, then the sweep begins again later |
| a merge or mutation that has lost its session | the session | 2 for 1 | as long as it ran itself, at most the cutoff, and at most half of the threads (section 9) |
| an insert or a query of a view, a `Buffer` or a consumer | session, head or an entry, opened parts | 2 for 1 | the limits of the query. A query without `max_execution_time` has none, which is allowed only because level 1 never waits upwards |
| the start of a table | the first attempt of the session | 3 for 1 | none, the attempt itself has an end |
| `ALTER` | the written definition, finished mutations | 3 for 2 | `max_execution_time`, and `lock_acquire_timeout` for earlier mutations |
| `SYSTEM SYNC REPLICA`, `OPTIMIZE`, statements on partitions | the head | 3 for 1 | `max_execution_time` |
| `DROP`, `DETACH`, shutdown | merges and the opening of parts of this table | 3 for 2 | none, both are cancelled first |

**A background task applies the log itself, a query never does.** An exception by the memory limit or `KILL QUERY` in the middle of an entry would leave the state of the table half changed.

Whoever adds a wait adds a line here. The condition for production is a server with 1,000 tables that all have work, with a restart, on a pool that has fewer threads than tables.

## 9. Merge and mutation assignment

Every replica selects work **for itself** when it has a free slot. No coordinator exists, so there is no single point of failure, and load follows free capacity.

The order of these steps matters. It is the order of `ReplicatedMergeTreeZooKeeperMergePredicate`, whose proof is in `DistributedMergePredicate`.

1. Keep the current part set as `before`. It does not have to be at the head, but it has to come from log entries that were read **in this session**. After a new session, apply the log once first, and only after `sync` or a write of its own in that session (creating `active` is one, see section 8). If the epoch goes on in the new session, the comparison of section 8 is enough instead: it looks in the new session for the entry with the number of the own position, and if the log ends below it, the session is not used: the replica stays readonly with the message about lost writes and looks again. With the order of section 8 this happens only after a real loss. So this Keeper node has every entry that is in the part set. This holds only because the part set does not change between the comparison and the first read in the new session (one lock for both), so whoever changes one of them has to look at this step. Otherwise the new session can be on a Keeper node that lags behind the part set this replica already has. Then there is nothing to apply, the list of fences is older than `before`, and an open block is missed.
2. In **one multi-read**: list `jobs/<partition>`, whose stat has the version, and `block_numbers/<partition>` with its `base`. This gives the version, the jobs and the fences, as block numbers with the base added, from one state. The content of jobs that are not known yet is read afterwards, but **before step 3**. A job never changes, and its id never recurs. If it is gone by then, it has ended: its result is in `now`, or its inputs are free for this selection. Somebody else may have taken them since, and then the version in step 5 refuses. That is only true in this order. Read after step 3, a job could end in between, and its inputs would look free although its result is not in `now` yet. The commit would still refuse, but the merge would be done for nothing.
3. Apply the log to the head. This part set is `now`.
4. Select with the existing selectors and `DistributedMergePredicate`. Only parts that are in `before` **and** in `now` are candidates. Inputs of listed jobs count as taken, through a map from each input to its `target`. The targets are **not** added to the part set: a job from step 2 can end and be overtaken by another commit before step 3, and then its target would intersect a live part. A range is refused if a fence or a part of `now` lies in a gap of it.
5. One multi: check `epochs/<e>`, `set jobs/<partition>` at the version from step 2 and `create jobs/<partition>/<fence id>`.

**Steps 1 to 3 run in one session**, on the connection that also applied the log. If it changes, start again. The proof needs that the fences are not older than `before`, and `now` not older than the fences. Two connections to different Keeper nodes do not guarantee that. Only the order counts, not the age, so no `sync` is needed.

Without step 1, two blocks could be allocated after the fences were listed, and the higher one could become a candidate in step 3 while the lower one is still open and invisible. An older `before` is never wrong, it only leaves out parts that arrived just now. They become candidates one selection later. `ReplicatedMergeTree` does the same.

Two replicas that choose overlapping inputs also conflict on the version, so only one assignment succeeds. Two things protect the data, and the reservation is neither of them: the commit removes its **exact inputs**, and the **gap check** in step 4 proves that no block can appear later inside the merged range. A gap that was free once stays free, since new blocks get higher numbers. The reservation only avoids duplicate work.

- **A crashed worker** loses its session. Its jobs disappear and other replicas take the parts.
- **A worker that only lost its session** keeps working. If it already sent its commit, it first resolves that outcome (section 6). Only when the commit is proven absent does it take a new fence with a new id, in the same way as above, if its inputs are still live and free. The uid and its blobs stay the same. A long merge survives a short Keeper outage. **In the background this waiting has a limit**, because it holds a thread of the pool that all tables of the server share, those of other engines too. A finished merge waits for a session, before its commit or to resolve it, for as long as it has run itself, but at least 10 seconds and at most `shared_merge_tree_inactive_replica_cutoff_seconds` (600 s by default). So a long wait never costs more than the work that it saves. **At most half of the threads of the pool wait at the same time**, over all tables, and every other merge gives up at once. Otherwise some long merges that end during an outage of Keeper could stop the merges of all engines on this server for ten minutes. After that, a commit with an unknown outcome goes to the background task of the table (section 6), and without one the attempt is discarded, and the merge is selected again later. It gives up at once if the reason does not end by itself, with the same distinction as for inserts (section 7), if merges are stopped, and at a shutdown. `OPTIMIZE` uses no thread of the pool, so only its query limits it.
- **Contention.** Each commit wakes the selection on every replica, and so does the timer of the background task, because some work appears without a commit: a job that goes with its crashed worker, or a merge that only time makes possible. Only one replica can win the version of `jobs/<partition>`. The others lose about two requests and no work, because a job is refused before its merge begins, and select again. **Nobody waits for others to save these requests.** An order of the replicas for each partition was built and measured (impl-b, 2026-12-26, 400 inserts into one partition): with up to 4 replicas it saved nothing outside of the noise, with 12 replicas about 20 % of the requests for merges but only 4 % of all (two rounds, and the second one saved nothing in total), since most requests read the log. For that it needed a list of the living replicas of each table and delayed merges by up to 300 ms. `shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range` therefore has no effect. The change that brings merges in the background says so in its description. If a benchmark with many replicas shows that Keeper is the limit (M12), these rules are needed: a rendezvous hash over the names whose epoch has `active`, with the incarnation, the partition and the highest block number divided by a constant, so that not one replica merges a table for ever, and a wait that starts again only after a lost assignment or a look that found nothing.
- **The number of concurrent merges is a limit of each replica**, not of the table. A replica with few free slots takes only small merges, so the large ones go to those that have time.
- `shared_merge_tree_disable_merges_and_mutations_assignment` stops background assignment. `OPTIMIZE` still works.
- **`OPTIMIZE ... FINAL` merges all live parts of a partition whose blocks are at most `M`**, the highest block of a live part when the statement begins, after `sync` and the log to its head. So every insert that was acknowledged before the statement is included, on whatever server. Newer parts are left alone. Under steady inserts there is nearly always an open block or a job among the newest parts, so "all parts of this moment" would never be free. Without inserts the result is one part for each partition, as in `MergeTree`.
  - If a part up to `M` belongs to a job, or a block up to `M` is still open, the statement waits for the next log entry, at most one second, and looks again, since the log does not say that a job was lost. It holds no job and no slot of the pool meanwhile, and only its query limits it. For parts with different mutation versions it does not wait, because a mutation can take hours: they cannot be merged together, so the statement ends with the name of the unfinished mutation, as in `ReplicatedMergeTree` (an exception with `optimize_throw_if_noop`). If the result of another merge reaches over `M`, then `M` rises to its last block.
  - **It is done without a merge of its own** if one live part is left up to `M`, a `merge` entry has added it after the statement began, its metadata version is not older than the one at the beginning, and the merge did not miss anything. A merge decides with the time of its own beginning which rows have expired, and which patches and marks of a lightweight delete it applies. For a TTL, the part itself says what the merge has left, because a merge writes the bounds of what it keeps: none of them may have been due at the first look of the statement. This also covers a merge that lost its session and got its job again after the first look. For the rest, either the job of the merge was not in the list yet at the first look, or the table has no patch parts and no unfinished mutation. Otherwise `OPTIMIZE ... FINAL` with `ON CLUSTER` would rewrite the whole partition once for each replica. This does not hold for `DEDUPLICATE` and `CLEANUP`, because the entry does not say whether they were applied.
  - `CLEANUP` may treat this merge as one of the whole partition. An older version of a removed row can come back only from an insert that ran at the same time as the statement or later, as in `MergeTree`. What counts is that the range begins with the first live part of the partition.
- **A merge that leaves no rows adds no part.** Its entry removes exactly the inputs of the job, and that is all. Otherwise each expired partition would keep an empty part, or need a second entry. The hole is like the one after `DROP PART`: all its blocks are resolved, the gap check looks only for fences and parts in it, and a later merge may span it. The cleaner works with the `remove` lines and not with ranges. **No `void` range is written**, because a repeated insert has to stay suppressed after a TTL (section 7).
  - **It has to be explained.** A merge that reads nothing because of a bug would look the same. If the inputs have rows and the result has none, only these are a reason: a TTL that deletes rows, rows that a lightweight delete or a patch part has marked (also in the table from which a part was attached), `CollapsingMergeTree` and `VersionedCollapsingMergeTree`, `SummingMergeTree` (a row whose sums are all zero is removed), and a merge of `ReplacingMergeTree` with cleanup, by the statement or by the setting for the background. Without one of them the merge throws, and nothing is committed. If nothing can reduce the rows at all (`MergeTask::RowsReduction::None`), the number of rows has to be the same before and after. The audit checks the same, as far as the log still has the schema and the entry of the mutation or patch part.
  - *All rows of all sources are expired* (`TTLDrop`): nothing is read or written in object storage. The commit also checks the version of `metadata` with which this was decided, as an insert does. No work is lost if it is refused. The condition for this path is the one of `MergeTask` (`can_short_circuit_ttl_drop`) and not the type of the merge: with a `GROUP BY`, `WHERE` or column TTL a `TTLDrop` can leave rows.
  - *The result turns out to be empty* (another TTL merge, an engine that combines rows, `CLEANUP`): the part was written, but the entry does not name it. Its attempt stays as it is until the outcome is known, as for every commit. **After "committed" it is discarded and not kept**, also if the background task of the table resolves it.
  - *A part without rows*, for example after a mutation that has deleted all of them: the background selection looks for such parts and removes each with a merge of this one input and without `add`. It needs no reason, since the input has no rows.
- **After `ALTER ... MODIFY TTL` the old TTL must not delete anything.** Two things are needed.
  - *The commit.* **Every merge that has applied a TTL, to rows or to a column, checks the version of `metadata`** with which it began, not only the one that reads nothing. If it is refused and the TTL is the same in the new version, it sends the same part again, so another kind of `ALTER` costs no work. The multi then checks the new version, and the record keeps the old one, as for an insert. Otherwise readers would skip the conversions in between for old data. If the TTL has changed, the result is discarded. A replica that applies an `alter` entry with another TTL stops such merges at their next block.
  - *The selection.* The merge decides by the maximum that is stored in the part (`part_max_ttl`), and this was calculated with the TTL of that time. So the check in the commit does not help if the decision comes after the `ALTER`: a part that an unfinished mutation with `MATERIALIZE TTL` has not reached is no input of a merge that applies a TTL, with or without reading. This holds for the TTL of a column too, which clears values by a stored bound in the same way. It can still be merged without the TTL. With `materialize_ttl_after_modify = 0` there is no such mutation, and old parts keep their old TTL, which is what this setting means. The same holds after `KILL MUTATION`: the user has stopped the change for the old parts. A mutation that hangs keeps the TTL from deleting anything in the parts it has not reached, so there is an alert for it (section 14). Comes with `ALTER` (M9).
- **The time of the last TTL merge is always stored in `ttl.txt`** of the new part, whatever `persist_ttl_merge_times` says. A merge that adds no part stores nothing, so the delay of its partition starts anew, which is harmless. In the memory of each server alone, N replicas would repeat it N times within `merge_with_ttl_timeout`. The setting is off by default only because the parts of `ReplicatedMergeTree` have to be equal byte by byte, which does not matter here. The time is the clock of the server that merged, like for the TTL itself.
- **The owner of a job can be unknown.** The job lives as long as its session, and that can be longer than its epoch. System tables then show no replica. Its inputs count as taken all the same, as long as the node exists.

### Assigning the mutation of a part

The mutation of one part uses the same steps, but the gap check says nothing here, because there is only one source. Without further checks a **lightweight update** could be lost: part 10 is there, an `UPDATE` holds block 11 and has not committed yet, and mutation 12 is committed. A job that builds version 12 now does not see patch 11. The result has a higher version than the patch, so nobody ever applies it, and the exact inputs and the version of `jobs/<partition>` do not notice anything. So let `m` be the version that the job wants to produce:

1. Every mutation that the job applies has to be known in `before`, and still be there in `now` (not killed). Then each update with a number below it was allocated before step 2, so it is still in the list of fences, or all its patch parts are in `now`, since they are committed together, or they will never exist.
2. No fence from step 2 with the operation `Update` or `Unknown` may lie between the first block of the source and `m`. Otherwise use the last mutation below that fence as `m`, or wait.
3. The job applies the patch parts of `now` that concern the source and are below `m`. They are applied before the commands of the mutations. So one job must not contain mutations on both sides of a patch: `m` ends before the first patch that lies above one of its mutations.

Checks 1 and 2 are both needed, each alone misses updates. `StorageMergeTree::selectPartsToMutate` and `ReplicatedMergeTreeQueue::havePendingPatchPartsForMutation` do the same for their engines. Before M11 there are no updates, but M9 builds the selection with these checks from the start.

## 10. Garbage collection

### Removed parts

A log entry with removed records is itself the work item. No other list can get out of step with it.

`reclaimable(uid, N)` for a part retired by entry `N`:

- every open epoch has `applied >= N` and does not list `N` in `in_use`, and
- `<root>/refs/<uid>` has no children, and
- the state of `T/recovery` is `off`, or its position is at or above `N`.

**For `retired/<uid>` only the references are left to check.** That record has no `N` and needs none. It was created in the multi that removed the drained entry `N`, and being drained is permanent: every epoch that was open then had passed `N` and did not hold the part any more, an epoch that joins later never sees the part, and the position of `T/recovery` never goes back within a generation, while a later generation begins with a base that does not contain the part. So the existence of the record proves the first and the third condition, and `<root>/refs/<uid>` is read after it.

For an entry in the log, the cleaner evaluates all three in one session, and reads positions and refs only after it saw entry `N` in that session. Under these conditions the observation proves that the uid is **unreachable**: no open epoch holds the part or can acquire it, and no new reference can appear. The reasons:

- A replica removes `N` from `in_use` only after its local part left memory through the `Deleting` state, under the parts lock. No query can take it after that.
- A replica that joins later registers before it reads `parts`, and so never sees the part.
- A new reference needs a source record, live or detached, that uses the blobs, checked in the same multi. With the owner retired and no references left, no such record exists.

**One rule for every delete**, of blobs and of references, also for sweeps and for dropped tables. All reads that justify it happen in **one session**, after `sync`. The first of them is the fact that makes the garbage permanent: the drained log entry, the final mark or closed epoch, or `<root>/dropped_tables/<incarnation>`. References are read after that. If the session changes, start again. All deletes go through one function (C11) that enforces this order.

**Fail closed.** For a table that exists, every decision to delete ends by reading `T/table-<incarnation>` in the same session. If it is missing, or any listed node is missing, nothing is deleted. An empty or reused path is never taken as proof that nobody uses a blob.

Being unreachable is permanent. So a cleaner may pause for any time between the check and the delete. The lease on cleaning avoids duplicate work and has no role in safety.

**A log entry never changes.** It is deleted as a whole or not at all, because others replay it. An entry `N` is **drained** when every open epoch has `applied >= N` (which includes the floors of unresolved attempts), none lists it in `in_use`, and `T/recovery` is `off` or at or above `N`. Only a drained entry is processed:

1. Read `T/cleaning` with its version. Divide the removed uids of the entry into those without references and those with references. A uid that is in `T/cleaning` already belongs to the first group: that was decided before, and it is final.
2. **One multi:** check that the log entry still exists, and add the uids without references to `T/cleaning` at the version from step 1. Exactly these, never a whole log entry, so that an audit still protects every other uid.
3. Delete the blobs of these uids, the manifest last.
4. **One multi:** create `retired/<uid>` for each uid with references, remove `refs/<d>/<uid>` for each `d` in the `deps` of the deleted ones, remove the log entry, and write `T/cleaning` without the uids of this entry. The version is the one that the write of step 2 returned, or the one from step 1 if step 2 had nothing to add. If no uid of the entry is in the list, the multi does not touch the list. Another cleaner may be deleting such a uid by then. That does no harm: the uid is in the list and has its new `retired` record, and whoever cleans next finishes it.

A `retired` node is checked again later. When its last reference is gone, its uid goes through steps 1 to 4 alone, with `retired/<uid>` in the place of the log entry. Several entries can share the multis.

**Two cleaners at once** happen whenever one loses its lease and goes on. That is harmless, because these rules hold for both:

- Both multis check `table-<incarnation>` by its `czxid` (rule P0). Otherwise a late one could remove an entry of the next table at this path, since log names and versions start again there.
- Nobody replaces the list. A write is the content that was read, plus or minus the own uids. **After `ZBADVERSION` in step 2 or 4, and after a lost reply, go back to step 1**, and never repeat the multi with the new version alone: the other cleaner may have seen that a reference is gone, and may be deleting a uid that this division still counts as referenced. Blobs that are deleted already do not matter, since deleting them again does no harm. If the entry is gone, somebody else has finished it.
- So a uid is in `T/cleaning` only as long as its record is in `log` or `retired`: it is added together with a check of the record, and leaves together with the record. Without that check, a slow cleaner could add a uid that never leaves.
- **Whoever cleans next takes the uids in `T/cleaning` first**, and evaluates `reclaimable` again, or only the references for a `retired` record, because no delete rests on the decision of somebody else. For an entry in the log it can be false for a while, when a replica joins or recovery is being turned on. Then the uid waits. A reference or an `in_use` for it, however, is damage: cleaning of the table stops, with an alert.
- An item that cannot be finished, for example because object storage refuses one key, does not hold back the others. But no new one is started while `T/cleaning` has more than 1,000 uids. The uids of one entry are never split, so the list stays at about half a megabyte in the worst case.

**The lease** is the ephemeral node `T/cleaner` with the epoch of its holder. A replica creates it when there is something to clean, in a multi with the check of the marker, and gives it up after each round: when nothing is left, when object storage fails, or after one minute. Before each batch of deletes it looks whether the lease is still its own, and stops if not. So the work spreads over the replicas, and an idle table has no such node. It is removed only together with a check of the marker and of its own `czxid`, since the next holder uses the same path. If a replica sees the same node for three minutes, observed within one live session, while entries wait for cleaning, it removes it in the same way and takes over. Otherwise one server that hangs with a living session could stop the cleaning. That must not take long: at 100 inserts a second, the log reaches its limit after 17 minutes, and then all replicas delay inserts. A takeover that comes too early loses no data, but the work for the current entry begins again. **A holder that deletes one large entry for longer renews the lease:** once a minute, one multi removes its node and creates it again, so that nobody takes it for hanging. As long as this takes, nobody removes other entries of the table. Otherwise the next holder would begin again with the first object of the same entry, and the entry would never end. This happens soon where each object needs a request of its own, as in GCS.

**Cleaning while Keeper is short of memory** (section 5). The lease and the steps 2 and 4 are usually refused then, although cleaning is what would help. Entries **without** removed records can still go, as far as the published positions allow, because their multi only removes. No lease is needed for them in this case, which is allowed because it has no role in safety. Everything else waits for the common pause. An alert names the reason, and the runbook the way out, a higher limit. Each step can be repeated after a crash. Entries without removed records are deleted once they are drained.

**The newest entry always stays**, also when it has removed records and they are reclaimable, because joining needs the head. If such an entry stays the newest, the cleaner appends an empty entry and then processes it.

**Deleting carefully.** The object storage of a disk with a cache removes only its cache entry and reports success (`CachedObjectStorage::removeObjectsIfExist`). The object itself stays. So the one function that deletes goes through all layers down to the base storage, like `DiskObjectStorageTransaction::undo`, and **only the answer of the base storage counts**. A bulk delete can report success and still fail for single keys, so the result of each key in its response is checked before the record goes. No extra request is needed. Incomplete listings delete nothing. A replica deletes at most a set number of objects of a table in an hour, and a metric shows an unusual volume (see "Stopping and undoing a deletion"). The runbook recommends bucket versioning with a short retention, as a net under bugs of the engine itself.

**Order of position writes.** A replica writes its position only in a session in which its `active` exists. So a replica without `active` has the position that others have read. The multi that closes the epoch of somebody else does not rely on this, it checks the version. Each write contains the applied position, the floors, `in_use` and the marks **of one moment**, taken under one lock. Otherwise an entry applied in between could be published as applied without its part being in `in_use`. Each write is a multi: the check of the own `epochs/<e>` by its `czxid` (rule P0), and a `set` of `position` at the version of the last write the replica knows, never an unconditional one. After a lost answer, the replica reads both nodes in its new session after `sync`, and writes only then, at the version it has read, and only if `epochs/<e>` still has the `czxid` it has known since the join. So a delayed write of an earlier session cannot replace a newer one. Blobs would not be in danger: if the older write lacks a needed entry in `in_use`, its `applied` is below that entry, since both are from one moment. But the position would go back below entries that were trimmed because of the newer one (I13), `in_use` could name an entry that does not exist any more, and the next comparison with the last confirmed write would report lost writes of Keeper. **For the blobs, taking all values at one moment is what counts** (I1). The version alone would not be enough after the path was given up.

**Cost of positions.** A replica writes its position node, at most once in each period with jitter, if entries wait for cleaning and its answer changed, **if a discard is pending**, or once at the end of a join. For each kind, the replica remembers the highest counter it discarded, until a position write or log entry with a mark **above** that counter is confirmed. While it is pending, each progress of the mark is a reason to write. One write is not always enough: if attempt 1 is discarded while attempt 0 is still open, the mark stays at 0 and passes 1 only after 0 is resolved. Without this, a late `PUT` of attempt 1 on an idle table would never become final. An idle table without a pending discard causes no writes.

### Stopping and undoing a deletion

A deleted object is the one thing here that nobody can repair. So these nets are required before production (section 17). None of them proves anything: only the conditions above allow a delete, and the nets hold it back or delay it.

- **The brake** is the server setting `shared_merge_tree_delete_objects` (1 by default, read again without a restart). With 0 this server deletes no object of any table, also after a restart. The check is in the one function that deletes (C11), so it covers discards, sweeps and dropped tables too. A discarded attempt still counts as discarded, and the sweep finds its objects later. The cleaner asks in addition before it writes a uid into `T/cleaning` and before each request. A uid that is already in `T/cleaning` waits as well. Tokens, void ranges and entries without removed records go as usual.
- **The delay** is `old_parts_lifetime` of the table (480 s by default). An entry with removed records goes only when it is older than that. Its age is the `ctime` of the lease node that this round has created minus the `ctime` of the entry, so no clock of a server counts. Keeper takes both times from the clock of the Keeper server that has received the request. So they can come from two servers, and the delay is only as exact as these clocks agree. If the difference is negative, the entry is young. The delay counts only for the cleaner: a removed part leaves the memory of a replica as soon as no query uses it. `MODIFY SETTING` is local, so the smallest value of all replicas counts.
- **What a statement has removed stays longer:** `shared_merge_tree_dropped_parts_lifetime` of the table, 1 day by default, because a person has to notice the mistake. It counts for entries of the type `drop` with a `void` range (`DROP PARTITION`, `DROP PART`, `TRUNCATE`) and `replace`, if it is longer than `old_parts_lifetime`. These entries are few, so a day costs only the space of their data, while the sources of all merges of a day would also fill the log. It does not count for `DROP DETACHED`, which is the second step of a deletion already, and not for the parts that a move, a merge, a mutation or a TTL has replaced. With 0 the space is free as soon as `old_parts_lifetime` allows it, for example if data has to be gone at once. If only entries are left that are too young, the round has ended without an error, and the next one begins when the first of them is old enough, not after each period.
- **The limit** is `shared_merge_tree_max_deleted_objects_per_hour` of the table (1,000,000 by default, 0 for no limit). Each replica counts in memory what it has deleted of merged and dropped parts in the last hour, so the limit of the table is the sum of all replicas. It is looked at only between two entries: an entry that was begun is finished, otherwise one with more objects than the limit would begin again in each round. The metric `SharedMergeTreeMaxObjectsDeletedInHour` shows the number before the limit is reached. **What it cannot do:** it slows a defect down in a large table, but a table with fewer objects can be gone within the limit. For small tables, the brake and the delay are the nets. A table that needs more than that for good never catches up, and its log grows, so its limit has to be raised.

**What is held back stays in the log.** The cleaner remembers the number and the `ctime` of such entries and skips them, so that they do not use up the entries of a step and are not read again in every round. That only chooses what to look at, and an entry that may go is read again. With the brake the log grows: the alert fires at 10,000 entries, and at `shared_merge_tree_max_log_entries` inserts are delayed and then rejected. Until that limit exists in the code, only the alert says so. So the brake is for hours or a few days. A round that leaves something because of it ends with an error in `T/last_cleaning`, so a forgotten brake raises an alert.

**To stop all servers at once** (runbook):

1. Deny `DeleteObject` for the prefix of the disk in the policy of the bucket. This also stops a server that nobody has thought of. A refused delete leaves the record, and a later round tries again.
2. `SYSTEM STOP CLEANUP ON CLUSTER` works at once, but only until a restart, and not for discards.
3. Set the brake in the config of every server and compare `system.server_settings` on all of them. One forgotten server is enough to delete.

**To get a dropped partition back** (`DROP PARTITION`, `DROP PART`, `TRUNCATE`), as long as the entry of the statement is in the log and none of its uids is in `T/cleaning`:

1. Stop all servers as above, before `shared_merge_tree_dropped_parts_lifetime` has passed (1 day by default).
2. Read the `drop` entry. Its `remove` lines name each part, its uid, the number of its objects, and the uids it depends on. **The records of the parts are gone**, so what each object is follows from the objects: a full part has its manifest in the last one, with the path of every other object. A packed part has `data.packed`, and one more object for each projection.
3. Download the objects into one directory for each part, under the names that they have in a part. The script `utils/shared-merge-tree/restore_dropped_parts.py` does steps 2 and 3, it changes nothing in Keeper or in the bucket.
4. Attach these parts to a new `MergeTree` table with the same columns, keys and partitioning, but without projections, for example in `clickhouse-local --path`, and compare the rows with `system.part_log` or with what is expected.
5. Bring them back with `ATTACH PARTITION FROM` (M10). Until that exists, only `INSERT ... SELECT` is left, and it writes into the materialized views of the table a second time. The tokens of the dropped rows are void, so nothing is taken for a duplicate.
6. Switch the deletion on again only after that.

Projections do not have to come back, they can be built again. Updates in patch parts that were not applied yet are in parts of their own, which the same entry removes, so the script has to name them and not skip them silently. The steps count as documented when a test has gone through them, for packed and for full parts. After the objects are gone only versioning of the bucket helps. **The better way is not to need this:** `DETACH PARTITION`, look, and `DROP DETACHED PARTITION` later.

### Slow replicas

A replica that is alive but does not advance keeps log entries and blobs from being cleaned. This is bounded:

- A replica that is more than `shared_merge_tree_max_log_entries` (100,000) behind closes its own epoch and joins again from the part set.
- If the log still grows beyond that number, because positions cannot be written, inserts are first delayed and then rejected, with the reason in the message. Nothing is trimmed or deleted instead.

### Lost and paused replicas

A cleaner reads `active` of an epoch together with the `pzxid` of `epochs/<e>`, the version of its `alive`, its `position` and the newest entry of the log, in one multi-read. **The interval begins only with such a read that finds no `active`.** The removal of `active` does not change `pzxid`, so an interval that began earlier would close the epoch after less than the cutoff. If nothing has changed after the whole cutoff, one multi closes the epoch. The cutoff is `shared_merge_tree_inactive_replica_cutoff_seconds`. Its default becomes 600 s instead of two session timeouts: a dead replica delays only cleaning, while closing an epoch too early costs a complete join. A smaller value than the wait of an observation (section 8) counts as that wait. The cleaner uses its own monotonic clock and counts only time that it observed **within one live session**. After an outage of Keeper the count starts again, so replicas have time to return. The multi:

1. checks that `pzxid` of `epochs/<e>` is still the one read at the beginning, with `CheckStat`. Any reconnect in between, even a short one, creates `active` and changes it. It also checks the version of `alive`, so a table that waits for Keeper keeps its epoch (section 8). **This has a limit:** if the replica was more than `shared_merge_tree_max_log_entries` behind **in the read that began the interval**, `alive` does not count, and only `pzxid` is checked. An older look at the position must not be used: the replica can have caught up and lost its session since. Step 2 removes the position at the version of that read, so a replica that has written one since keeps its epoch. `applied: -1` is behind by definition, since it holds back the whole log. It costs a replica that is still joining another complete join. **Not `cversion`:** every `set` of `alive` changes it too (section 5), so the limit would have no effect. Otherwise a replica behind a Keeper node that is short of memory for a long time could hold back the log of the whole table, and in the end all inserts, since it can neither publish its position nor close its own epoch. It then costs that replica a complete join and no data,
2. removes `alive`, `position` **at the version from the beginning of the interval**, and `epochs/<e>`,
3. creates `closed_epochs/<e>` and appends a `close epoch` entry.

From then on nothing written under that epoch can be committed, and cleaning no longer waits for the replica.

**A reader that was paused for longer than the cutoff** may resume after its blobs were deleted. Since keys are never used again, it reads either the right bytes or gets 404. A 404 on a part fails the query with an exception. **It never makes a part look empty, broken or lost, and never causes a write to Keeper.** The limit of the contract: a query on a replica that is cut off from Keeper for longer than the cutoff can fail. It cannot return wrong data. The same holds for a query on a detached table: it is safe for the cutoff, or for one observation if somebody takes the name or drops the replica (section 8). `ReplicatedMergeTree` lets such a query finish, so the user documentation has to name this difference.

**A read that finds an object missing looks at its own epoch before it reports**, that is the one under which the query took its parts, not the current one of the table: the same process can have joined again meanwhile. It reads the epoch in one session after `sync`. A Keeper node that lags could still show a closed epoch as open, and a legal delete would be reported as damage. Otherwise a query that has only lost its protection looks like lost data, for the operator and for every checker.

- The epoch is closed, or the incarnation is gone: `TABLE_IS_READ_ONLY`, the same error as for every query under a closed epoch, with the reason. A client can repeat the query, on this replica after it has joined again or on another one.
- The epoch is open: an object of a live part is missing. That is damage: `CORRUPTED_DATA`, with the name of the part and the key.
- Keeper cannot be asked: `KEEPER_EXCEPTION`. The error says that the object is missing and that the reason is not known, because the epoch could not be checked.

The audit and the checker of histories accept the first error only for a query whose epoch was closed before it ended. No other missing object is ever legal.

### Orphans

Orphans are blobs that no record names: of failed attempts, and of a `PUT` that landed after its key was deleted. The second kind also appears under a healthy writer whose epoch stays open for months. So the sweep does not depend on closed epochs alone.

**Resolved mark.** For each kind, the mark of a process is the lowest counter it has given out whose attempt is neither committed nor discarded. An attempt enters this set in the same critical section that gives out its counter, and an attempt with unknown outcome stays in it. The marks are in every log entry and in the position node.

If no attempt is open, the mark is the next counter that will be given out.

An epoch is **closed** if `closed_epochs/<e>` exists or the list in `closed_epochs` contains it. Both are read in one multi-read. When there are at least 100 nodes, a cleaner moves up to 100 of them into the list, in one multi that sets the list at the version it read and removes the nodes. That is rare on purpose, because a join that runs at the same time has to begin again. So the proof is kept for the life of the table, at 40 bytes for each start of a replica instead of one node: 10 replicas that restart every week need 21 KB a year. The list holds at most 10,000 epochs (400 KB), far below the limit of a request. If it is full, further proofs stay as nodes, and an alert points to replicas that restart too often. A proof is never dropped.

A uid is **final** if its epoch is closed or its counter is below the mark of its epoch and kind. No commit of a final uid can still succeed. The order of a sweep matters: **candidates first, owners afterwards.**

1. `LIST` a batch of keys under the prefix of the incarnation. Only the uids of this batch are candidates.
2. In one session: `sync`, then read `epochs` with all marks. A candidate belongs to a closed epoch only if there is this proof. If its epoch is in neither place, Keeper has lost writes: such a key is **never deleted**, cleaning of the table stops, and an alert says so.
3. Apply the log to the head. The live set now contains every live part of every final candidate.
4. List `detached`, then `log`, then `retired`. All three are read from Keeper here and never taken from memory, because a detached part can be older than the join of this replica. Records only move from live or detached to the log and then to `retired`, so a final candidate that is in none of these places has no owner, now and forever. If one of the lists cannot be read, nothing is deleted.
5. Read `T/table-<incarnation>` in the same session. If it still exists, delete the final candidates without an owner that are older than 3 days. The age is the difference of two times from the same response of the object storage. It proves nothing and is only a net: it gives an operator time to notice a mistake. If the marker does not exist, stop: a `DROP TABLE` may have removed records that step 4 did not see, and its own cleanup, which consults `<root>/refs`, takes over.

With the owners read first, a replica could join afterwards, insert and acknowledge. Its key would then be listed, but its epoch and its part would be missing from the older view.

A sweep runs once a day while the table is written to, and for a quiet period of 7 days after the last commit, found orphan, or published mark that passed a discard. It costs one `LIST` for each 1,000 objects of the table. Dropped tables are swept the same way through `<root>/dropped_tables`. A bucket lifecycle rule should abort incomplete multipart uploads. The reconciler, a separate tool, compares the whole bucket with Keeper.

## 11. Read path

| Step | Design |
|---|---|
| Open a part | packed: nothing if the log entry has the small files, otherwise one ranged `GET` of the head. Full: one `GET` for the marks file of the first column of the part and of each projection, and before them one for the manifest if the log entry does not have it |
| Many parts at once | own pool for IO. Its size does not depend on CPU threads |
| Prune before opening | the record holds rows, bytes, partition value and min/max of the partition key |
| Primary index and marks | for a **new** part the replica loads the whole head in the background as soon as it learns about the part, on the same IO pool. A part that is still missing when a query arrives is loaded there too, for all parts of the query at once |
| Data | the filesystem cache of the disk, prefetching and range reads as for any S3 disk |
| Restart | heads and manifests come from the filesystem cache on local disk, if it survived |

**Waiting for object storage must not use up CPU limits.** Threads that load indexes only wait. Today three limits meant for CPU and memory hold them back: `max_threads`, the slots of `use_concurrency_control` and `max_threads_min_free_memory_per_thread`. Measured on 2026-12-26 on a busy machine with 4 CPUs: a cold point lookup over 1,000 packed parts, one `GET` of 26 ms for each, took 4.5 s with 8 threads, 2.2 s with 64 threads without concurrency control, and about 0.1 s hot. So index loading runs on the IO pool, outside these limits, and has its own limit for memory.

Loading heads in the background costs one `GET` for each new part and replica. A join does not do it for the whole table, only for parts that queries need. `prewarm_primary_key_cache` and `prewarm_mark_cache` control it, and are on by default for this engine.

**Every cache of the content of a part is keyed by its uid, never by its name alone.** The caches of the disk are, because they use the key of the object. The ones in memory are not: marks, marks of indexes, primary index, statistics and vector indexes take the path with the **name** of the part (`getRelativePathOfActivePart`), the columns cache and the query condition cache the table UUID and the name. In this engine a name can stand for two contents on one server:

- Two results of the same merge exist at the same time, the own one that is not committed yet, and the one of the replica that was faster. So the directory of a part in memory is `<name>_<uid>`.
- Keeper has lost writes, and an operator has accepted that (section 8). Block numbers are given out again, and a new part gets the name of a lost one. This needs only inserts.
- A table is dropped and created again with the same UUID. The new incarnation counts its blocks from the start. This needs no fault at all.

A wrong hit in the marks reads at wrong offsets, and one in the query condition cache leaves out rows without any error. A part therefore has a name for caches, which contains the uid for this engine and is the plain name for all others. Every cache above uses it, and so does every key that is made of the names of several parts: `ORDER BY ... LIMIT` hashes the names of all parts of the query into its condition (`ReadFromMergeTree::setTopKColumn`), so there another part with a returned name is enough. Caches that use the path of a file, such as the one for uncompressed blocks and those of the text index, are covered by the directory. It is due with M4, together with the check for lost writes, because the second and the third case exist without merges.

**After a merge.** The merged part is a new blob, and cold on every replica. Today this includes the replica that merged, unless the disk **and** the default profile of the server enable write-through. `SharedMergeTree` decides this itself through a table setting: the writer fills its cache while writing, without depending on the profile. For the others, a replica may apply a merge entry late: it keeps reading the sources, warms the merged part, then switches. Meanwhile it reports the entry in `in_use`, so nothing is deleted. This is allowed only if the merge kept every row (no TTL, and no engine that combines rows), only while no later entry removes the merged part, whether by a merge, a mutation or a drop, and for a limited time. Before it applies such an entry, the replica switches. A read with a fence (`SYSTEM SYNC REPLICA` or sequential consistency) switches first. It is a later milestone.

**Many replicas reading.** `isSharedStorage` lets parallel replicas and distributed index analysis treat all nodes as holding the same data.

## 12. Costs

Counts from the design, for one partition and a packed part. To be verified by counters in tests.

| Action | Object storage | Keeper |
|---|---|---|
| Insert | 1 `PUT` (multipart when large) | 1 read of the tokens, 2 writes, of which 1 after the upload |
| Insert that is a duplicate | 0 | 1 read, 1 `sync`, 1 multi-read, and the entries the replica had not read yet |
| New part on another replica, until it is visible | 0, or 1 `GET` without small files in the entry, and for a part with full storage 1 more for itself and for each projection (also for all while one replica is more than 10,000 entries behind, section 8) | 1 notification, 1 read, 1 `exists` with a new watch |
| Index and marks of a new part, in the background | 1 `GET` for each replica, together with the open if that needs one | 0 |
| Merge | reads of the sources, 1 `PUT` | 1 assignment, 1 commit, and about 2 requests more for each other replica that wanted the same merge (section 9). Measured in all: 6 for each merge with 2 replicas, 14 to 20 with 12 |
| Position of a replica | 0 | at most 1 write for each period, only if entries wait for cleaning or a discard is pending |
| Cleaning cycle | bulk deletes | 1 write, and 1 multi for each group of entries |
| Sweep, once a day | 1 `LIST` for each 1,000 objects | a few reads |
| Remove a merged source | 1 key in a bulk delete | shares 1 multi for each log entry |
| Hot query | 0 | 0 |
| Insert, select or merge commit | 0 `LIST`, 0 `HEAD` | |

The small files in a log entry are read by every replica. *Estimate:* 6 KB for a part with 10 columns, so 100 replicas and 10 commits a second read about 6 MB/s from Keeper. The limit for them is a setting, and 0 turns it off.

Joining a table with 100,000 parts: about 40 MB from Keeper and 100,000 `GET` requests. With 512 requests in flight at 26 ms each this would take about 5 s, but that is 20,000 requests a second. Object storage raises the rate of a prefix only gradually, so a first join has to expect throttling and will take longer. The remedy is objects that contain the small files of many parts. They are only a cache, need no part of the recovery design, and belong to M12.

## 13. SQL surface

- **Engines:** `SharedMergeTree` and the `Replacing`, `Summing`, `Aggregating`, `Collapsing`, `VersionedCollapsing`, `Coalescing` and `Graphite` variants, for example `SharedReplacingMergeTree`.
- **Arguments:** `('path', 'replica'[, engine arguments])` or only the engine arguments. The defaults come from `default_replica_path` and `default_replica_name`. Macros are the same as for `ReplicatedMergeTree`.
- **Databases:** `Atomic` and `Replicated`. Others, such as `Ordinary`, give a table no UUID. Then nothing would tell an old local table from a new one with the same path and name. `CREATE` and a `RENAME` into such a database throw `BAD_ARGUMENTS`, and `ATTACH` loads the table readonly. The rules for `Replicated` databases are in section 7. `ON CLUSTER` needs nothing special. `RENAME TABLE` changes only local metadata.
- **`system.replicas`**, `SYSTEM SYNC / RESTART / DROP REPLICA` and `/replicas_status` work. Commands that only make sense with copies on each replica (`FETCH` from a replica) throw. `SYSTEM RESTORE REPLICA` is reserved for recovery (section 19).
- **Conversion** from `MergeTree` or `ReplicatedMergeTree`: `ATTACH PARTITION FROM` or `RESTORE` with `restore_replicated_merge_tree_to_shared_merge_tree`. Data is copied by the object storage when both tables use the same service, otherwise through the server. There is no conversion in place.

**Test suite.** `--replace-replicated-with-shared` changes only the engine prefix, so it works with this syntax. `--replace-non-replicated-with-shared` writes invalid SQL for engines with arguments: `ReplacingMergeTree(ver)` becomes `SharedReplacingMergeTree(('/…', '1')ver)`. The replacer in `tests/clickhouse-test` has to be fixed first.

## 14. Settings, observability and compatibility

**Settings.** Many `shared_merge_tree_*` settings are already declared. Where the meaning fits, the engine uses the declared one and its documentation is corrected. Settings for mechanisms this design does not have are accepted and documented as having no effect. New settings are added only for: `shared_merge_tree_max_log_entries`, size of small files in log entries, key shards, quiet period of sweeps, period of positions, time limit for warming a merged part.

**What an operator sees.** Three questions come first in an incident: is a replica behind, what is not deleted and because of whom, and what is being merged where. Each has one table. Queries read Keeper only for the tables that the conditions on `database` and `table` leave, and only if a column needs it. A table that Keeper does not answer for gives its rows without these columns and with the error in `exception`, and the query does not fail. Rows need `SHOW TABLES` for the table. Later versions may add columns, but never change the meaning of one.

**`system.replicas`** keeps its columns, so existing dashboards and `/replicas_status` go on working:

| Column | Meaning for this engine |
|---|---|
| `is_leader`, `can_become_leader` | the replica has joined; always 1 |
| `is_readonly`, `readonly_start_time`, `zookeeper_exception` | not joined, since when, and why |
| `log_pointer`, `log_max_index` | position + 1; head of the log |
| `absolute_delay` | age of the oldest entry that is not applied, 0 at the head. Without a session, the time since the last answer of Keeper |
| `queue_size` | live parts that are not opened yet |
| `last_queue_update`, `last_queue_update_exception` | when the last entry was applied; why the position does not move, for example a schema that this server cannot read |
| `replica_path`, `columns_version` | `T/members/<replica>`; the version of `metadata` |
| `total_replicas`, `active_replicas`, `replica_is_active` | names in `members`, and which of them have `active` |
| all others | 0 or empty. There is no queue of fetches and merges |

The head is found without listing the log, which can have 100,000 names. One multi-read asks with `exists` for the own `epochs/<e>` and for the entries at position + 1, + 2, + 4 and so on. Two more with 256 probes each find the exact end between the last one that exists and the first one that is missing. That is enough, because entries above the position of an open epoch are never deleted, and the numbers have no holes. If the own epoch is missing, the answer means nothing and the column stays empty. An entry behind a missing one is damage (section 8).

**`system.shared_merge_tree_epochs`** (new) has one row for each name in `members` and each open epoch, so also for replicas on other servers and for dead ones: `database`, `table`, `uuid`, `replica_name`, `epoch`, `server_uuid`, `is_local`, `state` (`active`; `silent`: open without `active`; `closed`), `last_sign_time`, `applied`, `entries_behind`, `entries_in_use`, `oldest_entry_in_use`, `unresolved_attempts`, `holds_cleaning`, `format_version`, `exception`. Still to be added: `last_cleaning_time`, `last_cleaning_replica` and `last_cleaning_error` from `T/last_cleaning`, the same for all rows of a table.

- `state` is `unknown` only if it really is not known: Keeper does not answer, or the record of the name is damaged. Whether an open epoch is active or silent follows from the nodes that exist. So a damaged content of `epochs/<e>` or `position` keeps the state and only fills `exception`. Otherwise the alert for silent epochs would miss such a replica.
- `unresolved_attempts` is known only to the server that has sent the commits, since Keeper has only the marks. For all other replicas it is `NULL`, never 0.
- `holds_cleaning`: let L be the lowest `applied` of the open epochs. The epochs with this position get 1 if L is -1 or the entry L + 1 exists, all others 0. A replica with -1 is joining or stuck in its join, and keeps the whole log, although entry 0 can be gone since long ago. An entry in `in_use` keeps only itself (section 10) and is shown by `entries_in_use` and `oldest_entry_in_use`. It does not count here, otherwise a long query would hide the replica that keeps everything. If the position of an open epoch cannot be read, nothing can be cleaned because of it: the column is 1 for this epoch and `NULL` for the other open ones. This needs one `exists` and no list of the log.
  On a table with writes, 1 for a moment is normal for the slowest replica, because it writes its position only every 10 to 20 seconds. An alert therefore needs the same replica with 1 and the same `applied` for a minute. The column does not say whether the cleaner itself has stopped: the entry L can still exist for good reasons, for example for the time that removed parts are kept.

**`system.shared_merge_tree_garbage`** has one row for each uid that was removed and is not deleted yet: `database`, `table`, `uuid`, `partition_id`, `name`, `uid`, `source` (`log`, `retired`, `discarded`, `dropped table`), `entry`, `remove_time`, `own_blobs`, `own_bytes`, `state` (`waits for replicas`, `waits for references`, `waits for recovery`, `ready`, `deleting`), **`waits_for`** (the names of the replicas), `references`, `exception`. It reads the log from the oldest entry in batches and stops as soon as the query has enough rows. So `LIMIT 1` answers the usual question with a few requests, while a full read of a long log is up to 200 MB. It is no source for monitoring, the metrics below are.

**`system.virtual_parts`** has one row for each live part at the position of this replica, and one for each part that a running job will produce, on any server: `database`, `table`, `uuid`, `partition_id`, `name`, `uid`, `rows`, `bytes_on_disk`, `is_open`, `open_exception` (the last error), `job_type` (`merge`, `mutate`, or empty), `job_replica`, `job_create_time`, `job_result` (the part that the job produces), `exception` (why the jobs are not known; the parts are shown all the same). A part that cannot be opened is visible only here, because `system.parts` needs an opened part. The live parts come from memory, the jobs from one read of `T/jobs` for each partition that the conditions of the query select. The parts are taken first, so the result of a job that ends in between is not shown twice. `open_exception` can quote values of rows, so it needs `SELECT` on the table and no row or masking policy for the user.

**`system.shared_merge_tree_dropped`** (new) has one row for each incarnation in `<root>/dropped_tables`: `path`, `incarnation`, `drop_time`, `state` (`removing records`, `deleting objects`), `last_error` (only on the server that has tried). Without it, nobody could see a drop that has stopped, since the table is in no other list.

**`system.shared_merge_tree_fences`** (new) has one row for each fence: `database`, `table`, `uuid`, `partition_id`, `kind`, `block_number`, `replica_name`, `epoch`, `create_time`. It answers who holds back the merges of a partition.

**Other tables.** `system.merges` shows the jobs of this server. `system.part_log` has an event on the server that wrote or removed a part, and none on the others. `system.mutations` counts the parts that are left from the live set, but `latest_fail_reason` is known only where the job has failed, so it has to be read with `clusterAllReplicas`. `system.detached_parts` shows `T/detached`.

**Metrics.** The declared ones are used where they fit: `ReadonlyReplica`, `AttachedSharedTable`, `SharedMergeTreeAssignedCurrentParts`, `SharedMergeTreeOutdatedPartsInKeeper` and the numbers of replicas. `ReplicasMaxAbsoluteDelay` and `ReplicasMaxQueueSize` include our tables. New asynchronous metrics, each the maximum over the tables of the server: `SharedMergeTreeMaxLogEntries`, `SharedMergeTreeMaxEntriesBehind`, `SharedMergeTreeMaxUnresolvedAttempts`, `SharedMergeTreeMaxUnopenedParts`, `SharedMergeTreeMaxTimeSinceCleaning`, and `SharedMergeTreeMaxObjectsDeletedInHour`, which counts only what this server has deleted. What concerns the whole table and not one replica (numbers of replicas, outdated parts) is set only by the server that has done the last round of cleaning, and counts until the next one is due. The time since the last cleaning is shown by every server, because it has to grow when nobody cleans: it runs from the moment when the replica sees that something has to be cleaned until its next round without an error. For all others a sum over the servers would count a table several times. No metric costs a request of its own.

**Alerts worth having**, with the place to look at next:

| Alert | Reason | Next |
|---|---|---|
| `ReadonlyReplica` above 0 for some minutes | no Keeper, or a table that must not go on | `zookeeper_exception` in `system.replicas` |
| `ReplicasMaxAbsoluteDelay` grows | an entry cannot be applied | `last_queue_update_exception` |
| `SharedMergeTreeMaxUnopenedParts` stays above 0 | object storage throttles, or a part is damaged | `open_exception` in `system.virtual_parts` |
| `SharedMergeTreeMaxLogEntries` above 10,000 | the cleaner has stopped, or one replica holds back the log, and new parts cost one request more on each replica (section 8) | first whether the cleaner works (`last_cleaning_time` and `last_cleaning_error`, they come with the cleaner), then `holds_cleaning` in `system.shared_merge_tree_epochs` |
| `SharedMergeTreeMaxObjectsDeletedInHour` far above the usual | a large partition was dropped, or a defect deletes too much | the `remove` lines of the log; if in doubt, stop the deletion (section 10) |
| `SharedMergeTreeMaxTimeSinceCleaning` above a day | nothing is deleted, the storage grows: a round has stopped, or nobody cleans | `last_cleaning_error` in `system.shared_merge_tree_epochs`, then `waits_for` in `system.shared_merge_tree_garbage` |
| a row in `system.shared_merge_tree_dropped` older than a day | a drop has stopped, all its data is still there | `last_error` on all servers |
| `SharedMergeTreeMaxUnresolvedAttempts` stays above 0 | commits with an unknown outcome cannot be resolved | `unresolved_attempts` in `system.shared_merge_tree_epochs`, read with `clusterAllReplicas` |
| a `silent` epoch for more than 10 minutes | a dead server is still a replica | `SYSTEM DROP REPLICA` |
| objects found by sweeps | an attempt was not discarded, or a defect | the log of `last_cleaning_replica` |
| expired parts that wait for an unfinished `MATERIALIZE TTL` (section 9) | the mutation does not go on | `system.mutations` on all replicas |

**Behaviour under stress**

| Condition | Behaviour |
|---|---|
| Object storage throttles | client backoff. Uploads slow down. Positions, commits and joins go on, new parts are opened later |
| One part cannot be read | queries that need it fail and name it. It can be dropped or detached |
| Object storage is down | inserts fail before the commit. Hot reads work |
| Keeper is down | readonly. Reads continue at the last position. Running merges finish and commit later |
| Cache is full or lost | reads go to object storage |
| Too many parts | the existing delay and throw limits, counted on the live set |

**Versions.** `T/format` holds a version and a list of required features. A server that does not know a listed feature refuses to attach the table and names the feature. Every epoch publishes the format its server supports. A new feature is written only after it was added to `T/format`, which requires that all open epochs support it **and** that an operator or a setting allows it. The multi that adds it checks the version of `epochs` from before the epochs were read. A join raises that version and checks the version of `format`, so no old server can slip in between. Until then a downgrade is possible. Records and entries start with their own version. A later version may add an optional field only with the prefix `x-`, which old servers keep, or as a feature in `T/format`.

**Loss of Keeper.** Without the live set the blobs are not a table. Recovery is a requirement with its own design (section 19). Until it is merged, a complete loss of Keeper loses the tables, and the documentation has to say so.

## 15. Invariants

The numbers are permanent. A dropped invariant leaves a gap.

| ID | Statement |
|---|---|
| I1 | Each blob in the manifest of a part that is live, detached, retired, or in use by an open epoch exists with the recorded size. The only exception are retired parts whose uid is in `T/cleaning`. |
| I2 | An acknowledged insert is live, or covered by a chain of commits that starts from it, until a delete, drop or TTL removes it. |
| I3 | Each inserted row is in at most one live part. Live parts of a partition have disjoint block ranges. |
| I4 | A uid is created at most once and retired at most once. It has at most one record among `parts`, `detached`, `retired` and removals in the log. |
| I5 | Each send of a commit is either committed or absent, and this never changes. A uid is committed at most once. A discarded uid is never sent again, and only a discarded uid is deleted as a failed attempt. |
| I6 | A merge or mutation commits only if exactly its inputs are live at that moment. |
| I7 | Part names never recur in an incarnation. Object keys never recur at all. |
| I8 | A blob is deleted only if its uid is reclaimable, or discarded, or final and without owner, or belongs to a dropped incarnation and has no reference. |
| I9 | "Unreachable" and "final and without owner" are permanent, and observing `reclaimable` as described in section 10 implies unreachable. |
| I10 | A uid whose blobs another part uses has a reference from that part. No reference outlives its referrer. Exception: references of a record that was damaged when its table was dropped, until step 4 of the drop (section 7) |
| I11 | The live set equals the fold of the log to the head. |
| I12 | A snapshot equals the fold of the log to one position, apart from merges that keep every row and are applied late. |
| I13 | Entries above the position of an open epoch are never trimmed. |
| I14 | A token and its part appear in one commit. A token suppresses an insert only if its rows were committed and no statement has taken them out of the table since. So the block of each token lies in the range of a live part or in a void range, except after a merge that left no rows (section 9), and in tables with the recovery feature. Nothing in Keeper names this exception after the log was trimmed. An audit may therefore call it a lost part in two cases only: while the log still has the entry of the token's insert and all later ones, or if no merge can ever have removed all rows of an insert into this table. Keeper shows the second one for the whole life of the table: the engine always keeps a row (not summing or collapsing, and replacing only without an `is_deleted` column), there is no TTL, `metadata` and `mutations` were never written since the table was created (`mzxid` is `czxid`), and `block_numbers` has no partition of patch parts. |
| I15 | A block number below the number of a mutation is committed, still fenced, or never usable. |
| I16 | No commit from a closed epoch or an old incarnation succeeds. No epoch is open after the last drop, and every open epoch supports the format of the table. |
| I17 | An error while reading, 404 included, never changes shared state, never stops the position of a replica, and is never answered by leaving out a part. |
| I18 | Liveness: when faults have healed and no request arrives later than the quiet period, every orphan and every reclaimable blob is deleted. |
| I19 | After `DROP PARTITION` with number `W`, no live part of the partition has a block below `W`, and none can appear. No live part contains a row of a block inside a void range. The range in the name of a merged part may still span such a block. A void range is removed only when no token of the partition is inside it. |
| I20 | The log evidence of an unresolved attempt is not trimmed. |
| I29 | A replica without an open epoch answers no query as if it were current: no fenced read succeeds, and once it knows, it answers none. |
| I30 | Nothing is deleted because of an epoch that Keeper does not know, or in a session that did not pass the check for lost writes. |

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
| M3 | S | **Thin slice:** create, join with an epoch, insert, select on a second replica, `SYSTEM SYNC REPLICA`, restart, drop. Unopened parts, small files in the entry, one `GET` to open a part. No merges, no deduplication. Packed parts only. An unknown outcome throws and keeps the blobs. **Nothing is deleted:** `DROP TABLE` only registers the table in `<root>/dropped_tables` | M1, M2 |
| M4 | S | **Model.** Sessions and faults: readonly state, reconnecting, resolving unknown outcomes, fences and discards, failpoints at every step. Whether anybody is alive under an epoch: data directory, observation, sign of life (section 8) | M3 |
| M5 | S | Deduplication, sync and async. The removal of old tokens (track C) follows directly and does not wait for M7. The removal of void ranges comes with M10, which is the first to write them | M4 |
| M6 | B | Jobs, merges, `OPTIMIZE`, TTL. Full storage for merged parts, with own blobs only. `in_use` in the position, before merges run in the background: a cleaner must never meet a replica that applies removed parts and does not report what its queries still read | M4 |
| M7 | C | **Model.** Positions, cleaning, closing epochs, the check for lost writes, sweeps, dropped tables. Tested with real merges | M4, M6, **gate** |
| M8 | C | References between parts, hard links in mutations | M7 |
| M9 | B | `ALTER`, mutations, lightweight deletes, `KILL MUTATION` | M6; full parts are copied until M8 |
| M10 | C | **Model.** Partition operations: drop, truncate, detach, attach, then replace and move between tables | M8 |
| M15 | C | Recovery after loss of Keeper, and joining from the same objects | `RECOVERY.md` merged, M7, M8, M10, **gate** |
| M11 | B | Lightweight updates | M9 |
| M12 | S | Speed: overlapped allocation, parallel index loading, objects with the small files of many parts, switching to merged parts when warm | M6, measurements |
| M13 | S | `Replicated` databases, `BACKUP` and `RESTORE`, conversion | M10 |
| M14 | all | Introspection, settings, user documentation, runbook, upgrade and downgrade tests | grows from M3 |

- **Model:** a milestone marked so is merged only after the TLA+ model of its protocol is in the repository and passes, together with its broken variants. The model has to include reads that are stale because a `sync` is missing.
- **Gate:** no change that deletes blobs is merged before the reconciler runs in the tests, understands the formats of section 20, and has shown in a test that it finds a missing blob and an orphan.
- **In parallel from the start:** M1 and M2 touch different directories. After M3, the tracks work in different files of `src/Storages/SharedMergeTree/`. The common file is `StorageSharedMergeTree.cpp`, so M3 creates all its overrides, with `NOT_IMPLEMENTED` where the feature is missing.
- **Between M6 and M7 merged sources are not deleted**, so tables only grow. The engine is documented as unfinished until M10.
- **Before production**, in addition to the milestones: the brake, the delay and the limit of section 10 ("Stopping and undoing a deletion"), and the steps to get a dropped partition back, each with a test.
- **Independent of the engine:** the fix of the replacer in `tests/clickhouse-test` and the reconciler.

## 18. Open questions

1. The limit of 10,000 parts for an atomic `DROP PARTITION` rests on one measurement on a busy machine without network delay. It has to be repeated on separate hosts.
2. Real size of 100,000 records in Keeper, and the load of 100 watches on each commit at high insert rates.
3. Is one `GET` for each part fast enough at startup? If not, `RECOVERY.md` has objects that contain many parts.
4. Moved to `RECOVERY.md`.
5. The best size limit for small files in log entries, measured with many replicas and high insert rates.
6. Encrypted disks: the overlay has to be placed below `DiskEncrypted`.
7. How long queries on a writing node wait for their position and for unopened parts, measured at p99 with a slow writer, several waves of new parts, and throttled object storage. The other half of this question is answered (impl-b, 2026-12-27, 3 Keepers, release build, median of the longest wait of small writes by others): one multi with 1,000 patch parts holds them up for 38 ms with records of 1 KB and for 72 ms with 4 KB, and one with 10,000 removes for 66 ms. So the limits of 1,000 patch parts and 4 MB stay.
8. Joining when segments cover only a part of the live set, and hot reads on a replica that did not merge. The local figures so far do not show that the speed of ClickHouse Cloud is reached.
9. Sharing blobs between tables instead of copying. To be taken up if measurements show that copying is a disadvantage in practice.
10. How many dead bytes merges leave in a part, for example from files of projections that are written and removed again. They stay until the part is retired. To be measured in M6. If it matters, the writer can delete such blobs before it sends the commit.

## 19. Constraints from recovery

A table must be recoverable after a complete loss of Keeper. That design is a separate document, `RECOVERY.md` in this directory, with its own review and its own invariants (I21 to I28 are reserved for it). Until it is merged, recovery is `off` for every table, and **no change may enable the deletion of blobs in a table for which it is not `off`**.

Recovery needs some things in the layout from the first format version on, because they cannot be added to existing tables later:

| # | Constraint | Where |
|---|---|---|
| C1 | A log entry describes its change completely: full schema, mutation, tokens, void ranges, added, detached and removed records. It never changes and is deleted only as a whole. | 10, 20 |
| C2 | A block number is `base` plus the suffix of its node. A new Keeper starts its suffixes at 0, and existing parts keep their numbers. | 5 |
| C3 | The kind of an attempt is part of the uid and of the object key. Each kind has its own counter. | 4, 20 |
| C4 | The marks of all kinds are in every log entry and in the position node. | 10, 20 |
| C5 | A part record has the length of the small metadata files and the length of the whole head. | 4, 20 |
| C6 | `dep` lines and references carry `own blobs` of the owner. | 20 |
| C7 | `<root>` has a random `root id`, which is also in the marker, the registry and the `table` object. | 5, 20 |
| C8 | `CREATE` writes the object `recovery/<incarnation>/table`. | 4, 20 |
| C9 | `T/recovery` exists from `CREATE` on with the state `off`, and is never deleted. An entry is drained only if the state is `off` or its position has passed the entry. | 5, 10 |
| C10 | The entries of a move between two tables name each other (`cross`). The multi checks the versions of both `T/recovery` nodes and requires both to be `off`, until `RECOVERY.md` defines the other states. | 7, 20 |
| C11 | All code that deletes a blob or releases a reference goes through one function. It is the place where recovery adds its last check. The only exception is the undo of a failed upload in the disk transaction: that uid was never sent, and its discard is recorded before the undo runs. | 10 |
| C12 | `DROP TABLE` releases no reference and deletes nothing in its first multi. Recovery adds its steps directly after that multi. | 7 |
| C13 | A server that finds a state of `T/recovery` it does not know, or a required feature in `T/format` it does not know, does not clean and does not write. It reports `UNKNOWN_FORMAT_VERSION`, not damaged data, because a newer server may have written it. | 14 |

## 20. Formats

Text, in the style of the log entries of `ReplicatedMergeTree`: the first line is `format version: 1`, then one `key: value` for each line. Strings are escaped as in `TSV`. Binary values are lower-case hex. An unknown key is an error unless it starts with `x-`; those are kept as they are. Such a key matches `^x-[a-z0-9]([a-z0-9 -]*[a-z0-9])?$`, that is, lower-case letters, digits, hyphens and spaces, ending with a letter or digit. Any other key is an error. The values follow the same rules as all others: fields separated by one tab, each a string escaped as below. So the escaping has one form for every line and every reader, see below. This section is version 1. Changes after M2 is merged need a new version.

**Rules for a parser**

- A line is split at the first `": "`. A value with several fields separates them by one tab. Since strings are escaped, a raw tab or newline is always a separator.
- Every line ends with a newline, also the last one. A record that does not end with a newline is invalid, which detects a cut record.
- An empty line only ends a nested record. Keys may come in any order, except that a nested record follows its `add` or `detach` line directly. Writers use the order of the tables below.
- Strings are escaped by `writeEscapedString`. It escapes exactly eight bytes: backspace, form feed, LF, CR, tab, NUL, backslash and the single quote. **All other bytes stay as they are**, other control characters included, because `small files` contain arbitrary bytes. A field is valid only if decoding it and escaping it again gives the same bytes. So none of the eight can appear unescaped inside a field, and no other escape sequence is accepted, for example `\x01` or `\N`. The bytes after the empty line of a manifest object are not escaped at all.
- Integers are decimal, without sign or leading zeros. Only `applied` can be -1. Counters are `UInt64`. Sequence numbers, block numbers and times are `Int64`.
- A repeated key is a list in the order of the lines. A list without lines is empty. Where the list is a set, a duplicate makes the record invalid: closed epochs, `cleaning`, inputs of a job, `in use`, features, forgotten mutations, and tokens. Void ranges are no set, they may touch and overlap.
- A missing required key, a second line for a key that is not a list, or an unknown version makes the record invalid. An invalid or unreadable record makes an audit incomplete. It never counts as "no reference".
- **Unknown version or damage?** A reader must be able to tell them apart, because the first one stops a server for good reason and the second one must not always (section 7, `DROP TABLE`). `UNKNOWN_FORMAT_VERSION` only if the first line is `format version: <n>` with a valid number other than 1, in decimal without leading zeros. Everything else is `CORRUPTED_DATA`: an empty node, a cut first line, `format version: 01`, and also a broken escape sequence in a field. **Until the formats are frozen (M14), version 1 can still get new keys.** After that, a new key needs a feature in `T/format` or the prefix `x-`, because it is damage for an older server.
- A uid matches `^[0-9a-f]{32}-[iumc](0|[1-9][0-9]*)$`. A fence id has the kind `f`. Each kind of an epoch has its own counter.

| Kind | Origin | Own blobs |
|---|---|---|
| `i` | insert | at least 1 |
| `u` | lightweight update (patch part) | at least 1 |
| `m` | merge, TTL merge, mutation | 0 or more |
| `c` | clone, attach, detach, recovery | 0 or more |
| `f` | fence, never a part | none |

The kind and the name of a part fit together, in every record that has both: `i` is never a patch part, `u` always is one, `m` can be either, since patch parts are merged too. `c` is not one, with a single exception: a recovery gives every live part of a table a new uid of the kind `c`, patch parts included. So `c` with a patch part is an error unless the incarnation has `predecessors` (`RECOVERY.md`). A detached record is never a patch part.

A part never changes its name, and every rewrite gets a new uid, so the kind also says something about the numbers in the name, in every record: `i` has one block, no mutation and level 0 or 1, and `u` has one block, level 0 and a mutation. A **live** part of the kind `c` has one block and no mutation, with any level, because it was attached or copied. Here too, a table with `predecessors` is the exception: its clones keep the names of the recovered parts. A detached clone keeps the name of the part it was made from, with any blocks and mutation. A retired one can be of either sort. `m` can have any of these forms.

**Part record**, in `parts/<name>`, `detached/<uid>` and segments:

| Key | Value |
|---|---|
| `uid` | `<epoch>-<kind><counter>`, the epoch as 32 hex digits |
| `name` | part name; in `detached` the original name. **Every part name in any record** has the form `<partition id>_<first block>_<last block>_<level>`, with `_<mutation>` if it was mutated, and parsing it and writing it again gives the same bytes. The numbers are decimal without leading zeros, the first block is not above the last one, the last one is at most `MAX_BLOCK_NUMBER`, and the level is below `MAX_LEVEL`, which is only for ranges. **`<mutation>` is not the id of the mutation**, but the block number that the mutation has in this partition (section 7). For a patch part it is the number of the `UPDATE` in the original partition. So it fits like any block number. It is never 0, and it can be below the last block, after a merge with a newer part. The partition id is not empty and has only ASCII letters, digits and hyphens. `MergeTreePartInfo::tryParsePartName` alone is not enough, since it accepts any character before the first underscore |
| `rows`, `bytes`, `uncompressed bytes` | integers |
| `metadata version` | the version of the schema of **this table** that the part has. For an insert and a merge the one it was written with, for a copy from another table the one at its commit, for a mutation the one that section 7 names, which differs for a rewrite and a clone |
| `ttl hash` | optional, not written yet: which TTLs the bounds in `ttl.txt` belong to, as in `metadata hash`. The bounds only count if this is the hash of the present TTLs, and without the key nobody knows. The text that is hashed has one line, with a line feed at its end, for each TTL that deletes or changes data. First come the elements of the table TTL in their order, except those with `TO DISK`, `TO VOLUME` and `RECOMPRESS`: the text of the element as in the line `ttl` of `T/metadata`, with its `WHERE`, `GROUP BY` and `SET`. Then the columns that have a TTL, in the order of the bytes of their names: the name in backquotes as in `T/columns`, a space, and the expression that is after `TTL` there, but not escaped. If there is no such TTL, the part has no key. Otherwise an empty line follows, and then one line for each column that these TTLs read, also through a `DEFAULT`, `MATERIALIZED` or `ALIAS` expression, in the order of the bytes of their names: the name in backquotes, a space, and the type, and if the column has such an expression, a space, its kind, a space and the expression, not escaped. So the bounds do not count any more if such a column gets another definition. Moves and recompression are left out, because with old bounds they only happen at another time, and nothing is lost |
| `partition` | the bytes of `partition.dat`, as hex |
| `minmax` | repeated: name of a `minmax_*.idx` file, its bytes as hex |
| `checksum` | exactly the string of `getTotalChecksumHex`: 32 **upper-case** hex digits. To readers it is only a string to compare |
| `invalidated columns` | optional, only for `packed`, never for a patch part, whose block numbers are its content: the content of `invalidated_system_columns.txt`, as one escaped string that is not empty. No `blob` has this path |
| `created` | Unix time, only for information |
| `storage` | `packed` or `full` |
| `head` | two offsets in `data.packed`: end of the files that are read to open the part (section 4), end of marks and primary index. `0` and `0` for `full` |
| `metadata hash` | `sipHash128String` of `SipHash.h`: the hash with the key 0, 0 as a number, highest digit first. `getSipHash128AsHexString` and `hex(sipHash128(...))` in SQL write its bytes in the other order. It is the hash of the bytes that are read to open the part, as 32 lower-case hex digits: `data.packed` up to the first offset of `head`, or the whole manifest object (section 4) |
| `projection` | repeated, only for `packed`, exactly one for each `blob` with the path `<name>.proj/data.packed`: the name, the end of the files in this archive that are read to open the projection (above 0 and not above the size of the blob), and their hash as in `metadata hash` (section 4) |
| `own blobs` | number of blobs of this uid, the manifest included |
| `blob` | repeated: object key without the disk prefix, size, path of the file inside the part. For a packed part these are `data.packed`, `<projection>.proj/data.packed` for each projection, and the few files that packed storage writes separately |
| `manifest` | object key, size; instead of `blob`. Format below |
| `own bytes` | total size of the blobs of this uid |
| `dep` | repeated: uid, incarnation, `own blobs` and `own bytes` of another owner |

Required: all except `partition` and `minmax` (both absent without a partition key), `projection` (absent without a projection and for `full`), `blob` and `manifest` (exactly one kind of them), and `dep`.

**Log entry:** `type`, `epoch`, `id` (uid or fence id of the commit), `resolved` (four fields: the marks for `i`, `u`, `m` and `c`), `replica`, `created`, all required, then as needed:

| Key | Value |
|---|---|
| `token` | repeated: deduplication hash, exactly the name of the node under `deduplication_hashes` that the same multi creates |
| `void` | repeated: partition, first block, last block |
| `cross` | fence id of a move between two tables, incarnation of the other table |
| `metadata`, `columns`, `metadata version` | the full new schema |
| `mutation` | id, the full text of the mutation entry as an escaped string |
| `forget mutation` | repeated: id of a mutation that was killed, or is done and no longer kept |
| `closed` | an epoch |
| `remove` | repeated: part name, uid, `own blobs`, `own bytes`, then four fields for each `dep`: uid, incarnation, `own blobs` and `own bytes` |
| `detach` | repeated: like `add`, but the value is the uid and the record goes to `detached` |
| `add` | repeated: the part name. The lines of the part record follow, without `format version`, up to an empty line. Its `name` has to be equal. Only here a record may have the optional key `small files`: the small metadata files as one escaped string, which are `data.packed` up to the first offset of `head`, or the manifest object |

| `type` | Written by | Keys |
|---|---|---|
| `create` | `CREATE`, always entry 0 | `metadata`, `columns`, `metadata version` |
| `insert` | insert | one `add`, `token` |
| `update` | lightweight update | `add`: 1 to 1,000 patch parts, several of them can belong to the same original partition |
| `attach` | `ATTACH`, `RESTORE` | one `add`, and `remove` of the detached record if there was one |
| `merge` | merge, TTL merge, `OPTIMIZE` | `remove`, and one `add`, or none if no row is left |
| `mutate` | mutation of one part | one `add`, one `remove` |
| `drop` | `DROP` and `TRUNCATE`, `DROP DETACHED` | `remove`, `void` |
| `detach` | `DETACH`. If there is nothing to detach, proven by the same fresh read as for `DROP PARTITION`, nothing is committed | `remove`, `detach`, `void`, each at least once |
| `replace` | `REPLACE` and `ATTACH PARTITION FROM` | `add`, `remove`, `void` |
| `move out` | `MOVE PARTITION TO TABLE`, in the source | `remove`, `void`, `cross` |
| `move in` | the same, in the destination | `add`, `cross` |
| `alter` | `ALTER` | `metadata`, `columns`, `metadata version`, and `mutation` if there is one |
| `mutation` | `UPDATE`, `DELETE`, `MATERIALIZE` and similar | `mutation` |
| `forget mutation` | `KILL MUTATION`, the cleaner | `forget mutation` |
| `close epoch` | the cleaner, a join, a clean shutdown | `closed` |
| `empty` | the cleaner | none |

**Details of entries**

- `id`: its epoch equals `epoch`. For `insert`, `attach`, `merge` and `mutate` it is the uid of the one added part. For all others it is a fence id, which is taken from the counter `f` even if the fence is a block number node. So it is for an `update`: it can add several parts, and it always has several block numbers, so its fence is in `attempts`.
- Kinds of added parts: `i` in `insert`, `u` in `update`, `m` in `merge` and `mutate`, and `c` in `attach`, `replace`, `move in` and `detach`. `RESTORE` writes `attach` entries, so its parts have the kind `c` with own blobs.
- **Every part that an entry adds has a uid of the `epoch` of that entry**, in each `add` and each `detach`. The commit only proves that the epoch of its author is open. A uid of another epoch can be final already (section 10), and then its blobs may be deleted while the commit succeeds. For one part this follows from `id`, but `update`, `replace`, `move in` and `detach` can add several.
- **Where a removed part was is not written down, it follows from the entry:** a patch part is always live. In an `attach`, the removed part was in `detached`, and in a `drop` without `void` lines too. In every other case it was in `parts`. The commit removes `detached/<uid>` or `parts/<name>` by this rule, and a replica that applies the entry, the cleaner and an audit use the same one. A writer that breaks it, for example with a live clone in a `drop` without its `void` range, finds no node and is refused.
- Part names in one entry fit together: `merge` and `mutate` follow the rules of a job, with `remove` as inputs and `add` as target. The part of an `insert` has one block and no mutation, and its level is 0, or 1 if the rows were merged on insert already (`optimize_on_insert`, the default for `ReplacingMergeTree` and similar). Each part of an `update` is a patch part: its partition id begins with `patch-`, it has one block and level 0, and **always a mutation**: the block number that the `UPDATE` itself has in the **original** partition of this part (`ReplicatedMergeTreeSinkPatch::getDataVersionInPartition`). It is never 0, because the rows it changes were inserted under a lower number. Its own block number comes from the partition `patch-<...>`. Parts of one entry that belong to the same original partition have the same mutation and different blocks. No other new part has a mutation in its name, except the result of a merge or mutation. The **added** parts of `attach`, `replace` and `move in` have one block and no mutation, with any level (section 7 says when it has to be 0), and are never patch parts. This says nothing about the removed ones: detaching `all_1_2_2_3` and attaching it as `all_4_4_0` or `all_4_4_2` is an ordinary case. In a `detach`, each `detach` record has the name of the `remove` line at the same place. In `detach`, `replace` and `move out`, every removed part lies inside one `void` range of its partition, except patch parts. **A `drop` removes live parts or detached ones, never both.** With `void` lines it removes live parts, and each of them lies inside one range, except patch parts. Without `void` lines, either all removed parts are patch parts, which are live, or all of them were detached (`DROP DETACHED`). Every detached record has a uid of the kind `c`, so any other kind is an error there.
- A `drop` has at least one `remove` or one `void`.
- A `merge` without `add` has the uid of its job as `id`, like every merge. The rules for its inputs are the same, and the rules for the target do not apply. A `mutate` always has an `add`, also if it has deleted all rows. The empty part is removed afterwards by such a `merge` with this one input (section 9).
- Lists may be empty where the operation allows it: no `token` without deduplication, no `remove` and `void` for `replace` into an empty partition, no `remove` for `DROP PARTITION` of an empty partition (the `void` range is still written), no `void` for `DROP DETACHED`.
- The id of a mutation is the name of its node, always with 10 digits, also in log entries.
- All UUIDs are 32 lower-case hex digits without hyphens: incarnation, epoch, `root id`, `server` and `table uuid`.
- A `blob` line has the full key, so its shard does not have to be computed. Only the keys of removed or referenced uids are computed, and the number of shards then comes from `<root>/tables` or `<root>/dropped_tables` of the owner's incarnation, which exists as long as it owns a blob. A codec checks the structure of a key. Whether the shard is right is a separate check against that number.

A removal needs no manifest: the keys of the uid are its prefix and the blob numbers from 0 to `own blobs` - 1. That keeps the entry of a merge with 100 sources at about 15 KB (*estimate*).

**Object keys**, after the disk prefix:

| Object | Key |
|---|---|
| Blob | `<shard>/<incarnation>/<epoch>/<kind><counter>/<number>` |
| `table` object | `recovery/<incarnation>/table` |

Incarnations and epochs are 32 lower-case hex digits. `<shard>` is `crc32(uid) % shards` as two lower-case hex digits, `crc32(T)` has eight. Both use the CRC-32 of zlib over the UTF-8 text.

**`retired/<uid>`** needs only what is left to do, and is built from the `remove` line alone: `uid`, `name`, `own blobs`, `own bytes`, repeated `dep` as in a part record.

**Whose keys a record names**

- A file without an object, because it is empty or stored inline, has no `blob` line. It is a `file` line of the manifest, with size 0 or with its bytes. So a part with such a file always has a manifest, also in packed storage. `data.packed`, also the one of a projection, always has a `blob` line. An ordinary insert in packed storage is not affected, since all its files are in `data.packed`. Only the files that packed storage writes separately (`files_written_separately` in `DataPartStorageOnDiskPacked.h`) and projections lead to more than one object.
- **`invalidated_system_columns.txt` never has an object.** Every part that gets a new block number for old rows has it (`ATTACH`, `REPLACE`, `MOVE`, `RESTORE`), and it is read whenever a part is opened. It says that the stored `_block_number` and `_block_offset` do not count. With a damaged one, an `UPDATE` would find the wrong rows. For full storage it is a `file` line of the manifest, so the hash covers it. Packed storage writes it next to the archive, so there its content is in the record (`invalidated columns`). An object would cost one more `GET` for each such part at each join (found by judge-fable-3).
- The `blob` lines, in the record or in its manifest, name **every** object that holds data of the part, whoever owns it. A clone or a mutation therefore lists the keys of other uids too.
- A manifest is itself an object of the uid that wrote it. It is written last and has the highest number, `own blobs` - 1. It is counted in `own blobs`, but no `blob` line names it.
- A clone needs no manifest of its own. Its record may point to the manifest of another uid and then has `own blobs: 0`. The `uid` line inside a manifest is the uid that wrote it, which can differ from the uid of the record.
- For each key, the manifest's included, the owning uid is either the uid of the record or one of its `dep` lines. Each `dep` owns at least one of these keys. Anything else is an error in an audit.

**Manifest object:** `format version`, `uid`, the `blob` lines, one `file` line (name, size) for each small file, one empty line, then the bytes of the small files in the same order without separators.

**Other records.** Each starts with `format version`, except where the table says otherwise. Keys are required unless marked.

| Node | Keys |
|---|---|
| `format` | `layout version` (1), repeated `feature` (none in version 1) |
| `metadata`, `columns` | the text of `ReplicatedMergeTree`, without `format version` |
| `epochs/<e>` | `replica`, `server` (server UUID), `host`, `supported layout` (this version writes 1), repeated `supported feature`, `created`, `session timeout` (the one that Keeper has granted to the session in which the owner joined, in milliseconds), and optionally `data directory` (32 hex digits, section 8). A reader accepts every layout from 1 on and every feature here, since they only say what **another** server can do |
| `epochs/<e>/active` | `server` |
| `epochs/<e>/alive` | empty |
| `closed_epochs` | repeated `epoch`, empty at first |
| `closed_epochs/<e>` | `created` |
| `epochs/<e>/position` | `writes` (raised by each write, starts at 0), `applied`, repeated `in use` (sequence number), `resolved` (four fields, as in log entries) |
| `members/<name>` | `epoch` (the last one, open or closed), `server`, `table uuid` (never zeros, such a record is invalid), and only if the table was in a `Replicated` database at the last join `database replica` (the path of the database in Keeper, the shard and the replica, none of them empty). The path and not the name of the database, because `RENAME DATABASE` changes only the name |
| `deduplication_hashes/<hash>` | `name` (part), `uid`, `block`. Always the inserted part, also after it was merged: a uid of the kind `i`, and a name with the one block `block`, no mutation, and level 0 or 1. Exceptions exist only in a table with the recovery feature, see "Tokens after a recovery" in `RECOVERY.md` |
| `jobs/<partition>`, `epochs`, `parts`, `log`, `members`, `detached`, `retired`, `attempts`, `block_numbers` | empty |
| `jobs/<partition>/<fence id>` | `type` (`merge` or `mutate`), `uid`, `target` (part name), repeated `input` (part name), `created`. The uid has the same epoch as the fence id: a part of an earlier epoch is never committed under a later one. `input` lists exactly the parts that the commit removes. They are in the partition of the node, like `target`. Patch parts that the job only reads are not listed. `merge`: at least one input, in the order of their blocks and without overlap. The first block of the first and the last block of the last one are those of `target`, its level is above theirs, and its mutation is not below theirs. `mutate`: one input with the same blocks and level, and a lower mutation |
| `attempts/<fence id>` | `type` (as in the log), `created` |
| `block_numbers/<partition>` | `base`, repeated `void` (first block, last block) |
| `block_numbers/<partition>/block-<n>` | the existing text `operation: N` of `CommittingBlock`, without `format version`. `NewPart` for everything that adds a part, `Update`, `Mutation`, and `Unknown` for drops, which add none. Read it with the strict `deserializeCommittingBlockOpFromBuffer` and refuse trailing bytes: the string helper turns malformed text into `Unknown` |
| `mutations` | `next`, and optionally `altered`: a number above 0, never written as 0. It is missing until the first `ALTER` with a mutation and never removed or lowered after that |
| `mutations/<n>` | the text of `ReplicatedMergeTreeMutationEntry`, without `format version` |
| `cleaning` | repeated `uid`. Each has a record in `log` or `retired`, as long as the table is not being dropped |
| `cleaner` | `epoch` of the holder |
| `last_cleaning` | `finished` (the end of the last round without an error, in seconds since 1970, missing if there was none yet), `replica` (the last one that has cleaned), `error` (of its round, missing without one, never empty, at most 1,000 bytes). The node is created by the first round. If its content is damaged, the next round without an error replaces it |
| `recovery` | `generation`, `state`, `position`. In this document only 0, `off` and 0 |

**First values.** `CREATE` writes entry 0, and `closed_epochs/<author>` for its author (section 7). A replica that joins writes `applied: -1`, which means that nothing is applied, and `resolved` with four zeros. After reading the part set it continues from the head it saw, and it writes its position at the end of the join. Counters start at 0, and a mark is the next counter to be given out when nothing is open. `mutations` starts with `next: 0`.

`refs/<owner>/<referrer>`: `incarnation` and `T` of the referrer, `own blobs` and `own bytes` of the owner, all required. `tables/<incarnation>` and `dropped_tables/<incarnation>`: `T`, `incarnation`, `root id`, `object storage` (type, such as `s3`), `endpoint` (without the bucket), `bucket`, `prefix`, `shards`, all required.

**Identity records.** All use the general rules of this section, so each starts with `format version`. All keys are required, and none of these records ever changes.

| Record | Keys |
|---|---|
| `<root>/id` | `root id` (32 hex digits) |
| `T/table-<incarnation>`, and `T/dropping-<incarnation>` with the same content | `incarnation`, `root` (the path of `<root>`), `root id`, `shards` |
| `<root>/tables/<incarnation>`, `<root>/dropped_tables/<incarnation>` | see above |
| object `recovery/<incarnation>/table` | `incarnation`, `T`, `root`, `root id`, `shards`, `created` |

An audit compares them: `incarnation` equals the one in the path or key, and `T`, `root`, `root id` and `shards` are equal wherever they occur. Any difference is an error, because it means that two tables or two Keepers use the same place.

**What must exist**, for an audit with no traffic: each blob of a live, detached or retired record and of a removal in the log, except uids listed in `T/cleaning`, whose blobs may be missing; a reference for each `dep` of those records; a referrer for each reference. A node that disappears while the audit reads means that the audit has to start again.

- **The blobs of a uid live and die together.** They are never deleted one by one. So as long as `<root>/refs/<uid>` has a child, all blobs of the uid from 0 to `own blobs` - 1 must exist. The number is in each reference, so this can be checked even when the owner's table was dropped and only removals refer to the uid. The numbers in all references to one uid have to be equal.
- **The `table` object** exists for every incarnation in `<root>/tables`.
- **The end of a dropped incarnation.** When no blob is left and the quiet period has passed, first the `table` object is deleted, then the node `<root>/dropped_tables/<incarnation>`. After that, any object with this incarnation is an orphan.
- **Gaps in the log.** Entries are deleted one by one when they are drained, so an old entry can stay while newer ones are gone, for example while a long query uses its parts. Let `L` be the lowest `applied` of all open epochs that have one of 0 or more, and the position of `T/recovery` if it is not `off`. An epoch with -1 is joining, or its process died while joining. It holds back all cleaning from then on, but older entries can have been removed before, so it says nothing about them. If no epoch has a position yet, only the newest entry has to exist. Every entry after `L` up to the newest exists, without a gap. If such an entry adds a part that is not live, a later entry in the log removes it. For entries up to `L` nothing can be concluded from a missing entry or part.
