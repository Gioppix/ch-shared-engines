# Auditing `SharedMergeTree` test data

Run [reconcile.py](reconcile.py) after each case, including a failed case, before teardown. Stop new writes, heal any partitions and keep Keeper and the bucket available. Use a dedicated test root and a dedicated bucket. The checker reads the whole bucket, including keys outside the disk prefix. A bucket shared with another storage policy will report that policy’s files as orphans.

## Running the checker

Use Python 3.10 or later with `kazoo` and `boto3`. For example, from the repository root, install the tested versions and run the offline regression checks.

```sh
python3 -m pip install --target tmp/smt/reconciler/deps kazoo==2.10.0 boto3==1.45.8
export PYTHONPATH="$PWD/tmp/smt/reconciler/deps"
python3 tests/shared_merge_tree/check_reconciler.py
```

Have the test harness supply these environment variables. Set the executable as the teardown hook, or run `tests/shared_merge_tree/reconcile.py` directly while the services are still up. It never writes to either service and uses unsigned S3 requests. Use only isolated test endpoints.

| Variable | Meaning |
| --- | --- |
| `SMT_KEEPER_ENDPOINTS` | Comma-separated Keeper hosts and ports for a single ensemble. |
| `SMT_KEEPER_ROOT` | Connection chroot, normally `/`. The registry root within it defaults to `/clickhouse/shared_merge_tree`. Override it with `--root`. |
| `SMT_BACKEND_ENDPOINT` | Direct S3 URL to audit, bypassing any fault injection proxy. |
| `SMT_S3_ENDPOINT` | S3 URL used by the server. The registry must match this URL or the backend. The checker never follows an endpoint read from Keeper. |
| `SMT_BUCKET` | Dedicated bucket shared by all tables under the registry root. |
| `SMT_DISK_PREFIX` | Optional common key prefix, empty by default. Override with `--prefix`. |

To test the checker itself, give [check_live.py](check_live.py) a fresh disposable cluster with the same environment variables and an empty bucket.

```sh
export SMT_DISK_PREFIX=smt
python3 tests/shared_merge_tree/check_live.py --disposable
python3 tests/shared_merge_tree/reconcile.py
```

The fixture writes synthetic records, deletes objects and injects inconsistent metadata. It reserves `/audit` and `/clickhouse/shared_merge_tree` within the chroot. It leaves the final state available for the teardown hook. Discard the cluster after the run.

## Interpreting a result

- **Exit 0.** No violations in the observed inventory. By default any orphan fails. With `--gc-seconds N` an orphan no older than `N` seconds is printed as `pending`. Age uses the object's last modification time or the upload initiation time and the test host clock. For data in a dropped table, the interval starts at the later of the drop and object creation. Use synchronized test services.
- **Exit 1.** At least one violation was found. Examples include a missing object, a size mismatch, a stale reference, a log gap above the lowest required position, conflicting part records or an unknown epoch. Missing data never gets a grace period.
- **Exit 2.** The inventory could not be established. Examples include an unsupported layout, malformed record, unfinished drop, missing node or an inventory that keeps changing. Preserve the failure and rerun after resolving its cause. Both nonzero statuses must fail the test.

Servers merge and clean also when nobody uses the tables. If something has changed while the checker was reading, it reads everything again, for at most `--repeat-seconds` (60 by default). The result always comes from a reading in which nothing has changed. A finding about a table that has changed can be false. It is printed to stderr as `not counted` and the next reading decides. A finding about any other table stays, and a malformed record there ends the audit at once.

An interrupted `CREATE` can leave a single S3 `table` object outside both registries. If its root id matches and there are no other objects under this incarnation, the checker prints `unfinished CREATE`. This is informational. A different root id or additional objects make the incarnation `waiting`, which fails the audit. Only cases that deliberately leave such data may use `--allow-waiting`. This excludes the waiting incarnation's data from reconciliation. Unregistered and dropped incarnations fail if either `table-<incarnation>` or `dropping-<incarnation>` exists in Keeper. Use `DROP TABLE ... SYNC` before the audit. An asynchronous drop in an `Atomic` database can leave a live registration until its cleanup runs.

The last replica registers the drop in `dropped_tables`. The final Keeper transaction removes the marker, `format` and the path `T` itself, even if `T` originally existed as an empty node. A later table or namespace can use the same path. If `T` exists, its creation transaction id (`czxid`) must exceed that of every dropped registration at that path. The checker compares creation ids from the same Keeper. Recovery can register a `foreign: 1` incarnation while another table still owns `T`. Supporting that case will require a separate rule for creation ids and recovery markers. Until then the audit rejects such a registration.

A new table registered under this root is audited as usual. On a reused path that has no live registration here the checker inspects only the direct children. A single `table-` or `dropping-` marker of an unknown incarnation may belong to another root and is reported. Multiple markers and recovery markers fail. A `format` node without a table marker fails even on a path known only from an S3 table object.

While `DROP TABLE` deliberately keeps all objects, run the strict audit before the drop. For the separate check after the drop, `--expect-retained-drops` requires a matching `recovery/<incarnation>/table` object for every entry in `dropped_tables`, including empty tables. Only canonical data keys in the right shard under those incarnations can accompany the marker. An epoch known to belong to a live table still fails. The option cannot be combined with a positive GC interval or `--allow-waiting`.

A table with the feature `recovery draft` in `T/format` also has objects below `recovery/<incarnation>/`, see `RECOVERY.md`. The checker reads them with parsers of its own. While `T/recovery` is `on`, `start-<generation>` has to exist and to name an existing state. This state and every other candidate must contain exactly what follows from the creation of the table. A candidate that `start-<generation>` does not name belongs to a slower server and is allowed. The deltas have to form one chain without gaps, and `T/recovery` may be behind its end by one delta. Every entry of a delta that is still in `T/log` must be the same text, byte by byte. The checker folds all entries from the first state on, and every part that is live or detached now, up to the end of the chain, must follow from them. It does not fold the deduplication tokens, and it compares the columns of the first state with the present ones, so it rejects a table with `recovery` after an `ALTER` of its structure. `T/replaced` is allowed only together with the decision `closed` in `generation-<number>`. Then only a join may add its own `close epoch` entry, and no delta may contain that one. A `scratch-<id>` is only printed. While the state is `starting`, a member, an epoch or a second log entry is a violation. Every inserted part must contain `insert_tokens.txt` with the tokens of its log entry, if that still exists. A packed one with several objects must have a manifest as the last object, which names the same objects as its record. Any other object below `recovery/`, and any of these objects for a table without the feature, is an orphan. After a drop, `--expect-retained-drops` accepts the same objects.

If a table in `dropped_tables` was created with recovery, it needs the object `recovery/<incarnation>/end` with the decision `dropped` and the root id of the registration, because `DROP TABLE` writes it first. Its nodes are gone, so the checker knows this from its other objects below `recovery/` or from its entry in the index by path. A table that has only the object `table` there was created without recovery. A live table must not have this object, and a dropped one must not name a successor. If recovery was on, the chain of a dropped table is folded in the same way as that of a live one. Keeper has nothing left to compare it with, but every part that is live or detached at its end must have all its own blobs with the right total size, and so must every part of the same table whose blobs it uses. That is what is needed to bring the rows back. The checker prints `not in the chain of dropped <incarnation>: <uid>` for blobs of a part that no entry adds. They can be of an insert that failed, or of a part that was removed before the base, so this is no violation. After a run without failed inserts it means that entries are missing at the end of the chain. After `shared_merge_tree_dropped_tables_lifetime` a server deletes these blobs, except those that another table uses. The checker does not know the setting. So without `--expect-retained-drops` it also accepts that all blobs of the parts in the chain are gone, except for parts with a reference.

When no blob is left, the server deletes the entry in the index, then the chain, then `table`, and then the node in `dropped_tables`. The checker accepts each state in between, if `start-<generation>` and `end` are there. It prints `pending` for objects of the chain that are still to be deleted, and `late` for those that exist although `table` is gone. When the node is gone, only `end`, `start-<generation>` and `generation-<generation>` may be left. The checker prints them as `permanent` if `end` says `dropped` with the id of this root, and otherwise as orphans. The sign of life of the root, `recovery_cross/<root id>/alive`, stays too. It is one empty object for each root, and the checker prints it as `sign of life` if no table is left.

A table with recovery has an entry `recovery_index/<crc32(T)>/<incarnation>` with its path, at the latest before its first commit after the creation. The checker compares the path and the hash. An entry of an unknown incarnation is an orphan.

The checker prints `not deleted <incarnation> <key> bytes=<size>` for each retained object and `retained incarnations=<count> objects=<count> bytes=<sum>` before the ordinary summary. Compare the list with the expected drops. Without recovery a dropped table has lost its part records, so this check cannot distinguish a committed upload from an abandoned attempt or detect a missing part. Remove the option when deletion is implemented and check for orphans after the cleanup interval.

The checker lists `<root>/creating`. Each fence must be an empty ephemeral node named `create-<number>` with the padding used for sequential nodes. An inventory alone cannot tell whether Keeper assigned that name or the client chose it.

An `unfinished CREATE` notice may persist across audits. Time alone never makes it safe to remove a marker left after a lost reply. The same final inventory can result from removing the registry entry too soon at the end of a drop. To distinguish these cases, observe the order of deletions during the test.

An object of a registered table must come from a known epoch, even if the object is new. Each retained log entry also needs an open or proven closed author. Entry zero has a fresh, closed author and its first fence id. A `close epoch` entry additionally requires proof that its target is closed. The checker recognizes both individual and compacted closure records.

An epoch can close itself. A retained closure rules out later entries by that author and a second closure of the same epoch, even across a gap in the retained log. A closure proof by itself cannot establish this order. The author of entry zero never joins and cannot appear in `members`.

With a positive `--gc-seconds`, the checker also reports objects of unreferenced retired parts and drained removals whose Keeper record is older than the window. An open epoch at `applied: -1` prevents draining. A removal must be applied by every open epoch and absent from every `in use` list. A reference or pin may have gone away recently, so this check can flag a slow test that has just released its last reader. Give the cleaner a full interval after releasing readers before testing for delayed reclamation. Establishing eventual progress requires repeated observations.

A join can start after a cleaner has already recorded a removal in `cleaning`. The join creates the epoch, its position and its sign of life in one transaction. If the position's `czxid` is greater than the last `mzxid` of `cleaning`, a position of `-1` does not invalidate the earlier drain. A later rewrite of `cleaning` can obscure this order. The audit then fails conservatively. An explicit `in use` pin always protects its entry.

The checker reads `<root>/tables`, `<root>/dropped_tables` and `T/members`. Each open epoch must match exactly one registration by replica name and server UUID. The names `dropped` and `replicas` are reserved. A registered replica can retain its last closed epoch. A closed epoch need not have a registration, and a table can have no replicas. The checker requires a nonzero table UUID but cannot compare it with a local table that may no longer exist.

The checker rejects overlapping live table and registry paths. It also checks for components reserved by the protocol and for children called `replicas` or `dropped` directly under a live table or the registry root. These names can cause an older server to treat the directory as a `ReplicatedMergeTree` table. The checker does not scan unrelated ancestors or other engines' directories.

The registration, epoch, `position` and `alive` must persist across session expiry. Each open epoch has a `session timeout` of 1 to 2147483647 milliseconds. Its optional `data directory` is a nonzero identifier of 32 lowercase hexadecimal digits. The checker cannot establish that a process holds the corresponding directory lock. The `alive` node must stay empty and have no children. Its version can increase with every sign of life. If `active` exists it must be ephemeral and name the same server. The checker verifies the session owner field on the same read as the record. A server may support a newer layout or extra features while the table still uses layout 1.

Each live part needs its partition parents. The partition lists under `jobs` and `block_numbers` must match, even for empty partitions. Their corresponding nodes must have the same creation transaction id and the jobs parent must have empty data. These checks detect a missing parent or a separate recreation. They cannot detect simultaneous replacement of both nodes.

The checker reads ephemeral merge and mutation jobs in `jobs/<partition>`. It checks the fence and output identifiers and compares the inputs with the target, both in a job and in a retained log entry. A merge consumes one or more disjoint parts in block order in one partition, keeps the two outer endpoints, raises the level and preserves or raises the mutation version. A mutation consumes one part, preserves its blocks and level and raises the mutation version. A job may lose its inputs before it commits and can outlive its epoch. The checker compares the epoch in the fence and output identifiers. It does not require the job to have an open epoch or a retained closure record. It cannot establish that the selector considered every competing operation. The objects of a running job are in no record yet. The checker waits until the job is gone, and only then they are orphans.

A merge that leaves no rows has no `add` and no `void`. The id of its entry is the uid of the job, which must not occur anywhere else, so objects under it are orphans. Without a reason in the schema, as described for tokens below, such a merge is reported as a loss if an input had rows. This needs the whole log and a table without attached parts, because a lightweight delete in another table can have marked all rows of a part that was attached from there. Otherwise the audit only prints a note.

Every new uid under `add` or `detach` must belong to the author of the log entry. The checker verifies each one, even when the entry id identifies a fence. Removals and dependencies can refer to older epochs.

The four numbers in `resolved` say for each kind of uid that every attempt of the author with a lower number is finished. The author builds an entry while the attempt that it commits is still open. So the counter of an added uid can never be below the mark in this entry or in an earlier entry of the same author. A cleaner relies on the marks when it deletes objects that no record names. The checker does not compare the marks in `position`, because a discarded attempt leaves no record.

An insert adds one block at level 0 or 1. A lightweight update adds one patch block at level 0. Its mutation suffix is the nonzero block number of the update in the original partition. One update adds 1 to 1,000 patch parts, and its entry has a fence id. The patch part gets its own block number in the patch partition, which needs its own pair of parents in `jobs` and `block_numbers`. These names stay with their uids through removal and retirement, even after the original addition leaves the log.

An attach, replacement or move into a table gives each added regular part a single block with no mutation suffix. The audit checks this shape for live clones and removals from the live set. A detach pairs distinct source names with clones in order. A detached part keeps its original name even in retirement, so it may span several blocks or have a mutation suffix.

A detached part with the key `unconfirmed` was made by a recovery from an insert that was not in the recovered state. Only a table with `predecessors` may have one, only below `detached` and in the detached parts of a state, and never in the log. The checker requires a name with one block, above the blocks of all parts that the lost table had in this partition, and either objects of its own or exactly one dependency. Several servers can recover a table at the same time, and only the state of one of them counts. The copies that the others have made of such inserts stay until a sweep deletes them. The checker prints them as `pending copy of a slower recovery` if their epoch was closed before the table was there and is not in the state of the table. Every other copy that no part uses is an orphan.

The prefix `patch-` identifies a patch part. In every part record, including removal and retirement summaries, a uid of kind `u` requires this prefix and kind `i` excludes it. A merge or mutation (`m`) may produce either kind of part. A detached part cannot be a patch. Only recovery can give a patch a new uid of kind `c`, and this audit requires recovery to be off.

Each list of closed epochs, cleaned identifiers, features, job inputs, pinned entries, tokens or forgotten mutations must have distinct members in its own record. Void ranges can repeat or overlap. Extension keys must match `x-[a-z0-9]([a-z0-9 -]*[a-z0-9])?` and their fields follow the same escaping rules as known fields.

## Deduplication tokens

The checker reads every remaining node under `deduplication_hashes`. A token identifies an insert in the same incarnation, with a regular part at level 0 or 1, no mutation and one block equal to the recorded block number. Replacing a void token requires removing and creating the node. A later write to it changes `mzxid` and fails the audit.

If the insert is still in the log, the checker compares the part name, uid, token and creation transaction id. A later retained insert using the same hash rules out the older owner. A surviving original part must have been created in the same Keeper transaction as the token. A token can expire while its insert is still in the log. It can also outlive both the part and the log entry.

For a trimmed insert the token's creation transaction must fit in a gap in the retained log after any earlier use of the hash and before any retained removal or closure of its author. Entry zero can only be a table creation. Each insert takes one log slot. Several tokens of one asynchronous insert must agree on the part and transaction. Two insert uids cannot claim the same transaction, name or block.

An open epoch gives a lower bound on token creation. An individual closure gives an upper bound even after trimming. The compacted list does not give a per-epoch creation id. If one or more retained log entries voided a block with a surviving token, the token must predate the first such entry and the current void ranges must still cover the block. This holds even when a merge changed the uid before the drop. The ranges can merge or overlap. A gap cannot prove what the missing insert contained. Establishing which retries succeeded, and whether a token should have expired, requires the operation history.

A token proves that its insert was committed. Its block must therefore lie in the range of a live part or in a current void range, otherwise the part was lost. This needs no log entry, so it also covers trimmed history. It does not apply if a merge can have left no rows: with a TTL, in a `CollapsingMergeTree`, `VersionedCollapsingMergeTree` or `SummingMergeTree`, with an `is_deleted` column, or with patch partitions. If the audit does not know the engine or a line of the schema, it stops as incomplete, because the check would otherwise be off without a sign. An earlier schema or a mutation can explain it too, so `metadata` and `mutations` must never have been written after the creation of the table. A later merge can span the hole, and then the audit does not see the loss. After a recovery, the mutations of the lost table are not known. So a token from before it only has to have a live part or a void if a part of the first state covers its block.

A replica removes old tokens under the lease `T/cleaner`, also in an idle table. So tokens and the lease can disappear while the checker reads, and another replica can take the lease. New tokens are a change like any other. If the lease exists at the end, it must be ephemeral and name an open or closed epoch. Whoever deletes the objects of a dropped table holds `<root>/dropped_tables/<incarnation>/cleaner`. That node must be ephemeral too, and it is the only child that a dropped incarnation can have. The checker does not read its content.

`T/last_cleaning` says how the last round of a cleaner has ended, and with `swept` and `sweep error` the same for the last sweep of objects without an owner. The checker verifies only the format. Whether a sweep has done its work shows in the objects.

The first lightweight update of a table creates `T/lightweight_updates` and its child `in_progress`. Both persist. The checker expects only ephemeral nodes below them: `lock`, and `update-<number>` for each running update. It does not read the columns that these nodes name.

## Scope

[records.py](records.py) implements the version 1 records needed for the audit independently of the engine. Recovery must be `off` and there are no optional table features. A reference across tables fails the audit. Every assigned blob number counts, even when a file was rewritten and the earlier object no longer occurs in the manifest. Only the exact retired or removed uids listed in `cleaning` may be partly deleted. References and undrained log entries still protect their objects.

A retained addition supplies the full immutable part record, including individual blob sizes or a manifest. The checker compares it with the live or detached record. It verifies log-only `small files` against the manifest bytes or the packed object's prefix. It also reads the bytes that a replica needs to open each part, live, detached or removed but not cleaned yet, and compares their hash with `metadata hash`, and with the `projection` line of each projection of a packed part. The hash function is its own, so a mistake of the engine in the choice of the bytes or in the format shows up here. A later removal or retirement keeps the size checks until cleaning starts. After the addition is trimmed, a removal alone gives only a count and total size. The half-of-owner-bytes rule assumes that merges write new blobs and only mutations borrow blobs among uids of kind `m`.

When the log is complete from entry zero, every recorded part and removal must have an addition. A trimmed log must contain the head, each pinned entry and all entries after the lowest nonnegative applied position. A joining epoch at `-1` provides no evidence about the start of the retained log.

Live parts of the same partition must have disjoint ranges. A merge can span a void block. Neither endpoint of a live part may be void, even for zero rows. Patch partitions have no void ranges. Checking row membership inside a wider range needs the row history.

For `detach`, `replace`, `move out` and a `drop` with void lines, each removed regular part must fit in one void range of its partition, including live clones. A `drop` without void lines removes either live patch parts or detached clones. A single `drop` cannot mix the two sources. If the original addition is retained, it must agree with the source of the removal.

The checker compares two S3 inventories and rechecks the creation, data and child transaction ids and child versions of the Keeper nodes it read. This detects changes during an audit but cannot create an atomic cross-service snapshot. Of the mutation state it checks only the numbers in `mutations`: `altered` is optional, above 0 and never above the version of the node `metadata`. The audit excludes empty `refs/<owner>` directories. Bulk data checksums, row history and recovery after loss of Keeper require separate tests. A successful audit cannot rule out a transient missing blob that was restored before inspection.
