# Runbook for `SharedMergeTree`

For the person who operates servers with `SharedMergeTree` tables. Each part says what you see, what it means, and what to do. The statements themselves are explained on the page for users, `docs/reference/engines/table-engines/mergetree-family/sharedmergetree.mdx`. The reasons are in `ARCHITECTURE.md`.

**State on 2026-12-27.** The engine is not finished. The formats are frozen, except for tables that were created with recovery (`shared_merge_tree_recovery_period_seconds` above 0, it is 0 by default): later versions refuse them. If ClickHouse Keeper has lost its data, only a table that was created with recovery can be restored. The part of this text about backup follows when it works. Numbers without a source are defaults of settings. Measured ones say when and how.

## Never do this

- **Never delete or change objects in the bucket by hand**, and set no lifecycle rule that expires objects. The names of the objects do not show which ones are needed. A rule that aborts incomplete multipart uploads is right and useful.
- **Never change nodes in ClickHouse Keeper by hand.** For a replica that is gone there is `SYSTEM DROP REPLICA`.
- **Never restore ClickHouse Keeper from a snapshot while servers with these tables run**, see "Keeper has lost data".
- **Never start a copy of a server beside the original**, for example from a snapshot of its disk or of the whole virtual machine. The copy has the identity of the original.
- **Never change `shared_merge_tree_root_path`** while there are tables.

## Before the first table

- **ClickHouse Keeper** 26.8 or newer on all nodes. With older ones, the others can take a server that is alive for a dead one while Keeper is short of memory. The feature flags `multi_read`, `check_not_exists`, `create_if_not_exists` and `check_stat` have to be on. `CREATE TABLE` checks them.
- **The clocks of the Keeper nodes** have to be synchronized. The time for which removed data stays is measured with them.
- **The bucket:** all servers use the same bucket and prefix, and nothing else writes there. Prepare a policy that denies `DeleteObject` for this prefix, so that you can switch it on within a minute. Versioning of the bucket is the only way back for an object that was deleted.
- **`background_schedule_pool_size`** stays at its default of 512 or above. With 16 threads and 1,000 tables, merges of all engines on the server fall behind (measured 2026-12-27).
- **Many tables on a server:** with about 1,000 tables, set `tables_loader_foreground_pool_size`, `tables_loader_background_pool_size` and `database_catalog_shutdown_table_concurrency` to 32. A server starts and stops only as many tables at once as these pools have threads, by default one for each CPU, and a table of this engine spends this time waiting for Keeper. The numbers are in "Start, stop and update". Fewer tables were not measured.
- **No `compatibility` below 26.9 in the profile of the users.** It turns off `load_marks_asynchronously`, and below 27.1 also `load_primary_index_asynchronously`. Then queries that are not in the cache wait for one request after the other. Measured on 2026-12-27 with 26 ms for each request: 4.4 s instead of 0.4 s for a query over many columns. If an older `compatibility` is needed, set both to `1` explicitly.
- **Monitoring:** the alerts of the next part.

## Alerts

The metrics are the maximum over all tables of a server. So take the maximum over the servers, not the sum.

```sql
SELECT metric, value FROM system.asynchronous_metrics WHERE metric LIKE 'SharedMergeTreeMax%' OR metric = 'ReplicasMaxAbsoluteDelay'
UNION ALL
SELECT metric, toFloat64(value) FROM system.metrics WHERE metric = 'ReadonlyReplica';
```

| Alert | For | What it means | Go to |
|---|---|---|---|
| `ReadonlyReplica` above 0 | 5 minutes | tables take no inserts on this server | "A table is readonly" |
| `ReplicasMaxAbsoluteDelay` above 300 | 5 minutes | the server does not follow the others, its queries miss new rows | "A replica is behind" |
| `SharedMergeTreeMaxUnopenedParts` above 0 | 15 minutes | parts cannot be read from the object storage | "Object storage is away or slow" |
| `SharedMergeTreeMaxLogEntries` above 10,000 | 15 minutes | something holds back the cleaning. Inserts are delayed at 100,000 and refused at 200,000 | "The log grows" |
| `SharedMergeTreeMaxTimeSinceCleaning` above 86,400 | at once | nothing was deleted for a day, the bucket grows | "The bucket grows" |
| `SharedMergeTreeMaxObjectsDeletedInHour` far above the usual | at once | a large partition was dropped, or something deletes too much | "Too much is deleted" |
| `SharedMergeTreeMaxUnresolvedAttempts` above 0 | 30 minutes | it is not known whether some inserts were committed | "Keeper is away" |
| a row in `system.shared_merge_tree_dropped` that is older than 10 days, or has the state `removing records` for more than two hours | | the objects of a dropped table stay | `last_error` there, on all servers. If the server that has dropped the table never comes back, another one with a table on the same disk finishes the drop. If the error says that the object `recovery/<incarnation>/table` is missing, first find out whether the disk leads to the right service and bucket. **Only if the data is really gone,** write the object `recovery/<incarnation>/end` next to it by hand, with the three lines `format version: 1`, `decision: dropped` and `root id: ` with the one in the node `<root>/dropped_tables/<incarnation>`. The last line needs its line break too, otherwise the object counts as damaged. Then the path is free again. If objects of the table are still there, they and the row stay |

The times and the 300 seconds are a proposal and have not been tried in operation.

## Start, stop and update

- **Stop a server** with `SIGTERM` (`systemctl stop`), not with `SIGKILL`. Then it leaves all tables properly, and the next start has nothing to wait for. Give it 120 seconds before anything kills it, for example with `terminationGracePeriodSeconds` in Kubernetes, where the default is 30. With 1,000 tables on one server with 8 CPUs, 35 stops took 1.1 to 7.6 s (measured 2026-12-29, release build, two shared machines). On one of the machines the median was 3.1 s with the default of `database_catalog_shutdown_table_concurrency` (7 stops) and 1.3 s with 32 (8 stops). A stop writes to Keeper for each table, so a slow Keeper makes it longer. Several servers were not measured.
- **After a crash or `SIGKILL`:** start it again on the same machine with the same data directory. It loses nothing and takes its tables back. If the machine was restarted, or the data directory is on another machine, each table first makes sure that the old process is gone, which takes up to 40 seconds with the default session timeout.
- **It is ready** when this returns 0:

```sql
SELECT count() FROM system.replicas WHERE engine LIKE 'Shared%' AND (is_readonly OR absolute_delay > 10);
```

  With 1,000 tables it took about 2.5 minutes after a `kill -9` until all of them took inserts again (measured 2026-12-27 on a machine under high load). After an orderly stop it is much shorter. Seconds from the start of the process until all 1,000 tables could be written, median, smallest and largest value (measured 2026-12-29, one server with 8 CPUs, release build, Keeper on the same machine, two machines that others used too):

| `tables_loader_*_pool_size` | merges are switched off | merges are on |
|---|---|---|
| default, here 8 | 11.5 (6.2 to 20.5, 14 starts) | 13.6 (10.3 to 32.2, 12 starts) |
| 32 | 6.3 (3.9 to 10.4, 5 starts) | 12.6 (8.1 to 17.2, 3 starts) |

  With merges on, 3 starts were not enough to show that 32 threads help. The tables look for merges at the same time and ask Keeper too.

- **Several servers:** one after the other. Go on with the next one when the last one is ready.
- **A server that is away for more than 10 minutes** (`shared_merge_tree_inactive_replica_cutoff_seconds`) does not hold up the others any more. When it comes back, it reads the whole list of parts again. Nothing is lost.
- **Update and downgrade:** servers with an older and a newer version can use the same tables, so update one after the other. **You can go back** as long as nobody has used a new feature of the engine that needs another format. The first use adds it to `T/format`, and it needs a setting. After that an older server refuses the table with `UNKNOWN_FORMAT_VERSION` and the name of the feature, and changes nothing. So update all servers and wait some days before you use such a feature. **The files of the parts are not covered by that.** All replicas share them, and for them the rules of ClickHouse for an update and a downgrade apply, as for `MergeTree`. A newer version can write them in a way that the older one cannot read, only because the default of a setting has changed, for example of `serialization_info_version` or `string_serialization_version`, and nothing warns you before. So look for such changes in the release notes before the update, and keep the old values in the section `replicated_merge_tree` of the server configuration, which counts for this engine, until you do not need the way back any more. **Tables that were created with recovery** have to be dropped before the update, with the version that has made them. `SELECT value FROM system.zookeeper WHERE path = '<path of the table>' AND name = 'format'` shows `feature: recovery draft` for them.

## Add, remove and replace a server

- **Add:** create the table on the new server with the same UUID, see "Create a table" on the page for users. No data is copied. Queries are slower until the cache is filled.
- **Remove a server that still runs:** `DROP TABLE` on this server. **Not on the last replica:** that drops the table with its data. So look at `active_replicas` in `system.replicas` first, directly before each `DROP`: it has to be above 1. `total_replicas` is no help here, because the name of a dropped replica stays for 8 minutes (`database_atomic_delay_before_drop_table_sec`), so after the first of two servers it still shows 2. **Not in a `Replicated` database:** there, `DROP TABLE` drops the table on all servers. Stop the server instead, and treat it like one that is gone for good.
- **`DROP TABLE` says that the size cannot be checked:** the replica has not read its parts since the server was started, and the error names the reason. Remove that first if you can. If the table has to go anyway, add `SETTINGS max_table_size_to_drop = 0`. If no other replica is left, this drops the data, too.
- **`DROP TABLE` or `TRUNCATE` in a `Replicated` database with several shards ends with a timeout:** each shard checks its own data against `max_table_size_to_drop`. A server there also refuses, whatever the size is, as long as it has not read the parts of the table, for example right after its start. If another shard refuses, the client only sees the timeout, and the reason is in the log of the servers of that shard. After a while their database goes on without the statement. After `TRUNCATE`, the rows of that shard are still there: repeat it with `SETTINGS max_table_size_to_drop = 0`. After `DROP TABLE`, the table is in the database `<db>_broken_replicated_tables` on each server of that shard and keeps its storage until it is dropped there on each of them, with the same setting.
- **A server that is gone for good:** on another server, first look, then remove it from all tables at once. Otherwise a `DROP TABLE` on the other servers never frees the storage:

```sql
SELECT database, table, total_replicas, active_replicas FROM system.replicas WHERE engine LIKE 'Shared%' AND active_replicas < total_replicas;
SYSTEM DROP REPLICA 'name_of_the_replica';
```

  In a `Replicated` database use `SYSTEM DROP DATABASE REPLICA ... WITH TABLES`. Both statements are refused as long as the server is alive.
- **Replace a server** by a new one with the same name: remove the old name first as above, then create the tables. Otherwise each table waits up to 40 seconds for the old one.
- **The name of a living server was removed by mistake:** `SYSTEM RESTORE REPLICA db.events` on that server, once for each table that is readonly there.
- **The local disk is lost:** no data is lost. Treat it like a server that is gone for good, and replace it.

## A table is readonly

```sql
SELECT database, table, readonly_start_time, zookeeper_exception FROM system.replicas WHERE is_readonly;
```

| `zookeeper_exception` says | What to do |
|---|---|
| that the session has expired, or that Keeper cannot be reached | see "Keeper is away". The table comes back by itself |
| that the name of the replica was removed | `SYSTEM RESTORE REPLICA db.events`, once for each such table |
| that the table was lost and recovered | the server has not been restarted since. Restart it, or use `DETACH TABLE` and `ATTACH TABLE`, and then `SYSTEM RESTORE REPLICA db.events`. Do not drop the table |
| that the table was dropped, or that there is another one at the path | this replica is a leftover. Drop it here, after you have made sure that nobody needs it |
| an unknown format or an unknown feature | the server is older than the table. Update the server. Do not drop the table |
| damaged data (`CORRUPTED_DATA`) | stop the deletion ("Too much is deleted", step 1) and ask somebody who knows the engine. Do not drop anything |
| another error, for example of the object storage | remove its cause. The table tries again by itself, with pauses that grow up to 15 minutes. `zookeeper_exception` shows when the next attempt is. `DETACH TABLE` and `ATTACH TABLE` try at once |

## A replica is behind

```sql
SELECT database, table, absolute_delay, log_max_index + 1 - log_pointer AS entries, last_queue_update, last_queue_update_exception
FROM system.replicas WHERE engine LIKE 'Shared%' ORDER BY absolute_delay DESC LIMIT 10;
```

- **`last_queue_update_exception` is not empty:** the server cannot apply an entry, for example because it does not know a function in the structure of the table. Update it, or bring its configuration in line with the others. It goes on by itself, no entry is skipped.
- **It is empty, and all tables are behind:** the server or Keeper is overloaded. Look at the threads of the pool that applies the logs (metrics `BackgroundSharedMergeTreeSchedulePoolTask` and `BackgroundSharedMergeTreeSchedulePoolSize`) and at the latency of Keeper.
- A query that has to see all acknowledged rows can ask for it with `select_sequential_consistency = 1`.

## The queue of a `Replicated` database stands still

```sql
SELECT database, shard_name, replica_name, max_log_ptr - log_ptr AS entries FROM system.database_replicas WHERE max_log_ptr > log_ptr;
```

If this stays the same for some minutes, look in the log of that server for `The queue of the database stands still at the entry`. The message names the statement, the table and the error. All later statements of the database wait behind it on this server. The entry is not skipped, because no replica of the shard has executed it, and the shard would lose the change.

- **`The ALTER has to wait for the ... mutation`:** wait for this mutation, or remove it with `KILL MUTATION` on a server of the shard.
- **The table is readonly:** see "A table is readonly".
- **The statement can never succeed there:** stop the server, run `SYSTEM DROP DATABASE REPLICA` on another one, **without `WITH TABLES`**, start the server, and run `SYSTEM RESTORE DATABASE REPLICA` there. The tables keep their data. The shard does not have the change then, so repeat an `ALTER` with `IF NOT EXISTS` or `IF EXISTS` on a server of a shard that has it. Until then an `ALTER` of this table on a server of the shard is refused.
- **You have removed the mutation of a `MODIFY COLUMN` with `KILL MUTATION`, because its values cannot be converted:** the table has the new type, but its parts still have the old one, and every later mutation of these parts fails. Repeat the missed statements first, for example the `DROP COLUMN` of this column, and only then use the next `UPDATE` or `DELETE`.

## Keeper is away

**What you see:** inserts wait and then fail, `is_readonly` is 1. Queries go on and show the state from before. Running merges finish and are committed later.

1. Repair Keeper. **Do nothing with the tables:** no `DETACH`, no `DROP`, no restart. None of it helps, and a restarted server cannot read its tables until Keeper is back.
2. When Keeper is back, the tables come back by themselves. Check it with the query of "Start, stop and update".
3. An insert that ended with `UNKNOWN_STATUS_OF_INSERT` may have been committed or not. Repeat it with the same data: the deduplication drops it if it is there already. `SharedMergeTreeMaxUnresolvedAttempts` goes back to 0 when every such case is resolved.

**Keeper is short of memory** (its log shows refused requests, `max_memory_usage_soft_limit`): it refuses inserts, but still accepts what frees memory. Raise the limit or the memory of the nodes. Then look for the reason: "The log grows".

## Keeper has lost data

This means: all nodes lost their disks, or Keeper was restored from an older snapshot. If only the nodes of some tables are gone, see the end of this section.

1. **Deny `DeleteObject`** for the prefix in the policy of the bucket. Do this first.
2. **Stop all servers** with these tables. Do not drop anything, also not later.
3. Keep everything as it is: the bucket, the disks of the servers, and what is left of Keeper.
4. **Tables without recovery cannot be restored.** Their objects are still there, but the list of the parts is not. Ask somebody who knows the engine before you go on.
5. **Tables with recovery** (created with `shared_merge_tree_recovery_period_seconds` > 0): wait five minutes after the last server has stopped. Start a new, empty Keeper, then the servers. A server that was not stopped cannot connect to it: Keeper refuses clients that have seen newer transactions, and the server says that all connection tries have failed. Restart it. `SELECT * FROM system.shared_merge_tree_recoverable` shows what can be restored, and up to which moment.
6. On one server, for each of these tables: `SYSTEM RESTORE REPLICA db.table`. If no server has the definition of the table any more, look at the statement in `attach_query` and run it first. The statement refuses if the table seems to be in use under another Keeper. Then find out why, because this server may have the wrong configuration. Do not add `FORCE` to save time: afterwards the table is readonly for good wherever it was in use.
7. Then run the same statement on the other servers. On a server that was not restarted since the loss, it refuses until you restart it or use `DETACH TABLE` and `ATTACH TABLE`. These alone are not enough: the table stays readonly without the statement. **Until another server has run it, the first one is the only replica, so a `DROP TABLE` there deletes the data for all of them.** Compare the number of rows with what you expect. **The rows of inserts of about the last 30 seconds before the loss are not in the table**, because nobody knows whether these inserts were confirmed. `SELECT name, partition_id, bytes_on_disk, reason, modification_time FROM system.detached_parts WHERE reason LIKE 'unconfirmed%'` shows them. With the reason `unconfirmed-duplicate`, the table knows all deduplication tokens of the insert. Then it most likely has the rows already. Only if the same data was inserted on purpose a second time, after the deduplication window, are they missing. If the clients still have the data, let them repeat these inserts first. Then stop the merges on every replica, attach the parts one by one with `ALTER TABLE db.table ATTACH PART 'name' SETTINGS allow_attach_unconfirmed_parts = 1`, and look for rows that are there twice. A detached part cannot be read before that. A part whose insert was repeated is refused (`INSERT_WAS_DEDUPLICATED`). If the message says that the table knows all of its tokens, drop the part with `ALTER TABLE db.table DROP DETACHED PART 'name' SETTINGS allow_drop_detached = 1`. **If the table knows only some of them, do not drop the part.** An asynchronous insert can have the rows of several clients in one part, and the rows of those that have not repeated their insert are only there. Attach it with `SETTINGS allow_attach_unconfirmed_parts = 1, deduplicate_insert = 'disable'`, and delete the rows that are there twice. **This only works with deduplication and only while the tokens are kept** (`replicated_deduplication_window`). Otherwise look for double rows after each part. Most parts with `unconfirmed-closed` are inserts that have failed. If an `ALTER` was lost too, the message says so. Repeat it first, exactly as it was. Mutations that were running go on.
8. Allow `DeleteObject` again after all tables are compared.
9. The objects that only the lost table had stay in the bucket. When you are sure that you need nothing from it, run `SYSTEM RELEASE LOST TABLE db.table` once for each recovered table. After one day (`shared_merge_tree_dropped_tables_lifetime`) they are deleted for good, also rows that only servers with the old Keeper have accepted. Until then, `system.shared_merge_tree_dropped` lists the lost table. The table that uses its objects needs no change.
10. If you need a new, empty table in the meantime, give it another path. `CREATE TABLE` refuses the old path if the lost table was created with recovery. Without recovery, it accepts the path, and then the old table is hard to find.

An older snapshot is no help on its own: it does not know the newest parts, and it names parts whose objects are deleted already.

**Only the nodes of some tables are gone,** for example because somebody has removed them, and the other tables work. Do not start an empty Keeper, because then all tables lose their last inserts.

1. Deny `DeleteObject` as above. Make sure that this is the Keeper that the tables have always used, and not a copy of it.
2. On each server that has such a table: `DETACH TABLE db.table` and `ATTACH TABLE db.table`, or restart the server. In a `Replicated` database only a restart is possible.
3. On one server: `SYSTEM RESTORE REPLICA db.table FORCE`. Here `FORCE` is right: without it, the statement refuses as long as any server uses another table of this Keeper. Then go on with step 7.

## Object storage is away or slow

**What you see:** inserts fail with an error of S3, before anything is in the table, so they can be repeated. Queries on data in the cache work, others fail and name the part. New parts are not opened (`SharedMergeTreeMaxUnopenedParts`).

1. Look at the reason:

```sql
SELECT database, table, name, open_exception FROM system.virtual_parts WHERE NOT is_open LIMIT 10;
```

2. **Throttling** (`SlowDown`, 503): the servers wait and try again by themselves. Fewer and larger inserts help.
3. **403:** the credentials or the policy of the bucket. If you have denied `DeleteObject` yourself, only the cleaning fails with 403, and that is intended.
4. **A single part cannot be read, and all others can:** stop the deletion first, then look for the object in the bucket. `ALTER TABLE ... DETACH PART` takes the part out of the table, so that queries work again without its rows.
5. When the storage is back, look for tables that are still readonly.

## Merges fall behind

The number of active parts keeps growing. Check the running merges on all replicas. Any of them can take a job for the table.

```sql
SELECT hostName(), result_part_name, num_parts, elapsed, progress
FROM clusterAllReplicas('my_cluster', system.merges)
WHERE database = 'db' AND table = 'events' AND NOT is_mutation
ORDER BY elapsed DESC;
```

If the part log is enabled, look for the start and finish of each job on the same server. Allow for the time it takes to flush the log.

```sql
SELECT hostName(), event_time_microseconds, event_type, part_name,
       length(merged_from) AS inputs, duration_ms, size_in_bytes,
       ProfileEvents['DiskS3GetObject'] AS gets, error
FROM clusterAllReplicas('my_cluster', system.part_log)
WHERE database = 'db' AND table = 'events'
  AND event_time >= now() - INTERVAL 15 MINUTE
  AND event_type IN ('MergePartsStart', 'MergeParts')
ORDER BY event_time_microseconds DESC
LIMIT 100;
```

- **Long gaps before jobs start.** Check whether merges were stopped, whether parts are eligible to merge and whether other tables occupy the background pool.
- **Long jobs.** Compare `duration_ms` and `gets` on the finish records for merges of similar size. A replica with cold inputs may fetch each part from object storage. Check for throttling before increasing concurrency.
- **One job takes nearly all the parts and other cores are idle.** Try a smaller `max_parts_to_merge_at_once` on a test table. Several disjoint merges can then run together. Compare the time to drain the backlog, the parts left and the sum of `size_in_bytes` over successful merges, including later merges of their output. Smaller jobs can cost extra rewrites. This setting does not limit `OPTIMIZE FINAL`.

## The log grows

Every change of a table is an entry in Keeper. The cleaner removes an entry when every replica has applied it and the objects of its removed parts are deleted.

```sql
SELECT table, replica_name, state, applied, entries_behind, holds_cleaning, oldest_entry_in_use, last_cleaning_time, last_cleaning_error
FROM system.shared_merge_tree_epochs WHERE database = 'db' AND table = 'events';
```

| You see | It means | What to do |
|---|---|---|
| `last_cleaning_error` is not empty | the cleaner cannot delete | remove the cause it names. If it is the brake or `SYSTEM STOP CLEANUP`, switch the deletion on again |
| the same replica has `holds_cleaning = 1` and the same `applied` for more than a minute | it does not follow | "A replica is behind", on that server |
| an old entry in `oldest_entry_in_use` | a long query or a backup uses old parts | wait, or end the query (`system.processes` on that server) |
| nothing of this, and fewer than 100 entries | the cleaner waits until a round is worth it, up to 40 x `cleanup_delay_period` (20 minutes by default) | nothing |
| nothing of this, and the log goes on growing | more is written than the cleaner removes | `shared_merge_tree_max_deleted_objects_per_hour` (1,000,000) can be too low for this table |

## The bucket grows

```sql
SELECT table, state, waits_for, count(), formatReadableSize(sum(own_bytes)) FROM system.shared_merge_tree_garbage
WHERE database = 'db' AND table = 'events' GROUP BY ALL;
```

- **`waits for age`** is normal: 8 minutes for merged parts, one day for `DROP PARTITION` and `TRUNCATE`.
- **`waits for replicas`:** `waits_for` names them. See "The log grows".
- **`waits for references`:** another part still uses these objects, for example after a mutation. They go with that part.
- **`last_sweep_error` in `system.shared_merge_tree_epochs`:** the daily search for objects that belong to nobody has found more than `shared_merge_tree_max_orphaned_parts_in_sweep` (1,000), and has deleted nothing. After a server was killed during many inserts this can be right. If you do not know the reason, do not raise the setting, and ask.
- **Dropped tables:** `system.shared_merge_tree_dropped`. Their objects stay for one day (`shared_merge_tree_dropped_tables_lifetime`).
- **Detached parts** stay until `DROP DETACHED`: `system.detached_parts`.

## Too much is deleted

If data was dropped by mistake, or if you do not know why objects disappear. **First stop, then think.** Do all three steps, on all servers:

1. Switch on the policy of the bucket that denies `DeleteObject` for the prefix. It works at once, also for a server that you have forgotten.
2. `SYSTEM STOP CLEANUP ON CLUSTER my_cluster`. It ends with a restart of the server.
3. Set `shared_merge_tree_delete_objects` to `0` in the config of every server. It needs no restart. Check it:

```sql
SELECT hostName(), value FROM clusterAllReplicas('my_cluster', system.server_settings) WHERE name = 'shared_merge_tree_delete_objects';
```

   Every row has to show `0`, **and there have to be as many rows as servers**. A server that does not answer is missing, and one that still deletes is enough.

After that:

- **`DROP TABLE` by mistake:** `UNDROP TABLE db.events` on each server on which the table was dropped, within 8 minutes, in an `Atomic` database and only after a `DROP TABLE` without `SYNC`. Do this before the three steps. Later there is no way back.
- **`DROP PARTITION` or `TRUNCATE` by mistake:** "Restore a dropped partition" on the page for users, within one day.
- **`DROP DETACHED` by mistake:** the objects stay for 8 minutes, and after that as long as the deletion is stopped, but no tool brings the parts back yet. Ask somebody who knows the engine.
- **Switch the deletion on again** in the order 3, 2, 1, and look at `last_cleaning_error` after some minutes. **While it is off, every merge leaves an entry in the log of its table.** Inserts are delayed at 100,000 entries and refused at 200,000. With one merge per second in a table, the first limit is reached after a bit more than one day. So watch `SharedMergeTreeMaxLogEntries` as long as the deletion is off.

## Disk and memory of a server

- **The local disk** has the cache, temporary files of queries and merges, and the definitions of the tables. None of it is needed to keep the data. If the disk is full, make the cache smaller (`max_size` of the cache disk).
- **Memory:** each server keeps the list of all parts of its tables, and the primary index of the parts that are read. Measured on 2026-12-27: at most 1.9 GiB for a server with 1,000 small tables under inserts. For tables with many or wide parts there is no number yet.
- **Memory of Keeper** grows with the number of live parts and with the length of the logs.

## What is still missing here

- After a recovery: inserts that the state does not have yet.
- `BACKUP` and `RESTORE`.
- Numbers for memory, disk and Keeper, from the runs of perf and verify.
