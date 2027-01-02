# Runbook for `SharedMergeTree`

For the person who operates servers with `SharedMergeTree` tables. Each part says what you see, what it means, and what to do. The statements themselves are explained on the page for users, `docs/reference/engines/table-engines/mergetree-family/sharedmergetree.mdx`. The reasons are in `ARCHITECTURE.md`.

**State on 2027-01-02.** The formats are frozen. What was tested and what was not is at the top of the page for users. If ClickHouse Keeper has lost its data, a table can be restored if it was created with recovery, which is the default (`shared_merge_tree_recovery_period_seconds` = 30). All others need a backup: those that were created with 0, or before this was the default. `BACKUP` and `RESTORE` are explained on the page for users. Numbers without a source are defaults of settings. Measured ones say when and how.

## Never do this

- **Never delete or change objects in the bucket by hand**, and set no lifecycle rule that expires **current** objects. The names of the objects do not show which ones are needed. A rule that aborts incomplete multipart uploads is right and useful, and so is one that removes old versions after some days, see `INSTALL.md`, part 4.
- **Never change nodes in ClickHouse Keeper by hand.** For a replica that is gone there is `SYSTEM DROP REPLICA`.
- **Never restore ClickHouse Keeper from a snapshot while servers with these tables run**, see "Keeper has lost data".
- **Never start a copy of a server beside the original**, for example from a snapshot of its disk or of the whole virtual machine. The copy has the identity of the original.
- **Never let a second ClickHouse Keeper with a copy of the data work on the same bucket**, for example in a test environment that was made from snapshots of Keeper and of the servers. Its servers take the objects for their own. They merge, clean up and drop tables by what the copy says, and so they **delete objects that the original tables still need**. That happens without any `DROP`, and the original notices it only when a query fails. For a test environment, use `BACKUP` and `RESTORE` with a bucket of its own. If such a copy has to be started nevertheless, give it a key that can only read the original bucket, and set `skip_access_check` to `1` for this disk in its config. Otherwise its server does not start, because it writes a test object first.
- **Never change `shared_merge_tree_root_path`** while there are tables.
- **No `SYSTEM RESTART REPLICA` in a `Replicated` database** while somebody changes its tables. Restart the server instead.

## Before the first table

- **ClickHouse Keeper** 26.10 or newer on all nodes, best the one of the same build as the servers. An older one does not tell the other replicas about new data. The engine recognizes it by the feature flag `list_with_options`, which it does not have. The flags `multi_read`, `check_not_exists`, `create_if_not_exists` and `check_stat` have to be on as well. All of them are on by default. They are checked at `CREATE TABLE`, at each start of a server and in each new session. If one is missing, `CREATE TABLE` is refused, and a table that exists is readonly and answers no queries, so that nobody sees old rows. Only the Keeper node that the server is connected to counts. So during an update from an older version, a table can be readonly on some of the servers until the last node is updated.
- **The clocks of the Keeper nodes** have to be synchronized. The time for which removed data stays is measured with them.
- **The bucket:** all servers use the same bucket and prefix, and nothing else writes there. Use one name for the bucket in all disks, not also the one of an access point: with two names, the servers think that Keeper has started with an older copy of its data, and never delete anything. Prepare a policy that denies `DeleteObject` for this prefix, so that you can switch it on within a minute. Try it once, and restart a server while it is on. Versioning of the bucket is the only way back for an object that was deleted.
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
| `SharedMergeTreeMaxRecoveryDelay` above 300 | 5 minutes | the object storage does not get the state of a table, or an object of it is damaged. If Keeper is lost now, everything since then is lost or uncertain | the log of the server says which one it is: "Object storage is away or slow", "An object of the recovery is damaged", or "An entry of the log is missing". `zookeeper_exception` in `system.replicas` has the last one, too. **If an object is damaged, the end of this alert does not prove that it is repaired:** a restart ends it, too. Only the state `recoverable` in `system.shared_merge_tree_recoverable` does |
| a row with the state `unknown` in `system.shared_merge_tree_recoverable`. Look once a day, on one server, because the query reads the state of every table | at once | an object of the recovery is missing or damaged. The table works, and `SharedMergeTreeMaxRecoveryDelay` shows it only when a server needs this object. While Keeper has the table, everything can still be saved | "An object of the recovery is damaged" |
| `SharedMergeTreeMaxTimeSinceCleaning` above 86,400 | at once | nothing was deleted for a day, the bucket grows | "The bucket grows" |
| `SharedMergeTreeMaxObjectsDeletedInHour` far above the usual | at once | a large partition was dropped, or something deletes too much | "Too much is deleted" |
| `SharedMergeTreeMaxUnresolvedAttempts` above 0 | 30 minutes | it is not known whether some inserts were committed | "Keeper is away" |
| a row in `system.shared_merge_tree_dropped` that is older than 10 days, or has the state `removing records` for more than two hours | | the objects of a dropped table stay | `last_error` there, on all servers. If the server that has dropped the table never comes back, another one with a table on the same disk finishes the drop. If the error says that the object `recovery/<incarnation>/table` is missing, first find out whether the disk leads to the right service and bucket. **Only if the data is really gone,** write the object `recovery/<incarnation>/end` next to it by hand, with the three lines `format version: 1`, `decision: dropped` and `root id: ` with the one in the node `<root>/dropped_tables/<incarnation>`. The last line needs its line break too, otherwise the object counts as damaged. Then the path is free again. If objects of the table are still there, they and the row stay. If the error says that an entry of the log is missing, see the section about that |
| a Keeper node is away: query 5 in `utils/shared-merge-tree/install/alerts.sql`, once an hour | at once | everything still works with two of three nodes, but the next failure stops all inserts | start the node again. "Start, stop and update" says when it is back |
| less than 10 % of a local disk is free: query 6 there, on every server | at once | the server soon cannot write any more, also not its temporary files for merges | "Disk and memory of a server" |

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
- **The Keeper nodes:** before the servers, because a new server can need something that only a newer Keeper has. One after the other, never two at once: with two of three away, nobody can write. Go on when `SELECT countIf(is_connected), max(synced_followers) FROM system.zookeeper_info` returns 3 and 2. Both numbers are needed: the leader still counts a node for about 10 seconds after it has stopped (measured 2027-01-01). While a node is away, the query can take half a minute. Old and new nodes understand each other as long as `write_snapshot_version` and `write_log_entry_version` keep their defaults. Look into the documentation of ClickHouse Keeper before, because some updates need a version in between. Tried on 2027-01-01 with three nodes while a server inserted: no insert was refused. Both programs had the same Keeper code, so this says nothing about different formats.
- **A server that is away for more than 10 minutes** (`shared_merge_tree_inactive_replica_cutoff_seconds`) does not hold up the others any more. When it comes back, it reads the whole list of parts again. Nothing is lost.
- **Update and downgrade:** servers with an older and a newer version can use the same tables, so update one after the other. **You can go back** as long as nobody has used a new feature of the engine that needs another format. The first use adds it to `T/format`, and except for recovery it needs a setting. After that an older server refuses the table with `UNKNOWN_FORMAT_VERSION` and the name of the feature, and changes nothing. So update all servers and wait some days before you use such a feature. **Recovery is such a feature, and it is on by default:** versions that do not know it refuse every table that the new version creates. So create no tables until all servers are updated and you do not need the way back any more. **In a `Replicated` database one such table stops the older servers:** they execute no further statement of this database, also not for tables of other engines, and the clients get `TIMEOUT_EXCEEDED`. After their update they go on by themselves (measured on 2026-12-31). Some tables of such a database are created without a `CREATE`: each refresh of a refreshable materialized view without `APPEND` makes a new one. If you have such views or cannot wait, set `shared_merge_tree_recovery_period_seconds` to 0 in the section `replicated_merge_tree` of the configuration of the new servers before their first start. Remove it after the last update, and start the servers again. Tables from the time between stay without recovery for ever. **The files of the parts are not covered by that.** All replicas share them, and for them the rules of ClickHouse for an update and a downgrade apply, as for `MergeTree`. A newer version can write them in a way that the older one cannot read, only because the default of a setting has changed, for example of `serialization_info_version` or `string_serialization_version`, and nothing warns you before. So look for such changes in the release notes before the update, and keep the old values in the section `replicated_merge_tree` of the server configuration, which counts for this engine, until you do not need the way back any more. **Tables from a test version with the feature `recovery draft`** are refused. `SELECT value FROM system.zookeeper WHERE path = '<path of the table>' AND name = 'format'` shows it. Drop them with the version that has made them, before the update. The new version deletes the objects of dropped ones, so the update need not wait for that. **While some servers have a version with the draft, create no tables with the new one:** the older servers refuse them.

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
- **Replace a server** by a new one with the same name: remove the old name first as above, then create the tables. Otherwise each table waits up to 40 seconds for the old one. The users made with `CREATE USER` were on the disk of the old server, so create them again, otherwise their clients cannot log in.
- **The name of a living server was removed by mistake:** `SYSTEM RESTORE REPLICA db.events` on that server, once for each table that is readonly there.
- **The local disk is lost:** no data is lost. Treat it like a server that is gone for good, and replace it. Only the users made with `CREATE USER` are lost with it, see above.

## A table is readonly

```sql
SELECT database, table, readonly_start_time, zookeeper_exception FROM system.replicas WHERE is_readonly;
```

| `zookeeper_exception` says | What to do |
|---|---|
| that the session has expired, or that Keeper cannot be reached | see "Keeper is away". The table comes back by itself |
| that the name of the replica was removed | `SYSTEM RESTORE REPLICA db.events`, once for each such table. Until then, queries on this server fail too (`TABLE_IS_READ_ONLY`). But if nobody has removed it with `SYSTEM DROP REPLICA`, Keeper can have started with an older copy of its data, from before this replica was created. Then do not drop the table on any server, because without recovery, the last one that this Keeper knows deletes the data, and see "Keeper has lost data" |
| that there is no table at the path in Keeper | nothing is created there, because Keeper can have lost its data. Do not drop the table. First make sure that the server uses the right Keeper, then see "Keeper has lost data" |
| that the table was lost and recovered | the server has not been restarted since. Restart it, or use `DETACH TABLE` and `ATTACH TABLE`, and then `SYSTEM RESTORE REPLICA db.events`. Do not drop the table |
| that the table was dropped, or that there is another one at the path | this replica is a leftover. Drop it here, after you have made sure that nobody needs it |
| that ClickHouse Keeper 26.10 or newer is required | the server is connected to an older Keeper node, or the feature flag `list_with_options` was turned off in the configuration of Keeper. Update Keeper, or turn the flag on. The table answers no queries until then, and comes back by itself about ten seconds after the server has a session with a newer node |
| an unknown format or an unknown feature | the server is older than the table. Update the server. Do not drop the table |
| damaged data (`CORRUPTED_DATA`) | stop the deletion ("Too much is deleted", step 1) and ask somebody who knows the engine. Do not drop anything |
| another error, for example of the object storage | remove its cause. The table tries again by itself, with pauses that grow up to 15 minutes. `zookeeper_exception` shows when the next attempt is. `DETACH TABLE` and `ATTACH TABLE` try at once |

## A replica is behind

```sql
SELECT database, table, absolute_delay, log_max_index + 1 - log_pointer AS entries, last_queue_update, last_queue_update_exception
FROM system.replicas WHERE engine LIKE 'Shared%' ORDER BY absolute_delay DESC LIMIT 10;
```

- **`last_queue_update_exception` is not empty:** the server cannot apply an entry, for example because it does not know a function in the structure of the table. Update it, or bring its configuration in line with the others. It goes on by itself, no entry is skipped. Only if it says that an entry of the log is missing, it does not: see the next section.
- **It is empty, and all tables are behind:** the server or Keeper is overloaded. Look at the threads of the pool that applies the logs (metrics `BackgroundSharedMergeTreeSchedulePoolTask` and `BackgroundSharedMergeTreeSchedulePoolSize`) and at the latency of Keeper.
- A query that has to see all acknowledged rows can ask for it with `select_sequential_consistency = 1`.

## An entry of the log is missing

No server removes an entry that a replica or the object storage still needs, so this is only known from changes in Keeper by hand. **Never create or remove a node in `log` of a table.** Keeper uses no number twice, so a node that was created and removed again leaves a hole, too.

**What you see:** `zookeeper_exception` or `last_queue_update_exception` in `system.replicas` names the entry, and so does the log of the servers. Queries can fail with `CORRUPTED_DATA`. Statements such as `ALTER` end with `UNKNOWN_STATUS_OF_TRANSACTION`, and some with `CORRUPTED_DATA`. Inserts go on without an error. Only if an `ALTER` of the columns was committed after the hole, a replica that has not applied it refuses them until `SYSTEM RESTART REPLICA`.

**Read the whole message before you repeat a statement.** An `UPDATE` that is repeated by mistake can change the rows twice. The message is about the command that has failed. If an `ALTER` has several commands, the ones after it were not executed. Run only these. For `RESTORE`, the advice in its own message counts.

| The message says | What to do |
|---|---|
| "nevertheless" | the `ALTER` or the mutation is committed. Do not repeat it |
| "Run the statement again for the rest", "were removed before the error" or "were detached before the error" | look first whether old rows are still there. If they are, repeat it. **It also takes out what was inserted since.** `TRUNCATE`, `DROP PARTITION ALL` and `DETACH PARTITION ALL` go from one partition to the next, and have stopped on the way |
| "were attached before the error, do not attach them again" | attach only the other partitions |
| "parts were attached before", or any error of `ATTACH PARTITION` without `FROM` | repeat it. Each detached part has a commit of its own, and only the ones that are still detached are attached |
| nothing of that, but `UNKNOWN_STATUS_OF_TRANSACTION` and the name of the missing entry or of a damaged delta | the command is committed. Do not repeat it |
| nothing of that, and `CORRUPTED_DATA` | in all cases that were tried, nothing was changed. Look at the rows and at `system.mutations` before you repeat it |

1. **If queries fail or the replica is behind:** `SYSTEM RESTART REPLICA db.table`, on each server where this is so. The replica then reads the parts from Keeper and not the log, so it has all rows again. A table without recovery needs nothing more.
2. **A table with recovery needs a copy,** because the object storage gets nothing any more that was committed after the hole. If Keeper is lost now, all of that is lost. This is also the way out if an object of the recovery is damaged at the same time: the copy does not need it. There is also a limit of time: the log cannot be cleaned, so inserts are delayed at 100,000 entries and refused at 200,000 (`shared_merge_tree_max_log_entries`). Stop the inserts, create a new table, copy everything with `ALTER TABLE new ATTACH PARTITION ALL FROM old`, compare the number of rows, and exchange the names with `EXCHANGE TABLES`. The copy does not contain detached parts, so look at `system.detached_parts` of the old table.
3. **`DROP TABLE` of the old table refuses and names the entry,** because the table could not be brought back with all its rows any more. If somebody has tried to create a new replica meanwhile, the `CREATE TABLE` has ended with the same error, but `T/members` has this replica. Remove it with `SYSTEM DROP REPLICA` first, otherwise the table has another replica and is not dropped. When you are sure that the copy has everything, write the object `recovery/<incarnation>/end` by hand, as the row about `system.shared_merge_tree_dropped` in "Alerts" says. The server tries the drop again by itself and goes on then. After that, nobody can bring the table back. **If the next `delta-` of the table is damaged, too,** the drop stops earlier, and the node with the `root id` for `end` is not there yet. Then this `delta-` has to be deleted first, with the conditions of "An object of the recovery is damaged": copy the directory before, and do it **only if you are sure that Keeper was not started with an older copy of its data.** The comparison of the rows does not show that, because the copy has only what Keeper knows. In a `Replicated` database, `DROP TABLE` can succeed although the table is still in Keeper, the drop is only through if the table has a row in `system.shared_merge_tree_dropped` with the state `deleting objects`. If there is no row, look at the log of the servers.

## The queue of a `Replicated` database stands still

```sql
SELECT database, shard_name, replica_name, max_log_ptr - log_ptr AS entries FROM system.database_replicas WHERE max_log_ptr > log_ptr;
```

If this stays the same for some minutes, look in the log of that server for `The queue of the database stands still at the entry`. The message names the statement, the table and the error. All later statements of the database wait behind it on this server. The entry is not skipped, because no replica of the shard has executed it, and the shard would lose the change.

- **`The ALTER has to wait for the ... mutation`:** wait for this mutation, or remove it with `KILL MUTATION` on a server of the shard.
- **The table is readonly:** see "A table is readonly".
- **The statement can never succeed there:** stop the server, run `SYSTEM DROP DATABASE REPLICA` on another one, **without `WITH TABLES`**, start the server, and run `SYSTEM RESTORE DATABASE REPLICA` there. The tables keep their data. The shard does not have the change then, so repeat an `ALTER` with `IF NOT EXISTS` or `IF EXISTS` on a server of a shard that has it. Until then an `ALTER` of this table on a server of the shard is refused. After each recovery, the log names the tables that still differ: `has another structure in the shard`.
- **You have removed the mutation of a `MODIFY COLUMN` with `KILL MUTATION`, because its values cannot be converted:** the table has the new type, but its parts still have the old one, and every later mutation of these parts fails. Repeat the missed statements first, for example the `DROP COLUMN` of this column, and only then use the next `UPDATE` or `DELETE`.

## Keeper is away

**What you see:** inserts wait and then fail, `is_readonly` is 1. Queries go on and show the state from before. Running merges finish and are committed later.

1. Repair Keeper. **Do nothing with the tables:** no `DETACH`, no `DROP`, no restart. None of it helps, and a restarted server cannot read its tables until Keeper is back.
2. When Keeper is back, the tables come back by themselves. Check it with the query of "Start, stop and update".
3. An insert that ended with `UNKNOWN_STATUS_OF_INSERT` may have been committed or not. Repeat it with the same data: the deduplication drops it if it is there already. `SharedMergeTreeMaxUnresolvedAttempts` goes back to 0 when every such case is resolved.

**Keeper is short of memory** (its log shows refused requests, `max_memory_usage_soft_limit`): it refuses inserts, but still accepts what frees memory. Raise the limit or the memory of the nodes. Then look for the reason: "The log grows".

## Keeper has lost data

Read this part once to the end before you begin. After step 2 nothing is urgent any more: the rows are in the bucket, and they stay there while you think. All steps were tried on 2026-12-29 with two servers and small tables, except where the text says something else. Steps 1 to 6 took 330 seconds, 300 of them the five minutes of step 5, steps 7 to 9 up to 27 seconds for 8 tables, and step 11 about 0.12 seconds for each part.

| What has happened | What to do |
|---|---|
| Nodes of Keeper are down, but most of them still have their disks | "Keeper is away" |
| Less than half of the nodes have lost their disks | Replace these nodes. The others still have everything |
| **Most of the nodes have lost their disks**, also if one is left | Go on here |
| **Keeper was started with an older snapshot**, or with an old copy of its disks | Go on here |
| Keeper works, and only the nodes of some tables are gone | "Only the nodes of some tables are gone", at the end of this part |

**A single node that is left, or a snapshot, can miss the last writes.** Do not go on with it if you have tables with recovery. They would either stay readonly, or nobody would notice that the inserts of the last seconds are missing. An empty Keeper is the right way for them. For tables without recovery, what is left of Keeper is the only chance, so keep it. But do not stay with it: where there are tables with recovery, too, nothing is ever deleted any more under an older Keeper. So do step 1 below first, which denies `DeleteObject`, and keep all clients away: what somebody inserts now into a table with recovery can be missing after the recovery. Then start this Keeper, copy the rows of the tables without recovery to another place, for example with `BACKUP TABLE`, and check the copy. After that, go on with step 2 and an empty Keeper, and restore them into tables with other paths. (This order was not tried yet.)

### Stop everything

1. **Deny `DeleteObject`** in the policy of the bucket, for the prefix of the disk of these tables **and for nothing else**. Do this first. When a server starts, ClickHouse tests its disks: it writes a small object and deletes it. For some disks, such as those with `plain_rewritable` metadata, the start waits for that. If the policy covers such a disk too, the server does not answer on its ports, and its log shows "removing object" again and again (seen on 2026-12-29). Then make the policy narrower, or set `skip_access_check` to `1` for this disk in the config until the policy is gone. If you cannot deny it at all, set `shared_merge_tree_delete_objects` to `0` in the config of every server after step 2, and start none without it. **If the bucket has a lifecycle rule that removes old versions, disable it too.** S3 runs such rules itself, so no policy stops them, and they would remove the last copy of what was deleted. It takes effect after a short delay. `INSTALL.md`, part 4, has the command.
2. **Stop all servers** with these tables, and write down when the last one has stopped. A server that goes on alone with an old state accepts rows that the recovered table does not get.
3. **Keep everything as it is:** the bucket, the disks of the servers, and what is left of Keeper. Move its old directories away, do not delete them. From now on, do not drop any table (one exception is in step 8), and do not create one at the path of a lost one. If you need a new, empty table in the meantime, give it another path. `CREATE TABLE` refuses the old one only if the lost table had recovery.
4. **Tables without recovery cannot be restored from the bucket.** Their objects are still there, but the list of the parts is not. Load their rows again, or restore a backup into a table with another path. If you have neither, ask somebody who knows the engine before you go on. Tables with recovery were created with `shared_merge_tree_recovery_period_seconds` above 0.

### Start again with an empty Keeper

**Before you start anything,** three things have to be ready:

- **Clients stay away until step 11 is done,** for example with a rule of the firewall. The tables take rows again as soon as step 8 is done. New rows make the comparison in step 10 useless, and in step 11 you could take the part of a client for one that you have attached.
- **Queues must not begin to read.** `S3Queue`, `AzureQueue` and `Kafka` with `kafka_keeper_path` keep in Keeper what they have read already. With an empty Keeper they begin from the start when their table is loaded, and a materialized view writes all rows again. So deny the servers access to the source of these tables, for example `ListBucket` and `GetObject` for its prefix, until step 13. *This was not tried.*
- **A user from the config of the server.** If your users are in Keeper (`replicated` in `user_directories`), they are gone, and you cannot log in with them.

5. Start all nodes of Keeper with empty directories. Wait until **five minutes** have passed since the last server stopped, then start the servers. All tables are readonly and say "There is no table at ... in Keeper". That is right. A server that was not stopped cannot connect, because Keeper refuses clients that have seen newer transactions. Restart it.
6. Look at what can be recovered, and keep the answer for step 10:

```sql
SELECT path, state, last_write_time, parts, rows, detached_parts, last_error, attach_query FROM system.shared_merge_tree_recoverable;
```

| You see | It means | What to do |
|---|---|---|
| `recoverable` | the table can be recovered, up to about `last_write_time` | go on |
| `unknown` | an object is missing or damaged. `last_error` names it | see [An object of the recovery is damaged](#an-object-of-the-recovery-is-damaged) |
| `attempt` | somebody has begun to recover the table and has lost against another attempt | nothing |
| the table is not there | it was created without recovery (step 4), or its disk was defined only in its statement, and no server has this statement any more | in the second case, define a disk with the same endpoint and prefix in the config of the server |

### Recover the tables

Do steps 7 and 8 on **one server**, and only then step 9 on the others. **If there are `Replicated` databases, choose the server with the newest list of tables for the start.** Its list counts from then on, and the other servers are changed to fit it. Compare the servers with `SELECT count(), max(metadata_modification_time) FROM system.tables WHERE database = 'db'`, and if they differ, look at the names too. With several shards, begin with one server in the same way, and then each shard recovers its own tables. Tried on 2026-12-29 with two servers, as two replicas and as two shards.

7. **For each `Replicated` database,** once on this server, before its tables. It has lost its nodes too, and without them `SYSTEM RESTORE REPLICA` is refused.

```sql
SYSTEM RESTORE DATABASE REPLICA db;
```

8. **For each table:** this query writes the statements.

```sql
SELECT 'SYSTEM RESTORE REPLICA `' || database || '`.`' || table || '`;'
FROM system.replicas WHERE engine LIKE 'Shared%' AND is_readonly AND NOT endsWith(database, '_broken_replicated_tables');
```

   - **If no server has the table any more,** run the statement in `attach_query` first, after you have looked at it. Secrets are hidden there and have to be filled in.
   - **If it says that the table seems to be in use,** five minutes have not passed yet, or this server has the wrong Keeper in its configuration. Find out which. **Do not add `FORCE` to save time:** wherever the table is in use, it is readonly for good afterwards.
   - **Tables without recovery fail** with "Neither Keeper nor the object storage has a table with the path ... that can be restored". That is expected for all tables that step 6 did not show. `clickhouse-client` stops at the first error and leaves out the tables after it, so run the statements one by one or with `--ignore-error`.
   - **If it says that the definition is not the one of the lost table** (`METADATA_MISMATCH`, "Nothing was recovered yet"), the table was attached here with other keys. This is the only case in which you may drop a table now: `DROP TABLE db.table SYNC` removes only the definition on this server, as long as the table is not recovered. Without it, the statement in `attach_query` is refused, because the UUID is still in use. Run that statement then, and repeat this step. **Never do this in a `Replicated` database:** there the `DROP` goes to all servers. The definition comes from the database there, so this should not happen. If it does, ask somebody who knows the engine.
   - **If it was interrupted,** repeat it, on any server.
   - **If it warns that the definition was not the one of the table in Keeper,** the last `ALTER` was lost. The message shows both. Repeat this `ALTER` before step 11.
9. **On every other server, one after the other:** steps 7 and 8. No data is copied. **Until a second server has done this, the first one is the only replica, so a `DROP TABLE` there deletes the data for all of them.**
   - A server that was not restarted since the loss refuses until you restart it, or use `DETACH TABLE` and `ATTACH TABLE`.
   - A `Replicated` database creates the tables that this server did not know yet, and they join by themselves. For these, "is not readonly, so there is nothing to restore" is a good answer.
   - "Cannot create a table at ..., because the object storage still has the data" means that this table was not recovered on the first server yet. Do that. The database tries again every 5 seconds, and nothing is lost.
   - **Look for a database `<database>_broken_replicated_tables` before you restart this server.** Tables that the first server did not know were moved there, under a new name such as `events_1_205`: newer ones, or some that were dropped in the meantime. They are readonly, and their data is still there. An empty database `<database>_broken_tables` beside it means nothing. If `{shard}` or `{replica}` in their path is not defined in the config of the server, but only by the `Replicated` database, define it there first. Otherwise these tables cannot be loaded after the restart, and queries on `system.replicas` fail. If you need such a table, recover it first:

```sql
SYSTEM RESTORE REPLICA db_broken_replicated_tables.events_1_205;
```

 **Then decide about its last inserts, as in step 11, while it is still in this database.** They are detached parts there, the copy below does not take them along, and the `DROP` at the end deletes them. Go on only when `system.detached_parts` has none of this table any more. Then bring it back like this (tried on 2026-12-29, without such parts). If the path has no `{uuid}`, write another path into the `CREATE`. Compare the rows before the `DROP`:

```sql
CREATE TABLE db.events AS db_broken_replicated_tables.events_1_205;
ALTER TABLE db.events ATTACH PARTITION ALL FROM db_broken_replicated_tables.events_1_205;
DROP TABLE db_broken_replicated_tables.events_1_205;
```


### Compare, and decide about the last inserts

10. Directly after the recovery, the rows of the parts have to be the ones from step 6:

```sql
SELECT database, table, count() AS parts, sum(rows) AS rows FROM system.parts WHERE active AND engine LIKE 'Shared%' GROUP BY ALL;
```

`rows` can be smaller if a merge or a mutation has removed rows since. `count()` can be smaller too, because it leaves out rows of a lightweight `DELETE`. **This shows only that the list of the parts is complete, not that the objects are there:** `CHECK TABLE db.table` reads all of them, which takes as long as reading the whole table. Mutations that were running go on by themselves.

11. **Decide about the last inserts, before the clients write again.** **Inserts of about the last 30 seconds before the loss are not in the table, also if they were confirmed. They come back only if you attach their parts in this step.** Nobody knows whether their clients got an answer, so they are offered as detached parts. If an `ALTER` was lost (step 8), repeat it first, **exactly as it was**. Parts that were written after a lost `ALTER` are attached without their indexes, projections and statistics. If the table has projections, run `MATERIALIZE PROJECTION` afterwards, otherwise these parts are never merged with others. A part whose rows are not in the order of the present sorting key is refused and stays detached.

```sql
SELECT database, table, partition_id, name, reason, modification_time, bytes_on_disk
FROM system.detached_parts WHERE reason LIKE 'unconfirmed%' ORDER BY modification_time;
```

| `reason` | It means | What to do |
|---|---|---|
| `unconfirmed` | the server of the insert was still working when Keeper was lost. Most of these inserts were confirmed | attach the part, then look whether its rows are there twice |
| `unconfirmed-closed` | the server of the insert had stopped or was cut off before the loss. Most of these inserts have failed, and their clients have repeated them | the same, but expect that many rows are there twice |
| `unconfirmed-duplicate` | the table had an insert with the same data already | most likely the rows are there, so drop the part. They are only missing if the same data was inserted twice on purpose, and the table had forgotten the first insert by then: after one hour, or after 10,000 newer tokens, which can be minutes on a busy table. If that is possible, attach it with `deduplicate_insert = 'disable'` in addition to the setting below, and look for double rows |

**Before you attach the first part, run `SYSTEM STOP MERGES db.table` on every server.** Otherwise a merge can take in the attached part, and you cannot take it out again.

```sql
ALTER TABLE db.table ATTACH PART 'name' SETTINGS allow_attach_unconfirmed_parts = 1;
```

- **Never drop a part only because `ATTACH PART` was refused. Its rows can be confirmed inserts that are nowhere else.** Without the setting above, every part of this list is refused. After any other error, remove the cause and attach the part again, or leave it detached: that costs only its storage, but a dropped part does not come back. In a drill, a script that dropped what it could not attach lost 310 confirmed inserts of one table. Drop a part only in one of these two cases:
  - The refusal says that the table "knows all of its deduplication tokens", or the `reason` is `unconfirmed-duplicate`, **and the same data cannot have been inserted twice on purpose.** The table knows an insert with the same data, and this part can be a second one that was confirmed too. If that is possible, attach it with `deduplicate_insert = 'disable'` in addition to the setting above, and compare the rows with your source.
  - You have attached it, compared its rows as described below, and taken it out again.

```sql
ALTER TABLE db.table DROP DETACHED PART 'name' SETTINGS allow_drop_detached = 1;
```

  Drop them one by one. `DROP DETACHED PARTITION` also takes the parts that you have not looked at yet.

- **The setting is your confirmation that you look for double rows yourself.** The table forgets after a time which inserts were repeated. A detached part cannot be read, so attach first and look then. The attached part gets a new name, look for the newest one in `system.parts` (the highest block number, the second number in the name). This query shows for one part how many rows it has, and how many of them are somewhere else in the table too:

```sql
SELECT sum(here) AS rows_of_part, sumIf(here, elsewhere >= here) AS rows_twice FROM
(
    SELECT *, countIf(_part = 'its new name') AS here, countIf(_part != 'its new name') AS elsewhere
    FROM db.table WHERE _partition_id = 'its partition_id' GROUP BY ALL HAVING here > 0
);
```

  **Only if both numbers are the same,** take the part out with `ALTER TABLE db.table DETACH PART 'its new name'` and drop it. Then run the query again before you take out the next one: if two attached parts have the same rows, each of them looks like the double of the other, and one has to stay. Rows that your source has twice are counted too.

  **If only some rows are there twice,** replace the part by the rows that are missing without it. Do this while the merges are stopped, because a merge changes the name of the part. It works on one server and does not reach materialized views again:

```sql
CREATE TABLE only_here AS db.table ENGINE = MergeTree PARTITION BY ... ORDER BY ...;  -- the same keys and TTL as the table
INSERT INTO only_here SELECT * EXCEPT (here, elsewhere, n) FROM
(
    SELECT *, countIf(_part = 'its new name') AS here, countIf(_part != 'its new name') AS elsewhere
    FROM db.table WHERE _partition_id = 'its partition_id' GROUP BY ALL HAVING here > elsewhere
)
ARRAY JOIN range(here - elsewhere) AS n;
ALTER TABLE db.table DETACH PART 'its new name';
ALTER TABLE db.table ATTACH PARTITION ALL FROM only_here;
DROP TABLE only_here;
```

  Compare the number of rows, and only then drop the detached part.

  **`DETACH PART` makes the table forget this insert,** in both cases above. A client that repeats it later doubles its rows. So if a client still has the data and will repeat it, let only this client in and do that first, and only then take the part out or replace it.
  At the end, run `SYSTEM START MERGES db.table` on every server.
- **`INSERT_WAS_DEDUPLICATED`** has three meanings, so read the message:
  - *It "knows all of its deduplication tokens":* the table has an insert with the same data. Drop the part if the same data cannot have been inserted twice on purpose, see above.
  - *It says "when Keeper was lost, it knew all deduplication tokens":* this is a part with the reason `unconfirmed-duplicate`. Read its row in the table above before you drop it, because it can also be a second insert of the same data.
  - *It "knows 1 of its 2", for example:* **do not drop the part.** With asynchronous inserts, one part has rows of several clients, and only some of them have repeated theirs. The rows of the others are only here. Attach the part with `SETTINGS allow_attach_unconfirmed_parts = 1, deduplicate_insert = 'disable'`, and replace it by its missing rows as described above.
  - Never put `deduplicate_insert = 'disable'` into a script for all parts. It also attaches those whose rows are all there.
- **`SharedSummingMergeTree`, `SharedAggregatingMergeTree` and the collapsing engines:** the query does not find double rows if the rows of the table were merged since. The same holds for rows that a mutation has changed. Compare the sums with your source there, and if you cannot do that, leave the part detached.
- **If a client repeats its insert after the part was attached,** the table recognizes it, as long as the part was not detached again and the table keeps the tokens: the last 10,000 of the whole table (`replicated_deduplication_window`), and one hour at most (`replicated_deduplication_window_seconds`). An insert has one token for each block and partition, and an asynchronous one has one for each client, so on a busy table this can be minutes. If clients have written already, the other order works as well, for the same time.
- **Never recognized:** a repeated `INSERT ... SELECT` without `ORDER BY ALL` or a token of its own (`insert_deduplication_token`), an insert without deduplication, and a client that puts the rows into other blocks when it repeats them. There, only comparing the rows helps.
- **Inserts whose objects are missing or damaged** are not offered. The log of the server that has run `SYSTEM RESTORE REPLICA` names them: look for "Leaving out the insert". What is left of them stays in the bucket.
- Nothing here can name an insert that never reached the bucket. So compare the newest rows with their source.

### Finish

12. **Allow `DeleteObject` again,** or remove the setting of step 1, after **all** tables were compared. Enable the lifecycle rule for old versions when you need none of them any more.
13. **Look at what else was in this Keeper:** `ReplicatedMergeTree` tables need their own `SYSTEM RESTORE REPLICA`. If your config keeps users, functions or named collections in Keeper, they are gone. Queues such as `S3Queue` have lost what they had already read. Decide what they may read now, for example create them again with `last_processed_path` or for a new prefix, and only then give them access to their source again.
14. The objects that only the lost table had stay in the bucket. When you are sure that you need nothing from it, run `SYSTEM RELEASE LOST TABLE db.table` once for each recovered table. It needs the rights `SYSTEM RESTORE REPLICA` and `DROP TABLE`. After one day (`shared_merge_tree_dropped_tables_lifetime`) they are deleted for good, also rows that only servers with the old Keeper have accepted. Until then, `system.shared_merge_tree_dropped` lists the lost table. The table that uses its objects needs no change. A lost table with recovery that you have not recovered keeps its objects, too. If you do not need it, recover it and drop it. **The objects of lost tables without recovery stay for ever,** because nothing says whether such a table is in use under another Keeper. They cost only storage.
15. **Tables that were dropped shortly before the loss, up to about a week,** still have objects, and the new Keeper does not know them. Do this last, after **all** tables are recovered, and after you have asked whether somebody still wants rows of a dropped table: later nobody can get them back. `SYSTEM RELEASE DROPPED TABLES disk_name` only shows these tables. It registers and deletes nothing, but it writes a `scratch-<id>` of a few bytes and deletes it again, to learn the time of the object storage. If the server is killed in this moment, or in a `CREATE TABLE`, such an object stays, and it does no harm. It is about **every** other Keeper that has ever used this disk, so look at each `root_id` and at `last_sign_time`. If all of them may go, run it with `EXECUTE`, on one server. It needs the rights `SYSTEM RESTORE REPLICA` and `DROP TABLE` on `*.*`. Nothing is deleted before the lost Keeper has shown no sign for seven days, except for tables that it had already begun to delete: what is left of them goes after one day. Until then, `last_error` in `system.shared_merge_tree_dropped` says so, and `shared_merge_tree_delete_objects` = 0 still stops it.

### Only the nodes of some tables are gone

For example because somebody has removed them, and the other tables work. **Do not start an empty Keeper,** because then all tables lose their last inserts.

1. Deny `DeleteObject` and disable the lifecycle rule for old versions, as in step 1 above. Make sure that this is the Keeper that the tables have always used, and not a copy of it.
2. On each server that has such a table: `DETACH TABLE db.table` and `ATTACH TABLE db.table`, or restart the server. In a `Replicated` database only a restart is possible. If the nodes of the database are gone as well, go on with step 7 above after that.
3. On one server: `SYSTEM RESTORE REPLICA db.table FORCE`. Here `FORCE` is right: without it, the statement refuses as long as any server uses another table of this Keeper. Repeat it on the other servers, and go on with step 10.

### An object of the recovery is damaged

`SYSTEM RESTORE REPLICA` reads everything that it needs before it changes anything. If one byte of an object is wrong, or if an object is missing, it stops with `CORRUPTED_DATA` and names the object, below `recovery/<incarnation>/`. Nothing was recovered or closed then, and you can repeat the statement when the object is repaired. **No object is left out by itself,** because nobody would know which rows are missing. **Copy the whole directory `recovery/<incarnation>` before you change anything in it, for example to `recovery/<incarnation>-copy`, and delete nothing.** Never leave a copy of one object under another name in the directory itself: the servers read the names there, and an unknown one that begins with `base-` or `delta-` makes the table readonly in the next session, and until it is gone nobody can recover the table.

1. **Always first:** if the bucket has a lifecycle rule that removes old versions, disable it, and enable it again when the table is recovered. Then, if the bucket keeps versions, bring back the last good version of this object, and repeat the statement. If it is missing, see "An object is missing" in "Too much is deleted". If it is damaged, copy the good version over it: `aws s3api copy-object --bucket my-bucket --key KEY --copy-source "my-bucket/KEY?versionId=VERSION_ID"`. If Keeper still has the table, look at `system.shared_merge_tree_recoverable` instead. **Do that after each repair:** often more than one object is damaged, and an error names only one.
2. If it does not, it depends on the object:

| Object | What you can do |
|---|---|
| `start-`, `generation-`, `end`, `after-drop`, `attempt-`, `table` | they contain a few known values and can be written by hand, without the line `x-checksum`. "Formats of recovery" in `RECOVERY.md` describes them. Let somebody do that who knows the engine |
| the newest `base-`, or a `segment-` with the same position and id in its name | delete this `base-`, not the segment, after you have copied the directory. Then the state before it counts, with all deltas since then, and gives the same table. Only the name, the settings and the comment of the table can be older, because no delta has them. Repeat the statement. If Keeper still has the table, this works while it is in use, too, and the servers write a new state later. If there is no state before it, bring the base back, and go on with the next steps |
| `first-` without a `base-`, or a `delta-` after the newest state | there is no second copy. The next steps say what is possible |
| anything older than the newest `base-` | nothing has to be done, nobody reads it |

3. **If Keeper still has the table,** nothing is lost, because Keeper knows all parts, and the table works, also after a restart. But until it has a complete state in the object storage again, it cannot be recovered. `system.shared_merge_tree_recoverable` shows that, also if `recovery_delay` is 0 again after a restart. So do this soon: stop the inserts, create a new table, copy everything with `ALTER TABLE new ATTACH PARTITION ALL FROM old`, compare the number of rows, and exchange the names with `EXCHANGE TABLES`. The damaged table still accepts inserts, and what arrives after the copy stays there. The copy does not contain detached parts, and after a recovery these can be unconfirmed inserts. So look at `system.detached_parts` of the old table, and decide about them before you drop it.
   - **If statements such as `ALTER` end with `UNKNOWN_STATUS_OF_TRANSACTION` and name a damaged delta,** most of them are committed. The table in "An entry of the log is missing" says which ones you have to repeat. In a `Replicated` database, `TRUNCATE` and `ADD COLUMN` can wait for 3 minutes before. The object storage gets nothing any more until this delta is repaired.
   - **If the table is readonly and the error says "According to Keeper, the object storage has the log only up to the entry",** the damaged delta can have entries that Keeper has lost. Find out whether Keeper was started with an older copy of its data. If it was, change nothing, and go on with "Keeper has lost data". **Only if you are sure that it was not,** delete this delta, after you have copied the directory. No statement was confirmed with it, and the servers write it again after the next session or restart. Never do that with another delta.
4. **If Keeper has lost the table, this version cannot recover it.** Change and delete nothing: all its data is still in the bucket, and nothing deletes it. A later version could bring back what is still known. Until then load the rows from their source or from a backup, into a table with another path.

### Practise it

Do all steps once with a small table and a Keeper of its own before you need them. Then you know how to deny `DeleteObject`, which disks Keeper uses, and how long it takes.

## Object storage is away or slow

**What you see:** inserts fail with an error of S3, before anything is in the table, so they can be repeated. Queries on data in the cache work, others fail and name the part. New parts are not opened (`SharedMergeTreeMaxUnopenedParts`).

1. Look at the reason:

```sql
SELECT database, table, name, open_exception FROM system.virtual_parts WHERE NOT is_open LIMIT 10;
```

2. **Throttling** (`SlowDown`, 503): the servers wait and try again by themselves. Fewer and larger inserts help.
3. **403:** the credentials or the policy of the bucket. If you have denied `DeleteObject` yourself, only the cleaning fails with 403, and that is intended.
4. **A single part cannot be read, and all others can:** stop the deletion first, then look for the object in the bucket. If it is missing, go on with "An object is missing" in "Too much is deleted", because it can often be brought back. Only if that does not help, `ALTER TABLE ... DETACH PART` takes the part out of the table, so that queries work again without its rows.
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
| `last_cleaning_error` is not empty | the cleaner cannot delete | remove the cause it names. If it is the brake (`shared_merge_tree_delete_objects`), switch the deletion on again |
| `last_cleaning_error` has "Nothing is deleted before it is proven that Keeper has not started with an older copy of its data" | the servers write a mark into the bucket every 30 seconds, and none of this session with Keeper is there yet | nothing in the first two minutes after a start or a lost session. If it stays, look in the log of the servers for `SharedMergeTreeSignOfLife`: usually the bucket refuses the writes |
| `last_cleaning_error` has "Keeper has started with an older copy of its data" | the bucket has a mark that Keeper does not know. Tables can still be used, but nothing is deleted any more | do not drop any table, and see "Keeper has lost data". If you find the newest data of Keeper after all, keep the clients away, and first copy what was inserted under the older copy into tables without recovery, for example with `BACKUP TABLE`: the newest data does not know these rows. Then start Keeper with it. Tables with recovery that were in use under the older copy stay readonly, because they have written entries to the bucket that this Keeper does not know. Only an empty Keeper can recover them, and that loses the tables without recovery. So copy these to another place as well, and then begin with step 1 of "Keeper has lost data" |
| `last_cleaning_time` is old although the log grows, and there is no error | the cleaning was stopped with `SYSTEM STOP CLEANUP`, which leaves no error | `SYSTEM START CLEANUP` on all servers |
| the same replica has `holds_cleaning = 1` and the same `applied` for more than three minutes | it does not follow | "A replica is behind", on that server |
| an old entry in `oldest_entry_in_use` | a long query or a backup uses old parts | wait, or end the query (`system.processes` on that server) |
| nothing of this, and fewer than 100 entries | the cleaner waits until a round is worth it, up to 40 x `cleanup_delay_period` (20 minutes by default) | nothing |
| nothing of this, and the log goes on growing | more is written than the cleaner removes | `shared_merge_tree_max_deleted_objects_per_hour` (1,000,000) can be too low for this table |

## The bucket grows

```sql
SELECT table, state, waits_for, count(), formatReadableSize(sum(own_bytes)) FROM system.shared_merge_tree_garbage
WHERE database = 'db' AND table = 'events' GROUP BY ALL;
```

- **`ready`**: nothing holds these objects any more. The next round of the cleaner deletes them.
- **`waits for age`** is normal: 8 minutes for merged parts, one day for `DROP PARTITION` and `TRUNCATE`.
- **`waits for replicas`:** `waits_for` names them. See "The log grows".
- **`waits for references`:** another part still uses these objects, for example after a mutation. They go with that part.
- **`last_sweep_error` in `system.shared_merge_tree_epochs`:** the daily search for objects that belong to nobody has deleted nothing. Either it has found more than `shared_merge_tree_max_orphaned_parts_in_sweep` (1,000), or the table has a feature with which nobody searches, and then the error names it. After a server was killed during many inserts, or if many inserts have lost their session in Keeper, so many can be right. The first search in a table with recovery finds everything since the table was created, if older versions have used it. If you do not know the reason, do not raise the setting, and ask.
- **Dropped tables:** `system.shared_merge_tree_dropped`. Their objects stay for one day (`shared_merge_tree_dropped_tables_lifetime`).
- **Detached parts** stay until `DROP DETACHED`: `system.detached_parts`.

## Too much is deleted

If data was dropped by mistake, or if you do not know why objects disappear. **First stop, then think.** Do all three steps, on all servers:

1. Switch on the policy of the bucket that denies `DeleteObject` for the prefix, and only for it: if it covers other disks too, a server may not start any more, see step 1 of "Keeper has lost data". It works at once, also for a server that you have forgotten. It does not stop a lifecycle rule that removes old versions, so disable that as well: `INSTALL.md`, part 4, has the command.
2. `SYSTEM STOP CLEANUP ON CLUSTER my_cluster`. It ends with a restart of the server.
3. Set `shared_merge_tree_delete_objects` to `0` in the config of every server. It needs no restart. Use a file that is still there after a restart: some tools write the configuration again each time the server starts. Check it:

```sql
SELECT hostName(), value FROM clusterAllReplicas('my_cluster', system.server_settings) WHERE name = 'shared_merge_tree_delete_objects';
```

   Every row has to show `0`, **and there have to be as many rows as servers**. A server that does not answer is missing, and one that still deletes is enough.

After that:

- **`DROP TABLE` by mistake:** `UNDROP TABLE db.events` on each server on which the table was dropped, within 8 minutes, in an `Atomic` database and only after a `DROP TABLE` without `SYNC`. Do this before the three steps. Later there is no way back.
- **`DROP PARTITION` or `TRUNCATE` by mistake:** "Restore a dropped partition" on the page for users, within one day.
- **An object is missing:** the error says "The specified key does not exist" and names the object after "while reading key".
  1. **Clear no cache, and replace no server, until everything is back.** The cache of a server can have the last copy. Such a server answers as if nothing were missing, also `CHECK TABLE` and `BACKUP`. Reading other data can push the object out of the cache, so do not wait.
  2. **Look what is missing,** with a query that reads past the cache and leaves it as it is. Each run names one object. For a large table, run it for one partition after the other, with `WHERE _partition_id = '202701'`. `CHECK TABLE` is no help here, also not with this setting.

     ```sql
     SELECT * FROM db.events FORMAT Null SETTINGS enable_filesystem_cache = 0;
     ```

  3. **If the bucket keeps versions,** an administrator of the bucket removes the delete markers, and the next query works again. `DIRECTORY` is the name of the object without the part after the last `/`, so this shows everything that is missing beside it, too:

     ```bash
     aws s3api list-object-versions --bucket my-bucket --prefix DIRECTORY/ --query 'DeleteMarkers[?IsLatest].[Key,VersionId]' --output text
     aws s3api delete-object --bucket my-bucket --key KEY --version-id VERSION_ID        # for each line
     ```

     Look at the list before: what the cleaner has deleted rightly can be there as well. To bring that back does no harm, but it costs storage. Below `recovery/` there can be thousands of these, so bring back only the object that the error names there.
  4. **If there is no old version any more,** look for a server on which the query of step 2 works *without* the setting. It still has the rows in its cache. Copy them there at once into a new table, with `INSERT INTO db.saved SELECT * FROM db.events`. Try that for each partition, because one server can have some of them and another one the others. If no server has them, restore the table from the backup.

  Steps 2 and 4 were tried on 2027-01-01 with one server, step 3 with two servers, and its commands on MinIO.
- **`DROP DETACHED` by mistake:** the objects stay for 8 minutes, and after that as long as the deletion is stopped, but no tool brings the parts back yet. Ask somebody who knows the engine.
- **Switch the deletion on again** in the order 3, 2, 1, the lifecycle rule last and only when you need no old version any more, and look at `last_cleaning_error` after some minutes. **While it is off, every merge leaves an entry in the log of its table.** Inserts are delayed at 100,000 entries and refused at 200,000. With one merge per second in a table, the first limit is reached after a bit more than one day. So watch `SharedMergeTreeMaxLogEntries` as long as the deletion is off.

## Disk and memory of a server

- **The local disk** has the cache, temporary files of queries and merges, the definitions of the tables, the users, and the log tables in `system`. None of it is needed to keep the data. If the disk is full, make the cache smaller (`max_size` of the cache disk), and look how large the log tables are: `SELECT table, formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE database = 'system' GROUP BY table ORDER BY sum(bytes_on_disk) DESC`. The default configuration keeps them for ever, `server.xml` in `utils/shared-merge-tree/install/` for 30 days. `TRUNCATE TABLE system.text_log` frees the space of one.
- **Memory:** each server keeps the list of all parts of its tables, and the primary index of the parts that are read. Measured on 2026-12-27: at most 1.9 GiB for a server with 1,000 small tables under inserts. For tables with many or wide parts there is no number yet.
- **Memory of Keeper** grows with the number of live parts and with the length of the logs.

## What is still missing here

- How to end the `DROP TABLE` of a last replica if its bucket is gone for good, with or without recovery. The server repeats it all the time, logs "Cannot drop table ... Will retry later", and deletes nothing. There is no way yet that is known to work. If you remove the nodes of the table in Keeper by hand, the repetition ends, but no table can be created at this path any more (tried on 2026-12-30: "Missing recovery/.../table").
- Numbers for memory, disk and Keeper, from the runs of perf and verify.
