-- The alerts of RUNBOOK.md, as queries. No row means that nothing is wrong.

-- 1. Once a minute on every server. Raise the alarm if the same metric comes back for as many minutes as the column `minutes` says.
SELECT hostName() AS server, metric, value, allowed, minutes, section_of_runbook
FROM
(
    SELECT metric, value FROM system.asynchronous_metrics
    UNION ALL
    SELECT metric, toFloat64(value) FROM system.metrics
) AS current
INNER JOIN values('metric String, allowed Float64, minutes UInt32, section_of_runbook String',
    ('ReadonlyReplica', 0, 5, 'A table is readonly'),
    ('ReplicasMaxAbsoluteDelay', 300, 5, 'A replica is behind'),
    ('SharedMergeTreeMaxUnopenedParts', 0, 15, 'Object storage is away or slow'),
    ('SharedMergeTreeMaxLogEntries', 10000, 15, 'The log grows'),
    ('SharedMergeTreeMaxRecoveryDelay', 300, 5, 'Alerts'),
    ('SharedMergeTreeMaxTimeSinceCleaning', 86400, 0, 'The bucket grows'),
    ('SharedMergeTreeMaxObjectsDeletedInHour', 200000, 0, 'Too much is deleted'), -- replace the number: about ten times what is usual for you
    ('SharedMergeTreeMaxUnresolvedAttempts', 0, 30, 'Keeper is away')
) AS limits USING (metric)
WHERE value > allowed;

-- 2. Once a day on one server: a table that could not be recovered now if Keeper lost its data. It reads the state of every table.
SELECT path, state, last_error FROM system.shared_merge_tree_recoverable WHERE state = 'unknown';

-- 3. Once an hour on one server: a table from which nothing is deleted any more, because of an error.
SELECT DISTINCT database, table, last_cleaning_error, last_sweep_error FROM system.shared_merge_tree_epochs
WHERE last_cleaning_error != '' OR last_sweep_error != '';

-- 4. Once a day on every server: a dropped table whose objects stay.
SELECT path, drop_time, state, last_error FROM system.shared_merge_tree_dropped
WHERE (state = 'removing records' AND drop_time < now() - INTERVAL 2 HOUR) OR drop_time < now() - INTERVAL 10 DAY;

-- 5. Once an hour on one server: a Keeper node is away or behind. Everything works with two of three nodes, but the next failure stops all
-- inserts. The query can take a minute while a node is away.
SELECT groupArrayIf(host, NOT is_connected) AS away, countIf(is_connected) AS connected, ifNull(max(synced_followers), 0) AS followers
FROM system.zookeeper_info HAVING connected < count() OR followers < count() - 1;

-- 6. Once a minute on every server: the local disk is nearly full.
SELECT hostName() AS server, name, path, formatReadableSize(free_space) AS free, formatReadableSize(total_space) AS total
FROM system.disks WHERE type = 'Local' AND free_space < total_space / 10;
