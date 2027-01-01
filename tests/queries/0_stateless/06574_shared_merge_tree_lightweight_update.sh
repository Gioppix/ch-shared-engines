#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A lightweight UPDATE with two replicas, and what the other statements do with its patch parts.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
# No merges in the background, so that a patch part stays until a statement applies it. `MOVE PARTITION` is refused if a table can be recovered.
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_backup_mutations_timeout = 0"

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$1"
}

function get_error()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$1" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED" || echo "no error: $1"
}

# On the other replica. The argument is for what the parts themselves have.
function show()
{
    sql "SYSTEM SYNC REPLICA r2"
    sql "SELECT p, count(), sum(v), countIf(s = 'new') FROM r2 GROUP BY p ORDER BY p SETTINGS apply_patch_parts = ${1:-1}"
}

function count_patches()
{
    sql "SYSTEM SYNC REPLICA r2"
    sql "SELECT 'patches', count() FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition_id LIKE 'patch-%-$1'"
}

# For a table in another database. A dropped table with rows would leave objects behind until the cleaner of the server gets to them.
quick_settings="storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0, shared_merge_tree_dropped_parts_lifetime = 0"

function remove_rows()
{
    local log end=$((SECONDS + 120))
    log="$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$1' AND table = 't'")/log"
    sql "ALTER TABLE $1.t DROP PARTITION ALL"
    while ((SECONDS < end)); do
        [[ $(sql "SELECT countIf(value LIKE '%remove: %') = 0 FROM system.zookeeper WHERE path = '$log'") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: the objects of $1.t are still there"
}

# Of the table `r2` or a part of it. The arguments are the name of the backup and the partition.
function backup()
{
    sql "BACKUP TABLE r2 $2 TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')" 2>&1 | grep -o "BACKUP_CREATED\|CANNOT_BACKUP_TABLE" | head -n1
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (p UInt64, k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY p ORDER BY k SETTINGS $settings"
done
sql "CREATE TABLE other (p UInt64, k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('${path}_other', '1') PARTITION BY p ORDER BY k SETTINGS $settings"

echo "-- two partitions with one entry"
sql "INSERT INTO r1 SELECT number % 2, number, number, 'old' FROM numbers(10)"
sql "UPDATE r1 SET v = v + 100, s = 'new' WHERE k >= 6"
sql "SELECT sum(v) FROM r2 SETTINGS select_sequential_consistency = 1"
show
sql "SELECT count() FROM r2"
count_patches 0
count_patches 1
sql "SELECT 'entries', count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: update%'"

echo "-- a merge applies it"
sql "OPTIMIZE TABLE r2 PARTITION 0 FINAL"
show 0

echo "-- a merge does not apply it if it must not"
sql "CREATE TABLE without (k UInt64, v UInt64) ENGINE = SharedMergeTree('${path}_without', '1') ORDER BY k SETTINGS $settings, apply_patches_on_merge = 0"
sql "INSERT INTO without VALUES (1, 1)"
sql "UPDATE without SET v = 100 WHERE 1"
sql "INSERT INTO without VALUES (2, 2)"
sql "OPTIMIZE TABLE without FINAL"
sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'without' AND active AND partition_id = 'all'"
sql "SELECT sum(v) FROM without SETTINGS apply_patch_parts = 0"
sql "SELECT sum(v) FROM without"

echo "-- in the limits for the size of a table it has bytes, but no rows"
function limit()
{
    sql "ALTER TABLE sized MODIFY SETTING max_table_size_rows = $1, max_table_size_bytes_compressed = $2"
}
# Without the patch parts.
function get_bytes()
{
    sql "SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() AND table = 'sized' AND active AND partition_id = 'all'"
}
function insert_row()
{
    sql "INSERT INTO sized SELECT max(k) + 1, 0 FROM sized" 2>&1 | grep -o -m1 "TABLE_SIZE_LIMIT_EXCEEDED"
    sql "SELECT count() FROM sized"
}
sql "CREATE TABLE sized (k UInt64, v UInt64) ENGINE = SharedMergeTree('${path}_sized', '1') ORDER BY k SETTINGS $settings"
sql "INSERT INTO sized SELECT number, number FROM numbers(10)"
limit 0 "$(get_bytes)"
insert_row
limit 0 "$(get_bytes)"
sql "UPDATE sized SET v = 1 WHERE 1"
insert_row
limit 11 0
insert_row
insert_row

echo "-- a mutation applies it before its own commands"
sql "ALTER TABLE r1 UPDATE v = v * 2 WHERE 1 SETTINGS mutations_sync = 2"
show 0

echo "-- DELETE"
sql "DELETE FROM r1 WHERE k IN (0, 1) SETTINGS lightweight_delete_mode = 'lightweight_update_force'"
show
sql "SELECT count() FROM r2"

echo "-- a part whose patch is not applied stays in the table"
part=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition_id = '1'")
get_error "ALTER TABLE r2 DETACH PARTITION 1"
get_error "ALTER TABLE r2 DETACH PART '$part'"
get_error "ALTER TABLE r2 MOVE PARTITION 1 TO TABLE other"
get_error "ALTER TABLE other ATTACH PARTITION 1 FROM r2"
backup before
backup before_partition "PARTITION '1'"

echo "-- until it is applied"
sql "ALTER TABLE r1 APPLY PATCHES SETTINGS mutations_sync = 2"
show 0
backup after
backup after_partition "PARTITION '1'"
sql "CREATE TABLE restored (p UInt64, k UInt64, v UInt64, s String) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"
sql "RESTORE TABLE r2 AS restored FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_after') SETTINGS allow_different_table_def = 1" | cut -f 2
sql "SELECT p, count(), sum(v), countIf(s = 'new') FROM restored GROUP BY p ORDER BY p"
sql "ALTER TABLE other ATTACH PARTITION 1 FROM r2"
sql "SELECT count(), sum(v) FROM other"
sql "ALTER TABLE r2 DETACH PARTITION 1"
show
sql "ALTER TABLE r1 ATTACH PARTITION 1"
show

echo "-- DROP PART undoes it"
sql "UPDATE r1 SET v = 1, s = 'newer' WHERE p = 1"
show
patch=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition_id LIKE 'patch-%-1' ORDER BY data_version DESC LIMIT 1")
get_error "ALTER TABLE r2 DETACH PART '$patch'"
sql "ALTER TABLE r2 DROP PART '$patch'"
show

echo "-- DROP PARTITION takes it away"
sql "UPDATE r1 SET v = 1, s = 'new' WHERE p = 0"
sql "ALTER TABLE r2 DROP PARTITION 0"
count_patches 0
sql "INSERT INTO r1 VALUES (0, 2, 7, 'again')"
show

echo "-- and so does REPLACE PARTITION"
sql "INSERT INTO other VALUES (0, 2, 8, 'other')"
sql "UPDATE r1 SET v = 1, s = 'new' WHERE p = 0"
sql "ALTER TABLE r1 REPLACE PARTITION 0 FROM other"
count_patches 0
show

echo "-- TRUNCATE"
sql "UPDATE r1 SET v = 1, s = 'new' WHERE p = 0"
sql "TRUNCATE TABLE r2"
count_patches 0
show

echo "-- a column that is renamed after the update"
sql "INSERT INTO r1 SELECT 2, number, number, 'old' FROM numbers(5)"
sql "SYSTEM STOP MERGES r1"
sql "SYSTEM STOP MERGES r2"
sql "UPDATE r1 SET v = 50 WHERE p = 2 AND k = 3"
sql "ALTER TABLE r1 RENAME COLUMN v TO w SETTINGS alter_sync = 0"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT sum(w) FROM r2"
sql "UPDATE r2 SET w = 60 WHERE p = 2 AND k = 4"
sql "SYSTEM SYNC REPLICA r1"
sql "SELECT sum(w) FROM r1"
sql "SYSTEM START MERGES r1"
sql "SYSTEM START MERGES r2"
sql "ALTER TABLE r1 APPLY PATCHES SETTINGS mutations_sync = 2"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT k, w FROM r2 ORDER BY k SETTINGS apply_patch_parts = 0"

echo "-- in a Replicated database with one shard, the table still knows which entry has created it"
db="${CLICKHOUSE_DATABASE}_one_shard"
db_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/one_shard"
ddl="--distributed_ddl_output_mode none"
sql "CREATE DATABASE $db ENGINE = Replicated('$db_path', 's1', 'r1')"
$CLICKHOUSE_CLIENT $ddl -q "CREATE TABLE $db.t (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS $quick_settings"
sql "INSERT INTO $db.t VALUES (1, 1)"
marker="SELECT value FROM system.zookeeper WHERE name LIKE 'table-%'
    AND path = (SELECT zookeeper_path FROM system.replicas WHERE database = '$db' AND table = 't')"
before=$(sql "$marker")
[[ $before == *"x-database entry: $db_path"* ]] || echo "no entry: $before"
sql "UPDATE $db.t SET v = 2 WHERE 1"
sql "SELECT v FROM $db.t"
after=$(sql "$marker")
[[ $after == "$before" ]] || echo "another marker: $after"
remove_rows "$db"
sql "DROP DATABASE $db SYNC"

echo "-- with several shards it is refused"
db="${CLICKHOUSE_DATABASE}_two_shards"
for i in 1 2; do sql "CREATE DATABASE ${db}_$i ENGINE = Replicated('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/two_shards', 's$i', 'r1')"; done
# One server cannot have the table of both shards.
sql "DETACH DATABASE ${db}_2"
$CLICKHOUSE_CLIENT $ddl --distributed_ddl_task_timeout 0 -q "CREATE TABLE ${db}_1.t (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS $quick_settings"
sql "INSERT INTO ${db}_1.t VALUES (1, 1)"
sql "UPDATE ${db}_1.t SET v = 2 WHERE 1" 2>&1 | grep -o -m1 "lightweight updates in a Replicated database"
sql "SELECT v FROM ${db}_1.t"
remove_rows "${db}_1"
sql "DROP DATABASE ${db}_1 SYNC"
sql "ATTACH DATABASE ${db}_2"
sql "DROP DATABASE ${db}_2 SYNC"
