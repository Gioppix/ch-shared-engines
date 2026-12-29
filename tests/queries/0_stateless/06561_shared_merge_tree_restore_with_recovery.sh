#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The backup of a table that can be recovered from the object storage is restored beside the living table. The new table must not have
# anything of its identity: not the path, not the incarnation, and not the objects for the recovery.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1 < /dev/null
}

function status()
{
    cut -f 2
}

# With such a long period, no state is written by itself.
function definition()
{
    echo "(k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache',
        shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_recovery_period_seconds = $1"
}

function get_path()
{
    sql "SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$(get_path "$1")' AND name LIKE 'table-%'"
}

function get_prefix()
{
    local location
    location=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'))
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$1' FORMAT TSV")
    sed -E 's|([^:])/+|\1/|g; s|/+$||' <<< "$location"
}

function show()
{
    sql "SELECT '$1', count(), sum(k) FROM $1 SETTINGS enable_filesystem_cache = 0"
}

# RESTORE has returned, so its entry is in the object storage.
function check_waited()
{
    local path last position
    path=$(get_path "$1")
    last=$(sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: replace\n%'")
    position=$(sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'")
    [[ $last -gt 0 && $position -ge $last ]] && echo "$1 can be recovered with the restored rows" || echo "$1: position $position, last entry $last"
}

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
other_backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_plain')"

for table in living other plain; do
    [[ $table == plain ]] && period=0 || period=10000
    sql "CREATE TABLE $table UUID '$(sql "SELECT generateUUIDv4()")' $(definition $period)"
done
sql "INSERT INTO living VALUES (1), (2)"
sql "INSERT INTO living VALUES (3)"
sql "BACKUP TABLE living TO $backup" | status
sql "INSERT INTO living VALUES (100)"

echo "-- beside the living table"
sql "RESTORE TABLE living AS restored FROM $backup" | status
sql "INSERT INTO restored VALUES (1000)"
show living
show restored
check_waited restored
sql "SELECT uniqExact(zookeeper_path), sum(total_replicas) FROM system.replicas WHERE database = currentDatabase() AND table IN ('living', 'restored')"

[[ $(get_incarnation living) != "$(get_incarnation restored)" ]] && echo "two incarnations"
for table in living restored; do
    incarnation=$(get_incarnation $table)
    prefix=$(get_prefix "$incarnation")
    # The object of the table names it, and its first state is there.
    sql "SELECT '$table', countIf(x = 'T: $(get_path $table)') FROM s3('$prefix/recovery/$incarnation/table', 'clickhouse', 'clickhouse', 'LineAsString', 'x String')"
    sql "SELECT count() > 1 FROM s3('$prefix/recovery/$incarnation/*', 'clickhouse', 'clickhouse', 'One')"
done

echo "-- into a table without recovery, and into one that has it, unlike the backup"
sql "RESTORE TABLE living AS plain FROM $backup SETTINGS allow_different_table_def = 1" | status
show plain
sql "BACKUP TABLE plain TO $other_backup" | status
sql "RESTORE TABLE plain AS other FROM $other_backup SETTINGS allow_different_table_def = 1" | status
show other
check_waited other
# Tables with rows stay, so that the audit finds the record of each object.
