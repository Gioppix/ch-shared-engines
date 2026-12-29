#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `REMOVE TTL` does not wait for a mutation that calculates the TTL. The mutation has to end then, although there is no TTL any more.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 0 --alter_sync 0 -q "$1" 2>&1 < /dev/null
}

# $1: the table, $2: its TTL. The rows are 10 days old, and no merge applies a TTL.
function create()
{
    sql "CREATE TABLE $1 (d DateTime, id UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY id TTL d + INTERVAL $2
        SETTINGS storage_policy = 's3_cache', materialize_ttl_recalculate_only = 0, replicated_max_mutations_in_one_entry = 1"
    sql "SYSTEM STOP TTL MERGES $1"
    sql "INSERT INTO $1 SELECT now() - INTERVAL 10 DAY, number, number FROM numbers(5)"
    sql "SYSTEM STOP MERGES $1"
}

function wait_for_mutations()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done") == 0 ]] && return
        sleep 0.1
    done
    echo "timeout: $(sql "SELECT command, latest_fail_reason FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done")"
}

echo "-- MATERIALIZE TTL, and a later mutation does not wait for ever"
create materialized "1 YEAR"
sql "ALTER TABLE materialized MATERIALIZE TTL"
sql "ALTER TABLE materialized REMOVE TTL"
sql "ALTER TABLE materialized UPDATE v = v + 1 WHERE 1"
sql "SYSTEM START MERGES materialized"
wait_for_mutations materialized
sql "SELECT count(), sum(v) FROM materialized"

echo "-- MODIFY TTL: the part reaches the version of the ALTER, so it can be detached, attached and backed up"
create modified "1 YEAR"
sql "ALTER TABLE modified MODIFY TTL d + INTERVAL 2 YEAR"
sql "ALTER TABLE modified REMOVE TTL"
sql "SYSTEM START MERGES modified"
wait_for_mutations modified
backup="Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')"
sql "BACKUP TABLE modified TO $backup FORMAT Null"
sql "CREATE TABLE restored (d DateTime, id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id"
sql "RESTORE TABLE modified AS restored FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null"
sql "SELECT count(), sum(v) FROM restored"
sql "ALTER TABLE modified DETACH PARTITION ID 'all'"
sql "SELECT count() FROM modified"
sql "ALTER TABLE modified ATTACH PARTITION ID 'all'"
sql "SELECT count(), sum(v) FROM modified"
sql "DROP TABLE restored SYNC"

echo "-- the same TTL again: the bounds from before the UPDATE do not count"
create again "1 DAY"
sql "ALTER TABLE again MATERIALIZE TTL"
sql "ALTER TABLE again REMOVE TTL"
sql "ALTER TABLE again UPDATE d = toDateTime('2100-01-01 00:00:00') WHERE 1"
sql "SYSTEM START MERGES again"
wait_for_mutations again
sql "ALTER TABLE again MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0, alter_sync = 2"
sql "SYSTEM START TTL MERGES again"
sql "OPTIMIZE TABLE again FINAL"
sql "SELECT count(), sum(v) FROM again"
