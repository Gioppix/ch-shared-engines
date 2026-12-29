#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An earlier version could write a part with a metadata version above the one of the table. Such a table has to work, and the next mutation
# or merge writes the right version.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --allow_drop_detached 1 --select_sequential_consistency 1 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_too_high_metadata_version smt_forget_done_mutations_early; do sql "SYSTEM DISABLE FAILPOINT $name"; done
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1_$i (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '$i') ORDER BY k
            SETTINGS storage_policy = 's3_cache', finished_mutations_to_keep = 0"
    done
    sql "INSERT INTO $1_1 SELECT number, number FROM numbers(10)"
}

function damage()
{
    sql "SYSTEM ENABLE FAILPOINT smt_too_high_metadata_version"
    sql "$1"
    sql "SYSTEM DISABLE FAILPOINT smt_too_high_metadata_version"
}

function versions()
{
    sql "SELECT 'version in Keeper', extract(value, 'metadata version: (\\\\d+)') FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/$1'"
}

function load_again()
{
    sql "DETACH TABLE $1"
    sql "ATTACH TABLE $1"
    sql "SYSTEM SYNC REPLICA $1"
}

echo "-- a part of the table"
create live
damage "ALTER TABLE live_1 UPDATE v = 0 WHERE k = 1000 SETTINGS mutations_sync = 2"
versions live/parts
for i in 1 2; do sql "SYSTEM STOP MERGES live_$i"; done
sql "ALTER TABLE live_1 RENAME COLUMN v TO w SETTINGS alter_sync = 0, mutations_sync = 0"
sql "SYSTEM SYNC REPLICA live_2"
sql "SELECT 'read from the log', sum(w) FROM live_2"
load_again live_2
sql "SELECT 'read when the table was loaded', sum(w) FROM live_2"
sql "SYSTEM START MERGES live_2"
sql "ALTER TABLE live_2 UPDATE w = w + 1 WHERE 1 SETTINGS mutations_sync = 2"
sql "SELECT 'after the mutations', sum(w) FROM live_1"
versions live/parts

echo "-- a detached part that has all changes"
create detached
damage "ALTER TABLE detached_1 DETACH PARTITION ID 'all'"
versions detached/detached
load_again detached_2
sql "ALTER TABLE detached_2 ATTACH PARTITION ID 'all'"
sql "SELECT count(), sum(v) FROM detached_1"
versions detached/parts

echo "-- a detached part from before an ALTER whose mutation is forgotten"
damage "ALTER TABLE detached_1 DETACH PARTITION ID 'all'"
sql "INSERT INTO detached_1 SELECT number + 10, number FROM numbers(5)"
sql "ALTER TABLE detached_1 RENAME COLUMN v TO w SETTINGS alter_sync = 2, mutations_sync = 2"
sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
for i in 1 2; do wait_for "SELECT count() = 0 FROM system.mutations WHERE database = currentDatabase() AND table = 'detached_$i'"; done
sql "SYSTEM DISABLE FAILPOINT smt_forget_done_mutations_early"
load_again detached_2
sql "ALTER TABLE detached_2 ATTACH PARTITION ID 'all'" | grep -o -m1 METADATA_MISMATCH || echo "attached"
sql "SELECT count(), sum(w) FROM detached_1"
sql "ALTER TABLE detached_2 DROP DETACHED PARTITION ID 'all'"

for table in live detached; do for i in 1 2; do sql "SYSTEM STOP MERGES ${table}_$i"; done; done
