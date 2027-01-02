#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: a metric over all tables of the server, and a failpoint
# no-replicated-database: ON CLUSTER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If Keeper has lost an entry of the log, the object storage does not get anything that comes after it. Somebody has to notice that, and nobody
# may wait for it. A replica that reads the log one by one stops there too. The object storage has a prefix of its own here, because the test
# drops tables with rows.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --max_execution_time 60 --distributed_ddl_output_mode throw -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 90))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

function create()
{
    sql "CREATE TABLE $1 ($2) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k
        SETTINGS disk = disk(type = s3, endpoint = '$place', access_key_id = 'clickhouse', secret_access_key = 'clickhouse'),
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_recovery_period_seconds = 1"
}

function objects()
{
    echo "s3('$place$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

# This one stays for the audit, which reads only one place.
# Without recovery, because the metric below is the largest delay of all tables.
sql "CREATE TABLE somewhere (k UInt64) ENGINE = SharedMergeTree('$path/somewhere', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
sql "INSERT INTO somewhere VALUES (1)"
bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$(get_incarnation somewhere)'")
bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
place="$bucket$CLICKHOUSE_TEST_UNIQUE_NAME/"

# The error of a statement, and whether it names the first entry that is lost.
function describe()
{
    if [[ "$1" == *"$lost is missing"* ]]; then
        grep -oE "\([A-Z_]{4,}\)" <<< "$1" | tail -n 1
    else
        echo "$lost is not named: $1"
    fi
}

# $1: how many entries are lost. The numbers of the log go on after them.
function check()
{
    local t="t$1" last incarnation root_id output requests=""
    create "$t" "k UInt64"
    incarnation=$(get_incarnation "$t")
    sql "INSERT INTO $t VALUES (1)"
    wait_for "SELECT toUInt64(extract(value, 'position: ([0-9]+)')) = (SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/$t/log')
        FROM system.zookeeper WHERE path = '$path/$t' AND name = 'recovery'"
    last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/$t/log'")
    lost="$path/$t/log/log-$(printf %010d $((last + 1)))"
    # Keeper counts every node that was created there. The replica has a watch only on the next one, so nothing wakes it up.
    for ((i = 1; i <= $1; ++i)); do
        requests+="create '$path/$t/log/log-$(printf %010d $((last + 2)))' 'x'; rm '$path/$t/log/log-$(printf %010d $((last + 2)))'; "
    done
    $CLICKHOUSE_KEEPER_CLIENT -q "$requests"

    echo "a replica that runs"
    sql "INSERT INTO $t VALUES (2)"
    describe "$(sql "SELECT count() FROM $t")"
    wait_for "SELECT absolute_delay > 0 FROM system.replicas WHERE database = currentDatabase() AND table = '$t'"
    wait_for "SYSTEM RELOAD ASYNCHRONOUS METRICS; SELECT value >= 3 FROM system.asynchronous_metrics WHERE metric = 'SharedMergeTreeMaxRecoveryDelay'"

    echo "after a restart it has everything, and only the object storage lacks something"
    sql "SYSTEM RESTART REPLICA $t"
    sql "SELECT count() FROM $t"
    sql "INSERT INTO $t VALUES (3)"
    sql "SELECT count() FROM $t"
    # A release build comes here in less than three seconds.
    wait_for "SELECT recovery_delay >= 3 FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = '$t' AND is_local AND state = 'active'"
    wait_for "SELECT NOT is_readonly AND position(zookeeper_exception, '$lost is missing') > 0 FROM system.replicas WHERE database = currentDatabase() AND table = '$t'"
    wait_for "SYSTEM RELOAD ASYNCHRONOUS METRICS; SELECT value >= 3 FROM system.asynchronous_metrics WHERE metric = 'SharedMergeTreeMaxRecoveryDelay'"

    echo "the statements are committed, and are not repeated"
    output=$(sql "ALTER TABLE $t ON CLUSTER test_shard_localhost ATTACH PARTITION tuple() FROM source")
    describe "$output"
    grep -oE -m1 "The statement has changed the table before this error, completely or in part, so it is not executed again" <<< "$output"
    sql "SELECT count() FROM $t"
    describe "$(sql "ALTER TABLE $t ADD COLUMN v UInt64")"
    sql "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = '$t' AND name = 'v'"

    echo "a copy, and the end of the table"
    create "copy_of_$t" "k UInt64, v UInt64"
    sql "ALTER TABLE copy_of_$t ATTACH PARTITION ALL FROM $t"
    describe "$(sql "DROP TABLE $t SYNC")"
    sql "SELECT count() FROM $(objects "recovery/$incarnation/en*")"
    root_id=$(sql "SELECT extract(value, 'root id: ([0-9a-f]{32})') FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$incarnation'")
    sql "INSERT INTO FUNCTION s3('${place}recovery/$incarnation/end', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SELECT 'format version: 1\ndecision: dropped\nroot id: $root_id\n'"
    wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path' AND name = '$t'"
    sql "SELECT count(), sum(k) FROM copy_of_$t"
}

create source "k UInt64"
sql "INSERT INTO source VALUES (4)"

echo "-- one entry is lost"
check 1
# So many that no request for the next entries shows a later one.
echo "-- many entries are lost"
check 20

echo "-- nothing is left in this place"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
for table in source copy_of_t1 copy_of_t20; do sql "DROP TABLE $table SYNC"; done
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE prefix LIKE '%$CLICKHOUSE_TEST_UNIQUE_NAME%'"
sql "SELECT count() FROM $(objects "*/*/*/*/*") WHERE _path NOT LIKE '%/recovery%'"
# These objects stay for ever, so that nobody recovers the tables. The audit does not know them, because it reads only one place.
for object in $(sql "SELECT DISTINCT substring(_path, position(_path, '/') + 1) FROM $(objects "recovery/*/*")"); do
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$bucket$object"
done
