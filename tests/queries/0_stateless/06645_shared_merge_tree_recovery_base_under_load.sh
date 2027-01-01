#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new state of the recovery takes long if others go on writing the log meanwhile. It must not wait for them, and they must not wait for it. If several
# replicas write the log, only one of them writes the states.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for failpoint in smt_recovery_write_base_always smt_recovery_base_limit_is_ten_entries smt_recovery_pause_before_base; do
        sql "SYSTEM DISABLE FAILPOINT $failpoint"
    done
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

# The position of an object of the recovery is in its name.
function objects()
{
    echo "(SELECT toUInt64(splitByChar('-', _file)[3]) AS position FROM s3('$directory/$1-*', 'clickhouse', 'clickhouse', 'One'))"
}

last_entry="(SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log')"
position="(SELECT toUInt64(extract(value, 'position: ([0-9]+)')) FROM system.zookeeper WHERE path = '$path' AND name = 'recovery')"

# Each of these statements adds one entry to the log, and returns when the object storage has it. $1: the replica, $2: how many
columns=0
function alter()
{
    for ((i = 0; i < $2; ++i)); do
        sql "ALTER TABLE t_$1 ADD COLUMN c$((++columns)) UInt8"
    done
}

function get_newest_base()
{
    sql "SELECT max(position) FROM $(objects base)"
}

# Which replica has written each state
function show_writers()
{
    sql "SYSTEM FLUSH LOGS text_log"
    sql "SELECT arrayCompact(groupArray(replica)) FROM (SELECT extract(logger_name, '[.]t_([12]) ') AS replica FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND logger_name LIKE '%' || currentDatabase() || '.t_%(SharedMergeTreeRecovery)'
            AND message LIKE 'The object storage has the state base-%' ORDER BY event_time_microseconds)"
}

# $1: the replica, $2: its columns
function create()
{
    sql "CREATE TABLE t_$1 $2 ENGINE = SharedMergeTree('$path', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

create 1 "(k UInt64)"
directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'), '/recovery/', name)
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%') FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')

echo "-- the log goes on while a state is written, and the state does not wait for it"
alter 1 1
sql "SYSTEM ENABLE FAILPOINT smt_recovery_pause_before_base"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_write_base_always"
sql "SYSTEM WAIT FAILPOINT smt_recovery_pause_before_base PAUSE"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"
before=$(sql "SELECT $position")
alter 1 3
# No statement waits for the entry of an insert.
sql "INSERT INTO t_1 (k) SELECT number FROM numbers(10)"
wait_for "SELECT $position = $last_entry"
sql "SELECT $position > $before"
sql "SYSTEM NOTIFY FAILPOINT smt_recovery_pause_before_base"
wait_for "SELECT count() > 0 FROM $(objects base)"
sql "SELECT groupArray(position) = [$before] FROM $(objects base)"
sql "SELECT count() >= 4 FROM $(objects delta) WHERE position >= $before"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path'"

echo "-- whoever has written the newest state writes the next one, also if only the other replica writes the log"
create 2 "AS t_1"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_base_limit_is_ten_entries"
for _ in 1 2; do
    before=$(get_newest_base)
    alter 2 12
    wait_for "SELECT max(position) > $before FROM $(objects base)"
done
show_writers

echo "-- without it, the other one goes on"
sql "DETACH TABLE t_1"
before=$(get_newest_base)
alter 2 25
wait_for "SELECT max(position) > $before FROM $(objects base)"
show_writers
sql "ATTACH TABLE t_1"
sql "SYSTEM SYNC REPLICA t_1"
sql "SELECT count() FROM t_1"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path'"
