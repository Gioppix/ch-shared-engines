#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve;
        SYSTEM DISABLE FAILPOINT smt_join_out_of_memory;
        SYSTEM DISABLE FAILPOINT smt_session_pause;
    "
}
trap disable_failpoints EXIT

# An insert waits while Keeper is away for a moment. It sends its part again only if the last request is proven to have had no effect.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
retries="--insert_keeper_max_retries 1000 --insert_keeper_retry_initial_backoff_ms 1 --insert_keeper_retry_max_backoff_ms 100"

# Without deduplication, which would hide a part that is inserted twice.
function sql()
{
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --deduplicate_insert disable $retries "${@:2}" -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function expect()
{
    local error=$1 output
    output=$(sql "${@:2}")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xE "\(($error)\)" || echo "expected $error, got: $output"
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function wait_until_writable()
{
    wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

# A replica looks writable until it has noticed that its session is gone. Only an answer of Keeper proves that it has a new one.
function sync()
{
    local output
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        output=$(sql "SYSTEM SYNC REPLICA $1") && return
        sleep 0.1
    done
    echo "timeout: $output"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '1'"
}

# Each part is one object, so that the test can count the uploads. $2: more settings
function create()
{
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0${2:+, $2}"
}

# The replica stays without a session until the failpoint smt_session_pause is disabled.
function lose_session()
{
    sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
}

# Its reply gets lost, and then the session, too.
function start_insert_with_lost_reply()
{
    local failpoint=$1 query=$2
    sql "SYSTEM ENABLE FAILPOINT $failpoint"
    sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_resolve"
    sql "$query" "${@:3}" > "${CLICKHOUSE_TMP}/insert_${CLICKHOUSE_DATABASE}.txt" &
    sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_resolve PAUSE"
    lose_session
}

function get_error()
{
    wait
    # The message contains the error of Keeper, too. The own one is the last.
    grep -oE "\([A-Z_]{8,}\)" "${CLICKHOUSE_TMP}/insert_${CLICKHOUSE_DATABASE}.txt" | tail -n 1
    rm "${CLICKHOUSE_TMP}/insert_${CLICKHOUSE_DATABASE}.txt"
}

echo "-- faults before and after the requests"
create faults
for i in {1..30}; do
    sql "INSERT INTO faults VALUES ($i)" --insert_keeper_fault_injection_probability 0.3 --insert_keeper_fault_injection_seed "$i"
done
sql "SELECT count(), uniqExact(k), sum(k) FROM faults"
sql "SYSTEM FLUSH LOGS part_log, query_log"
# Each request has a new block number, but every part is uploaded once.
sql "SELECT count(), max(splitByChar('_', part_name)[2]::UInt64) > 29
    FROM system.part_log WHERE database = currentDatabase() AND table = 'faults' AND event_type = 'NewPart'"
sql "SELECT count(), sum(ProfileEvents['S3PutObject'])
    FROM system.query_log WHERE current_database = currentDatabase() AND query_kind = 'Insert' AND type = 'QueryFinish'"

echo "-- the replica is readonly before the insert begins, so it waits before it uploads anything"
create late
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'late'"
expect TABLE_IS_READ_ONLY "INSERT INTO late VALUES (100)" --insert_keeper_max_retries 0
sql "INSERT INTO late VALUES (1)" &
wait_for "SELECT count() = 1 FROM system.processes WHERE current_database = currentDatabase() AND query_kind = 'Insert'"
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait
sql "SELECT k FROM late"

# With recovery, the object storage would get the log as it is at any moment, and the test changes it by hand.
create t "shared_merge_tree_recovery_period_seconds = 0"
epoch=$(get_epoch t)

echo "-- the session is lost before the request"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
sql "INSERT INTO t VALUES (1)" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE"
lose_session
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
# An insert that begins now waits, too.
sql "INSERT INTO t VALUES (2)" &
wait_for "SELECT count() = 2 FROM system.processes WHERE current_database = currentDatabase() AND query_kind = 'Insert'"
expect "KEEPER_EXCEPTION|TABLE_IS_READ_ONLY" "INSERT INTO t VALUES (100)" --insert_keeper_max_retries 0 | grep -c "("
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait
sql "SELECT k FROM t ORDER BY k"

echo "-- the session is lost with the reply of a request that Keeper has executed"
start_insert_with_lost_reply smt_commit_write_zk_fail_after_op "INSERT INTO t VALUES (3)"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
get_error
sql "SELECT k FROM t ORDER BY k"

echo "-- the same with a request that has not arrived"
start_insert_with_lost_reply smt_commit_write_zk_fail_before_op "INSERT INTO t VALUES (4)"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
get_error
sql "SELECT k FROM t ORDER BY k"
[[ $(get_epoch t) == "$epoch" ]] || echo "the epoch has changed"

echo "-- the time is over before the outcome is known, so the client gets no other answer, and the part stays"
start_insert_with_lost_reply smt_commit_write_zk_fail_after_op "INSERT INTO t VALUES (5)" --insert_keeper_max_retries 0
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
get_error
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
sync t
sql "SELECT k FROM t ORDER BY k"

function get_last_entry()
{
    sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/t/log'"
}

function get_entry()
{
    sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/log' AND name = '$1'"
}

echo "-- Keeper was restored from an older snapshot, so it proves nothing that the entry is missing"
earlier=$(get_last_entry)
earlier_value=$(get_entry "$earlier")
# Any other entry will do, but it must be a valid one.
changed=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/log' ORDER BY name DESC LIMIT 1 OFFSET 1")
start_insert_with_lost_reply smt_commit_write_zk_fail_after_op "INSERT INTO t VALUES (6)"
last=$(get_last_entry)
last_value=$(get_entry "$last")
[[ $last != "$earlier" ]] || echo "there is no new entry"
keeper "rm '$path/t/log/$last'; set '$path/t/log/$earlier' '$changed'"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
get_error
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%has lost writes%' FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
keeper "set '$path/t/log/$earlier' '$earlier_value'; create '$path/t/log/$last' '$last_value'"
wait_until_writable t
sync t
sql "SELECT k FROM t ORDER BY k"

echo "-- the table is detached before the outcome is known"
start_insert_with_lost_reply smt_commit_write_zk_fail_after_op "INSERT INTO t VALUES (7)"
sql "DETACH TABLE t" &
detach=$!
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait $detach
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
get_error
# The insert can hold the table for another moment after its client has the answer. The first `ATTACH` after that also destroys the
# detached table, which warns that the outcome of a commit is still unknown.
end=$((SECONDS + 120))
while ((SECONDS < end)); do
    sql "ATTACH TABLE t" > /dev/null && break
    sleep 0.1
done
wait_until_writable t
sql "SELECT k FROM t ORDER BY k"
