#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An insert is committed, and its reply is lost. Then Keeper starts with a copy of its data from before the insert, so the next session says
# that the insert has failed. But another replica has read the entry before, and its delta arrives in the object storage after that. A
# recovery takes the part from the delta, so its objects must still be there. Neither the insert nor a sweep may delete them.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root="/clickhouse/shared_merge_tree"
output="${CLICKHOUSE_TMP}/insert_${CLICKHOUSE_DATABASE}.txt"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_commit_write_zk_fail_after_op smt_keep_unknown_outcome smt_insert_pause_before_resolve smt_insert_pause_before_send \
        smt_recovery_client_repeats_write smt_updater_pause smt_session_pause smt_orphans_have_no_lifetime; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function get_nodes()
{
    sql "SELECT path || '/' || name FROM system.zookeeper WHERE path IN ('$path/$t/parts', '$path/$t/tokens') ORDER BY 1"
}

for t in given_up refused; do
    echo "-- $t"
    for i in 1 2; do
        # Only the second replica writes deltas.
        sql "CREATE TABLE ${t}_$i (k UInt64) ENGINE = SharedMergeTree('$path/$t', '$i') ORDER BY k
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $((i == 1 ? 10000 : 1)),
                shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 1"
    done
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$t' AND name LIKE 'table-%'")
    url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
    sql "INSERT INTO ${t}_1 VALUES (1)"
    sql "SYSTEM SYNC REPLICA ${t}_2"
    # An ALTER waits until the object storage has everything before it.
    sql "ALTER TABLE ${t}_2 MODIFY COMMENT 'x'"
    nodes=$(get_nodes)
    last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/$t/log'")
    delta="delta-$(sql "SELECT concat(leftPad(extract(value, 'generation: ([0-9]*)'), 10, '0'), '-', leftPad(extract(value, 'position: ([0-9]*)'), 20, '0'))
        FROM system.zookeeper WHERE path = '$path/$t' AND name = 'recovery'")"

    sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
    sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
    insert="INSERT INTO ${t}_1 SETTINGS insert_deduplication_token = 'x' VALUES (2)"
    if [[ $t == given_up ]]; then
        # The query ends, and the table goes on to look for the outcome.
        sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
        sql "$insert" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
    else
        sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_resolve"
        sql "$insert" > "$output" &
        sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_resolve PAUSE"
    fi
    # The other replica has read the entry and tries to write the delta. Nothing else of the table is missing there.
    wait_for "SELECT count() > 0 FROM system.background_schedule_pool
        WHERE database = currentDatabase() AND table = '${t}_2' AND log_name LIKE '%(SharedMergeTreeRecovery)' AND executing AND elapsed_ms > 3000"

    sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
    # The log is created again, so that the next entry gets the number of the lost one. Each node below it counts, also one that is removed.
    commands="rmr '$path/$t/log' 1000; create '$path/$t/log' ''"
    for ((n = 0; n <= last; ++n)); do
        name=$(printf 'log-%010d' $n)
        entry=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/$t/log' AND name = '$name'")
        commands+="; create '$path/$t/log/$name' '$entry'"
        [[ -z $entry ]] && commands+="; rm '$path/$t/log/$name'"
    done
    for node in $(comm -13 <(echo "$nodes") <(get_nodes)); do
        commands+="; rm '$node'"
    done
    keeper "$commands"
    sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
    if [[ $t == given_up ]]; then
        sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
        sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
        wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '${t}_1'"
        # It waits until the outcome is known.
        sql "DETACH TABLE ${t}_1 SYNC"
    else
        # The insert is sent again. Before that, the same rows get in through the other replica, so Keeper refuses the second request.
        sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_send"
        sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
        sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
        sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_send PAUSE"
        sql "${insert/_1/_2}"
        sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send"
        wait
        cat "$output"
        rm "$output"
        sql "DETACH TABLE ${t}_1 SYNC"
    fi
    echo "in Keeper: $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/$t/parts'") parts"

    sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
    wait_for "SELECT count() FROM s3('${url}recovery/$incarnation/$delta', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
    if [[ $t == given_up ]]; then
        # For this Keeper, the objects of the part belong to nobody. The other replica has compared the log before the delta was there. In the
        # second case, its own insert is another entry with the same number, so it stops anyway.
        sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
        wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '${t}_2'"
        sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"
    fi
    keeper "rmr '$path/$t' 1000"
    sql "DETACH TABLE ${t}_2"
    sql "ATTACH TABLE ${t}_2"
    sql "SYSTEM RESTORE REPLICA ${t}_2 FORCE"
    sql "SELECT count(), sum(k) FROM ${t}_2 SETTINGS enable_filesystem_cache = 0"
done
