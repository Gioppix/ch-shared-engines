#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The same as for an insert with an older Keeper, for a lightweight `UPDATE`: it is committed, and its reply is lost. Then Keeper starts with a copy
# of its data from before, so the next session says that the update has failed. But another replica has read the entry before, and its
# delta arrives in the object storage after that. A recovery takes the patch part from the delta, so the update may not delete its objects.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root="/clickhouse/shared_merge_tree"
output="${CLICKHOUSE_TMP}/update_${CLICKHOUSE_DATABASE}.txt"
query_id="update_${CLICKHOUSE_DATABASE}"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_lightweight_update 1 "${@:2}" -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_commit_write_zk_fail_after_op smt_update_pause_before_commit smt_update_pause_before_resolve \
        smt_update_pause_after_block_number smt_updater_pause smt_session_pause smt_recovery_client_repeats_write; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function wait_failpoint()
{
    timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "timeout: $1"
}

function get_parts()
{
    sql "SELECT path || '/' || name FROM system.zookeeper WHERE path = '$path/parts' ORDER BY 1"
}

for i in 1 2; do
    # The period is long, so only the statements write deltas.
    sql "CREATE TABLE t_$i (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000, enable_block_number_column = 1,
            enable_block_offset_column = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    # Otherwise Keeper can lose the old entries of the log before the test copies them.
    sql "SYSTEM STOP CLEANUP t_$i"
done
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
sql "INSERT INTO t_1 VALUES (1, 1), (2, 2)"
# After this one, the table has the feature and the nodes of the partition of the patches. The statement waits until the object storage has it.
sql "UPDATE t_1 SET v = v + 10 WHERE k = 1"
sql "SYSTEM SYNC REPLICA t_2"
last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log'")
recovery="FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'"
[[ $(sql "SELECT extract(value, 'position: ([0-9]*)') $recovery") == "$last" ]] || echo "the object storage does not have everything"
delta=$(sql "SELECT concat('delta-', leftPad(extract(value, 'generation: ([0-9]*)'), 10, '0'), '-', leftPad('$last', 20, '0')) $recovery")
id=$(sql "SELECT extract(value, '\nid: ([0-9a-z-]+)') $recovery")
parts=$(get_parts)

sql "SYSTEM ENABLE FAILPOINT smt_update_pause_before_commit"
sql "UPDATE t_1 SET v = v + 100 WHERE k = 2" --query_id "$query_id" > "$output" &
wait_failpoint smt_update_pause_before_commit
# The end of an epoch does not wait for the period, so a server could write a delta. It must not be there before the one of the other server.
sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "SYSTEM ENABLE FAILPOINT smt_update_pause_before_resolve"
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit"
wait_failpoint smt_update_pause_before_resolve
# What another server would write that has read the entry.
content=$(sql "SELECT base64Encode(concat(content, 'checksum: ', lower(hex(reverse(sipHash128(content)))), '\n'))
    FROM (SELECT concat('format version: 1\nfrom id: $id\nto: $((last + 1))\nentry: $((last + 1))\t', toString(length(value)), '\n\n', value) AS content
        FROM system.zookeeper WHERE path = '$path/log' AND name = '$(printf 'log-%010d' $((last + 1)))' AND value LIKE '%type: update%')")
[[ -n $content ]] || echo "the update is not in the log"

sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_failpoint smt_session_pause
# The log is created again, so that the next entry gets the number of the lost one. Each node below it counts, also one that is removed.
commands="rmr '$path/log' 1000; create '$path/log' 'x'"
for ((n = 0; n <= last; ++n)); do
    name=$(printf 'log-%010d' $n)
    entry=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' AND name = '$name'")
    commands+="; create '$path/log/$name' '${entry:-x}'"
    [[ -z $entry ]] && commands+="; rm '$path/log/$name'"
done
for node in $(comm -13 <(echo "$parts") <(get_parts)); do
    commands+="; rm '$node'"
done
$CLICKHOUSE_KEEPER_CLIENT -q "$commands"

# The update hears that it has failed, and begins again. It is killed there, so only the first try has written a patch part for this row.
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
sql "SYSTEM ENABLE FAILPOINT smt_update_pause_after_block_number"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_before_resolve"
wait_failpoint smt_update_pause_after_block_number
sql "KILL QUERY WHERE query_id = '$query_id' ASYNC FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_after_block_number"
wait
grep -oE "\([A-Z_]{4,}\)" "$output" | tail -n 1
rm "$output"
sql "DETACH TABLE t_1 SYNC"
echo "in Keeper: $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/parts'") parts"

# Now the delta of the other server arrives, and Keeper is lost.
sql "INSERT INTO FUNCTION s3('${url}recovery/$incarnation/$delta', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT base64Decode('$content')"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "DETACH TABLE t_2"
sql "ATTACH TABLE t_2"
sql "SYSTEM RESTORE REPLICA t_2 FORCE"
sql "SELECT k, v FROM t_2 ORDER BY k SETTINGS enable_filesystem_cache = 0"
