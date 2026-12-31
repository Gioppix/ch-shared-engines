#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
        SYSTEM DISABLE FAILPOINT smt_session_pause;
        SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime;
    "
    ' EXIT

# A table with recovery writes its log to the object storage. Statements wait for that, inserts do not. If somebody recovers the table in
# another Keeper, or if Keeper has lost entries, nothing is committed any more.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function expect()
{
    local error=$1 text=$2 output
    output=$(sql "$3")
    [[ "$output" == *"$text"* ]] || echo "no '$text' in: $output"
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    sql "CREATE TABLE $1_$2 (k UInt64) ENGINE = SharedMergeTree('$root/$1', '$2') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, shared_merge_tree_recovery_period_seconds = $3"
}

function get_position()
{
    sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/$1' AND name = 'recovery'"
}

function get_last_entry()
{
    sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$root/$1/log' $2"
}

function get_directory()
{
    local location
    location=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
            AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$root/$1' AND name LIKE 'table-%') FORMAT TSV")
    sed -E 's|([^:])/+|\1/|g' <<< "$location"
}

# The last statement that removed rows is in the object storage.
function check_waited()
{
    local last
    last=$(get_last_entry "$1" "AND value LIKE '%type: drop%'")
    [[ $last -gt 0 && $(get_position "$1") -ge $last ]] || echo "the statement $last has not waited"
}

function count_deltas()
{
    sql "SELECT count() FROM s3('$(get_directory "$1")/delta-*', 'clickhouse', 'clickhouse', 'One')"
}

# Instead of the next delta: one with copies of these entries, numbered from the position on. Sets `delta`.
function write_other_delta()
{
    local table=$1 position id numbers=() texts=() header="" i
    position=$(get_position "$table")
    id=$(sql "SELECT extract(value, '\nid: ([0-9a-z-]+)') FROM system.zookeeper WHERE path = '$root/$table' AND name = 'recovery'")
    shift
    delta="$(get_directory "$table")/delta-0000000001-$(printf %020d "$position")"
    for i in "$@"; do
        texts+=("(SELECT value FROM system.zookeeper WHERE path = '$root/$table/log' AND toUInt64(substring(name, 5)) = $i)")
        numbers+=("'\nentry: $((position + ${#texts[@]}))\t', toString(length(${texts[-1]}))")
    done
    header=$(IFS=,; echo "${numbers[*]}")
    sql "INSERT INTO FUNCTION s3('$delta', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SELECT concat(content, 'checksum: ', lower(hex(reverse(sipHash128(content)))), '\n')
        FROM (SELECT concat('format version: 1\nfrom id: $id\nto: $((position + $#))', $header, '\n\n', $(IFS=,; echo "${texts[*]}")) AS content)"
}

function remove_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$1"
}

# Without the state of the table. With a second argument, one client looks so many times. Prints each number that it has seen.
function count_data_objects()
{
    local count query
    count="SELECT count() FROM s3('$(get_directory "$1" | sed 's|/recovery/|/*/|')/**', 'clickhouse', 'clickhouse', 'One') WHERE _path NOT LIKE '%/recovery/%'"
    query=$count
    for _ in $(seq 2 "${2:-1}"); do
        query+="; SELECT sleep(0.1) FORMAT Null; $count"
    done
    sql "$query" | uniq
}

function close_generation()
{
    sql "INSERT INTO FUNCTION s3('$(get_directory "$1")/generation-0000000001', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SELECT 'format version: 1\ndecision: closed\n'"
}

echo "-- inserts do not wait, a statement does"
# The period is long, so only the statements write, and the `CREATE` of the second replica.
create t 1 10000
create t 2 10000
sql "INSERT INTO t_1 SELECT number FROM numbers(6)"
get_position t
count_deltas t
sql "ALTER TABLE t_1 DROP PARTITION 0"
check_waited t
count_deltas t

echo "-- a delta contains the entries as they are in Keeper"
sql "SELECT count() > 0, countIf(position((SELECT arrayStringConcat(groupArray(x)) FROM s3('$(get_directory t)/delta-*', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')), value) = 0)
    FROM system.zookeeper WHERE path = '$root/t/log' AND toUInt64(substring(name, 5)) BETWEEN 1 AND $(get_position t)"

echo "-- a writer stops after its delta: the next one goes on from there"
before=$(get_position t)
deltas=$(count_deltas t)
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
sql "ALTER TABLE t_1 DROP PARTITION 1" &
for _ in {1..300}; do
    [[ $(count_deltas t) == $((deltas + 1)) ]] && break
    sleep 0.1
done
[[ $(count_deltas t) == $((deltas + 1)) ]] || echo "the delta was not written"
[[ $(get_position t) == "$before" ]] || echo "the position has moved"
sql "INSERT INTO t_2 VALUES (10)"
jobs -r | wc -l
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
sql "ALTER TABLE t_2 DROP PARTITION 2"
wait
check_waited t

echo "-- several statements on two replicas at the same time"
for k in 3 4; do
    for replica in 1 2; do
        sql "ALTER TABLE t_$replica DROP PARTITION $k" &
    done
done
wait
check_waited t
# A new session compares the whole log with the deltas.
sql "DETACH TABLE t_1; ATTACH TABLE t_1; INSERT INTO t_1 VALUES (11); SELECT k FROM t_1 ORDER BY k"

echo "-- a statement that finds nothing to do waits, too, because it can be the second attempt of one that was committed"
create n 1 10000
sql "INSERT INTO n_1 VALUES (6)"
last=$(get_last_entry n)
sql "SYSTEM SYNC REPLICA n_1"
[[ $(get_position n) -lt $last ]] || echo "the insert has waited"
sql "ALTER TABLE n_1 DROP PARTITION 77"
[[ $(get_position n) -ge $last ]] || echo "the statement has not waited"

echo "-- in the background, and then the cleaning goes on"
create b 1 1
sql "INSERT INTO b_1 VALUES (1); INSERT INTO b_1 SELECT 1 SETTINGS deduplicate_insert = 'disable'"
sql "OPTIMIZE TABLE b_1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
merge=$(get_last_entry b)
wait_for "SELECT count() > 0 AND min(toUInt64(substring(name, 5))) > $merge FROM system.zookeeper WHERE path = '$root/b/log'"
[[ $(get_position b) -ge $merge ]] || echo "entries were removed before they were written"
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/b/retired'"
sql "SELECT k FROM b_1"

echo "-- Keeper does not have an entry that the object storage has, and no process remembers it"
create old 1 10000
sql "INSERT INTO old_1 VALUES (1), (2), (3)"
sql "ALTER TABLE old_1 DROP PARTITION 1"
position=$(get_position old)
# This adds one entry. The delta says that there was another one after it.
sql "DETACH TABLE old_1"
[[ $(get_last_entry old) == $((position + 1)) ]] || echo "unexpected last entry"
write_other_delta old $((position + 1)) "$position"
sql "ATTACH TABLE old_1"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%The object storage has the log entry $((position + 2)), but Keeper does not have it. The table has to be recovered%'
    FROM system.replicas WHERE database = currentDatabase() AND table = 'old_1'"
expect TABLE_IS_READ_ONLY "has to be recovered" "INSERT INTO old_1 VALUES (4)"
expect BAD_ARGUMENTS "start Keeper without data, then use SYSTEM RESTORE REPLICA" "SYSTEM RESTORE REPLICA old_1"
# It has not even joined.
[[ $(get_last_entry old) == $((position + 1)) ]] || echo "the log has changed"
remove_object "$delta"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'old_1'"
sql "INSERT INTO old_1 VALUES (5)"
sql "SELECT k FROM old_1 ORDER BY k"

echo "-- a statement finds a delta with another entry than its own"
sql "ALTER TABLE old_1 DROP PARTITION 2"
position=$(get_position old)
write_other_delta old "$position"
expect UNKNOWN_STATUS_OF_TRANSACTION "The table has the log entry $((position + 1)), but the object storage does not have it yet" "ALTER TABLE old_1 DROP PARTITION 3"
sql "SELECT zookeeper_exception LIKE '%The log entry $((position + 1)) in Keeper is not the one in the object storage%'
    FROM system.replicas WHERE database = currentDatabase() AND table = 'old_1'"
[[ $(get_position old) == "$position" ]] || echo "the position has moved"
remove_object "$delta"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'old_1'"
sql "ALTER TABLE old_1 DROP PARTITION 5"
check_waited old
sql "SELECT count() FROM old_1"

echo "-- the outcome of a commit is unknown: Keeper is asked only after it was compared with the object storage"
create u 1 10000
sql "INSERT INTO u_1 VALUES (1), (2)"
sql "ALTER TABLE u_1 DROP PARTITION 1"
# Without the request, Keeper looks as if it had lost the entry, and with another delta, the object storage has it.
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
expect UNKNOWN_STATUS_OF_INSERT "" "INSERT INTO u_1 SETTINGS insert_keeper_max_retries = 0 VALUES (3)"
position=$(get_position u)
write_other_delta u "$position"
before=$(count_data_objects u)
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%The object storage has the log entry $((position + 1)), but Keeper does not have it. The table has to be recovered%'
    FROM system.replicas WHERE database = currentDatabase() AND table = 'u_1'"
[[ $(count_data_objects u 20) == "$before" ]] || echo "objects were deleted"
# Now Keeper is right, and the insert has failed. But the session that has sent it is over, so only a sweep deletes the objects.
remove_object "$delta"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'u_1'"
# It waits for the outcome of the insert.
sql "DETACH TABLE u_1 SYNC"
[[ $(count_data_objects u) == "$before" ]] || echo "objects were deleted"
sql "ATTACH TABLE u_1"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'u_1'"
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
sql "SYSTEM START CLEANUP u_1"
# The sweep can wait for the next mark first, which comes every 30 seconds.
for _ in {1..1200}; do
    [[ $(count_data_objects u) -lt $before ]] && break
    sleep 0.1
done
[[ $(count_data_objects u) -lt $before ]] || echo "the objects are still there"
sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"
sql "SELECT k FROM u_1"

echo "-- somebody recovers the table in another Keeper: nothing is deleted any more"
create c 1 10000
sql "SYSTEM STOP CLEANUP c_1"
sql "INSERT INTO c_1 VALUES (1), (2); INSERT INTO c_1 SELECT 1 SETTINGS deduplicate_insert = 'disable'"
sql "OPTIMIZE TABLE c_1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
# The object storage has the merge now, so its inputs could go.
sql "ALTER TABLE c_1 DROP PARTITION 2"
close_generation c
before=$(count_data_objects c)
sql "SYSTEM START CLEANUP c_1"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$root/c' AND name = 'replaced'"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'c_1'"
[[ $(count_data_objects c) == "$before" && "$before" -ge 4 ]] || echo "unexpected number of objects, before that it was $before"

echo "-- the table stays like this until somebody drops it, so its next looks at Keeper write nothing"
epoch=$(sql "SELECT name FROM system.zookeeper WHERE path = '$root/c/epochs'")
for i in 1 2; do
    sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
    sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
    nodes[i]=$(sql "SELECT maxIf(ephemeralOwner, name = 'active') AS session, arraySort(groupArray((name, czxid, mzxid)))
        FROM system.zookeeper WHERE path = '$root/c/epochs/$epoch' FORMAT TSV")
    sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
done
# In a new session it has to write.
[[ ${nodes[1]%%$'\t'*} != "${nodes[2]%%$'\t'*}" || ${nodes[1]} == "${nodes[2]}" ]] || echo "written: ${nodes[1]}, then ${nodes[2]}"
[[ ${nodes[1]} == *active* ]] || echo "no session: ${nodes[1]}"

echo "-- when its last replica is dropped, all nodes and objects stay for the recovered table, and there is no \`end\`"
directory=$(get_directory c)
objects="SELECT arraySort(groupArray(_path)) FROM s3('$(sed 's|/recovery/|/*/|' <<< "$directory")/**', 'clickhouse', 'clickhouse', 'One')"
tree="SELECT arraySort(groupArray((path, name, czxid))) FROM system.zookeeper WHERE path IN ('$root/c', '$root/c/members')"
before="$(sql "$objects") $(sql "$tree")"
sql "DROP TABLE c_1 SYNC"
[[ "$(sql "$objects") $(sql "$tree")" == "$before" ]] || echo "changed, before that it was $before"
[[ $before == *generation-0000000001* && $before == *replaced* && $before != */end\'* ]] || echo "unexpected: $before"

echo "-- somebody recovers the table in another Keeper: the next statement finds it, and all replicas stop"
close_generation t
# Usually it has committed before it finds that out. But the session of the table can have looked a moment earlier, and then nothing is committed.
output=$(sql "ALTER TABLE t_1 DROP PARTITION 5")
# The message can also have the error of the last attempt to write to the object storage. The one of the statement comes after it.
code=$(grep -F "was recovered in another Keeper" <<< "$output" | grep -oE "\((UNKNOWN_STATUS_OF_TRANSACTION|TABLE_IS_READ_ONLY)\)" | tail -n 1)
echo "$code $(sql "SELECT count() FROM t_1 WHERE k = 5")" | grep -vxE "\(UNKNOWN_STATUS_OF_TRANSACTION\) 0|\(TABLE_IS_READ_ONLY\) 1"
sql "SELECT value FROM system.zookeeper WHERE path = '$root/t' AND name = 'replaced'"
wait_for "SELECT countIf(is_readonly AND zookeeper_exception LIKE '%recovered in another Keeper%') = 2
    FROM system.replicas WHERE database = currentDatabase() AND table LIKE 't\_%'"
expect TABLE_IS_READ_ONLY "was recovered in another Keeper" "INSERT INTO t_2 VALUES (12)"
expect TABLE_IS_READ_ONLY "was recovered in another Keeper" "CREATE TABLE t_3 AS t_1 ENGINE = SharedMergeTree('$root/t', '3') PARTITION BY k ORDER BY k SETTINGS storage_policy = 's3_cache'"
echo "-- also after a restart, and the rows can still be read"
sql "DETACH TABLE t_1; ATTACH TABLE t_1"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%recovered in another Keeper%' FROM system.replicas WHERE database = currentDatabase() AND table = 't_1'"
for replica in 1 2; do
    sql "SELECT groupArray(k) FROM (SELECT k FROM t_$replica WHERE k != 5 ORDER BY k)"
done
expect TABLE_IS_READ_ONLY "was recovered in another Keeper" "INSERT INTO t_1 VALUES (13)"

echo "-- a replica whose name was removed does not join it any more"
for replica in 1 2; do
    create removed $replica 10000
done
sql "DETACH TABLE removed_2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE removed_1"
sql "ATTACH TABLE removed_2"
close_generation removed
expect TABLE_IS_READ_ONLY "was recovered in another Keeper" "SYSTEM RESTORE REPLICA removed_2"
sql "SELECT name FROM system.zookeeper WHERE path = '$root/removed/members' ORDER BY name"

echo "-- without a statement, the next period finds it"
close_generation b
# It can already be refused, if the last look was long ago.
sql "INSERT INTO b_1 VALUES (2)" > /dev/null
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%recovered in another Keeper%' FROM system.replicas WHERE database = currentDatabase() AND table = 'b_1'"

# The tables stay, so that the audit finds the record of each object.
