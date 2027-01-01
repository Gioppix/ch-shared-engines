#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper starts with an older copy of its data. Then the last replica that it knows must not drop the table: others can have joined since, and
# the object storage has rows that this Keeper does not know. The server has kept running, so it knows the size of the table, and that is small.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_session_pause"' EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$2', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $3"
}

function find_objects()
{
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'")
    url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
}

# How far the object storage has the log, before the last write. A copy of Keeper has the position and the log from the same moment.
function remember_position()
{
    older_recovery=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/$1' AND name = 'recovery'")
}

# Keeper loses the last entry of the log and the nodes in `$2`, and the table `$1` finds that out in its next session. It has read its parts before, so its size is known.
function make_older()
{
    local name=$1 nodes=$2 entry id
    entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/$name/log'")
    id=$(sql "SELECT extract(value, '\\nid: ([0-9a-z-]*)') FROM system.zookeeper WHERE path = '$path/$name/log' AND name = '$entry'")
    sql "SELECT extract(value, 'type: ([a-z ]*)') FROM system.zookeeper WHERE path = '$path/$name/log' AND name = '$entry'"
    wait_for "SELECT count() > 0 FROM s3('${url}recovery/$incarnation/delta-*', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') WHERE x LIKE '%$id%'"
    sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
    $CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/$name/log/$entry'${nodes}; set '$path/$name/recovery' '$older_recovery'"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
    wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '${name}_1'"
}

# The marker of the table in Keeper, and whether the object storage says that it was dropped.
function show_end()
{
    sql "SELECT (SELECT count() FROM system.zookeeper WHERE path = '$path/$1' AND name = 'table-$incarnation'),
        (SELECT count() FROM s3('${url}recovery/$incarnation/en*', 'clickhouse', 'clickhouse', 'One', 'x UInt8'))"
}

echo "-- a second replica has joined, and Keeper does not know it"
# With such a long period, the object storage has the join only because the statement has waited for it.
create joined_1 joined 10000
sql "INSERT INTO joined_1 SELECT number FROM numbers(4)"
find_objects joined
remember_position joined
create joined_2 joined 10000
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/joined/members' AND name = 'joined_2'")
[[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1
make_older joined "; rm '$path/joined/members/joined_2'; rmr '$path/joined/epochs/$epoch'"
sql "DROP TABLE joined_1 SYNC"
show_end joined
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/joined'"
sql "DETACH TABLE joined_2"
sql "ATTACH TABLE joined_2"
sql "SYSTEM RESTORE REPLICA joined_2 FORCE"
sql "SELECT count(), sum(k) FROM joined_2 SETTINGS enable_filesystem_cache = 0"

echo "-- Keeper does not know the last insert"
create insert_1 insert 1
sql "INSERT INTO insert_1 VALUES (1)"
find_objects insert
remember_position insert
sql "INSERT INTO insert_1 VALUES (2)"
make_older insert
sql "DROP TABLE insert_1 SYNC"
show_end insert
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/insert'"
# Nobody has the table any more, so the object storage has to say what it was.
sql "$(sql "SELECT attach_query FROM system.shared_merge_tree_recoverable WHERE incarnation = '$incarnation' FORMAT TSVRaw")"
sql "SYSTEM RESTORE REPLICA insert_1 FORCE"
sql "SELECT count(), sum(k) FROM insert_1 SETTINGS enable_filesystem_cache = 0"

echo "-- Keeper does not know that the table was dropped"
create gone_1 gone 1
sql "INSERT INTO gone_1 VALUES (1)"
find_objects gone
# After the table was compared with the object storage. Rows that a client takes for saved must not get into a table that nobody can recover.
sql "INSERT INTO FUNCTION s3('${url}recovery/$incarnation/end', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT concat('format version: 1\ndecision: dropped\nroot id: ', extract(x, 'root id: ([0-9a-f]{32})'), '\n')
    FROM s3('${url}recovery/$incarnation/table', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')"
# Each time another row, because an insert that is deduplicated commits nothing.
end=$((SECONDS + 60))
k=2
while ((SECONDS < end)) && [[ -z $(sql "INSERT INTO gone_1 VALUES ($k)") ]]; do ((++k)); done
function show_refusal()
{
    wait_for "SELECT zookeeper_exception LIKE '%was dropped or recovered, but Keeper still has it%' FROM system.replicas
        WHERE database = currentDatabase() AND table = 'gone_1'"
    sql "INSERT INTO gone_1 VALUES (0)" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}
show_refusal
sql "DETACH TABLE gone_1"
sql "ATTACH TABLE gone_1"
show_refusal
create gone_2 gone 1 | grep -oE "Cannot create a replica|was dropped or recovered, but Keeper still has it|\([A-Z_]{4,}\)" | sort -u
# The audit after the test needs a table that is good.
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "${url}recovery/$incarnation/end"
sql "DETACH TABLE gone_1"
sql "ATTACH TABLE gone_1"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'gone_1'"
sql "SELECT min(k) FROM gone_1"
