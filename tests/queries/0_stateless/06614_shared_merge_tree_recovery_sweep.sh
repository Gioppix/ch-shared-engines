#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: after a new session, a server deletes nothing before the next mark, which takes up to 30 seconds

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A sweep of a table with recovery. The object storage and another Keeper can name objects that look as if they belonged to nobody. The case that
# the log in the object storage names them is in `06610`.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root="/clickhouse/shared_merge_tree"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_orphans_have_no_lifetime smt_sweep_pause_before_delete; do sql "SYSTEM DISABLE FAILPOINT $name"; done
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

function get_node()
{
    sql "SELECT value FROM system.zookeeper WHERE path = '$path/$1' AND name = '$2' FORMAT RawBLOB"
}

function get_swept()
{
    get_node "$1" last_cleaning | grep -oP '^swept: \K.*'
}

# Sets `url`, the place of the disk, and `incarnation`.
function find_objects()
{
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'")
    bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
    bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
    url="$bucket$(sql "SELECT extract(value, 'prefix: ([^\\n]*)') FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")/"
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
}

# The objects of the parts whose uid begins like this, for example `i` for an insert.
function parts()
{
    echo "s3('${url}*/$incarnation/*/$1*/0', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

# The objects come back, like the ones of an upload that has arrived too late. No record names them any more.
function plant_orphan()
{
    sql "INSERT INTO FUNCTION s3('$orphan', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
}

function sweep()
{
    local before end=$((SECONDS + 120))
    before=$(get_swept "$1")
    sql "SYSTEM START CLEANUP $1"
    while ((SECONDS < end)); do
        [[ $(get_swept "$1") != "$before" ]] && return
        sleep 0.1
    done
    echo "timeout: no sweep"
}

sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"

echo "-- an insert that nobody knows to be confirmed is a detached part after a recovery"
# The period is long, so the object storage does not know the second insert.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000, old_parts_lifetime = 0, cleanup_delay_period = 1,
        cleanup_delay_period_random_add = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t VALUES (1)"
# It has nothing to do, but it waits until the object storage has everything.
sql "ALTER TABLE t ADD COLUMN IF NOT EXISTS k UInt64"
sql "INSERT INTO t VALUES (2)"
sql "DETACH TABLE t"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/t' 1000"
sql "ATTACH TABLE t"
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SYSTEM STOP CLEANUP t"
find_objects t
sql "SELECT count() FROM $(parts c)"
sweep t
sql "SELECT count() FROM $(parts c)"
sql "SELECT reason, count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't' GROUP BY reason"

echo "-- a copy without a record is one of a server that has lost the race for the recovery"
sql "SYSTEM STOP CLEANUP t"
orphan=$(sql "SELECT concat('$bucket', substring(_path, position(_path, '/') + 1)) FROM $(parts c)")
sql "ALTER TABLE t DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1"
sql "SYSTEM START CLEANUP t"
wait_for "SELECT count() = 0 FROM $(parts c)"
sql "SYSTEM STOP CLEANUP t"
plant_orphan
sweep t
sql "SELECT count() FROM $(parts c)"
sql "SELECT count(), sum(k) FROM t"

echo "-- a feature that this server does not know"
sql "SYSTEM STOP CLEANUP t"
plant_orphan
format=$(get_node t format)
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/t/format' '$format
feature: from the future
'"
sql "SYSTEM START CLEANUP t"
wait_for "SELECT value LIKE '%from the future%' FROM system.zookeeper WHERE path = '$path/t' AND name = 'last_cleaning'"
sql "SELECT count() FROM $(parts c)"
sql "SYSTEM STOP CLEANUP t"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/t/format' '$format
'"

echo "-- somebody recovers the table in another Keeper, right before the sweep deletes the first object"
sql "SYSTEM ENABLE FAILPOINT smt_sweep_pause_before_delete"
sql "SYSTEM START CLEANUP t"
sql "SYSTEM WAIT FAILPOINT smt_sweep_pause_before_delete PAUSE"
generation=$(get_node t recovery | grep -oP '^generation: \K.*')
sql "INSERT INTO FUNCTION s3('${url}recovery/$incarnation/generation-$(printf %010d "$generation")', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT 'format version: 1\ndecision: closed\n'"
sql "SYSTEM DISABLE FAILPOINT smt_sweep_pause_before_delete"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%recovered in another Keeper%' FROM system.replicas
    WHERE database = currentDatabase() AND table = 't'"
sql "SELECT count() FROM $(parts c)"
sql "SELECT count(), sum(k) FROM t"

# The audit after the test must not find it.
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$orphan"
