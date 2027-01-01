#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server
# no-replicated-database: ON CLUSTER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A later version can have a statement that brings a table back after `DROP TABLE`. This one has none, but it has to understand the objects:
# `end` still says `dropped`, and `after-drop` names the table that goes on. If Keeper does not know that one, for example because it has started
# with an older copy of its data, nobody may create an empty table over it, and it can be recovered.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --distributed_ddl_output_mode none -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# With such a long period, only statements write the log to the object storage.
function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$2', '${1%% *}') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = ${3:-10000}"
}

function refuse()
{
    local result
    result=$(create "$@")
    if grep -q "the object storage still has the data of the table $second with this path" <<< "$result"; then echo refused; else echo "$1 is not refused: $result"; fi
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'"
}

function write_object()
{
    sql "INSERT INTO FUNCTION s3('${url}recovery/$first/$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SETTINGS s3_truncate_on_insert = 1 SELECT '$2'"
}

# Keeper loses the table, and the server finds that out.
function lose()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
    sql "DETACH TABLE r1"
    sql "ATTACH TABLE r1"
}

create r1 "$path"
sql "INSERT INTO r1 SELECT number FROM numbers(4)"
sql "ALTER TABLE r1 ADD COLUMN a UInt8 DEFAULT 5"
first=$(get_incarnation)
registration=$(sql "SELECT value FROM system.zookeeper WHERE path = '$root/tables' AND name = '$first'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$first'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
lose
sql "SYSTEM RESTORE REPLICA r1 FORCE"
second=$(get_incarnation)
[[ $first =~ ^[0-9a-f]{32}$ && $second =~ ^[0-9a-f]{32}$ && $first != "$second" ]] || exit 1
sql "INSERT INTO r1 VALUES (10, 6)"
sql "ALTER TABLE r1 ADD COLUMN b UInt8 DEFAULT 7"

# As if the first table had not been lost but dropped, and the second one was made by the later statement.
root_id=$(sql "SELECT value FROM system.zookeeper WHERE path = '$root' AND name = 'id'" | grep -oE "[0-9a-f]{32}")
write_object end "format version: 1\ndecision: dropped\nroot id: $root_id\n"
write_object after-drop "format version: 1\ndecision: successor\nroot id: $root_id\nsuccessor: $second\n"

# This Keeper has a copy from after the `DROP TABLE`: the first table is registered as dropped, and nothing knows the second one.
lose
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/tables/$second'"
sql "INSERT INTO system.zookeeper (name, path, value) VALUES ('$first', '$root/dropped_tables', '${registration}returnable: 1\n')"

echo "-- nobody can create a table over it"
refuse r2 "$path"
refuse r3 "$path" 0
refuse "r4 ON CLUSTER test_shard_localhost" "$path"
sql "SELECT count() FROM system.tables WHERE database = currentDatabase()"
sql "SELECT count() FROM system.zookeeper WHERE path = '${path%/t}' AND name = 't' AND numChildren > 0" | sed "s/^0$/nothing in Keeper/"

echo "-- the objects of the first one are needed, so they stay"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
# The end of a drop wakes the task that deletes.
create other "${path}_other" 0
sql "DROP TABLE other SYNC"
wait_for "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$first' AND last_error LIKE '%goes on as $second, but Keeper does not know that one%'"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE path = '${path}_other'"
sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"

echo "-- it can be recovered"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE incarnation = '$second'"
sql "SYSTEM RESTORE REPLICA r1 FORCE"
sql "SELECT * FROM r1 ORDER BY k"

# The audit after the test knows only what this version writes.
write_object end "format version: 1\ndecision: successor\nroot id: $root_id\nsuccessor: $second\n"
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "${url}recovery/$first/after-drop"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/dropped_tables/$first'"
