#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper starts with a copy of its data from before the second replica has joined, and nothing else is missing. Then the first replica is
# the only one that Keeper knows. If it did not find out that Keeper is too old, its `DROP TABLE` would delete the data of both.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_session_pause"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function wait_for_reason()
{
    wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%$2%' FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1"
}

create first 1
sql "INSERT INTO first SELECT number FROM numbers(4)"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")

echo "-- a new replica writes to the log"
create second 2
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '2'")
[[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1
entry=$(sql "SELECT name FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%\nid: $epoch-f0\n%'")
sql "SELECT extract(value, 'type: ([a-z ]*)') FROM system.zookeeper WHERE path = '$path/log' AND name = '$entry'"
wait_for "SELECT count() > 0 FROM s3('${url}recovery/$incarnation/delta-*', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') WHERE x LIKE '%$epoch-f0%'"

echo "-- Keeper starts with a copy from before that"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/members/2'; rmr '$path/epochs/$epoch'; rm '$path/log/$entry'"
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason first "The object storage has the log entry"
wait_for_reason second "does not know the last epoch $epoch"
sql "DROP TABLE first SYNC" | grep -oE "\(TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT\)" | head -n 1
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'table-$incarnation'"

echo "-- the rows can be recovered"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'"
sql "DETACH TABLE first; DETACH TABLE second; ATTACH TABLE first; ATTACH TABLE second"
sql "SYSTEM RESTORE REPLICA first FORCE; SYSTEM RESTORE REPLICA second"
sql "SELECT count(), sum(k) FROM first"
sql "SELECT count(), sum(k) FROM second"
