#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A newer server can add a feature to the format of a table, and entries that this version cannot apply. It refuses both and changes nothing.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1 < /dev/null
}

# With recovery, a replica that joins leaves an entry of its own, so the changed one below would not be the newest when it reads the log.
function create()
{
    sql "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
}

function refuse()
{
    create "$1" | grep -oE "Unknown required SharedMergeTree feature '[a-z]+'|the patch part|\([A-Z_]+\)$"
}

function read_node()
{
    # The end of a line at the end of the node would be lost otherwise.
    sql "SELECT concat(value, 'end') FROM system.zookeeper WHERE path = '$1' AND name = '$2' FORMAT TSVRaw"
}

function write_node()
{
    # The client reads the value like a string literal.
    local value="${2%end}"
    value="${value//\\/\\\\}"
    value="${value//\'/\\\'}"
    $CLICKHOUSE_KEEPER_CLIENT -q "set '$1' '$value'"
}

create 1
create 2
echo "-- each epoch names the features of its server"
sql "SELECT count(), countIf(value LIKE '%\nsupported feature: recovery\n%') FROM system.zookeeper WHERE path = '$path/epochs'"

echo "-- a table with an unknown feature"
format=$(read_node "$path" format)
write_node "$path/format" "${format%end}feature: future
"
refuse 3
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/epochs'"
sql "SELECT groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$path/members' ORDER BY name)"
write_node "$path/format" "$format"

echo "-- an entry of the log with a patch part"
sql "INSERT INTO r1 VALUES (1)"
sql "SYSTEM SYNC REPLICA r2"
trap 'sql "SYSTEM DISABLE FAILPOINT smt_updater_task_pause"' EXIT
sql "SYSTEM ENABLE FAILPOINT smt_updater_task_pause"
sql "INSERT INTO r1 VALUES (2)"
head=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
entry=$(read_node "$path/log" "$head")
epoch=$(sed -n 's/^epoch: //p' <<< "$entry")
# The fields that each entry has, and the removal of a patch part.
write_node "$path/log/$head" "$(sed -e 's/^type: insert/type: drop/' -e 's/^id: \(.*\)-i[0-9]*/id: \1-f0/' -e '/^created: /q' <<< "$entry")
$(printf 'remove: patch-%s-all_1_1_0_5\t%s-u0\t1\t100' "$epoch" "$epoch")
"
sql "SYSTEM DISABLE FAILPOINT smt_updater_task_pause"
for _ in {1..600}; do
    refused=$(sql "SELECT countIf(last_queue_update_exception LIKE '%the patch part%UNKNOWN_FORMAT_VERSION%') FROM system.replicas
        WHERE database = currentDatabase() AND table = 'r2'")
    [[ $refused == 1 ]] && break
    sleep 0.1
done
echo "refused: $refused"
sql "SELECT count() FROM r2"
refuse 4

echo "-- as before"
write_node "$path/log/$head" "$entry"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT groupArray(k) FROM (SELECT k FROM r2 ORDER BY k)"
