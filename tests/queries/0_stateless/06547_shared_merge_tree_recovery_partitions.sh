#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"' EXIT

# Statements on partitions of tables that can be recovered from the object storage: they return when their entries are there.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

# With such a long period, no delta is written by itself.
function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$root/$1', '1') PARTITION BY intDiv(k, 10) ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            shared_merge_tree_recovery_period_seconds = $2"
}

function get_position()
{
    sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/$1' AND name = 'recovery'"
}

# The last entry of this type is in the object storage.
function check_waited()
{
    local last
    last=$(sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$root/$1/log' AND value LIKE '%type: $2\n%'")
    [[ $last -gt 0 && $(get_position "$1") -ge $last ]] || echo "the entry $last of the type '$2' is not in the object storage"
}

create a 10000
sql "INSERT INTO a SELECT number FROM numbers(50)"

echo "-- detached parts"
sql "ALTER TABLE a DETACH PARTITION 1"
check_waited a detach
sql "ALTER TABLE a ATTACH PARTITION 1"
check_waited a attach
sql "INSERT INTO a VALUES (201)"
last=$(sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$root/a/log'")
sql "ALTER TABLE a ATTACH PARTITION 1"
[[ $(get_position a) -ge $last ]] || echo "a repeated statement has not waited"
sql "ALTER TABLE a DETACH PARTITION 2"
sql "SELECT (SELECT count() FROM a), (SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'a')"

echo "-- a statement is cancelled after its commit, before the object storage has the entry: its new part stays"
sql "ALTER TABLE a DETACH PARTITION 3"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-attach" -q "ALTER TABLE a ATTACH PARTITION 3" 2>&1 |
    grep -oE "but the object storage does not have it yet|QUERY_WAS_CANCELLED" | sort -u &
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$root/a/log' AND value LIKE '%type: attach\n%'") == 2 ]] && break
    sleep 0.1
done
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-attach' SYNC FORMAT Null"
wait
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
sql "SELECT count(), sum(k) FROM a WHERE k BETWEEN 30 AND 39 SETTINGS enable_filesystem_cache = 0"
sql "DETACH TABLE a; ATTACH TABLE a"
sql "SELECT count(), sum(k) FROM a WHERE k BETWEEN 30 AND 39 SETTINGS enable_filesystem_cache = 0"
sql "ALTER TABLE a DROP PARTITION 4"
check_waited a remove

# The tables stay, so that the audit finds the record of each object.
