#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Before the cleaner deletes the objects of a part, it reads all that decides about it in one request: the list of the parts that are being
# deleted, the references to the part, and the ones that the part has itself.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
start=$(date +%s)

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 2 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    until [[ $(sql "$1") == "$2" ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.5
    done
}

sql "CREATE TABLE t (k UInt64, a UInt64, b UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 0, shared_merge_tree_sweep_period = 0,
        min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, old_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
sql "INSERT INTO t SELECT number, number, number FROM numbers(10)"

# The new part uses the objects of the columns that do not change, so it has a reference.
sql "ALTER TABLE t UPDATE a = a + 1 WHERE 1"
echo "references: $(sql "SELECT count() > 0 FROM system.zookeeper WHERE path = '$path/refs'")"
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"

# The newest entry stays, and nothing else.
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/log'" 1
wait_for "SELECT count() FROM system.zookeeper WHERE path IN ('$path/retired', '$path/refs')" 0

sql "SYSTEM FLUSH LOGS zookeeper_log"
sql "WITH requests AS
    (
        SELECT count() AS nodes, countIf(op_num = 'Get' AND path = '$path/cleaning') AS list,
            countIf(op_num IN ('List', 'FilteredList') AND startsWith(path, '$path/refs/')) AS referrers,
            countIf(op_num = 'Exists' AND startsWith(path, '$path/refs/')) AS own
        FROM system.zookeeper_log
        WHERE event_time >= toDateTime($start) AND type = 'Request' AND startsWith(path, '$path/')
        GROUP BY session_id, xid
    )
    SELECT 'the list alone: ' || countIf(list AND nodes = 1), 'own references alone: ' || countIf(own AND NOT list),
        'all at once: ' || (countIf(list AND referrers AND own) > 0)
    FROM requests FORMAT TSV"
sql "SELECT count(), sum(a), sum(b) FROM t"
