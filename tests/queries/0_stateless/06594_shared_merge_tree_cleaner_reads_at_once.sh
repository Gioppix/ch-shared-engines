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
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    until [[ $(sql "$1") == "$2" ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.5
    done
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
        old_parts_lifetime = 0, shared_merge_tree_dropped_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
# Until everything is prepared, the first entries have to stay.
sql "SYSTEM STOP CLEANUP t"
sql "INSERT INTO t SELECT number FROM numbers(10)"

# The detached part and the attached one use the objects of the inserted part, so each of them has a reference to it.
sql "ALTER TABLE t DETACH PARTITION tuple()"
sql "ALTER TABLE t ATTACH PARTITION tuple()"
root="/clickhouse/shared_merge_tree"
uid=$(sql "SELECT extract(value, 'uid: ([0-9a-z-]+)') FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: insert%'")
echo "references: $(sql "SELECT count() FROM system.zookeeper WHERE path = '$root/refs' AND name = '$uid'")"
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"

sql "SYSTEM START CLEANUP t"
# The newest entry stays, and nothing else.
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/log'" 1
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/retired'" 0
echo "references: $(sql "SELECT count() FROM system.zookeeper WHERE path = '$root/refs' AND name = '$uid'")"

sql "SYSTEM FLUSH LOGS zookeeper_log"
sql "WITH requests AS
    (
        SELECT count() AS nodes, countIf(op_num IN ('List', 'FilteredList') AND startsWith(path, '$root/refs/')) AS referrers,
            countIf(op_num = 'Exists' AND startsWith(path, '$root/refs/')) AS own
        FROM system.zookeeper_log
        WHERE event_time >= toDateTime($start) AND type = 'Request' AND path != ''
        GROUP BY session_id, xid
        HAVING countIf(op_num = 'Get' AND path = '$path/cleaning') > 0
    )
    SELECT 'the list alone: ' || countIf(nodes = 1), 'with the references of both kinds: ' || (countIf(referrers AND own) > 0) FROM requests FORMAT TSV"
sql "SELECT count(), sum(k) FROM t"
