#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two replicas insert at the same time. After each insert, the replica that has acknowledged it must return its rows, and with
# sequential consistency the other one must too. Neither waits for a sync.

for replica in 1 2; do
    # Each part is one object, there are no merges and no recovery, because the merge gate compares the number of objects.
    $CLICKHOUSE_CLIENT -q "CREATE TABLE r$replica (writer UInt8, n UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$replica') ORDER BY n
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
done

function insert_and_read()
{
    local replica=$1 other=$2
    for n in {1..15}; do
        $CLICKHOUSE_CLIENT -q "
            INSERT INTO r$replica VALUES ($replica, $n);
            SELECT 'r$replica does not return its own row $n' WHERE (SELECT count() FROM r$replica WHERE writer = $replica) != $n;
            SELECT 'r$other does not return the row $n of r$replica' WHERE (SELECT count() FROM r$other WHERE writer = $replica) != $n SETTINGS select_sequential_consistency = 1;"
    done
}

insert_and_read 1 2 &
insert_and_read 2 1 &
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT writer, count(), sum(n) FROM r1 GROUP BY writer ORDER BY writer;
    SELECT writer, count(), sum(n) FROM r2 GROUP BY writer ORDER BY writer;"
