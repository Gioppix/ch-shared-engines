#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: creates 10 replicas while others insert

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new replica reads the list of the parts first, and then the log. A commit in between is only in the log. If the replica skips
# it, its rows are missing there for ever.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function create()
{
    # A merge of the skipped part would bring its rows back.
    $CLICKHOUSE_CLIENT -q "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

# Commits one part after the other until it is killed.
function insert()
{
    $CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-insert-$1" --insert_keeper_fault_injection_probability 0 --max_threads 1 --max_insert_threads 1 \
        -q "INSERT INTO r1 SELECT 1000000 * $1 + number FROM numbers(100000) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1" > /dev/null 2>&1
}

function count_rows()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM r1"
}

create 1
for i in 1 2 3; do insert $i & done
until (($(count_rows) >= 30)); do sleep 0.1; done
before=$(count_rows)
for i in {2..10}; do create $i; done
echo "rows were inserted meanwhile: $(($(count_rows) > before + 10))"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id LIKE '$CLICKHOUSE_DATABASE-insert-%' SYNC FORMAT Null"
wait

for i in {1..10}; do $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA r$i"; done
for i in {2..10}; do
    $CLICKHOUSE_CLIENT -q "SELECT 'r$i differs from r1' WHERE (SELECT (count(), sum(k)) FROM r$i) != (SELECT (count(), sum(k)) FROM r1)"
done
