#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: many small inserts into object storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
    exit 1
}

# Waits until no partition of the condition $1 has more than 10 parts, on both replicas.
function wait_for_merges()
{
    wait_for "SELECT max(parts) <= 10 FROM (SELECT count() AS parts FROM system.parts
        WHERE database = currentDatabase() AND active AND $1 GROUP BY table, partition)"
}

for i in 1 2 3; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
done
# Its name stays, and it holds nobody back.
sql "DETACH TABLE r3"

echo "-- both replicas insert and merge"
inserts=""
for k in {1..20}; do
    inserts+="INSERT INTO r1 VALUES (0, $k); INSERT INTO r2 VALUES (0, 100 + $k); "
done
sql "$inserts"
wait_for_merges "partition = '0'"
for i in 1 2; do
    sql "SELECT count(), sum(k), uniqExact(k) FROM r$i SETTINGS select_sequential_consistency = 1"
done

echo "-- one replica must not merge, so the other one does it in all partitions"
sql "SYSTEM STOP MERGES r1"
inserts=""
for k in {1..20}; do
    inserts+="INSERT INTO r1 SELECT number + 1, $k FROM numbers(6); "
done
sql "$inserts"
wait_for_merges "partition != '0'"
sql "SELECT p, count(), sum(k) FROM r1 WHERE p > 0 GROUP BY p ORDER BY p SETTINGS select_sequential_consistency = 1"
sql "SYSTEM FLUSH LOGS part_log"
sql "SELECT table, uniqExact(partition_id) FROM system.part_log
    WHERE database = currentDatabase() AND event_type = 'MergeParts' AND error = 0 AND partition_id != '0' GROUP BY table"

echo "-- it goes on when it is allowed again, and no part was made twice"
sql "SYSTEM STOP MERGES r2"
sql "${inserts//number + 1/number + 11}"
sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition_id = '11'"
sql "SYSTEM START MERGES r1"
wait_for_merges "toUInt8(partition) > 10"
sql "SELECT count(), sum(k) FROM r2 WHERE p > 10 SETTINGS select_sequential_consistency = 1"
sql "SYSTEM FLUSH LOGS part_log"
sql "SELECT part_name, count() FROM system.part_log
    WHERE database = currentDatabase() AND event_type = 'MergeParts' AND error = 0 GROUP BY part_name HAVING count() > 1"

echo "-- a replica that was away has the same rows"
sql "ATTACH TABLE r3"
sql "SELECT count(), sum(k), uniqExact(p, k) FROM r3 SETTINGS select_sequential_consistency = 1"

# The tables stay. A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
for table in r1 r2 r3; do sql "SYSTEM STOP MERGES $table"; done
