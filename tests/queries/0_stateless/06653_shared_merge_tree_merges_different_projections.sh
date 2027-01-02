#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Parts with different projections cannot be merged with each other. A table sees that in memory. Otherwise it would ask Keeper again and again, and
# be refused each time.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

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
}

sql "CREATE TABLE t (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM STOP MERGES t"
for k in {1..4}; do sql "INSERT INTO t SELECT $k, $k"; done
sql "ALTER TABLE t ADD PROJECTION by_v (SELECT v, count() GROUP BY v)"
for k in {5..8}; do sql "INSERT INTO t SELECT $k, $k"; done
sql "SELECT projections, count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active GROUP BY projections ORDER BY projections"

echo "-- together they are enough for a merge, but not those of one kind"
sql "SYSTEM START MERGES t"
wait_for "SELECT count() FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 't'
    AND log_name = 'BackgroundJobsAssignee:DataProcessing' AND delayed AND NOT scheduled AND NOT executing"
sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT 'refused', count() FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
    AND logger_name LIKE '%$CLICKHOUSE_DATABASE.t%'
    AND message LIKE 'Nothing to merge in the partition%'"

echo "-- those of one kind are merged as soon as there are enough"
for k in {9..18}; do sql "INSERT INTO t SELECT $k, $k"; done
wait_for "SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND level > 0"
sql "SELECT count(), sum(k), sum(v) FROM t"
