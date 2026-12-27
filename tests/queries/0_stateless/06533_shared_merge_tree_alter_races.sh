#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# What protects the values of a column if a query or a job works with another structure than the one of a part.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

out="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-out"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync "${sync:-2}" --mutations_sync "${sync:-2}" -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_snapshot_pause_before_parts smt_alter_passes_over_mutations smt_new_part_loses_stream smt_merge_pause_before_commit; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    rm -f "$out"
}
trap disable_failpoints EXIT

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64, a UInt64, b UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0"
    sql "INSERT INTO $1 SELECT number, number + 100, number + 200 FROM numbers(5)"
}

echo "-- a query has read the structure before the ALTER, and it gets the parts after it"
create query
for alter in "RENAME COLUMN a TO x" "ADD COLUMN c UInt64 DEFAULT 1"; do
    column=$([[ $alter == RENAME* ]] && echo a || echo b)
    sql "SYSTEM ENABLE FAILPOINT smt_snapshot_pause_before_parts"
    sql "SELECT groupArray($column) FROM query" > "$out" &
    sql "SYSTEM WAIT FAILPOINT smt_snapshot_pause_before_parts PAUSE"
    sql "ALTER TABLE query $alter"
    sql "SYSTEM DISABLE FAILPOINT smt_snapshot_pause_before_parts"
    wait
    grep -oE -m1 'METADATA_MISMATCH' "$out" || cat "$out"
done
sql "SELECT groupArray(x), groupArray(b), any(c) FROM query"

echo "-- a mutation does not know what an ALTER has done to a column"
create job
sql "SYSTEM STOP MERGES job"
sync=0 sql "ALTER TABLE job UPDATE b = b + 1 WHERE 1"
sql "SYSTEM ENABLE FAILPOINT smt_alter_passes_over_mutations"
sync=0 sql "ALTER TABLE job RENAME COLUMN a TO x"
sql "SYSTEM START MERGES job"
wait_for "SELECT count() > 0 FROM system.mutations WHERE database = currentDatabase() AND table = 'job' AND latest_fail_reason != ''"
sql "SELECT extract(command, '[A-Z]+'), is_done, extract(latest_fail_reason, 'would lose the values of the column [a-z]+')
    FROM system.mutations WHERE database = currentDatabase() AND table = 'job' ORDER BY mutation_id"
sql "SELECT groupArray(x), groupArray(b) FROM job"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'job' AND command LIKE '%UPDATE%' FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT smt_alter_passes_over_mutations"
sql "ALTER TABLE job UPDATE b = b + 10 WHERE 1"
sql "SELECT groupArray(x), groupArray(b) FROM job"

echo "-- a mutation writes a part that nobody could open"
create part
sql "SYSTEM ENABLE FAILPOINT smt_new_part_loses_stream"
sync=0 sql "ALTER TABLE part MODIFY COLUMN b String, RENAME COLUMN a TO x"
wait_for "SELECT count() > 0 FROM system.mutations WHERE database = currentDatabase() AND table = 'part' AND latest_fail_reason != ''"
sql "SELECT extract(latest_fail_reason, 'No stream') FROM system.mutations WHERE database = currentDatabase() AND table = 'part'"
sql "SELECT groupArray(x), groupArray(b) FROM part"
sql "SYSTEM DISABLE FAILPOINT smt_new_part_loses_stream"
sql "ALTER TABLE part DELETE WHERE 0"
sql "DETACH TABLE part"
sql "ATTACH TABLE part"
sql "SELECT groupArray(x), groupArray(b) FROM part"

echo "-- an UPDATE has deleted rows by a TTL that is not the present one any more"
sql "CREATE TABLE ttl (k UInt64, d DateTime) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/ttl', '1') ORDER BY k TTL d + INTERVAL 1 DAY
    SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM STOP MERGES ttl"
sql "INSERT INTO ttl SELECT number, now() - INTERVAL 10 DAY FROM numbers(5)"
sync=0 sql "ALTER TABLE ttl UPDATE d = d + 1 WHERE 1"
sql "SYSTEM STOP TTL MERGES ttl"
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
sql "SYSTEM START MERGES ttl"
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
sql "ALTER TABLE ttl MODIFY TTL d + INTERVAL 10 YEAR SETTINGS materialize_ttl_after_modify = 0"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
sql "ALTER TABLE ttl DELETE WHERE 0"
sql "SELECT count(), min(d) > now() - INTERVAL 10 DAY - INTERVAL 1 HOUR FROM ttl"

# The tables stay. A merge or a mutation in the background would stop at the failpoint of a later test.
for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
