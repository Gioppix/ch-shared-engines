#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A detached part has missed the mutation of an `ALTER`, and it can never get it again. With another part of the same age, that mutation would
# have renamed, removed or converted its columns.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 2 --alter_sync 2 --select_sequential_consistency 1 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_attach_pause_before_commit"' EXIT

function create()
{
    sql "CREATE TABLE $1 (p UInt64, a UInt64, b UInt64, d DateTime DEFAULT '2020-01-01 00:00:00') ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')
            PARTITION BY p ORDER BY a SETTINGS storage_policy = 's3_cache';
        INSERT INTO $1 (p, a, b) SELECT 1, number, number + 10 FROM numbers(3);
        INSERT INTO $1 (p, a, b) SELECT 2, number, number + 10 FROM numbers(3)"
}

function attach()
{
    sql "ALTER TABLE $1 ATTACH PARTITION $2" | grep -o -m1 METADATA_MISMATCH || echo attached
}

for command in "RENAME COLUMN b TO c" "DROP COLUMN b" "MODIFY COLUMN b String" "MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE b = 11"; do
    table=$(echo "${command%% *}_${command#* }" | tr -c 'a-zA-Z\n' '_' | cut -c1-12)
    create "$table"
    sql "ALTER TABLE $table DETACH PARTITION 1"
    sql "ALTER TABLE $table $command"
    echo "$command: $(attach "$table" 1)"
    # This one has the mutation behind it.
    sql "ALTER TABLE $table DETACH PARTITION 2"
    echo "$command: $(attach "$table" 2), $(sql "SELECT count(), sum(a) FROM $table FORMAT CSV") in the table"
done

echo "-- a mutation that belongs to no ALTER, and rows that expire after ATTACH"
create updated
sql "ALTER TABLE updated DETACH PARTITION 1"
sql "ALTER TABLE updated UPDATE b = 0 WHERE 1"
attach updated 1
sql "SELECT p, sum(b) FROM updated GROUP BY p ORDER BY p"
sql "ALTER TABLE updated DETACH PARTITION 2"
sql "ALTER TABLE updated MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0"
attach updated 2
sql "OPTIMIZE TABLE updated FINAL"
sql "SELECT count() FROM updated"

echo "-- one part of the partition is too old, so none is attached"
create partly
sql "SYSTEM STOP MERGES partly"
sql "INSERT INTO partly (p, a, b) VALUES (1, 100, 100)"
part=$(sql "SELECT argMax(name, min_block_number) FROM system.parts WHERE database = currentDatabase() AND table = 'partly' AND active AND partition = '1'")
sql "ALTER TABLE partly DETACH PART '$part'"
sql "SYSTEM START MERGES partly"
sql "ALTER TABLE partly RENAME COLUMN b TO c"
# This part comes first.
sql "ALTER TABLE partly DETACH PARTITION 1"
attach partly 1
sql "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'partly'"

echo "-- the ALTER comes while the part is attached"
create race
sql "ALTER TABLE race DETACH PARTITION 1"
sql "SYSTEM ENABLE FAILPOINT smt_attach_pause_before_commit"
attach race 1 &
sql "SYSTEM WAIT FAILPOINT smt_attach_pause_before_commit PAUSE"
sql "ALTER TABLE race RENAME COLUMN b TO c SETTINGS alter_sync = 0, mutations_sync = 0"
sql "SYSTEM DISABLE FAILPOINT smt_attach_pause_before_commit"
wait
sql "SELECT p, sum(c) FROM race GROUP BY p"
