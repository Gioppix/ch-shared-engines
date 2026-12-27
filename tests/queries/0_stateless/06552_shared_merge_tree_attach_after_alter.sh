#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A detached part can be older than the last `ALTER` of the table. It is read like a part of the same age that was never detached.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_attach_pause_before_commit"' EXIT

for i in 1 2; do
    sql "CREATE TABLE t$i (p UInt64, a UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$i') PARTITION BY p ORDER BY a
        SETTINGS storage_policy = 's3_cache'"
done

echo "-- the structure is changed while the part is detached"
sql "INSERT INTO t1 SELECT 1, number FROM numbers(3)"
sql "ALTER TABLE t1 DETACH PARTITION 1"
sql "ALTER TABLE t1 ADD COLUMN b UInt64 DEFAULT 1"
sql "ALTER TABLE t2 ATTACH PARTITION 1"
sql "SELECT p, a, b FROM t1 ORDER BY a"

echo "-- before it is detached"
sql "INSERT INTO t1 SELECT 2, number, 5 FROM numbers(3)"
sql "ALTER TABLE t2 ADD COLUMN c UInt64 DEFAULT a + b"
sql "ALTER TABLE t1 DETACH PARTITION 2"
sql "ALTER TABLE t1 ATTACH PARTITION 2"
sql "SELECT p, a, b, c FROM t2 WHERE p = 2 ORDER BY a"

echo "-- between the last look at the log and the commit"
sql "ALTER TABLE t1 DETACH PARTITION 2"
sql "SYSTEM ENABLE FAILPOINT smt_attach_pause_before_commit"
sql "ALTER TABLE t1 ATTACH PARTITION 2" &
sql "SYSTEM WAIT FAILPOINT smt_attach_pause_before_commit PAUSE"
sql "ALTER TABLE t2 ADD COLUMN d UInt64 DEFAULT 7"
sql "SYSTEM DISABLE FAILPOINT smt_attach_pause_before_commit"
wait
sql "SELECT p, count(), sum(a), sum(b), sum(c), sum(d) FROM t1 GROUP BY p ORDER BY p"
sql "SELECT count() FROM system.detached_parts WHERE database = currentDatabase()"

echo "-- merged with a new part"
sql "INSERT INTO t2 (p, a, b, c, d) VALUES (2, 100, 100, 100, 100)"
sql "OPTIMIZE TABLE t1 PARTITION 2 FINAL"
sql "SELECT p, count(), sum(a), sum(b), sum(c), sum(d) FROM t2 GROUP BY p ORDER BY p"
