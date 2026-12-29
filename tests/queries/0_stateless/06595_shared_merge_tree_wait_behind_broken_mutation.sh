#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation that fails holds back the later ones of the same partition. A statement that waits for a later one gets the error, and its mutation
# is still done, exactly once, when the failing one was killed. The mutations of other partitions do not matter, and an old error for a part that
# is gone does not either.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --max_execution_time 120 -q "$1" 2>&1 < /dev/null
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"' EXIT

for table in t u; do
    sql "CREATE TABLE $table (p UInt8, id UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table', '1')
        PARTITION BY p ORDER BY id SETTINGS storage_policy = 's3_cache', replicated_max_mutations_in_one_entry = 1"
    sql "INSERT INTO $table SELECT 1, number, number FROM numbers(5)"
    sql "INSERT INTO $table SELECT 2, number, number FROM numbers(5)"
done

sql "ALTER TABLE t UPDATE v = throwIf(id = 3, 'the first one fails') IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 0"

echo "-- another partition"
sql "ALTER TABLE t UPDATE v = v + 1 IN PARTITION 2 WHERE 1 SETTINGS mutations_sync = 1"
sql "SELECT p, sum(v) FROM t GROUP BY p ORDER BY p"

echo "-- the same partition"
sql "ALTER TABLE t UPDATE v = v + 1 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 1" | tr '\n' ' ' \
    | grep -oE "The mutation [0-9]+ was accepted, but it has to wait for the earlier mutation [0-9]+, which fails for the part 1_0_0_0|the first one fails|\(UNFINISHED\)" | uniq
sql "SELECT mutation_id, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't' ORDER BY mutation_id"

echo "-- after KILL MUTATION"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 't' AND mutation_id = '0000000000' SYNC FORMAT Null"
sql "ALTER TABLE t UPDATE v = v + 100 WHERE id = 0 SETTINGS mutations_sync = 1"
sql "SELECT p, sum(v) FROM t GROUP BY p ORDER BY p"

echo "-- the failed part is gone, and the earlier mutation still runs in another partition"
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
sql "ALTER TABLE u UPDATE v = throwIf(p = 1, 'only one partition fails') WHERE 1 SETTINGS mutations_sync = 0"
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
for _ in {1..600}; do
    [[ $(sql "SELECT latest_failed_part FROM system.mutations WHERE database = currentDatabase() AND table = 'u'") == 1_0_0_0 ]] && break
    sleep 0.1
done
sql "ALTER TABLE u DROP PARTITION 1"
sql "INSERT INTO u VALUES (1, 10, 10)"
sql "ALTER TABLE u UPDATE v = v + 1 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 1"
sql "SELECT v FROM u WHERE p = 1"
sql "SELECT mutation_id, is_done, latest_failed_part FROM system.mutations WHERE database = currentDatabase() AND table = 'u' ORDER BY mutation_id"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
