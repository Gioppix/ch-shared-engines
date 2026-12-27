#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position; SYSTEM DISABLE FAILPOINT smt_forget_done_mutations_early"' EXIT

# `ALTER`, mutations and `KILL MUTATION` on tables that can be recovered from the object storage: they return when their entries are
# there, and what is there leads to the same table as the one in Keeper. The second part is compared by the audit after the test.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

# Entries of the log are counted, so nobody may remove old ones.
function create()
{
    sql "CREATE TABLE $1 (k UInt64, a UInt64, b String) ENGINE = SharedMergeTree('$root/$1', '1') PARTITION BY intDiv(k, 10) ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $2, finished_mutations_to_keep = 1,
            shared_merge_tree_disable_merges_and_mutations_assignment = $3, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
}

function get_position()
{
    sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/$1' AND name = 'recovery'"
}

# The last entry of this type, or of any type, is in the object storage.
function check_waited()
{
    local last
    last=$(sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$root/a/log' AND value LIKE '%type: ${1:-}%'")
    [[ $last -gt 0 && $(get_position a) -ge $last ]] || echo "the entry $last of the type '${1:-}' is not in the object storage"
}

function count_entries()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$root/a/log' AND value LIKE '%type: $1\n%'"
}

echo "-- each statement waits for its entry"
# With such a long period, no delta is written by itself.
create a 10000 1
sql "INSERT INTO a SELECT number, number, 'x' FROM numbers(30)"
sql "ALTER TABLE a ADD COLUMN c UInt64 DEFAULT a + 1"
check_waited alter
sql "INSERT INTO a (k, a, b) VALUES (100, 1, 'y')"
sql "ALTER TABLE a ADD COLUMN IF NOT EXISTS c UInt64"
check_waited
sql "ALTER TABLE a UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0"
check_waited mutation
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'a' FORMAT Null"
check_waited "forget mutation"
sql "ALTER TABLE a RENAME COLUMN b TO d SETTINGS alter_sync = 0"
check_waited alter
sql "DELETE FROM a WHERE k = 1 SETTINGS lightweight_deletes_sync = 0"
check_waited mutation
sql "SELECT count(), sum(a), sum(c), max(d) FROM a"
# The next `ALTER` waits for the mutation of the one before.
sql "ALTER TABLE a MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
sql "ALTER TABLE a UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 2"
sql "ALTER TABLE a MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 1"

echo "-- an ALTER is cancelled after its commit, before the object storage has the entry: the column stays"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
before=$(count_entries alter)
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-alter" -q "ALTER TABLE a ADD COLUMN e UInt64" 2>&1 |
    grep -oE "but the object storage does not have it yet|QUERY_WAS_CANCELLED" | sort -u &
for _ in {1..600}; do
    [[ $(count_entries alter) == $((before + 1)) ]] && break
    sleep 0.1
done
# It holds no lock of the table while it waits, so another one gets as far as this.
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-alter2" -q "ALTER TABLE a ADD COLUMN f UInt64" 2>&1 |
    grep -oE "but the object storage does not have it yet|QUERY_WAS_CANCELLED" | sort -u &
for _ in {1..600}; do
    [[ $(count_entries alter) == $((before + 2)) ]] && break
    sleep 0.1
done
sql "SELECT count() FROM system.processes WHERE query_id IN ('$CLICKHOUSE_DATABASE-alter', '$CLICKHOUSE_DATABASE-alter2')"
sql "KILL QUERY WHERE query_id IN ('$CLICKHOUSE_DATABASE-alter', '$CLICKHOUSE_DATABASE-alter2') SYNC FORMAT Null"
wait
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
sql "SELECT groupArray(name) FROM system.columns WHERE database = currentDatabase() AND table = 'a'"
sql "ALTER TABLE a ADD COLUMN IF NOT EXISTS e UInt64"
check_waited

echo "-- the state of a table after everything that ALTER and mutations can do"
sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
create b 1 0
sql "INSERT INTO b SELECT number, number, toString(number) FROM numbers(30)"
export CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --alter_sync 2 --mutations_sync 2 --lightweight_deletes_sync 2"
sql "ALTER TABLE b UPDATE a = a + 1 WHERE k < 20"
sql "ALTER TABLE b ADD COLUMN c UInt64 DEFAULT 7, MODIFY COLUMN b LowCardinality(String)"
sql "ALTER TABLE b RENAME COLUMN a TO x"
sql "INSERT INTO b SELECT number, number, toString(number), number FROM numbers(30, 5)"
sql "DELETE FROM b WHERE k % 7 = 0"
sql "ALTER TABLE b DETACH PARTITION 1"
sql "ALTER TABLE b ATTACH PARTITION 1"
sql "ALTER TABLE b DROP COLUMN c, ADD INDEX i x TYPE minmax"
sql "ALTER TABLE b MODIFY TTL toDateTime(k + 4000000000)"
sql "OPTIMIZE TABLE b FINAL"
sql "SELECT count(), sum(x), min(b) FROM b"
# The finished mutations are removed from Keeper, which is an entry of the log, too.
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$root/b/mutations'") == 1 ]] && break
    sleep 0.1
done
for _ in {1..600}; do
    last=$(sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$root/b/log'")
    [[ $(get_position b) -ge $last ]] && break
    sleep 0.1
done
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/b/mutations'"
[[ $(get_position b) -ge $last ]] || echo "the entry $last is not in the object storage"
sql "SYSTEM STOP MERGES b"
