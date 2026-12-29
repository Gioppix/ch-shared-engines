#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest, no-parallel
# long: a replica writes its position every 30 to 60 seconds
# no-fasttest: needs S3
# no-parallel: uses a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# How often a replica writes to Keeper how far it has applied the log, under steady inserts. The test looks at the times of the writes.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_unpublished_entries_limit_is_three"' EXIT

function now()
{
    sql "SELECT toUnixTimestamp64Milli(now64(3))"
}

# The query $1 can use `gaps`, the milliseconds between the writes to the table $2 since $3.
function look()
{
    sql "SYSTEM FLUSH LOGS zookeeper_log"
    sql "WITH arrayPopFront(arrayDifference(arraySort(groupArray(toUnixTimestamp64Milli(event_time))))) AS gaps SELECT $1
        FROM system.zookeeper_log WHERE event_time >= fromUnixTimestamp64Milli($3) AND type = 'Request' AND op_num = 'Set'
            AND path LIKE '$path/$2/epochs/%/position'"
}

# Inserts into all tables until the condition $1 is true. Never the same row twice: a duplicate makes no entry in the log.
function insert_until()
{
    local end=$((SECONDS + 300))
    while ((SECONDS < end)); do
        for _ in 1 2 3; do
            for table in usual short_lifetime with_mutation; do
                sql "INSERT INTO $table SELECT rand64(), 1"
            done
        done
        [[ $(look "$1" "$2" "$3") == 1 ]] && return
        sleep 1
    done
    echo "timeout: $1 of $2, gaps $(look gaps "$2" "$3")"
}

start=$(now)
for table in "usual 480" "short_lifetime 160" "with_mutation 480"; do
    read -r name lifetime <<< "$table"
    sql "CREATE TABLE $name (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path/$name', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = $lifetime"
    sql "INSERT INTO $name VALUES (1, 1)"
done
# Nobody executes it.
sql "ALTER TABLE with_mutation UPDATE v = 2 WHERE 1"
# The replica writes its position at once after this entry. Only the writes after that count.
mutation=$(now)

insert_until "length(gaps) >= 2" usual "$start"
echo "usual, never sooner than 30 seconds: $(look "arrayMin(gaps) >= 29000" usual "$start")"
insert_until "arrayMin(gaps) <= 25000" short_lifetime "$start"
echo "with a short lifetime, sooner: $(look "arrayMin(gaps) <= 25000" short_lifetime "$start")"
insert_until "arrayMin(gaps) <= 25000" with_mutation "$((mutation + 5000))"
echo "with a mutation that is not done, sooner: $(look "arrayMin(gaps) <= 25000" with_mutation "$((mutation + 5000))")"

sql "SYSTEM ENABLE FAILPOINT smt_unpublished_entries_limit_is_three"
many=$(now)
insert_until "arrayMin(gaps) <= 25000" usual "$many"
echo "with many new entries, sooner: $(look "arrayMin(gaps) <= 25000" usual "$many")"
