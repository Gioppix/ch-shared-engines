#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An index or a TTL can read only a part of a column, such as `a.x` of a `Tuple`. A mutation that writes the column changes it too.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 2 --alter_sync 2 -q "$1" 2>&1
}

# The table $1 with the columns $2 and the rows $3. All commands of $4 are in one job. Then the condition $5 has to find as many rows with the
# indexes as without.
function check()
{
    local part min_bytes table
    for part in wide compact; do
        table="$1_$part"
        [[ $part == wide ]] && min_bytes=0 || min_bytes=1000000000
        echo "$1 $part: $(sql "CREATE TABLE $table (k UInt64, $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$table', '1') ORDER BY k
                SETTINGS storage_policy = 's3_cache', index_granularity = 1, min_bytes_for_wide_part = $min_bytes,
                    shared_merge_tree_disable_merges_and_mutations_assignment = 1;
            INSERT INTO $table $3 FROM numbers(20);
            $(for command in "${@:6}"; do echo "ALTER TABLE $table $command SETTINGS mutations_sync = 0, alter_sync = 0;"; done)
            ALTER TABLE $table $4 SETTINGS mutations_sync = 0, alter_sync = 0;
            ALTER TABLE $table MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
            ALTER TABLE $table DELETE WHERE 0;
            SELECT count() FROM $table WHERE $5 SETTINGS use_skip_indexes = 1;
            SELECT count() FROM $table WHERE $5 SETTINGS use_skip_indexes = 0;
            OPTIMIZE TABLE $table FINAL;
            SELECT count() FROM $table WHERE $5 SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'i';" | tr '\n' ' ')"
    done
}

check tuple "a Tuple(x UInt64, y UInt64), INDEX i a.x TYPE minmax" "SELECT number, (number, 0)" "UPDATE a = (k + 100, 0) WHERE 1" "a.x = 105"
check array "a Array(UInt64), INDEX i a.size0 TYPE minmax" "SELECT number, range(number)" "UPDATE a = range(k + 100) WHERE 1" "length(a) = 105"
check nullable "a Nullable(UInt64), INDEX i a.null TYPE minmax" "SELECT number, if(number % 2, number, NULL)" "UPDATE a = if(k % 2, NULL, k) WHERE 1" "a IS NULL AND k = 5"
check materialized "b UInt64, a Tuple(x UInt64) MATERIALIZED tuple(b), INDEX i a.x TYPE minmax" "SELECT number, number" "UPDATE b = k + 100 WHERE 1" "a.x = 105"
check several "a Tuple(x UInt64), INDEX i a.x TYPE minmax" "SELECT number, tuple(number)" "MATERIALIZE INDEX i" "a.x = 105" "DELETE WHERE k = 3" "UPDATE a = tuple(k + 100) WHERE 1"

# One time gets later, although all rows have expired by the old one, and the other one gets earlier.
function check_ttl()
{
    sql "CREATE TABLE $1 (k UInt64, a Tuple(x DateTime)) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k
        TTL a.x + INTERVAL 1 DAY SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
        INSERT INTO $1 SELECT number, tuple($2) FROM numbers(20);
        ALTER TABLE $1 UPDATE a = tuple($3) WHERE k < 10 SETTINGS mutations_sync = 0;
        ALTER TABLE $1 UPDATE a = tuple(now() + INTERVAL 10 DAY) WHERE k >= 10 SETTINGS mutations_sync = 0;
        ALTER TABLE $1 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
        ALTER TABLE $1 DELETE WHERE 0;
        OPTIMIZE TABLE $1 FINAL;
        SELECT '$1', count(), min(k) FROM $1;"
}
check_ttl later "now() - INTERVAL 10 DAY" "now() + INTERVAL 10 DAY"
check_ttl earlier "now() + INTERVAL 10 DAY" "now() - INTERVAL 10 DAY"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
