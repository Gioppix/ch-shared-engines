#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The mutation of `MODIFY TTL` can be killed. Then the parts keep the version of the metadata from before the `ALTER` and the times of the
# old TTL. `OPTIMIZE ... FINAL` brings them to the present version, also a single part, and nothing is deleted by the old TTL.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync 0 --mutations_sync 0 -q "$1" 2>&1
}

# The table $1 with $2 parts, whose rows are all older than the TTL. Then a longer TTL, whose mutation is killed.
function create()
{
    sql "CREATE TABLE $1 (d DateTime, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k TTL d + INTERVAL 1 DAY
        SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
    for ((i = 0; i < $2; i++)); do sql "INSERT INTO $1 SELECT now() - INTERVAL 10 DAY, number FROM numbers($i * 10, 10)"; done
    sql "ALTER TABLE $1 MODIFY TTL d + INTERVAL 10 YEAR"
    sql "SELECT '$1', 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done"
    sql "KILL MUTATION WHERE database = currentDatabase() AND table = '$1' FORMAT Null"
    sql "SELECT '$1', 'after KILL', count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1'"
}

# The version of the part that the last merge has written, and the one that all parts should have.
function show()
{
    local path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$1"
    sql "SELECT '$1', extract(value, 'metadata version: ([0-9]+)') FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: merge%' ORDER BY name DESC LIMIT 1"
    sql "SELECT '$1', 'altered', extract(value, 'altered: ([0-9]+)') FROM system.zookeeper WHERE path = '$path' AND name = 'mutations'"
    sql "SELECT '$1', 'rows', count(), 'parts', uniqExact(_part) FROM $1"
}

for parts in 1 3; do
    create "optimized_$parts" "$parts"
    sql "OPTIMIZE TABLE optimized_$parts PARTITION tuple() FINAL SETTINGS optimize_throw_if_noop = 1"
    show "optimized_$parts"
    # Now the background may merge by the TTL, too.
    sql "ALTER TABLE optimized_$parts MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
    sql "ALTER TABLE optimized_$parts DELETE WHERE 0 SETTINGS mutations_sync = 2"
    sql "SELECT 'optimized_$parts', 'rows', count() FROM optimized_$parts"
done

create background 3
sql "ALTER TABLE background MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
sql "ALTER TABLE background DELETE WHERE 0 SETTINGS mutations_sync = 2"
sql "SELECT 'background', 'rows', count() FROM background"
sql "OPTIMIZE TABLE background FINAL"
show background

# A part that has missed the mutation cannot be attached again. So only a single part can be detached. The messages say how to avoid that.
create detached 1
sql "ALTER TABLE detached DETACH PARTITION tuple()" | grep -o -m1 'METADATA_MISMATCH\|OPTIMIZE TABLE ... PARTITION ... FINAL' | sort -u
sql "ALTER TABLE detached DETACH PART '$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'detached' AND active")'"
sql "ALTER TABLE detached ATTACH PARTITION tuple()" | grep -o -m1 'METADATA_MISMATCH\|OPTIMIZE TABLE ... PARTITION ... FINAL' | sort -u
sql "INSERT INTO detached SELECT now(), number FROM numbers(3)"
sql "SELECT 'detached', 'rows', count() FROM detached"
sql "ALTER TABLE optimized_1 DETACH PARTITION tuple()"
sql "ALTER TABLE optimized_1 ATTACH PARTITION tuple()"
sql "SELECT 'optimized_1', 'attached', count() FROM optimized_1"

for table in optimized_1 optimized_3 background detached; do sql "SYSTEM STOP MERGES $table"; done
