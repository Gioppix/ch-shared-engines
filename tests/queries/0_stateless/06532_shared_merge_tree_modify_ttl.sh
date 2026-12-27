#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# After `MODIFY TTL`, nothing is deleted by the times that were calculated with the old TTL, with and without the mutation of the `ALTER`.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# The table $1 with the TTL $2, the settings $3 and the columns $4. No mutation and no merge in the background, but `OPTIMIZE` works.
# Two parts, whose rows are all older than the TTL.
function create()
{
    sql "CREATE TABLE $1 (d DateTime, k UInt64, x UInt64, v UInt64${4:-}) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k $2
        SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1${3:-}"
    sql "INSERT INTO $1 (d, k, x, v) SELECT now() - INTERVAL 10 DAY, number, number % 3, 7 FROM numbers(6)"
    sql "INSERT INTO $1 (d, k, x, v) SELECT now() - INTERVAL 10 DAY, number, number % 3, 7 FROM numbers(6, 6)"
}

function start() { sql "ALTER TABLE $1 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"; }
function show() { sql "SELECT '$1', '$2', count(), sum(v) FROM $1"; }

echo "-- a longer TTL"
create merge_first "TTL d + INTERVAL 1 DAY"
sql "ALTER TABLE merge_first MODIFY TTL d + INTERVAL 10 YEAR SETTINGS alter_sync = 0, mutations_sync = 0"
sql "OPTIMIZE TABLE merge_first FINAL SETTINGS optimize_throw_if_noop = 1"
show merge_first "a merge before the mutation"
start merge_first
sql "ALTER TABLE merge_first DELETE WHERE 0"
show merge_first "after the mutation"

create background "TTL d + INTERVAL 1 DAY"
sql "ALTER TABLE background MODIFY TTL d + INTERVAL 10 YEAR SETTINGS alter_sync = 0, mutations_sync = 0"
start background
sql "ALTER TABLE background DELETE WHERE 0"
show background "whatever came first"

create drop_parts "TTL d + INTERVAL 1 DAY" ", ttl_only_drop_parts = 1"
sql "ALTER TABLE drop_parts MODIFY TTL d + INTERVAL 10 YEAR SETTINGS alter_sync = 0, mutations_sync = 0"
sql "OPTIMIZE TABLE drop_parts FINAL SETTINGS optimize_throw_if_noop = 1"
start drop_parts
sql "ALTER TABLE drop_parts DELETE WHERE 0"
show drop_parts "ttl_only_drop_parts"

create never "TTL d + INTERVAL 1 DAY"
sql "ALTER TABLE never MODIFY TTL d + INTERVAL 10 YEAR SETTINGS materialize_ttl_after_modify = 0"
start never
# It keeps the bounds of its source, and those of the old TTL do not become valid by that.
sql "ALTER TABLE never UPDATE x = x + 1 WHERE 1"
show never "without a mutation of the TTL"
sql "OPTIMIZE TABLE never FINAL SETTINGS optimize_throw_if_noop = 1"
show never "and then a merge"

create removed "TTL d + INTERVAL 1 DAY"
sql "ALTER TABLE removed REMOVE TTL"
# Without a TTL, the merge combines the old bounds.
sql "OPTIMIZE TABLE removed FINAL SETTINGS optimize_throw_if_noop = 1"
sql "INSERT INTO removed SELECT now() - INTERVAL 10 DAY, number, 0, 7 FROM numbers(12, 3)"
sql "ALTER TABLE removed MODIFY TTL d + INTERVAL 10 YEAR SETTINGS alter_sync = 0, mutations_sync = 0"
sql "OPTIMIZE TABLE removed FINAL SETTINGS optimize_throw_if_noop = 1"
start removed
sql "ALTER TABLE removed DELETE WHERE 0"
show removed "without a TTL in between"

create updated "TTL d + INTERVAL 1 DAY"
# The rows have expired, so a merge could delete them before the mutation.
sql "SYSTEM STOP TTL MERGES updated"
start updated
sql "ALTER TABLE updated UPDATE d = toDateTime('2100-01-01 00:00:00') WHERE 1"
show updated "an UPDATE of the time"
sql "SYSTEM START TTL MERGES updated"
sql "OPTIMIZE TABLE updated FINAL SETTINGS optimize_throw_if_noop = 1"
show updated "and then a merge"

create stopped "TTL d + INTERVAL 1 DAY"
sql "ALTER TABLE stopped MODIFY TTL d + INTERVAL 10 YEAR SETTINGS materialize_ttl_after_modify = 0"
sql "SYSTEM STOP TTL MERGES stopped"
sql "OPTIMIZE TABLE stopped FINAL SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM START TTL MERGES stopped"
start stopped
sql "INSERT INTO stopped SELECT now(), number, 0, 7 FROM numbers(12, 3)"
sql "OPTIMIZE TABLE stopped FINAL SETTINGS optimize_throw_if_noop = 1"
show stopped "a merge that knows nothing about the TTL"

sql "CREATE TABLE col (d DateTime, k UInt64, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/col', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO col SELECT now() - INTERVAL 10 DAY, number, 7 FROM numbers(6)"
sql "INSERT INTO col SELECT now() - INTERVAL 10 DAY, number, 7 FROM numbers(6, 6)"
sql "ALTER TABLE col MODIFY COLUMN v UInt64 TTL d + INTERVAL 10 YEAR SETTINGS materialize_ttl_after_modify = 0"
sql "OPTIMIZE TABLE col FINAL SETTINGS optimize_throw_if_noop = 1"
show col "a column"

echo "-- a shorter TTL and another condition"
create shorter "TTL d + INTERVAL 10 YEAR"
sql "ALTER TABLE shorter MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0"
start shorter
show shorter "nothing at once"
sql "OPTIMIZE TABLE shorter FINAL SETTINGS optimize_throw_if_noop = 1"
show shorter "after a merge"

create cond "TTL d + INTERVAL 1 DAY DELETE WHERE x = 1"
sql "OPTIMIZE TABLE cond FINAL SETTINGS optimize_throw_if_noop = 1"
show cond "x = 1"
sql "INSERT INTO cond SELECT now() - INTERVAL 10 DAY, number, 1, 7 FROM numbers(12, 2)"
sql "ALTER TABLE cond MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE x = 2 SETTINGS materialize_ttl_after_modify = 0"
sql "OPTIMIZE TABLE cond FINAL SETTINGS optimize_throw_if_noop = 1"
sql "SELECT 'cond', 'x = 2', x, count() FROM cond GROUP BY x ORDER BY x"

echo "-- the same TTL, but another column"
create other "TTL d + INTERVAL 1 DAY"
sql "ALTER TABLE other REMOVE TTL"
start other
sql "ALTER TABLE other DROP COLUMN d"
sql "ALTER TABLE other ADD COLUMN d DateTime DEFAULT now()"
sql "ALTER TABLE other MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0"
sql "OPTIMIZE TABLE other FINAL SETTINGS optimize_throw_if_noop = 1"
show other "after a merge"

create alias "TTL a + INTERVAL 1 DAY" "" ", a DateTime MATERIALIZED d"
sql "ALTER TABLE alias REMOVE TTL"
sql "ALTER TABLE alias MODIFY COLUMN a DateTime MATERIALIZED d + INTERVAL 10 YEAR"
sql "ALTER TABLE alias MODIFY TTL a + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0"
start alias
sql "ALTER TABLE alias MATERIALIZE COLUMN a"
sql "OPTIMIZE TABLE alias FINAL SETTINGS optimize_throw_if_noop = 1"
show alias "with another expression"

echo "-- several TTLs"
sql "CREATE TABLE several (k UInt64, d1 DateTime, d2 DateTime, d3 DateTime, a UInt64 TTL d1 + INTERVAL 10 YEAR, b UInt64 TTL d2 + INTERVAL 11 YEAR)
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/several', '1') ORDER BY k
    TTL d3 + INTERVAL 12 YEAR, d3 + INTERVAL 13 YEAR GROUP BY k SET a = sum(a)
    SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
sql "INSERT INTO several SELECT number, '2026-01-01', '2026-01-01', '2026-01-01', 7, 8 FROM numbers(3)"
function bounds()
{
    sql "SELECT toDate(delete_ttl_info_min), arrayMap(x -> toDate(x), group_by_ttl_info.min) FROM system.parts WHERE database = currentDatabase() AND table = 'several' AND active"
    sql "SELECT groupArray((column, toDate(column_ttl_min))) FROM (SELECT column, column_ttl_min FROM system.parts_columns
        WHERE database = currentDatabase() AND table = 'several' AND active AND column IN ('a', 'b') ORDER BY column)"
    sql "SELECT groupArray((k, a, b)) FROM (SELECT * FROM several ORDER BY k)"
}
bounds
# It reads the columns of all TTLs, although it changes the input of only one.
sql "ALTER TABLE several UPDATE d1 = d1 + INTERVAL 1 DAY WHERE 1"
bounds
sql "ALTER TABLE several MODIFY TTL d3 + INTERVAL 12 YEAR, d3 + INTERVAL 14 YEAR GROUP BY k SET a = sum(a)"
bounds

echo "-- a part that has expired by the present TTL is not read"
create expired "TTL d + INTERVAL 1 DAY, d + INTERVAL 10 YEAR RECOMPRESS CODEC(ZSTD(3))"
# Another codec does not change when rows are deleted.
sql "ALTER TABLE expired MODIFY TTL d + INTERVAL 1 DAY, d + INTERVAL 20 YEAR RECOMPRESS CODEC(ZSTD(5)) SETTINGS materialize_ttl_after_modify = 0"
start expired
wait_for "SELECT count() = 0 FROM system.parts WHERE database = currentDatabase() AND table = 'expired' AND active"
sql "SYSTEM FLUSH LOGS part_log"
sql "SELECT DISTINCT 'expired', merge_reason, rows, read_rows, ProfileEvents['S3PutObject'] + ProfileEvents['S3GetObject'] FROM system.part_log
    WHERE database = currentDatabase() AND table = 'expired' AND event_type = 'MergeParts' AND error = 0"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
