#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ALTER` that rewrites no part, although the parts contain data that was calculated with the old structure: indexes, projections, and the
# times when their rows expire. The first two are refused, because a query would lose rows. With another TTL, a merge calculates the times again.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --materialize_ttl_after_modify 0 -q "$1" 2>&1
}

function alter() { echo "$2: $(sql "ALTER TABLE $1 $2" | grep -oE '\([A-Z_]{8,}\)' | tail -n 1)"; }

function create()
{
    sql "CREATE TABLE $1 ($2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k $3
        SETTINGS storage_policy = 's3_cache', index_granularity = 1, merge_with_ttl_timeout = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1${4:-}"
}

echo "-- indexes"
create indexes "k UInt64, b Int64, w Int64 ALIAS b + 1, d DateTime('UTC'), e DateTime('UTC'), INDEX iw w TYPE minmax, INDEX ih toHour(d) TYPE minmax, INDEX ie e TYPE minmax"
sql "INSERT INTO indexes SELECT number, number, number * 3600, number * 3600 FROM numbers(24)"
alter indexes "MODIFY COLUMN w ALIAS b + 2"
alter indexes "MODIFY COLUMN d DateTime('Asia/Tokyo')"
# Such an index has the same values as before.
alter indexes "MODIFY COLUMN e DateTime('Asia/Tokyo')"
for skip in 0 1; do
    sql "SELECT countIf(w = 5), countIf(toHour(d) = 9), countIf(toHour(e) = 9) FROM indexes WHERE w = 5 OR toHour(d) = 9 OR toHour(e) = 9 SETTINGS use_skip_indexes = $skip"
done

echo "-- automatic indexes"
create automatic "k UInt64, b Int64, s Int64, w Int64 ALIAS b + 1, d DateTime('UTC'), h UInt8 ALIAS toHour(d)" "" ", add_minmax_index_for_numeric_columns = 1"
sql "INSERT INTO automatic SELECT number, number, number + 100, number * 3600 FROM numbers(10)"
alter automatic "MODIFY COLUMN w Int64 ALIAS b + 2"
alter automatic "MODIFY COLUMN w Int64 DEFAULT b + 2"
alter automatic "MODIFY COLUMN s Int64 ALIAS k"
alter automatic "MODIFY COLUMN d DateTime('Asia/Tokyo')"
# This index has the stored values.
alter automatic "MODIFY COLUMN b Int64 DEFAULT 7"
for skip in 0 1; do
    for condition in "w = 5" "s = 105" "h = 5" "b = 5"; do sql "SELECT count() FROM automatic WHERE $condition SETTINGS use_skip_indexes = $skip"; done
done | tr '\n' ' '
echo

echo "-- the sorting key"
create sorted "k UInt64, v UInt64" "PRIMARY KEY k"
sql "INSERT INTO sorted SELECT 1, 100 - number FROM numbers(100)"
alter sorted "ADD COLUMN c UInt64, MODIFY ORDER BY (k, c)"
alter sorted "MODIFY COLUMN c UInt64 DEFAULT v"
alter sorted "MODIFY COLUMN v UInt64 DEFAULT 3"
# The primary key reads `c` then, but that does not put it into older parts.
alter sorted "MODIFY COLUMN k UInt64 DEFAULT c"
alter sorted "MODIFY COLUMN c UInt64 DEFAULT v"
sql "INSERT INTO sorted SELECT 1, number, number FROM numbers(3)"
sql "SELECT groupArray(c) FROM (SELECT c FROM sorted ORDER BY k, c LIMIT 3)"

echo "-- projections"
create projections "k UInt64, b Int64, w Int64 ALIAS b + 1, c Int64, PROJECTION p (SELECT k, w ORDER BY w)"
sql "INSERT INTO projections (k, b, c) SELECT number, number, number FROM numbers(10)"
alter projections "MODIFY COLUMN w ALIAS b + 2"
alter projections "ADD PROJECTION q (SELECT k, c ORDER BY c)"
for use in 0 1; do sql "SELECT count() FROM projections WHERE w = 5 SETTINGS optimize_use_projections = $use"; done

echo "-- TTL"
create ttl "k UInt64, d DateTime, v UInt64" "TTL d + INTERVAL 1 DAY"
sql "INSERT INTO ttl SELECT 11, now() - INTERVAL 3 DAY, 1"
alter ttl "MODIFY TTL d + INTERVAL 10 YEAR"
sql "OPTIMIZE TABLE ttl FINAL"
sql "SELECT count() FROM ttl"
alter ttl "REMOVE TTL"
alter ttl "MODIFY COLUMN v UInt64 TTL d + INTERVAL 10 YEAR"
alter ttl "MODIFY COLUMN v UInt64 TTL d + INTERVAL 20 YEAR"
sql "SELECT count() FROM ttl"
create new_ttl "k UInt64, d DateTime"
sql "INSERT INTO new_ttl SELECT number, now() - INTERVAL 3 DAY FROM numbers(3)"
alter new_ttl "MODIFY TTL d + INTERVAL 10 YEAR"
sql "OPTIMIZE TABLE new_ttl FINAL"
sql "SELECT count() FROM new_ttl"
