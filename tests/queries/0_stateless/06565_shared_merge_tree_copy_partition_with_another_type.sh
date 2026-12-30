#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two types can store the same values and still give functions another result, such as `DateTime` with different time zones. A part that is
# copied to a table with the other type would be in the wrong order or partition for it, or get other defaults.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

function get_error() { grep -oE '\([A-Z_]{8,}\)' | tail -n 1 | grep . || echo ok; }

function create()
{
    local engine="SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')" settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
    [[ $1 == ordinary* ]] && engine="MergeTree" && settings="storage_policy = 'default'"
    sql "CREATE TABLE $1 (p UInt8, k UInt64, $2) ENGINE = $engine PARTITION BY $3 ORDER BY $4 SETTINGS index_granularity = 2, $settings"
}

# The three statements, each in a partition of its own. A table of another engine cannot move its parts here.
function copy()
{
    echo "$1 -> $2: $(sql "ALTER TABLE $2 ATTACH PARTITION ${3:-1} FROM $1" | get_error) $(sql "ALTER TABLE $2 REPLACE PARTITION ${4:-2} FROM $1" | get_error)" \
        "$([[ $1 == ordinary* ]] || sql "ALTER TABLE $1 MOVE PARTITION ${5:-3} TO TABLE $2" | get_error)"
}

rows="SELECT 1 + intDiv(number, 24), number, toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(72)"

echo "-- a sorting key"
for source in hours ordinary_hours; do
    create "$source" "d DateTime('UTC')" p "(toHour(d), k)"
    sql "INSERT INTO $source $rows"
    create "tokyo_$source" "d DateTime('Asia/Tokyo')" p "(toHour(d), k)"
    create "server_$source" "d DateTime" p "(toHour(d), k)"
    create "utc_$source" "d DateTime('UTC')" p "(toHour(d), k)"
    for target in tokyo server utc; do copy "$source" "${target}_$source"; done
    for target in tokyo utc; do
        sql "SELECT '$target', count(), countIf(toHour(d) = 5), (SELECT count() FROM ${target}_$source WHERE toHour(d) = 5) FROM ${target}_$source"
    done
done

echo "-- a partition key"
create days "d DateTime('UTC')" "toYYYYMMDD(d)" k
sql "INSERT INTO days $rows"
create days_tokyo "d DateTime('Asia/Tokyo')" "toYYYYMMDD(d)" k
create days_utc "d DateTime('UTC')" "toYYYYMMDD(d)" k
for target in days_tokyo days_utc; do copy days $target 20260101 20260102 20260103; done

echo "-- a default that the parts do not have yet"
create flags "b Bool, d DateTime('UTC')" p k
sql "INSERT INTO flags SELECT 1 + number % 3, number, number % 2, 0 FROM numbers(30)"
sql "ALTER TABLE flags ADD COLUMN x String DEFAULT toString(b)"
create flags_number "b UInt8, d DateTime('UTC'), x String DEFAULT toString(b)" p k
create flags_tokyo "b Bool, d DateTime('Asia/Tokyo'), x String DEFAULT toString(b)" p k
for target in flags_number flags_tokyo; do copy flags $target; done

echo "-- the way out"
sql "ALTER TABLE flags_tokyo MODIFY COLUMN d DateTime('UTC')"
copy flags flags_tokyo
sql "SELECT x, count() FROM flags_tokyo GROUP BY x ORDER BY x"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
