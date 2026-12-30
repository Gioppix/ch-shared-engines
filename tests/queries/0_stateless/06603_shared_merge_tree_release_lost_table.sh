#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table that was recovered uses objects of the lost one. After the release, everything else of the lost one is deleted, also what an
# attempt to recover it has left that did not win. The table can be lost and recovered again, and nothing is left when it is dropped.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")
other=$(printf 'f%.0s' {1..32})

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'"
}

# Without the cache, so that the objects have to be there.
function show()
{
    sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"
}

function objects()
{
    echo "s3('$url$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

function count_blobs()
{
    sql "SELECT count() FROM $(objects "*/$1/*/*/*")"
}

function show_recovery_objects()
{
    sql "SELECT arrayStringConcat(arraySort(groupUniqArray(extract(_file, '^[a-z]+'))), ' ') FROM $(objects "recovery/$1/*")"
}

function read_object()
{
    sql "SELECT * FROM s3('${url}recovery/$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') FORMAT RawBLOB"
}

function write_object()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('${url}recovery/$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') FORMAT RawBLOB"
}

function lose_and_recover()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'"
    wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
    sql "DETACH TABLE t"
    sql "ATTACH TABLE t"
    sql "SYSTEM RESTORE REPLICA t FORCE"
}

function is_registered()
{
    sql "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$1'"
}

sql "CREATE TABLE t (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
        shared_merge_tree_recovery_period_seconds = 10000,
        min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
first=$(get_incarnation)
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$first'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
for p in 0 1 2 3; do sql "INSERT INTO t VALUES ($p, $p)"; done
# Waits until the object storage has everything.
sql "ALTER TABLE t DROP PARTITION 0"
show
sql "SYSTEM RELEASE LOST TABLE t" | grep -o -m1 "was not recovered, so it has not replaced a lost table"

echo "-- the lost table keeps its objects until it is released"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
lose_and_recover
second=$(get_incarnation)
show
count_blobs "$first"
is_registered "$first"

# Another recovery of the first table has stopped after the second one had won.
read_object "$first/table" | sed "s/$first/$other/" | write_object "$other/table"
read_object "$second/predecessors" | write_object "$other/predecessors"
printf 'format version: 1\nroot id: %s\n' "$other" | write_object "$first/attempt-$other"

# One of the two rights is not enough.
user="user_$CLICKHOUSE_DATABASE"
function release_as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --password "secret" -q "SYSTEM RELEASE LOST TABLE t" 2>&1 | grep -oE "have the grant [A-Z ]+ ON|needs both SYSTEM RESTORE REPLICA and DROP TABLE" | uniq
}
for right in "SYSTEM RESTORE REPLICA" "DROP TABLE"; do
    sql "CREATE USER OR REPLACE $user IDENTIFIED WITH plaintext_password BY 'secret'"
    sql "GRANT $right ON $CLICKHOUSE_DATABASE.t TO $user"
    release_as_user
done
is_registered "$first"
sql "GRANT SYSTEM RESTORE REPLICA ON $CLICKHOUSE_DATABASE.t TO $user"
for _ in 1 2; do release_as_user; done
sql "DROP USER $user"
wait_for "SELECT count() = 3 FROM $(objects "*/$first/*/*/*")"
wait_for "SELECT count() = 0 FROM $(objects "recovery/$other/tabl*")"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$other'"
show
echo "$(count_blobs "$first") $(is_registered "$first")"
show_recovery_objects "$first"
show_recovery_objects "$other"

echo "-- lost again, and what it uses belongs to a table that was released"
sql "INSERT INTO t VALUES (4, 4)"
sql "INSERT INTO t VALUES (0, 0)"
sql "ALTER TABLE t DROP PARTITION 0"
lose_and_recover
third=$(get_incarnation)
show
sql "SYSTEM RELEASE LOST TABLE t"
wait_for "SELECT count() = 1 FROM $(objects "*/$second/*/*/*")"
show
echo "$(count_blobs "$first") $(count_blobs "$second") $(is_registered "$first") $(is_registered "$second")"

echo "-- dropped, so nothing is left but what was decided"
uids=$(sql "SELECT concat('''', arrayStringConcat(groupUniqArray(replaceRegexpOne(_path, '.*/([0-9a-f]{32})/(i[0-9]+)/[^/]*$', '\\\\1-\\\\2')), ''','''), '''') FROM $(objects "*/{$first,$second,$third}/*/*/*") FORMAT TSVRaw")
sql "SELECT count() > 0 FROM system.zookeeper WHERE path = '$root/refs' AND name IN ($uids)"
sql "DROP TABLE t SYNC"
for incarnation in $first $second $third; do
    wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation'"
done
# The registration of a predecessor can come after the one of the dropped table was seen to be gone.
wait_for "SELECT count() = 0 FROM $(objects "*/{$first,$second,$third}/*/*/*")"
wait_for "SELECT count() = 0 FROM $(objects "recovery/{$first,$second,$third}/tabl*")"
for incarnation in $first $second $third; do
    echo "$(count_blobs "$incarnation") $(show_recovery_objects "$incarnation")"
done
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/refs' AND name IN ($uids)"
sql "SELECT count() FROM $(objects "recovery_index/*/{$first,$second,$third}")"
