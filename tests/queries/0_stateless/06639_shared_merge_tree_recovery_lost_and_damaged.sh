#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement waits until the object storage has its entry. It must not wait if that needs somebody: the object that comes next is damaged, or
# Keeper has lost an entry. What comes before the lost entry has to be saved nevertheless. The table goes on if both is true.
# The object storage has a prefix of its own here, because the test drops a table with rows.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --max_execution_time 60 -q "$1" 2>&1
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 90))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

# $1: the name, $2: the replica, $3: the columns. With such a long period, only statements write to the object storage.
function create()
{
    sql "CREATE TABLE $1 ($3) ENGINE = SharedMergeTree('$path/t', '$2') ORDER BY k
        SETTINGS disk = disk(type = s3, endpoint = '$place', access_key_id = 'clickhouse', secret_access_key = 'clickhouse'),
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_recovery_period_seconds = 10000"
}

function get_position()
{
    sql "SELECT toUInt64(extract(value, 'position: ([0-9]+)')) FROM system.zookeeper WHERE path = '$path/t' AND name = 'recovery'"
}

function get_last_entry()
{
    sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/t/log'"
}

# $1: the name of an object of the recovery, $2: its content
function write()
{
    sql "INSERT INTO FUNCTION s3('${place}recovery/$incarnation/$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SETTINGS s3_truncate_on_insert = 1 SELECT '$2'"
}

function delete()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$1"
}

# The error of a statement, and whether it has the text $1. Not the path, because the server hides everything that looks like the secret key.
function describe()
{
    if [[ "$2" == *"$1"* ]]; then
        grep -oE "\([A-Z_]{4,}\)" <<< "$2" | tail -n 1
    else
        echo "$1 is not in: $2"
    fi
}

# This one stays for the audit, which reads only one place.
sql "CREATE TABLE somewhere (k UInt64) ENGINE = SharedMergeTree('$path/somewhere', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO somewhere VALUES (1)"
bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$(get_incarnation somewhere)'")
bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
place="$bucket$CLICKHOUSE_TEST_UNIQUE_NAME/"

create t 1 "k UInt64"
incarnation=$(get_incarnation t)

echo "-- the object that comes next is damaged"
sql "INSERT INTO t VALUES (1)"
next=$(printf 'delta-%010d-%020d' 1 "$(get_position)")
write "$next" "nobody has written this"
describe "$next" "$(sql "ALTER TABLE t ADD COLUMN a UInt64")"
sql "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'a'"
delete "${place}recovery/$incarnation/$next"
sql "ALTER TABLE t ADD COLUMN b UInt64"
[[ $(get_position) == $(get_last_entry) ]] || echo "the object storage does not have everything"

echo "-- an entry is lost, with two others before it"
before=$(get_position)
sql "INSERT INTO t (k) VALUES (2)"
sql "INSERT INTO t (k) VALUES (3)"
last=$(get_last_entry)
lost="$path/t/log/log-$(printf %010d $((last + 1)))"
$CLICKHOUSE_KEEPER_CLIENT -q "create '$lost' 'x'; rm '$lost'"
sql "INSERT INTO t (k) VALUES (4)"
sql "SYSTEM RESTART REPLICA t"
sql "SELECT count() FROM t"
describe "${lost##*/} is missing" "$(sql "ALTER TABLE t ADD COLUMN c UInt64")"
echo $((last - before)) $((last - $(get_position)))

echo "-- a new replica"
describe "${lost##*/} is missing" "$(create t_2 2 "k UInt64, a UInt64, b UInt64, c UInt64")"
sql "EXISTS TABLE t_2"
sql "SELECT groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$path/t/members' ORDER BY name)"
sql "SYSTEM DROP REPLICA '2' FROM TABLE t"

echo "-- the newest object is damaged, too"
write "$(printf 'delta-%010d-%020d' 1 "$before")" "nobody has written this"
sql "SYSTEM RESTART REPLICA t"
sql "INSERT INTO t (k) VALUES (5)"
sql "SELECT count(), sum(k) FROM t"
describe "${lost##*/} is missing" "$(sql "ALTER TABLE t ADD COLUMN d UInt64")"
sql "SELECT is_readonly, position(zookeeper_exception, '$lost is missing') > 0 FROM system.replicas WHERE database = currentDatabase() AND table = 't'"

echo "-- the end of the table"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
describe "${lost##*/} is missing" "$(sql "DROP TABLE t SYNC")"
root_id=$(sql "SELECT extract(value, 'root id: ([0-9a-f]{32})') FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$incarnation'")
write end "format version: 1\ndecision: dropped\nroot id: $root_id\n"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path' AND name = 't'"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE prefix LIKE '%$CLICKHOUSE_TEST_UNIQUE_NAME%'"
sql "SELECT count() FROM s3('${place}*/*/*/*/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8') WHERE _path NOT LIKE '%/recovery%'"
# These objects stay for ever, so that nobody recovers the table. The audit does not know them, because it reads only one place.
for object in $(sql "SELECT DISTINCT substring(_path, position(_path, '/') + 1) FROM s3('${place}recovery/*/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"); do
    delete "$bucket$object"
done
