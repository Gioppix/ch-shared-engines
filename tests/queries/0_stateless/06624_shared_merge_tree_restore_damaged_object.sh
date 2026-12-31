#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# After a loss of Keeper, the objects of the recovery are the only copy. One changed byte in them could give another name of a column or another
# value without an error. So each object has a checksum. If it does not fit, nothing is recovered, and nothing is changed.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root="/clickhouse/shared_merge_tree"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

# $1: the objects below `recovery/<incarnation>/`, $2: the format, $3: the structure
function objects()
{
    echo "s3('$url$incarnation/$1', 'clickhouse', 'clickhouse', '$2', '$3')"
}

function list()
{
    sql "SELECT _file, _size FROM $(objects '*' One 'x UInt8') ORDER BY _file"
}

function find_incarnation()
{
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/t' AND name LIKE 'table-%'")
}

# Keeper loses the table, and the server finds that out.
function lose()
{
    find_incarnation
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/t' 1000"
    sql "DETACH TABLE t"
    sql "ATTACH TABLE t"
}

# In the object that $1 matches, $2 becomes $3. Sets `name` and `content`.
function change()
{
    name=$(sql "SELECT _file FROM $(objects "$1" One 'x UInt8') ORDER BY _file LIMIT 1")
    content=$(sql "SELECT base64Encode(x) FROM $(objects "$name" RawBLOB 'x String')")
    sql "INSERT INTO FUNCTION $(objects "$name" RawBLOB 'x String') SETTINGS s3_truncate_on_insert = 1
        SELECT throwIf(position(base64Decode('$content'), '$2') = 0) ? '' : replaceOne(base64Decode('$content'), '$2', '$3')"
    echo "${1%-*}: '$2' is '$3'"
}

function repair()
{
    sql "INSERT INTO FUNCTION $(objects "$name" RawBLOB 'x String') SETTINGS s3_truncate_on_insert = 1 SELECT base64Decode('$content')"
}

function damage()
{
    local name content before
    change "$@"
    before=$(list)
    sql "SYSTEM RESTORE REPLICA t FORCE" | grep -oE "The checksum of the record does not fit|while reading the object .*/$name|\([A-Z_]{4,}\)" |
        sed -E "s|while reading the object .*/$name|the object is named|" | sort -u
    [[ $(list) == "$before" ]] && echo "the objects are the same"
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path'"
    repair
}

function show_state()
{
    sql "SELECT state, last_error LIKE '%The checksum of the record does not fit%/$name%' FROM system.shared_merge_tree_recoverable
        WHERE path = '$path/t'"
}

sql "CREATE TABLE t (k UInt64, s String) ENGINE = SharedMergeTree('$path/t', 'r') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000"
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/')
    FROM system.zookeeper WHERE path = '$root/tables' AND value LIKE '%$path/t\\n%' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
sql "INSERT INTO t SELECT number, 'a' FROM numbers(100)"
# When it returns, the object storage has the log up to it.
sql "ALTER TABLE t ADD COLUMN v UInt64 DEFAULT k"

echo "-- the table is in use, only the system table shows the damage"
find_incarnation
change 'delta-*' 'rows: 100' 'rows: 101'
show_state
sql "SELECT count() FROM t"
repair
show_state
lose

echo "-- the table was created and has a log"
damage 'first-*' '\`s\`' '\`r\`'
damage 'delta-*' 'rows: 100' 'rows: 101'
damage 'start-*' 'first: first-0' 'first: first-1'
damage 'table' 'shards: 1' 'shards: 2'
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT count(), sum(v), any(s) FROM t"

echo "-- the table was recovered, so its state has a segment"
lose
damage 'segment-*' 'rows: 100' 'rows: 101'
damage 'predecessors' '\\t' ' '
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT count(), sum(v), any(s) FROM t"
sql "INSERT INTO t VALUES (100, 'b', 1)"
sql "SELECT count() FROM t"
