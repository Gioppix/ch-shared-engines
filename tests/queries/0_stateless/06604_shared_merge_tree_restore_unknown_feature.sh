#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A server that does not know a feature of a lost table has to leave everything as it is, so that a newer one can still recover the table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root="/clickhouse/shared_merge_tree"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/t' AND name LIKE 'table-%'"
}

# $1: the objects below `recovery/`, $2: the format, $3: the structure
function objects()
{
    echo "s3('$url$1', 'clickhouse', 'clickhouse', '$2', '$3')"
}

function get_features()
{
    sql "SELECT arrayStringConcat(extractAll(x, 'feature: ([^\n]*)'), ', ') FROM $(objects "$1" RawBLOB 'x String')"
}

function list()
{
    sql "SELECT _file, _size FROM $(objects "$incarnation/*" One 'x UInt8') ORDER BY _file"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path/t', 'r') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"
sql "INSERT INTO t VALUES (1), (2)"
# When it returns, the object storage has the log up to it.
sql "ALTER TABLE t ADD COLUMN v UInt64 DEFAULT k * 10"
incarnation=$(get_incarnation)
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
first=$(sql "SELECT _file FROM $(objects "$incarnation/first-*" One 'x UInt8')")
get_features "$incarnation/$first"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/t' 1000"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"

# $1 is replaced by $2. The checksum of everything before it is directly before the last line.
function change_state()
{
    sql "INSERT INTO FUNCTION $(objects "$incarnation/$first" RawBLOB 'x String') SETTINGS s3_truncate_on_insert = 1
        SELECT concat(content, 'checksum: ', lower(hex(reverse(sipHash128(content)))), '\nend\n')
        FROM (SELECT replaceOne(replaceRegexpOne(x, 'checksum: [0-9a-f]{32}\nend\n$', ''), '$1', '$2') AS content FROM $(objects "$incarnation/$first" RawBLOB 'x String'))"
}

echo "-- a feature that this version does not know"
change_state "feature: recovery\n" "feature: recovery\nfeature: future\n"
get_features "$incarnation/$first"
before=$(list)
sql "SYSTEM RESTORE REPLICA t FORCE" | grep -oE "Unknown required SharedMergeTree feature '[a-z ]*'" | uniq
sql "SELECT extract(last_error, 'Unknown required SharedMergeTree feature .[a-z ]*.') FROM system.shared_merge_tree_recoverable WHERE incarnation = '$incarnation'"
[[ $(list) == "$before" ]] && echo "the objects are the same"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path'"

echo "-- without it"
change_state "feature: future\n" ""
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT * FROM t ORDER BY k"
[[ $(get_incarnation) != "$incarnation" ]] && echo "recovered"
sql "SELECT extractAll(value, 'feature: ([^\\n]*)') FROM system.zookeeper WHERE path = '$path/t' AND name = 'format'"
get_features "$(get_incarnation)/first-*"
sql "INSERT INTO t (k) VALUES (3)"
sql "SELECT count(), sum(v) FROM t"
