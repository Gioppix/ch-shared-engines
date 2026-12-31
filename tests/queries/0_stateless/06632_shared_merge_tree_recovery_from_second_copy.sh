#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"' EXIT

# The object storage keeps the state before the newest one, and everything since then. If the newest state is damaged when Keeper has lost its data,
# an operator can take it away, and the recovery comes to the same table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# The objects of the recovery of the table `t` that $1 matches, $2: the format, $3: the structure
function objects()
{
    echo "s3('$directory/$1', 'clickhouse', 'clickhouse', '$2', '$3')"
}

function find_directory()
{
    directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
            AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/t' AND name LIKE 'table-%') FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
}

# The last object that $1 matches gets one more line break. Sets `name` and `content`.
function damage()
{
    read -r name content < <(sql "SELECT _file, base64Encode(x) FROM $(objects "$1" RawBLOB 'x String') ORDER BY _file DESC LIMIT 1")
    [[ -n $name ]] || echo "there is no object $1"
    write "replaceOne(base64Decode('$content'), '\n', '\n\n')"
}

function write()
{
    sql "INSERT INTO FUNCTION $(objects "$name" RawBLOB 'x String') SETTINGS s3_truncate_on_insert = 1 SELECT $1"
}

function repair()
{
    write "base64Decode('$content')"
}

function delete()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$directory/$name"
}

function restore()
{
    sql "SYSTEM RESTORE REPLICA t FORCE" | grep -oE "The checksum of the record does not fit|$name|\(CORRUPTED_DATA\)" | sed "s/$name/the object is named/" | sort -u
}

# Until the newest state is the one of the last entry
function wait_for_base()
{
    wait_for "SELECT max(toUInt64(substring(_file, 17, 20))) = (SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/t/log')
        FROM $(objects 'base-*' One 'x UInt8')"
}

sql "CREATE TABLE t (k UInt64, s String) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1"
find_directory
sql "INSERT INTO t SELECT number, 'a' FROM numbers(100)"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_write_base_always"
sql "ALTER TABLE t ADD COLUMN v UInt64 DEFAULT k"
wait_for_base
sql "INSERT INTO t VALUES (100, 'b', 1)"
sql "ALTER TABLE t ADD COLUMN w UInt64 DEFAULT 2"
wait_for_base
sql "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"
sql "INSERT INTO t VALUES (101, 'c', 1, 3)"
sql "ALTER TABLE t DROP COLUMN s"
sql "SELECT uniqExact(splitByChar('-', _file)[3]) >= 2 FROM $(objects 'base-*' One 'x UInt8')"
sql "SELECT count(), sum(v), sum(w) FROM t"

echo "-- the state is damaged while Keeper has the table"
delay="SELECT max(recovery_delay) FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 't'"
damage 'base-*'
# Whoever writes the next state reads this one.
sql "SYSTEM ENABLE FAILPOINT smt_recovery_write_base_always"
wait_for "SELECT ($delay) >= 1"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"
sql "SELECT state FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"
# Without it, the table can be recovered again, and the servers notice that.
delete
wait_for "SELECT ($delay) = 0"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"
repair

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/t' 1000"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"

echo "-- a segment of the newest state is damaged"
damage 'segment-*'
restore
repair
echo "-- the state is damaged"
damage 'base-*'
restore
sql "SELECT state FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"

echo "-- without it"
delete
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT count(), sum(v), sum(w) FROM t"
sql "SELECT groupArray(name) FROM system.columns WHERE database = currentDatabase() AND table = 't'"
sql "INSERT INTO t VALUES (102, 1, 1)"
sql "SELECT count() FROM t"

# The audit after the test expects the state of each segment.
repair
