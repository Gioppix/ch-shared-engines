#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"' EXIT

# While Keeper has a table, nothing needs the objects of its recovery. If one of them is damaged, the table has to go on, so that everything can be
# copied. Only an object that can have entries which Keeper has lost stops it.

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

# The objects in `directory` that $1 matches, $2: the format, $3: the structure
function objects()
{
    echo "s3('$directory/$1', 'clickhouse', 'clickhouse', '$2', '$3')"
}

# The objects of the recovery of the table $1
function find_directory()
{
    directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
            AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%') FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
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

delay="SELECT max(recovery_delay) FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 't'"

function show()
{
    sql "SELECT is_readonly, (SELECT count() FROM t) FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$2', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

create t t
find_directory t
sql "INSERT INTO t SELECT number FROM numbers(10)"
# When it returns, the object storage has the log up to it, and Keeper knows that.
sql "ALTER TABLE t ADD COLUMN a UInt64"

echo "-- the newest delta is damaged, and the session is new"
damage 'delta-*'
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/t/members' AND name = 't'")
session=$(sql "SELECT ephemeralOwner FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'active'")
sql "SYSTEM RECONNECT ZOOKEEPER"
# The replica gets this node only after the comparison with the object storage.
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'active' AND ephemeralOwner != $session"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "INSERT INTO t (k) VALUES (10)"
show
wait_for "SELECT ($delay) >= 3"
wait_for "SYSTEM RELOAD ASYNCHRONOUS METRICS; SELECT value >= 3 FROM system.asynchronous_metrics WHERE metric = 'SharedMergeTreeMaxRecoveryDelay'"

echo "-- the table was attached again"
# The insert has written another delta. Now the damaged one is the newest again.
repair
sql "ALTER TABLE t ADD COLUMN b UInt64"
damage 'delta-*'
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "INSERT INTO t (k) VALUES (11)"
show
# This one waits until the object storage has it.
sql "ALTER TABLE t ADD COLUMN c UInt64"
sql "SELECT state FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"

echo "-- another replica, and a copy"
sql "CREATE TABLE t_2 (k UInt64, a UInt64, b UInt64, c UInt64) ENGINE = SharedMergeTree('$path/t', 't_2') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SELECT count() FROM t_2"
sql "CREATE TABLE copy (k UInt64, a UInt64, b UInt64, c UInt64) ENGINE = SharedMergeTree('$path/copy', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "ALTER TABLE copy ATTACH PARTITION ALL FROM t"
sql "SELECT count(), sum(k) FROM copy"

echo "-- it is repaired"
repair
wait_for "SELECT ($delay) = 0"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"

echo "-- two are damaged, and the log names only the last one"
sql "ALTER TABLE t ADD COLUMN e UInt64"
damage 'delta-*'
newest=$name newest_content=$content
before=$(sql "SELECT _file FROM $(objects 'delta-*' One 'x UInt8') ORDER BY _file DESC LIMIT 1 OFFSET 1")
damage "$before"
before_content=$content
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
wait_for "SELECT ($delay) >= 1"
name=$newest content=$newest_content
repair
# The server looks again every ten periods, so it has seen by then that this one is repaired.
wait_for "SELECT ($delay) >= 25"
sql "SELECT state FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"
name=$before content=$before_content
repair
wait_for "SELECT ($delay) = 0"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"

echo "-- a delta that Keeper does not know yet is damaged"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
before=$(sql "SELECT count() FROM $(objects 'delta-*' One 'x UInt8')")
sql "INSERT INTO t (k) VALUES (12)"
wait_for "SELECT count() > $before FROM $(objects 'delta-*' One 'x UInt8')"
sql "DETACH TABLE t_2"
sql "DETACH TABLE t"
damage 'delta-*'
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
sql "ATTACH TABLE t"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%$name is damaged. According to Keeper%' FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "INSERT INTO t (k) VALUES (13)" | grep -o -m1 "(TABLE_IS_READ_ONLY)"
# Keeper was not restored, so the servers can write it again.
delete
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "INSERT INTO t (k) VALUES (13)"
show
sql "ALTER TABLE t ADD COLUMN d UInt64"
sql "SELECT state, rows FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'"

sql "ATTACH TABLE t_2"
sql "SYSTEM SYNC REPLICA t_2"
sql "SELECT count() FROM t_2"

# This one has no rows. The tables with rows stay, so that the audit finds the record of each object.
echo "-- a table is dropped although its newest delta is damaged"
create without_rows without_rows
find_directory without_rows
sql "ALTER TABLE without_rows ADD COLUMN a UInt64"
damage 'delta-*'
sql "DETACH TABLE without_rows"
sql "ATTACH TABLE without_rows"
sql "SELECT state FROM system.shared_merge_tree_recoverable WHERE path = '$path/without_rows'"
sql "DROP TABLE without_rows SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'without_rows'"
sql "SELECT count() FROM $(objects 'end' One 'x UInt8')"
# The audit after the test reads it.
repair
