#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"' EXIT

# If Keeper and all servers are lost, the settings of a table and its name are only in the state in the object storage. It hides
# the credentials in the statement.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

# The state in the directory $1 that counts: the newest base or, without one, the first state. The one before it stays, too.
function get_newest_state()
{
    sql "SELECT _file FROM s3('$1/{first,base}-*', 'clickhouse', 'clickhouse', 'One') ORDER BY toInt64(splitByChar('-', _file)[3]) DESC, _file LIMIT 1"
}

# The directory of a table with these objects, for the table function `s3`.
function get_directory()
{
    sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'), '/recovery/', name)
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
            AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$1' AND name LIKE 'table-%') FORMAT TSV" \
        | sed -E 's|([^:])/+|\1/|g'
}

function show_definitions()
{
    sql "SELECT extract(_file, '^[a-z]+'), extract(line, 'CREATE TABLE [^ ]*[.]([a-z]+) '), extract(line, 'recovery_period_seconds = ([0-9]+)'),
            countSubstrings(line, '[HIDDEN]') > 0, countSubstrings(line, 'the_secret'), countSubstrings(line, 'SELECT'), line LIKE '%a comment%',
            countSubstrings(line, 'old_parts_lifetime = 77')
        FROM s3('$1/$(get_newest_state "$1")', 'clickhouse', 'clickhouse', 'LineAsString') WHERE line LIKE 'definition: %'"
}

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
sql "CREATE TABLE ordinary (k UInt64) ENGINE = SharedMergeTree('$path/ordinary', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1 COMMENT 'a comment'"
directory=$(get_directory "$path/ordinary")
echo "-- the first state"
show_definitions "$directory"

echo "-- a new state"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_write_base_always"
# After a restart, the server knows only an `ATTACH` statement.
sql "DETACH TABLE ordinary; ATTACH TABLE ordinary"
sql "RENAME TABLE ordinary TO renamed"
sql "ALTER TABLE renamed MODIFY SETTING old_parts_lifetime = 77"
sql "ALTER TABLE renamed ADD COLUMN v UInt64"
for _ in {1..300}; do
    # The last statement has returned, so its delta is there.
    [[ $(sql "SELECT maxIf(position, kind = 'base') > maxIf(position, kind = 'delta')
        FROM (SELECT splitByChar('-', _file)[1] AS kind, toInt64(splitByChar('-', _file)[3]) AS position
            FROM s3('$directory/{delta,base}-*', 'clickhouse', 'clickhouse', 'One'))") == 1 ]] && break
    sleep 0.1
done
sql "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"
show_definitions "$directory"
sql "SELECT countIf(line LIKE 'columns: %v% UInt64%') > 0 FROM s3('$directory/$(get_newest_state "$directory")', 'clickhouse', 'clickhouse', 'LineAsString')"

echo "-- a statement with a secret"
# The disk is another one than the one of the server, but it has the same objects.
endpoint=${directory%/recovery/*}/
sql "CREATE TABLE inline (k UInt64) ENGINE = SharedMergeTree('$path/inline', '1') ORDER BY k
    SETTINGS disk = disk(type = s3, endpoint = '$endpoint', access_key_id = 'clickhouse', secret_access_key = 'clickhouse',
        header = 'x-amz-meta-test: the_secret'), shared_merge_tree_recovery_period_seconds = 1000 COMMENT 'a comment'"
show_definitions "$(get_directory "$path/inline")"

echo "-- a statement that also fills the table"
sql "CREATE TABLE filled ENGINE = SharedMergeTree('$path/filled', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000 COMMENT 'a comment' AS SELECT 1 AS k"
# The table had a temporary name.
show_definitions "$(get_directory "$path/filled")"
