#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost an ALTER that has changed the sorting key. The servers still have the new definition, and the recovery goes back to the old one.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function show_keys()
{
    sql "SELECT name, primary_key, sorting_key, position(create_table_query, 'PRIMARY KEY') > 0
        FROM system.tables WHERE database = currentDatabase() AND name LIKE '$1%' ORDER BY name"
}

function attach_again()
{
    for replica in 1 2; do
        sql "DETACH TABLE $1$replica"
        sql "ATTACH TABLE $1$replica"
    done
}

function check()
{
    local name=$1 keys=$2 alter=$3 rows=$4
    echo "-- $name"
    for replica in 1 2; do
        sql "CREATE TABLE $name$replica (a UInt64, b UInt64) ENGINE = SharedMergeTree('$path/$name', '$replica') $keys
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"
    done
    sql "ALTER TABLE ${name}1 $alter"
    sql "SYSTEM SYNC REPLICA ${name}2"
    show_keys "$name"
    sql "INSERT INTO ${name}1 SELECT $rows FROM numbers(10)"
    # The `ALTER` has returned when the object storage had the log up to it. Without the newest object, it is lost like one that has not returned
    # yet. The join of the second replica is in an older one.
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$name' AND name LIKE 'table-%'")
    directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
    delta=$(sql "SELECT max(_file) FROM s3('$directory/delta-*', 'clickhouse', 'clickhouse', 'One')")
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$directory/$delta"

    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/$name' 1000"
    attach_again "$name"
    sql "SYSTEM RESTORE REPLICA ${name}1 FORCE"
    sql "SYSTEM RESTORE REPLICA ${name}2"
    show_keys "$name"
    # The definition on the disk is the old one, too.
    attach_again "$name"
    show_keys "$name"
    sql "SELECT table, is_readonly FROM system.replicas WHERE database = currentDatabase() AND table LIKE '$name%' ORDER BY table"

    sql "ALTER TABLE ${name}1 $alter"
    sql "SYSTEM SYNC REPLICA ${name}2"
    show_keys "$name"
    # The part has the order of the new key.
    part=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '${name}1'")
    sql "ALTER TABLE ${name}1 ATTACH PART '$part' SETTINGS allow_attach_unconfirmed_parts = 1"
    sql "SELECT count(), sum(b) FROM ${name}1 WHERE a = 1"
}

# Before it, the table has no primary key of its own.
check longer "ORDER BY a" "ADD COLUMN z UInt64, MODIFY ORDER BY (a, z)" "1, number, 10 - number"
# The column that comes back into the key is not new.
check shorter "PRIMARY KEY a ORDER BY (a, b)" "MODIFY ORDER BY a" "1, 10 - number"
