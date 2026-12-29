#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A server can have another definition than the lost table: it has applied an ALTER that was lost together with Keeper, or somebody has
# attached the table with a wrong statement.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, index_granularity = 8192, index_granularity_bytes = 10485760"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_error()
{
    sql "$1" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}

# Keeper does not have the table any more.
function attach()
{
    local name=$1 replica=$2 columns=$3 keys=$4
    sql "ATTACH TABLE $name UUID '$(sql "SELECT generateUUIDv4()")' ($columns) ENGINE = SharedMergeTree('$path', '$replica') $keys
        SETTINGS $settings"
}

function show_columns()
{
    sql "SELECT groupArray((name, type)) FROM (SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '$1' ORDER BY position)"
}

sql "CREATE TABLE lost (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
sql "INSERT INTO lost VALUES (1, 1), (2, 2)"
# This `ALTER` returns when the object storage has the log up to it. Without that object, it is lost like one that has not returned yet. The
# next insert has its column already.
sql "ALTER TABLE lost ADD COLUMN late UInt8 DEFAULT 1"
sql "INSERT INTO lost VALUES (4, 4, 4)"
directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%') FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
    "$directory/delta-0000000001-00000000000000000000"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"

echo "-- other keys: the partition of an uncertain insert would be wrong"
for keys in "PARTITION BY k ORDER BY k" "PARTITION BY p ORDER BY (k, p)"; do
    attach other 1 "p UInt8, k UInt64" "$keys"
    sql "SYSTEM RESTORE REPLICA other FORCE" | grep -oE "Nothing was recovered yet|\(METADATA_MISMATCH\)" | sort -u
    sql "DROP TABLE other SYNC"
done

echo "-- the server has applied an ALTER that was lost"
attach first 1 "p UInt16, k UInt64, late UInt8 DEFAULT 1" "PARTITION BY p ORDER BY k"
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=warning
$CLICKHOUSE_CLIENT --send_logs_level warning -q "SYSTEM RESTORE REPLICA first FORCE" 2>&1 | grep -o -m1 "Then repeat this ALTER"
show_columns first
sql "SELECT partition_id, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 'first' ORDER BY ALL"

echo "-- a server that has not applied it, and another one that has"
attach second 2 "p UInt8, k UInt64" "PARTITION BY p ORDER BY k"
$CLICKHOUSE_CLIENT --send_logs_level warning -q "SYSTEM RESTORE REPLICA second" 2>&1 | grep -c "Then repeat this ALTER"
attach third 3 "p UInt8, k UInt64, late UInt8 DEFAULT 1" "PARTITION BY p ORDER BY k"
$CLICKHOUSE_CLIENT --send_logs_level warning -q "SYSTEM RESTORE REPLICA third" 2>&1 | grep -o -m1 "Then repeat this ALTER"
show_columns second
show_columns third

echo "-- whoever writes a CREATE wants what it says"
get_error "CREATE TABLE fourth (p UInt8, k UInt64, late UInt8 DEFAULT 1) ENGINE = SharedMergeTree('$path', '4') PARTITION BY p ORDER BY k
    SETTINGS $settings"

echo "-- the table was dropped, not lost, after this replica had lost its name"
dropped="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/gone"
for i in 1 2; do
    sql "CREATE TABLE dropped_$i (k UInt64) ENGINE = SharedMergeTree('$dropped', '$i') ORDER BY k SETTINGS $settings"
done
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$dropped/members' AND name = '2'")
value=$(sql "SELECT value FROM system.zookeeper WHERE path = '$dropped/closed_epochs' LIMIT 1")
[[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$dropped/members/2'; create '$dropped/closed_epochs/$epoch' '$value'; rmr '$dropped/epochs/$epoch'"
for _ in {1..600}; do
    [[ $(sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'dropped_2'") == 1 ]] && break
    sleep 0.1
done
sql "DROP TABLE dropped_1 SYNC"
sql "SYSTEM RESTORE REPLICA dropped_2" | grep -o -m1 "was dropped, so there is nothing to restore"
sql "DROP TABLE dropped_2 SYNC"

echo "-- the insert after the lost ALTER waits until somebody has repeated the ALTER"
name=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'first' AND partition_id = '4'")
sql "ALTER TABLE first ATTACH PART '$name'" | grep -o -m1 "because an ALTER was lost"
# Then the server reads all records again.
sql "DETACH TABLE first"
sql "ATTACH TABLE first"
sql "SYSTEM SYNC REPLICA first"
sql "ALTER TABLE first ATTACH PART '$name'" | grep -o -m1 "because an ALTER was lost"

sql "INSERT INTO second VALUES (3, 3)"
sql "ALTER TABLE third ADD COLUMN late UInt8 DEFAULT 1"
sql "SYSTEM SYNC REPLICA first"
sql "ALTER TABLE first ATTACH PART '$name' SETTINGS allow_attach_unconfirmed_parts = 1"
sql "SELECT * FROM first ORDER BY k"
