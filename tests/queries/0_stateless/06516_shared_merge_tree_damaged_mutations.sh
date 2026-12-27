#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The record `mutations` of a table says which `ALTER` was the last one that rewrites parts. If it cannot be read, nothing may be
# altered or mutated, because parts with an old structure could be taken for new ones. The table works again after a repair.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function error_of()
{
    sql "$1" | grep -oE -m1 '\((CORRUPTED_DATA|UNKNOWN_FORMAT_VERSION|LOGICAL_ERROR)\)' || echo "no error"
}

function set_record()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "set '$path/mutations' '$1'"
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function entries()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log'"
}

sql "CREATE TABLE t (k UInt64, v UInt64, gone UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
sql "INSERT INTO t VALUES (1, 1, 1)"
sql "ALTER TABLE t DROP COLUMN gone SETTINGS mutations_sync = 1"
good=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path' AND name = 'mutations' FORMAT TSVRaw")
echo "$good"
before=$(entries)

for damage in "${good/altered: 1/altered: 0}" "${good/altered: 1/altered: -1}" "${good/next: 1/next: x}" "${good/version: 1/version: 2}" ""; do
    echo "-- $(echo "$damage" | tr '\n' ' ')"
    set_record "$damage
"
    error_of "ALTER TABLE t UPDATE v = 2 WHERE 1"
    error_of "ALTER TABLE t ADD COLUMN c UInt64"
    error_of "ALTER TABLE t MODIFY COLUMN v String"
    sql "SELECT * FROM t"
done
[[ $(entries) == "$before" ]] && echo "no entry was added"

echo "-- a replica that joins cannot read it either, and goes on by itself after the repair"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "INSERT INTO t VALUES (2, 2)" | grep -o -m1 'TABLE_IS_READ_ONLY'
set_record "$good
"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "INSERT INTO t VALUES (3, 3)"
sql "ALTER TABLE t UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 1"
sql "SELECT * FROM t ORDER BY k"
# The last ALTER that rewrites parts is still known.
sql "SELECT extract(value, 'altered: \\d+') FROM system.zookeeper WHERE path = '$path' AND name = 'mutations'"
