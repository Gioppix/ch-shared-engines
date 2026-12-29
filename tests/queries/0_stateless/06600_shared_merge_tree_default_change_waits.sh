#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest, no-parallel
# long: many statements wait for mutations
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part that is older than a column has no values for it, and a mutation calculates them when it runs. So an ALTER that changes the default of a
# column, or its type, waits for all mutations. Otherwise a DELETE that was confirmed would keep its rows.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 0 --alter_sync 1 -q "$1" 2>&1 < /dev/null
}

function get_error()
{
    sql "$1" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_alter_pause_before_commit"
    sql "SYSTEM DISABLE FAILPOINT smt_alter_passes_over_mutations"
}
trap disable_failpoints EXIT

# With a part that does not have the new columns, and mutations that wait.
function create()
{
    sql "CREATE TABLE $1 (k UInt64, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache'"
    sql "INSERT INTO $1 VALUES (1, 0), (2, 0)"
    sql "ALTER TABLE $1 $2"
    sql "SYSTEM STOP MERGES $1"
}

function wait_for_mutations()
{
    for _ in {1..600}; do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done") == 0 ]] && return
        sleep 0.1
    done
    echo "$1 has unfinished mutations"
}

for kind in DEFAULT MATERIALIZED ALIAS; do
    echo "-- $kind"
    table="t_${kind,,}"
    create "$table" "ADD COLUMN a UInt64 DEFAULT 5, ADD COLUMN c UInt64 $kind a + 1, ADD COLUMN n UInt64"
    sql "ALTER TABLE $table DELETE WHERE c = 6 AND k = 1"
    sql "ALTER TABLE $table UPDATE x = c + 1 WHERE 1"
    for change in "MODIFY COLUMN c UInt64 $kind 7" "MODIFY COLUMN c REMOVE $kind" "MODIFY COLUMN a UInt64 DEFAULT 7" "MODIFY COLUMN n UInt64 DEFAULT 7"; do
        get_error "ALTER TABLE $table $change SETTINGS lock_acquire_timeout = 1"
    done
    # These do not wait.
    sql "ALTER TABLE $table ADD COLUMN later UInt64 DEFAULT 1"
    sql "ALTER TABLE $table COMMENT COLUMN c 'a comment'"
    sql "ALTER TABLE $table MODIFY COLUMN a CODEC(ZSTD)"
    sql "ALTER TABLE $table MODIFY COLUMN a MODIFY SETTING max_compress_block_size = 65536"
    sql "SYSTEM START MERGES $table"
    sql "ALTER TABLE $table MODIFY COLUMN a UInt64 DEFAULT 7"
    sql "SELECT k, x FROM $table"
done

echo "-- a type that changes without a mutation"
create types "ADD COLUMN e Enum8('a' = 1, 'b' = 2), ADD COLUMN t DateTime('UTC'), ADD COLUMN n Nullable(DateTime('UTC'))"
sql "ALTER TABLE types DELETE WHERE e = 'a' AND k = 1"
sql "ALTER TABLE types UPDATE x = toHour(t) + 1 WHERE 1"
for change in "e Enum8('z' = 0, 'a' = 1, 'b' = 2)" "t DateTime('Asia/Tokyo')" "t UInt32" \
    "n Nullable(DateTime('Asia/Tokyo'))"; do
    get_error "ALTER TABLE types MODIFY COLUMN $change SETTINGS lock_acquire_timeout = 1"
done
sql "SYSTEM START MERGES types"
sql "ALTER TABLE types MODIFY COLUMN e Enum8('z' = 0, 'a' = 1, 'b' = 2), MODIFY COLUMN t DateTime('Asia/Tokyo')"
sql "SELECT k, x FROM types"

echo "-- MATERIALIZE COLUMN, then REMOVE DEFAULT"
create written "ADD COLUMN c UInt64 DEFAULT 5"
sql "ALTER TABLE written MATERIALIZE COLUMN c"
get_error "ALTER TABLE written MODIFY COLUMN c REMOVE DEFAULT SETTINGS lock_acquire_timeout = 1"
sql "SYSTEM START MERGES written"
sql "ALTER TABLE written MODIFY COLUMN c REMOVE DEFAULT"
sql "SELECT k, c FROM written ORDER BY k"

echo "-- a mutation that comes while the ALTER is about to commit"
create late "ADD COLUMN c UInt64 DEFAULT 5"
sql "SYSTEM ENABLE FAILPOINT smt_alter_pause_before_commit"
sql "ALTER TABLE late MODIFY COLUMN c UInt64 DEFAULT 7" &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_alter_pause_before_commit PAUSE"
sql "ALTER TABLE late UPDATE x = c + 1 WHERE 1"
sql "SYSTEM DISABLE FAILPOINT smt_alter_pause_before_commit"
sql "SYSTEM START MERGES late"
wait
sql "SELECT k, x, c FROM late ORDER BY k"

echo "-- the way back for a table that hangs since an older version"
create hangs "ADD COLUMN c UInt64 DEFAULT 5"
sql "ALTER TABLE hangs MATERIALIZE COLUMN c"
sql "SYSTEM ENABLE FAILPOINT smt_alter_passes_over_mutations"
sql "ALTER TABLE hangs MODIFY COLUMN c REMOVE DEFAULT"
sql "SYSTEM DISABLE FAILPOINT smt_alter_passes_over_mutations"
sql "SYSTEM START MERGES hangs"
for _ in {1..600}; do
    [[ $(sql "SELECT latest_fail_error_code_name FROM system.mutations WHERE database = currentDatabase() AND table = 'hangs'") == BAD_ARGUMENTS ]] && break
    sleep 0.1
done
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'hangs' SYNC FORMAT Null"
sql "ALTER TABLE hangs MODIFY COLUMN c UInt64 DEFAULT 5"
sql "ALTER TABLE hangs MATERIALIZE COLUMN c"
sql "ALTER TABLE hangs MODIFY COLUMN c REMOVE DEFAULT"
wait_for_mutations hangs
sql "SELECT k, c FROM hangs ORDER BY k"
