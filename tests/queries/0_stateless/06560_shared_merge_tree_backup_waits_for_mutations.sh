#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A backup does not contain mutations. So a BACKUP waits for the accepted ones that change rows, or fails.
# The backups are restored into `MergeTree` tables, because they have nothing of our formats.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
log="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
database="${CLICKHOUSE_DATABASE}_replicated"

function clean_up()
{
    for failpoint in smt_backup_pause_before_parts smt_backup_may_hold_no_entry backup_pause_before_writing_file; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $failpoint"
    done
}
trap clean_up EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 0 --alter_sync 0 -q "$1" 2>&1 < /dev/null
}

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function restore()
{
    sql "CREATE TABLE restored_$1 $(definition "$2" MergeTree)"
    sql "RESTORE TABLE $1 AS restored_$1 FROM $(backup "$1") SETTINGS allow_different_table_def = 1" | result
    sql "SELECT k, v, toTypeName(v) FROM restored_$1 ORDER BY k"
}

# The status, or the reason of the refusal without the names of mutations and parts.
function result()
{
    grep -oE "BACKUP_CREATED|RESTORED|has not reached the part|whose mutation was killed. OPTIMIZE TABLE|holds back [0-9]+ entries|\((CANNOT_BACKUP_TABLE|INCONSISTENT_METADATA_FOR_BACKUP)\)" | uniq | paste -sd ' '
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

function definition()
{
    echo "(k UInt64, v $1 DEFAULT 7, m UInt32 MATERIALIZED k + 1, t DateTime DEFAULT now(), INDEX i v TYPE minmax)
        ENGINE = $2 PARTITION BY k % 2 ORDER BY k TTL t + INTERVAL 10 YEAR"
}

# Nothing is mutated or merged until the setting is changed.
function create()
{
    sql "CREATE TABLE $1 $(definition UInt32 "SharedMergeTree('$path/$1', '1')")
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_backup_mutations_timeout = $2"
    sql "INSERT INTO $1 (k, v) VALUES (1, 10), (2, 20)"
}

echo "-- what a backup may miss"
i=0
while read -r command; do
    i=$((i + 1))
    create "a$i" 0
    sql "ALTER TABLE a$i $command"
    echo "$command: $(sql "BACKUP TABLE a$i TO $(backup "a$i")" | result)"
done <<END
DELETE WHERE k = 1
UPDATE v = 11 WHERE k = 1
CLEAR COLUMN v IN PARTITION 1
MATERIALIZE COLUMN m
MODIFY COLUMN v UInt64
RENAME COLUMN v TO w
MATERIALIZE INDEX i
MATERIALIZE TTL
MATERIALIZE INDEX i, DELETE WHERE k = 1
END

echo "-- the mutation concerns only the other partition"
sql "BACKUP TABLE a3 PARTITION 0 TO $(backup partition)" | result

echo "-- a lightweight DELETE, and the BACKUP waits"
create w 600
sql "DELETE FROM w WHERE k = 1 SETTINGS lightweight_deletes_sync = 0"
sql "BACKUP TABLE w TO $(backup w)" > "$log" &
wait_for "SELECT count() FROM system.processes WHERE current_database = currentDatabase() AND query LIKE 'BACKUP TABLE w %' AND elapsed > 2"
sql "ALTER TABLE w MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
wait
result < "$log"
restore w UInt32

echo "-- after a KILL there is nothing to wait for"
create killed 600
sql "ALTER TABLE killed MODIFY COLUMN v UInt64"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'killed' FORMAT Null"
sql "BACKUP TABLE killed TO $(backup killed)" | result
sql "ALTER TABLE killed MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
sql "OPTIMIZE TABLE killed FINAL"
sql "BACKUP TABLE killed TO $(backup killed)" | result
restore killed UInt64

echo "-- an ALTER between the definition and the parts"
create altered 0
sql "SYSTEM ENABLE FAILPOINT smt_backup_pause_before_parts"
sql "BACKUP TABLE altered TO $(backup altered)" > "$log" &
sql "SYSTEM WAIT FAILPOINT smt_backup_pause_before_parts PAUSE"
sql "ALTER TABLE altered ADD COLUMN n UInt8"
sql "SYSTEM NOTIFY FAILPOINT smt_backup_pause_before_parts"
wait
result < "$log"
sql "BACKUP TABLE altered TO $(backup altered)" | result

echo "-- too many log entries stay because of the backup"
create many 0
# One thread writes the archive, so all parts wait for the first file, which is the definition of the table.
sql "SYSTEM ENABLE FAILPOINT backup_pause_before_writing_file"
sql "SYSTEM ENABLE FAILPOINT smt_backup_may_hold_no_entry"
sql "BACKUP TABLE many TO $(backup many.zip)" > "$log" &
sql "SYSTEM WAIT FAILPOINT backup_pause_before_writing_file PAUSE"
sql "ALTER TABLE many DROP PARTITION 1"
wait_for "SELECT entries_in_use = 1 FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'many'"
sql "SYSTEM NOTIFY FAILPOINT backup_pause_before_writing_file"
wait
result < "$log"
sql "SYSTEM DISABLE FAILPOINT smt_backup_may_hold_no_entry"

echo "-- the definition is compared as text, so it must not depend on who has written it"
sql "CREATE DATABASE $database ENGINE = Replicated('$path/database', 's1', 'r1')"
for name in full "$database.full"; do
    # In a `Replicated` database, the default path has the UUID.
    [[ $name == full ]] && arguments="'$path/full', '1', d" || arguments="d"
    sql "CREATE TABLE $name (\`a b\` UInt64 CODEC(Delta, LZ4) COMMENT 'it''s', s LowCardinality(String) DEFAULT concat('x', toString(\`a b\`)),
            d DateTime('UTC'), o String TTL d + INTERVAL 1 YEAR, n Nested(x UInt8, y String), e String EPHEMERAL, l UInt64 ALIAS \`a b\` * 2,
            st UInt32 STATISTICS(tdigest), INDEX i (\`a b\`, s) TYPE set(100) GRANULARITY 2, PROJECTION p (SELECT s, sum(\`a b\`) GROUP BY s),
            CONSTRAINT c CHECK \`a b\` < 1000)
        ENGINE = SharedReplacingMergeTree($arguments) PARTITION BY toYYYYMM(d) PRIMARY KEY (\`a b\`) ORDER BY (\`a b\`, -st) SAMPLE BY \`a b\`
        TTL d + INTERVAL 5 YEAR DELETE WHERE st = 1 SETTINGS storage_policy = 's3_cache', shared_merge_tree_backup_mutations_timeout = 0,
            deduplicate_merge_projection_mode = 'rebuild', allow_suspicious_low_cardinality_types = 1 COMMENT 'full'" | grep -v "^s1"
    sql "BACKUP TABLE $name TO $(backup "$name")" | result
    [[ $name == full ]] && sql "ALTER TABLE $name ADD COLUMN z Array(String) DEFAULT ['1'] AFTER s, ADD INDEX j z TYPE bloom_filter"
    sql "ALTER TABLE $name MODIFY COLUMN s COMMENT 'new'" | grep -v "^s1"
    sql "BACKUP TABLE $name TO $(backup "$name.2")" | result
done
sql "DROP DATABASE $database SYNC"

echo "-- a default names the database, which has another name in the backup"
sql "CREATE DATABASE $database"
sql "CREATE DICTIONARY $database.d (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"
sql "CREATE TABLE $database.t (k UInt64, v String DEFAULT dictGet('$database.d', 'v', k)) ENGINE = SharedMergeTree('$path/named', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache'"
sql "BACKUP DATABASE $database AS ${database}_new TO $(backup database)" | result
sql "DROP DATABASE $database SYNC"
rm "$log"
# Tables with rows stay, so that the audit finds the record of each object.
