#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A void range says that the rows of these blocks were dropped, so that their tokens suppress no insert. It goes as soon as no token
# has a block in it.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_deduplicate 1 --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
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

# A replica has cleaned since the last commit.
function wait_for_round()
{
    wait_for "SELECT (SELECT max(mzxid) FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning')
        > (SELECT max(czxid) FROM system.zookeeper WHERE path = '$path/log')"
}

ranges="SELECT arrayStringConcat(extractAll(value, 'void: ([0-9]+\\t[0-9]+)'), ', ') FROM system.zookeeper
    WHERE path = '$path/block_numbers' AND name = 'all' FORMAT TSVRaw"

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', replicated_deduplication_window = 2, replicated_deduplication_window_seconds = 1000000,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

echo "-- the range of a part whose token is still there stays"
for k in 1 2 3; do sql "INSERT INTO r1 VALUES ($k)"; done
sql "SYSTEM SYNC REPLICA r2; ALTER TABLE r2 DROP PART 'all_2_2_0'"
wait_for_round
sql "$ranges"

echo "-- so the row can be inserted again, but not twice. The token has a new block then, and the range goes"
sql "INSERT INTO r1 VALUES (3)"
sql "INSERT INTO r2 VALUES (3)"
wait_for "SELECT value NOT LIKE '%void%' FROM system.zookeeper WHERE path = '$path/block_numbers' AND name = 'all'"
sql "INSERT INTO r1 VALUES (3)"
sql "SYSTEM SYNC REPLICA r1; SELECT k, count() FROM r1 GROUP BY k ORDER BY k"

echo "-- the token of the first part is gone already, so its range goes at once"
wait_for "SELECT count() = 2 FROM system.zookeeper WHERE path = '$path/deduplication_hashes'"
sql "ALTER TABLE r1 DROP PART 'all_0_0_0'"
wait_for "SELECT value NOT LIKE '%void%' FROM system.zookeeper WHERE path = '$path/block_numbers' AND name = 'all'"
sql "INSERT INTO r2 VALUES (1)"
sql "SYSTEM SYNC REPLICA r1; SELECT k, count() FROM r1 GROUP BY k ORDER BY k"

echo "-- the last round had no error"
wait_for_round
sql "SELECT extract(value, 'replica: ([0-9]+)') IN ('1', '2'), toUnixTimestamp(now()) - toInt64(extract(value, 'finished: ([0-9]+)')) BETWEEN 0 AND 100,
    value LIKE '%error%' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
