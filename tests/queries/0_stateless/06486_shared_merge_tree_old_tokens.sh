#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each insert creates a deduplication token in Keeper, and a replica removes the old ones in the background.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

# Inserts each value on its own.
function insert()
{
    local replica=$1 statements="" value
    shift
    for value in "$@"; do
        statements+="INSERT INTO r$replica VALUES ($value);"
    done
    sql "$statements"
}

function tokens()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/deduplication_hashes'"
}

# Also waits until the replica has given up its lease.
function wait_for_tokens()
{
    local state="" end=$((SECONDS + 120))
    while [[ $state != "$1"$'\t0' ]]; do
        if ((SECONDS > end)); then
            echo "Timeout. Tokens and leases: $state"
            return
        fi
        sleep 0.1
        state=$(sql "SELECT (SELECT count() FROM system.zookeeper WHERE path = '$path/deduplication_hashes'), countIf(name = 'cleaner')
            FROM system.zookeeper WHERE path = '$path'")
    done
    echo "$1"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', replicated_deduplication_window = 2, replicated_deduplication_window_seconds = 1000000,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0;
        SYSTEM STOP CLEANUP r$i"
done

echo "-- nobody cleans"
insert 1 1 2 3 4 5
tokens

echo "-- the other replica knows the tokens from the log, and a round begins at once"
sql "SYSTEM SYNC REPLICA r2; SYSTEM START CLEANUP r2"
wait_for_tokens 2

echo "-- the last ones still prevent duplicates, the others do not"
insert 1 5 4 1
sql "SELECT k, count() FROM r1 GROUP BY k ORDER BY k"

echo "-- the new token is reason enough for another round"
wait_for_tokens 2
insert 1 1 4
sql "SELECT k, count() FROM r1 GROUP BY k ORDER BY k"

echo "-- a replica that has joined after the inserts reads the tokens from Keeper"
sql "SYSTEM STOP CLEANUP r2"
insert 2 6 7 8
sql "DETACH TABLE r1; ATTACH TABLE r1; SYSTEM START CLEANUP r1"
wait_for_tokens 2
insert 2 8 7
sql "SELECT count() FROM r2"

# The tables stay, so that the audit sees what the cleaning has left. Without a new token there is no further round.
