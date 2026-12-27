#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A changed setting of a `SharedMergeTree` counts at once for what runs in the background. The next round of the cleaner would come only
# after `cleanup_delay_period`.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function tokens()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/deduplication_hashes'"
}

sql "CREATE TABLE r (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', replicated_deduplication_window = 3, replicated_deduplication_window_seconds = 1000000,
        cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
for i in {1..5}; do sql "INSERT INTO r VALUES ($i)"; done
tokens

sql "ALTER TABLE r MODIFY COMMENT 'it does not concern the cleaner', MODIFY SETTING replicated_deduplication_window = 2"
for _ in {1..600}; do
    [[ $(tokens) == 2 ]] && break
    sleep 0.1
done
tokens
sql "SELECT count() FROM r"

# The table stays, so that the audit sees what the cleaning has left.
