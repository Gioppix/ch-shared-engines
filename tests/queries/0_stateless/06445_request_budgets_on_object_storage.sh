#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-shared-merge-tree, no-replicated-database
# no-fasttest: needs S3.
# no-shared-merge-tree: the runner would replace the engine here, but each engine has budgets of its own.
# no-replicated-database: DETACH TABLE and explicit replica names are not allowed there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each request to object storage takes tens of milliseconds and costs money, and all replicas of a table share one
# Keeper. So the number of requests decides how fast a replicated table on object storage is, but an additional request
# goes unnoticed on a local S3 server. This test compares the numbers with a budget for each engine. If a change exceeds
# a budget on purpose, change the budget in the same commit. A change that saves requests should lower the budget.

INSERTS=5
PARTS=$((INSERTS + 2))

# Usage: check <table> <engine, with REPLICA for the name of the replica>
# Reads lines "<step> <writes> <reads> <HEAD and LIST> <Keeper>" with the largest allowed number of requests of all
# queries of the step together, or "-" for a number that is not checked. HEAD and LIST also count as reads. A budget
# above 0 also requires at least one request. Otherwise a counter that misses the requests, for example of another
# thread, would look like a success.
function check()
{
    local table=$1
    local engine=$2

    # The settings that decide which files a part has and when they are read are fixed, because the test runner changes
    # them at random. Without a filesystem cache every read is a request, so the numbers do not depend on other tests.
    # The limits on the size of merges prevent background merges also after ATTACH, unlike SYSTEM STOP MERGES.
    local replica
    for replica in 1 2
    do
        $CLICKHOUSE_CLIENT --query "
            CREATE TABLE ${table}_${replica} (k UInt64, d Date, n UInt32, s String, l LowCardinality(String), a Array(UInt16))
            ENGINE = ${engine/REPLICA/$replica} ORDER BY k
            SETTINGS storage_policy = 's3_no_cache', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
                index_granularity = 8192, index_granularity_bytes = '10Mi', primary_key_lazy_load = 1,
                use_primary_key_cache = 0, prewarm_primary_key_cache = 0, prewarm_mark_cache = 0,
                max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1"
    done

    # The first inserts into a partition also create and look up its node in Keeper. They are not counted.
    local part
    for part in $(seq $PARTS)
    do
        $CLICKHOUSE_CLIENT --log_comment "${table} $([ "$part" -le $((PARTS - INSERTS)) ] && echo warmup || echo insert)" \
            --async_insert 0 --insert_keeper_fault_injection_probability 0 --materialize_statistics_on_insert 0 --query "
            INSERT INTO ${table}_1
            SELECT intHash64(number), '2026-01-01', number, toString(number), toString(number % 10), range(number % 4)
            FROM numbers($part * 1000, 1000)"
    done
    $CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA ${table}_2"

    $CLICKHOUSE_CLIENT --query "DETACH TABLE ${table}_1"
    $CLICKHOUSE_CLIENT --log_comment "$table restart" --query "ATTACH TABLE ${table}_1"

    # The key is in one part, but the primary index cannot exclude the others: their key ranges overlap.
    local step
    for step in cold_lookup repeated_lookup
    do
        $CLICKHOUSE_CLIENT --log_comment "$table $step" --max_threads 1 --enable_parallel_replicas 0 \
            --use_query_condition_cache 0 --use_uncompressed_cache 0 --use_columns_cache 0 \
            --use_page_cache_for_object_storage 0 --use_page_cache_for_disks_without_file_cache 0 \
            --query "SELECT n, s, l, a FROM ${table}_1 WHERE k = intHash64(3003)"
    done

    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log, part_log, blob_storage_log"
    $CLICKHOUSE_CLIENT --query "SELECT 'active parts', count() FROM system.parts
        WHERE database = currentDatabase() AND table = '${table}_1' AND active"

    local writes reads lists keeper source written
    while read -r step writes reads lists keeper
    do
        source="system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish'
            AND log_comment = '$table $step'"
        # All requests that change something, not a list of their kinds: a multipart upload, for example, has several kinds.
        written="sum(ProfileEvents['DiskS3WriteRequestsCount'])"
        if [ "$step" = "replication" ]
        then
            # The other replica gets a part in the background, so its requests are in the part log and not in the query log.
            source="system.part_log WHERE database = currentDatabase() AND table = '${table}_2'
                AND event_type = 'DownloadPart' AND error = 0"
            # The part log does not have the uploads, because other threads do them. The log of the blobs has them all.
            written="(SELECT count() FROM system.blob_storage_log
                WHERE event_type != 'Read' AND position(local_path,
                    (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = '${table}_2')) > 0)"
        fi
        $CLICKHOUSE_CLIENT --param_writes "${writes/-/inf}" --param_reads "${reads/-/inf}" \
            --param_lists "${lists/-/inf}" --param_keeper "${keeper/-/inf}" --query "
            WITH (name, actual, budget) -> multiIf(
                isInfinite(budget), name || ' not checked',
                actual > budget, format('{}: {} exceeds the budget of {}', name, actual, budget),
                actual = 0 AND budget > 0, format('{}: nothing counted, but the budget is {}', name, budget),
                name || ' ok') AS verdict
            SELECT '$step', count(),
                verdict('writes', $written, {writes:Float64}),
                verdict('reads', sum(ProfileEvents['DiskS3ReadRequestsCount']), {reads:Float64}),
                verdict('HEAD and LIST', sum(ProfileEvents['DiskS3HeadObject'] + ProfileEvents['DiskS3ListObjects']), {lists:Float64}),
                verdict('Keeper', sum(ProfileEvents['ZooKeeperTransactions']), {keeper:Float64})
            FROM $source"
    done

    $CLICKHOUSE_CLIENT --query "DROP TABLE ${table}_1 SYNC"
    $CLICKHOUSE_CLIENT --query "DROP TABLE ${table}_2 SYNC"
}

# insert:          one object, and in Keeper a block number and the commit.
# replication:     each replica writes its own copy of each part, and format_version.txt of its table. It reads the head of the
#                  part to open it. Then `checkDataPart` reads the files again to compare them with their checksums.
# restart:         the head of the archive of each part, which has its index and its small files, and format_version.txt.
# cold_lookup:     primary index, marks and data of each part, and more columns from the part with the key.
# repeated_lookup: data of each part, and more columns from the part with the key.
check replicated "ReplicatedMergeTree('/clickhouse/tables/{database}/replicated', 'REPLICA')" << EOF
insert $INSERTS 0 0 $((2 * INSERTS))
replication $((PARTS + 1)) $((9 * PARTS)) 0 -
restart 0 $((PARTS + 1)) 0 -
cold_lookup 0 $((3 * PARTS + 1)) 0 0
repeated_lookup 0 $((PARTS + 1)) 0 0
EOF
