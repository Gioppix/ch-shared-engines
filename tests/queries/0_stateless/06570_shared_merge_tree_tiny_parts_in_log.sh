#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint of the server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The log entry of a tiny part has the whole archive, and the other replicas keep it in memory. So they open the part, read it and merge
# it without a request to object storage. If the part is larger, or if the copy in the entry is damaged, they read the object.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_updater_pause"
}
trap disable_failpoints EXIT

function sql()
{
    # Nobody has read the new objects before the second replica needs them, so they are not in the cache.
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 \
        --optimize_throw_if_noop 1 --enable_parallel_replicas 0 --log_queries 1 --max_block_size 65536 --max_insert_block_size 65536 -q "$1"
}

function create()
{
    local table=$1 columns=$2 settings=$3
    for replica in 1 2; do
        echo "CREATE TABLE ${table}_$replica ($columns) ENGINE = SharedMergeTree('$path/$table', '$replica') ORDER BY k
            SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
                min_rows_for_wide_part = 0, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
                shared_merge_tree_disable_merges_and_mutations_assignment = 1, $settings;"
    done
}

function insert()
{
    echo "INSERT INTO ${1}_1 (k, s) SELECT number, hex(sipHash128(number)) FROM numbers($2, $3);"
}

# The first query on a replica that needs the data of the parts of the other one.
function check()
{
    echo "SYSTEM SYNC REPLICA $1; SELECT '$2', count(), sum(k), sum(length(s)), uniqExact(_part) FROM $1 SETTINGS log_comment = '$path $2';"
}

compact="min_bytes_for_wide_part = '1T'"
wide="min_bytes_for_wide_part = 0"
two="k UInt64, s String"
ten="k UInt64, s String, a UInt8, b UInt8, c UInt8, d UInt8, e UInt8, f UInt8, g UInt8, h UInt8"

sql "
    $(create compact "$two" "$compact") $(insert compact 0 1) $(check compact_2 compact)
    $(create wide "$two" "$wide") $(insert wide 0 1) $(check wide_2 wide)
    $(create ten_columns "$ten" "$compact") $(insert ten_columns 0 1) $(check ten_columns_2 ten_columns)
    $(create larger "$two" "$compact") $(insert larger 0 1000) $(check larger_2 larger)
    $(create projection "$two, PROJECTION p (SELECT s, count() GROUP BY s)" "$compact") $(insert projection 0 1) $(check projection_2 projection)
    $(create disabled "$two" "$compact, shared_merge_tree_max_bytes_of_small_files_in_log = 0") $(insert disabled 0 1) $(check disabled_2 disabled)

    -- The second replica merges parts of the first one, and the new part is tiny, too.
    $(insert compact 1 1) SYSTEM SYNC REPLICA compact_2; OPTIMIZE TABLE compact_2 FINAL; $(check compact_1 merged)

    -- A copy that was damaged in Keeper does not count.
    $(create damaged "$two" "$compact") SYSTEM ENABLE FAILPOINT smt_updater_pause; $(insert damaged 0 1)"
entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/damaged/log'")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/damaged/log' AND name = '$entry'")
changed=${record/columns format version: 1/columns format version: 7}
[[ "$changed" != "$record" ]] || echo "the entry has no small files"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/damaged/log/$entry' '$changed'"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause; $(check damaged_2 damaged)"
# The audit compares this entry with the object.
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/damaged/log/$entry' '$record'"

sql "
    SYSTEM FLUSH LOGS query_log, part_log;

    SELECT '-- requests to object storage for opening the part';
    SELECT table, argMin(ProfileEvents['S3GetObject'], event_time_microseconds) FROM system.part_log
    WHERE database = currentDatabase() AND event_type = 'DownloadPart' AND table LIKE '%_2' GROUP BY table ORDER BY table;

    SELECT '-- does the first query need requests';
    SELECT splitByChar(' ', log_comment)[2] AS name, ProfileEvents['S3GetObject'] > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND startsWith(log_comment, '$path ') ORDER BY name;

    SELECT '-- requests of the merge';
    SELECT length(merged_from), ProfileEvents['S3GetObject'] FROM system.part_log WHERE database = currentDatabase() AND table = 'compact_2' AND event_type = 'MergeParts'"

# A replica with the part in memory answers queries without the object, but only the object lasts. So `CHECK TABLE` has to look at it.
sql "$(create gone "$two" "$compact") $(insert gone 0 1) SYSTEM SYNC REPLICA gone_2; SELECT count() FROM gone_2 FORMAT Null"
root=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)')), extract(value, 'prefix: ([^\\n]*)')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/gone' AND name LIKE 'table-%') FORMAT TSV")
bucket=$(cut -f 1 <<< "$root" | sed -E 's|([^:])/+|\1/|g; s|/$||')
prefix=$(cut -f 2 <<< "$root" | sed -E 's|^/+||; s|/+$||')
key=$(sql "SELECT extract(value, 'blob: ([^\\t]*)') FROM system.zookeeper WHERE path = '$path/gone/parts'")
object="s3('$bucket/$prefix/$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')"
content=$(sql "SELECT base64Encode(data) FROM $object")

function check_table()
{
    sql "CHECK TABLE gone_2 SETTINGS check_query_single_value_result = 0" 2>&1 | cut -f 1,2
}

echo "-- CHECK TABLE with and without the object"
check_table
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$bucket/$prefix/$key"
check_table
sql "SELECT count(), sum(length(s)) FROM gone_2"
# With other bytes of the same length
sql "INSERT INTO FUNCTION $object SELECT concat(substring(base64Decode('$content'), 1, length(base64Decode('$content')) - 1), 'x') SETTINGS s3_truncate_on_insert = 1"
check_table
sql "INSERT INTO FUNCTION $object SELECT base64Decode('$content') SETTINGS s3_truncate_on_insert = 1"
check_table
