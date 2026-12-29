#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost an ALTER, and somebody has repeated another one. The index, the projection or the order of a part that was written after the lost
# one would hide its rows or give wrong results.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

# Shows what the server says about the part.
function attach()
{
    $CLICKHOUSE_CLIENT --send_logs_level warning -q "ALTER TABLE $t ATTACH PART '$name' SETTINGS allow_attach_unconfirmed_parts = 1" 2>&1 |
        grep -oE "without its skip indexes, statistics and projections|after ALTER TABLE ... MATERIALIZE PROJECTION|is not sorted by the present ORDER BY \([a-z, ]*\)" |
        uniq
}

for kind in packed full; do
    [[ $kind == full ]] && max_bytes=0 || max_bytes=1000000000
    for change in index later_index projection order same_order; do
        echo "-- $change, $kind"
        t="${change}_$kind"
        key="tuple()"
        rows="number + 100, number"
        case $change in
            index)
                lost="ADD INDEX x b TYPE minmax GRANULARITY 1"
                repeated="ADD INDEX x a TYPE minmax GRANULARITY 1"
                ;;
            later_index)
                lost="ADD INDEX x b TYPE minmax GRANULARITY 1"
                repeated="ADD COLUMN z UInt64"
                ;;
            projection)
                lost="ADD PROJECTION x (SELECT a, b ORDER BY b)"
                repeated="ADD PROJECTION x (SELECT a, b ORDER BY a)"
                ;;
            order)
                lost="ADD COLUMN z UInt64"
                repeated="ADD COLUMN z UInt64, MODIFY ORDER BY (a, z)"
                ;;
            same_order)
                lost="ADD COLUMN z UInt64, MODIFY ORDER BY (a, z)"
                repeated=$lost
                ;;
        esac
        [[ $change == *order ]] && key="a" && rows="1, number, 10 - number"
        sql "CREATE TABLE $t (a UInt64, b UInt64) ENGINE = SharedMergeTree('$path/$t', '1') ORDER BY $key
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, min_bytes_for_full_part_storage = $max_bytes"
        sql "ALTER TABLE $t $lost"
        sql "INSERT INTO $t SELECT $rows FROM numbers(10)"
        # The `ALTER` has returned when the object storage had the log up to it. Without that object, it is lost like one that has not
        # returned yet.
        incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$t' AND name LIKE 'table-%'")
        directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
            FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
        curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
            "$directory/delta-0000000001-00000000000000000000"

        $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/$t' 1000"
        sql "DETACH TABLE $t"
        sql "ATTACH TABLE $t"
        sql "SYSTEM RESTORE REPLICA $t FORCE"
        sql "ALTER TABLE $t $repeated"
        name=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '$t'")
        attach
        if [[ $change == *order ]]; then
            if [[ $change == order ]]; then
                # The way out that the message names.
                sql "ALTER TABLE $t MODIFY ORDER BY a"
                attach
            fi
            sql "SELECT count(), min(z), max(z) FROM $t"
            sql "SELECT groupArray(z) FROM (SELECT z FROM $t ORDER BY a, z LIMIT 3)"
            continue
        fi
        [[ $change == later_index ]] && sql "ALTER TABLE $t ADD INDEX x a TYPE minmax GRANULARITY 1"
        sql "SELECT a, b FROM $t WHERE a = 105"
        if [[ $change == projection ]]; then
            sql "ALTER TABLE $t MATERIALIZE PROJECTION x SETTINGS mutations_sync = 2"
            sql "SELECT a, b FROM $t WHERE a = 105 SETTINGS force_optimize_projection = 1"
        else
            sql "ALTER TABLE $t MATERIALIZE INDEX x SETTINGS mutations_sync = 2"
            sql "SELECT a, b FROM $t WHERE a = 105 SETTINGS force_data_skipping_indices = 'x'"
        fi
    done
done
