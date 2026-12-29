#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
    "
    ' EXIT

# An insert that nobody knows to be confirmed can have a projection that the recovered table does not have.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_id()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"

for kind in packed full; do
    [[ $kind == full ]] && max_bytes=0 || max_bytes=1000000000
    for change in add drop; do
        echo "-- $change, $kind"
        t="${change}_$kind"
        projection="PROJECTION s (SELECT v, sum(k) GROUP BY v)"
        [[ $change == drop ]] && columns="k UInt64, v String, $projection" || columns="k UInt64, v String"
        sql "CREATE TABLE $t ($columns) ENGINE = SharedMergeTree('$path/$t', '1') PARTITION BY k ORDER BY k
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, min_bytes_for_full_part_storage = $max_bytes"
        sql "INSERT INTO $t VALUES (1, 'a'), (9, 'x')"
        if [[ $change == add ]]; then
            sql "ALTER TABLE $t ADD $projection"
            sql "INSERT INTO $t VALUES (2, 'b')"
            # The `ALTER` has returned when the object storage had the log up to it. Without that object, it is lost like one that has not
            # returned yet, together with the insert before it.
            directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
                FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$(get_id "$t")' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
            curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
                "$directory/delta-0000000001-00000000000000000000"
        else
            # It is not committed, and its objects stay.
            sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
            sql "INSERT INTO $t VALUES (2, 'b')" | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
            # The mutation waits for the insert, so nobody can wait for it.
            sql "ALTER TABLE $t DROP PROJECTION s SETTINGS mutations_sync = 0, alter_sync = 0"
            # It returns when the object storage has everything before it.
            sql "ALTER TABLE $t DROP PARTITION 9"
        fi

        $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/$t' 1000"
        sql "DETACH TABLE $t"
        sql "ATTACH TABLE $t"
        sql "SYSTEM RESTORE REPLICA $t FORCE"
        sql "SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = '$t'"
        sql "SELECT partition_id, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = '$t' ORDER BY partition_id"
        sql "SELECT * FROM $t"
    done
done
