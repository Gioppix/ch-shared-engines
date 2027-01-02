import concurrent.futures
import io
import os
import time
import zlib

import pytest

from helpers.cluster import ClickHouseCluster

# What the tests of this file leave behind, all of them up to this one: dropped tables, and their objects. That is one marker for
# each dropped table, one object for each part that was written, nothing else. The audit after each test compares these numbers.
# The last test deletes the objects of the parts, except the one of its last table.
RETAINED = {
    "test_server_dies_during_restore": (2, 11),
    "test_backup_of_replicas_at_different_positions": (4, 19),
    "test_replicated_database": (5, 22),
    "test_size_limits_in_a_database_with_shards": (9, 34),
    "test_drop_replica_of_a_database": (14, 43),
    "test_deletion_is_switched_off": (15, 45),
    "test_sweep_deletes_only_what_nobody_can_own": (16, 47),
    "test_truncate_of_a_view_while_its_inner_table_restarts": (17, 50),
    "test_partition_commands_of_a_view": (21, 77),
    "test_another_server_executes_the_statement_meanwhile": (22, 80),
    "test_replicas_in_two_shards_of_a_cluster": (23, 85),
    "test_another_server_wants_the_name_of_a_table_without_a_session": (24, 86),
    "test_alter_of_a_table_with_its_own_disk": (25, 87),
    "test_keeper_is_too_old": (25, 89),
    "test_objects_of_dropped_tables_are_deleted": (27, 28),
}

cluster = ClickHouseCluster(__file__)

for replica in (1, 2):
    cluster.add_instance(
        f"node{replica}",
        main_configs=["configs/storage.xml", "configs/cluster.xml", "configs/without_recovery.xml"],
        macros={"replica": str(replica)},
        with_minio=True,
        with_zookeeper=True,
        keeper_required_feature_flags=["multi_read", "check_not_exists", "create_if_not_exists", "check_stat"],
        stay_alive=True,
    )

node1 = cluster.instances["node1"]
node2 = cluster.instances["node2"]


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_server_dies_before_the_commit_of_its_merge():
    """The new part is in object storage, but no replica has it in its log. So the sources stay, and the other replica can
    merge them as soon as the session of the dead server has ended. The tables stay for the audit of the object storage. It
    reads the whole log, so the cleaner must not remove any entry."""
    for node in (node1, node2):
        node.query(
            "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/merge/t', '{replica}') "
            "ORDER BY k SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        )
    for k in range(3):
        node1.query(f"INSERT INTO t VALUES ({k})")
    node2.query("SYSTEM SYNC REPLICA t")

    optimize = "OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop = 1"
    content = "SELECT count(), sum(k), arraySort(groupUniqArray(_part)) FROM t"

    node1.query("SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        merge = pool.submit(node1.query_and_get_error, optimize)
        node1.query("SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE")
        assert "CANNOT_ASSIGN_OPTIMIZE" in node2.query_and_get_error(optimize)
        node1.stop_clickhouse(kill=True)
        merge.result()

    assert node2.query(content) == "3\t3\t['all_0_0_0','all_1_1_0','all_2_2_0']\n"

    # The job is free when Keeper ends the session of node1.
    node2.query_with_retry(optimize, retry_count=120, sleep_time=1)
    assert node2.query(content) == "3\t3\t['all_0_2_1']\n"

    node1.start_clickhouse()
    node1.query_with_retry("SYSTEM SYNC REPLICA t", retry_count=60, sleep_time=1)
    assert node1.query(content) == "3\t3\t['all_0_2_1']\n"

    # The replica that came back can write and merge again.
    node1.query("INSERT INTO t VALUES (3)")
    node1.query(optimize)
    assert node1.query(content) == "4\t6\t['all_0_3_2']\n"
    node2.query("SYSTEM SYNC REPLICA t")
    assert node2.query(content) == "4\t6\t['all_0_3_2']\n"


def test_server_dies_during_restore():
    """The table is there without rows, because one commit adds all parts. The three objects that were uploaded belong to the epoch of
    the dead server, and the RESTORE can be repeated."""
    node1.query(
        "CREATE TABLE r UUID '6b0f8c1e-5d6a-4c39-9d3e-0a4f2f5c7e11' (k UInt64) "
        "ENGINE = SharedMergeTree('/clickhouse/tables/{uuid}/s1', '{replica}') PARTITION BY k % 3 "
        "ORDER BY k SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    node1.query("INSERT INTO r SELECT number FROM numbers(9)")
    backup = f"S3('http://minio1:9001/{cluster.minio_bucket}/backups/r', 'minio', 'ClickHouse_Minio_P@ssw0rd')"
    assert "BACKUP_CREATED" in node1.query(f"BACKUP TABLE r TO {backup}")

    restore = f"RESTORE TABLE r AS restored FROM {backup}"
    node1.query("SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(node1.query_and_get_error, restore)
        node1.query("SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE")
        node1.stop_clickhouse(kill=True)
        running.result()
    node1.start_clickhouse()

    content = "SELECT count(), sum(k), uniqExact(_part) FROM restored"
    assert node1.query_with_retry(content, retry_count=60, sleep_time=1) == "0\t0\t0\n"
    # The table is readonly until Keeper has ended the session of the dead server.
    assert "RESTORED" in node1.query_with_retry(restore, retry_count=60, sleep_time=1)
    assert node1.query(content) == "9\t36\t3\n"
    node1.query("DROP TABLE r SYNC")
    node1.query("DROP TABLE restored SYNC")

    # The audit knows only the objects of the tables.
    for item in list(cluster.minio_client.list_objects(cluster.minio_bucket, "backups/", recursive=True)):
        cluster.minio_client.remove_object(cluster.minio_bucket, item.object_name)


def test_backup_of_replicas_at_different_positions():
    """Both replicas take part in the BACKUP, but one of them has applied less of the log. The backup has the parts of one position:
    the sources of a merge together with its result would be the same rows twice."""
    # The restored table has another UUID, and so another path.
    node1.query(
        "CREATE TABLE b ON CLUSTER both (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{uuid}/s1', '{replica}') "
        "ORDER BY k SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    for k in (1, 2):
        node1.query(f"INSERT INTO b VALUES ({k})")
    node2.query("SYSTEM SYNC REPLICA b")

    def children(path):
        return node1.query(f"SELECT name FROM system.zookeeper WHERE path = '{path}' ORDER BY name").split()

    def replicas_in_backup():
        paths = ["/clickhouse/backups"]
        for name in ("backup-", "shared_merge_tree_replicas", ""):
            paths = [f"{path}/{child}" for path in paths for child in children(path) if child.startswith(name)]
        return [child for path in paths for child in children(path)]

    backup = f"S3('http://minio1:9001/{cluster.minio_bucket}/backups/b', 'minio', 'ClickHouse_Minio_P@ssw0rd')"
    node2.query("SYSTEM ENABLE FAILPOINT smt_updater_pause")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(node1.query, f"BACKUP TABLE b ON CLUSTER both TO {backup}")
        end = time.monotonic() + 120
        while replicas_in_backup() != ["1"]:
            assert time.monotonic() < end and not running.done()
            time.sleep(0.1)
        node1.query("OPTIMIZE TABLE b SETTINGS optimize_throw_if_noop = 1")
        node1.query("INSERT INTO b VALUES (3)")
        node2.query("SYSTEM DISABLE FAILPOINT smt_updater_pause")
        assert "BACKUP_CREATED" in running.result()

    assert node2.contains_in_log("Backing up 2 parts of the table after the log entry")
    assert not node1.contains_in_log("parts of the table after the log entry")
    node1.query("CREATE TABLE restored (k UInt64) ENGINE = MergeTree ORDER BY k")
    node1.query(f"RESTORE TABLE b AS restored FROM {backup} SETTINGS allow_different_table_def = 1")
    assert node1.query("SELECT count(), sum(k), uniqExact(_part) FROM restored") == "3\t6\t2\n"
    node1.query("DROP TABLE restored SYNC")

    # As after an accident: the table is gone on all replicas. One of them restores the data, the other one gets it from the log.
    for node in (node1, node2):
        node.query("DROP TABLE b SYNC")
    assert "RESTORED" in node1.query(f"RESTORE TABLE b ON CLUSTER both FROM {backup}")
    for node in (node1, node2):
        node.query("SYSTEM SYNC REPLICA b")
        assert node.query("SELECT count(), sum(k), uniqExact(_part) FROM b") == "3\t6\t2\n"
    assert sum(node.contains_in_log("Restored 2 parts from the backup") for node in (node1, node2)) == 1

    # The audit knows only the objects of the tables.
    for item in list(cluster.minio_client.list_objects(cluster.minio_bucket, "backups/", recursive=True)):
        cluster.minio_client.remove_object(cluster.minio_bucket, item.object_name)
    for node in (node1, node2):
        node.query("DROP TABLE b SYNC")


def test_replicated_database():
    """The replicas get the table from the log of the database, and a new one from the metadata of the database in Keeper."""

    create_database = "CREATE DATABASE r ENGINE = Replicated('/clickhouse/databases/r', 's1', '{replica}')"
    for node in (node1, node2):
        node.query(create_database)
    node1.query(
        "CREATE TABLE r.t (k UInt64) ENGINE = SharedMergeTree "
        "ORDER BY k SETTINGS storage_policy = 's3', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    node1.query("INSERT INTO r.t VALUES (1)")
    node2.query("INSERT INTO r.t VALUES (2)")
    for node in (node1, node2):
        node.query("SYSTEM SYNC REPLICA r.t")
        assert node.query("SELECT k FROM r.t ORDER BY k") == "1\n2\n"

    uuid = node1.query("SELECT uuid FROM system.tables WHERE database = 'r' AND name = 't'").strip()
    members = f"SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/{uuid}/s1/members' ORDER BY name"
    assert node1.query(members) == "1\n2\n"

    node2.query("DROP DATABASE r SYNC")
    assert node1.query(members) == "1\n"
    node2.query(create_database)
    node2.query("SYSTEM SYNC DATABASE REPLICA r")
    assert node1.query(members) == "1\n2\n"
    assert node2.query("SELECT k FROM r.t ORDER BY k") == "1\n2\n"

    # The initiator checks the size of the table, also if its own name was removed, because the others rely on it.
    drop_with_limit = "DROP TABLE r.t SETTINGS max_table_size_to_drop = 1"
    assert "TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT" in node1.query_and_get_error(drop_with_limit)
    node2.stop_clickhouse(kill=True)
    node1.query_with_retry("SYSTEM DROP REPLICA '2' FROM TABLE r.t", retry_count=60, sleep_time=1)
    assert node1.query(members) == "1\n"
    node2.start_clickhouse()
    assert "TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT" in node2.query_and_get_error(drop_with_limit)
    assert node1.query("SELECT k FROM r.t ORDER BY k") == "1\n2\n"
    node2.query("DROP DATABASE r SYNC")
    node2.query(create_database)
    node2.query("SYSTEM SYNC DATABASE REPLICA r")
    assert node1.query(members) == "1\n2\n"

    # node2 cannot read the table, so it does not know the size, but it must not refuse the entry: its database would stop there.
    node2.query("SYSTEM ENABLE FAILPOINT smt_join_throw_before_request")
    node2.query("SYSTEM RESTART REPLICA r.t")
    # Each replica drops its own table, and the last one the data. The statement does not wait for the end of this on node2.
    node1.query("DROP TABLE r.t SYNC")
    node1.query("CREATE TABLE r.next (k UInt64) ENGINE = MergeTree ORDER BY k")
    node2.query("SYSTEM SYNC DATABASE REPLICA r")
    assert node2.query("SHOW TABLES FROM r") == "next\n"
    node2.query("SYSTEM DISABLE FAILPOINT smt_join_throw_before_request")
    nodes = f"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '{uuid}'"
    node1.query_with_retry(nodes, retry_count=60, sleep_time=1, check_callback=lambda result: result == "0\n")
    assert node1.query(nodes) == "0\n"

    for node in (node1, node2):
        node.query("DROP DATABASE r SYNC")


def test_size_limits_in_a_database_with_shards():
    """The initiator knows only the size of its own shard, so another shard refuses to drop a big table by itself. Its database gives up
    the entry after some attempts and goes on, although the table has another size at each of them."""
    stop = "database_replicated_stop_entry_execution"

    def create(table):
        node1.query(
            f"CREATE TABLE shards.{table} (k UInt64, s String) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3', "
            "cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        )
        node1.query(f"INSERT INTO shards.{table} VALUES (0, '')")
        node2.query(f"INSERT INTO shards.{table} SELECT number, randomString(1000) FROM numbers(1000)")

    def refuse(statement, next_table):
        """node1 executes the statement and creates a table. node2 gets there without executing the statement."""
        settings = {"distributed_ddl_task_timeout": 0}
        refusals = "SELECT sum(value) FROM system.errors WHERE name = 'TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT'"
        counts = [int(node2.query(refusals))]
        node2.query(f"SYSTEM ENABLE FAILPOINT {stop}")
        node1.query(f"{statement} SETTINGS max_table_size_to_drop = 100000", settings=settings)
        node1.query(f"CREATE TABLE shards.{next_table} (k UInt64) ENGINE = MergeTree ORDER BY k", settings=settings)
        # The table gets another size after the first and after the second attempt. A debug build also stops at the failpoint when it only
        # checks the queue, so not every stop is an attempt.
        while len(counts) < 3:
            node2.query(f"SYSTEM WAIT FAILPOINT {stop} PAUSE", timeout=180)
            count = int(node2.query(refusals))
            if count != counts[-1]:
                counts.append(count)
                node2.query("INSERT INTO shards.t SELECT number, randomString(1000) FROM numbers(100)")
            node2.query(f"SYSTEM NOTIFY FAILPOINT {stop}")
        node2.query(f"SYSTEM DISABLE FAILPOINT {stop}")

        exists = f"EXISTS TABLE shards.{next_table}"
        node2.query_with_retry(exists, retry_count=180, sleep_time=1, check_callback=lambda result: result == "1\n")
        assert node2.query(exists) == "1\n"
        # If the size was in the error, only the errors from the third attempt on would be equal, and the database would need five attempts.
        assert int(node2.query(refusals)) - counts[0] == 3 * (counts[1] - counts[0])

    try:
        for node, shard in ((node1, "s1"), (node2, "s2")):
            node.query(
                f"CREATE DATABASE shards ENGINE = Replicated('/clickhouse/databases/shards', '{shard}', '1') "
                "SETTINGS max_retries_before_automatic_recovery = 3"
            )

        create("t")
        refuse("TRUNCATE TABLE shards.t", "after_truncate")
        assert node1.query("SELECT count() FROM shards.t") == "0\n"
        assert node2.query("SELECT count() FROM shards.t") == "1200\n"

        refuse("DROP TABLE shards.t SYNC", "after_drop")
        assert node1.query("EXISTS TABLE shards.t") == "0\n"
        assert node2.query("EXISTS TABLE shards.t") == "0\n"
        kept = node2.query("SHOW TABLES FROM shards_broken_replicated_tables").strip()
        assert node2.query(f"SELECT count() FROM shards_broken_replicated_tables.{kept}") == "1400\n"
        node2.query(f"DROP TABLE shards_broken_replicated_tables.{kept} SYNC SETTINGS max_table_size_to_drop = 0")

        create("t2")
        node1.query("DROP TABLE shards.t2 SYNC SETTINGS max_table_size_to_drop = 0")
        assert node2.query("EXISTS TABLE shards.t2") == "0\n"
    finally:
        # Also after an error, because the audits of the next tests expect no other live table.
        node2.query(f"SYSTEM DISABLE FAILPOINT {stop}")
        node2.query("DROP DATABASE IF EXISTS shards_broken_replicated_tables SYNC")
        for node in (node1, node2):
            node.query("DROP DATABASE IF EXISTS shards SYNC")


def test_drop_replica_of_a_database():
    """The name of a server that is gone is removed from the tables of its databases. No table is created or dropped for that, so
    the data stays also if there was no other replica. The server does no harm when it comes back."""
    # The database, the shard and the replica of node2 in it, and whether node1 has the database too. In the tables, node2 always
    # has the name 2, because that is the macro in its config.
    databases = [
        ("same_shard", "s1", "2", True),
        ("other_shard", "s2", "2", True),
        ("only_there", "s1", "2", False),
        ("other_name", "s1", "new", False),
    ]
    paths = {}
    for database, shard, replica, on_node1 in databases:
        engine = f"Replicated('/clickhouse/databases/{database}', '%s', '%s')"
        node2.query(f"CREATE DATABASE {database} ENGINE = {engine % (shard, replica)}")
        if on_node1:
            node1.query(f"CREATE DATABASE {database} ENGINE = {engine % ('s1', '1')}")
        node2.query(f"CREATE TABLE {database}.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3'")
        node2.query(f"INSERT INTO {database}.t VALUES (1)")
        uuid = node2.query(f"SELECT uuid FROM system.tables WHERE database = '{database}' AND name = 't'").strip()
        paths[database] = f"/clickhouse/tables/{uuid}/{shard}"

    # A replica that is not active and has the name of the database replica of node2 in the table. It must keep its name.
    node1.query(
        f"CREATE TABLE new UUID '{uuid}' (k UInt64) ENGINE = SharedMergeTree('{paths['other_name']}', 'new') "
        "ORDER BY k SETTINGS storage_policy = 's3'"
    )
    node1.query("DETACH TABLE new")

    def members(database):
        path = f"{paths[database]}/members"
        return node1.query(f"SELECT name FROM system.zookeeper WHERE path = '{path}' ORDER BY name").split()

    def drop_replica(database, shard, replica, on_node1):
        source = f"DATABASE {database}" if on_node1 else f"ZKPATH '/clickhouse/databases/{database}'"
        return f"SYSTEM DROP DATABASE REPLICA '{replica}' FROM SHARD '{shard}' FROM {source} WITH TABLES"

    statements = [drop_replica(*database) for database in databases]
    for statement in statements:
        assert "is active" in node1.query_and_get_error(statement)
    assert [members(database) for database in paths] == [["1", "2"], ["2"], ["2"], ["2", "new"]]
    node2.stop_clickhouse(kill=True)
    # Each statement is refused until the session of node2 has ended, and then waits until the epoch of the table counts as dead.
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(databases)) as pool:
        list(pool.map(lambda statement: node1.query_with_retry(statement, retry_count=120, sleep_time=1), statements))
    assert [members(database) for database in paths] == [["1"], [], [], ["new"]]

    node1.query("ATTACH TABLE new")
    node1.query("DROP TABLE new SYNC")
    databases.pop()
    for number, (database, _, _, _) in enumerate(databases):
        node1.query(
            f"CREATE TABLE left_{number} (k UInt64) ENGINE = SharedMergeTree('{paths[database]}', 'new') "
            "ORDER BY k SETTINGS storage_policy = 's3'"
        )
    node2.start_clickhouse()
    node2.query("DROP DATABASE other_name SYNC")
    for number, (database, _, _, on_node1) in enumerate(databases):
        if database == "same_shard":
            # The way back for node2, first for the database and then for the table.
            assert "SYSTEM RESTORE DATABASE REPLICA" in node2.query_and_get_error(f"SYSTEM RESTORE REPLICA {database}.t")
            node2.query(f"SYSTEM RESTORE DATABASE REPLICA {database}")
            node2.query(f"SYSTEM RESTORE REPLICA {database}.t")
            assert node2.query(f"SELECT k FROM {database}.t") == "1\n"
            assert members(database) == ["1", "2", "new"]
        node2.query(f"DROP DATABASE {database} SYNC")
        assert node1.query(f"SELECT k FROM left_{number}") == "1\n"
        if on_node1:
            node1.query(f"DROP DATABASE {database} SYNC")
        node1.query(f"DROP TABLE left_{number} SYNC")
        assert members(database) == []


def test_deletion_is_switched_off():
    """An operator stops a deletion that is already running, without a restart. All objects that are left stay until it is
    switched on again."""
    # The default form of a path, which the audit expects of a dropped table.
    path = "/clickhouse/tables/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1"
    config = "/etc/clickhouse-server/config.d/delete_objects.xml"
    nodes = (node1, node2)

    def switch(value):
        for node in nodes:
            node.exec_in_container(
                ["bash", "-c", f"echo '<clickhouse><shared_merge_tree_delete_objects>{value}</shared_merge_tree_delete_objects></clickhouse>' > {config}"]
            )
            node.query("SYSTEM RELOAD CONFIG")
            assert node.query("SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_delete_objects'") == f"{value}\n"

    def count_objects():
        prefix = "data/"
        objects = cluster.minio_client.list_objects(cluster.minio_bucket, prefix, recursive=True)
        return sum(f"/{incarnation}/" in item.object_name for item in objects)

    for node in nodes:
        node.query(
            f"CREATE TABLE d (k UInt64) ENGINE = SharedMergeTree('{path}', '{{replica}}') ORDER BY k SETTINGS storage_policy = 's3', "
            "cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0, "
            "shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        )
        node.query("SYSTEM ENABLE FAILPOINT smt_slow_deletion_of_objects")
    incarnation = node1.query(f"SELECT substring(name, 7) FROM system.zookeeper WHERE path = '{path}' AND name LIKE 'table-%'").strip()
    # Each part has one object, and to delete it takes 0.3 seconds.
    node1.query(
        "INSERT INTO d SELECT number FROM numbers(40) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, "
        "min_insert_block_size_bytes = 1, max_insert_threads = 1"
    )
    node1.query("OPTIMIZE TABLE d SETTINGS optimize_throw_if_noop = 1")
    assert count_objects() == 42

    being_deleted = f"SELECT value LIKE '%uid%' FROM system.zookeeper WHERE path = '{path}' AND name = 'cleaning'"
    node1.query_with_retry(being_deleted, retry_count=600, sleep_time=0.1, check_callback=lambda result: result == "1\n")
    switch(0)
    for node in nodes:
        node.wait_for_log_line("has switched off the deletion of objects", timeout=120)
    # The marker of the table and the new part are objects, too.
    left = count_objects()
    assert 2 < left < 42
    # Both replicas look at the entry again in each round, and nothing goes.
    node1.query("INSERT INTO d VALUES (40)")
    node1.query("OPTIMIZE TABLE d SETTINGS optimize_throw_if_noop = 1")
    for node in nodes:
        node.query("SYSTEM START CLEANUP d")
    assert count_objects() == left + 2
    assert node2.query(being_deleted) == "1\n"

    switch(1)
    for node in nodes:
        node.query("SYSTEM DISABLE FAILPOINT smt_slow_deletion_of_objects")
    end = time.monotonic() + 120
    while count_objects() != 2:
        assert time.monotonic() < end
        time.sleep(0.1)
    node2.query("SYSTEM SYNC REPLICA d")
    for node in nodes:
        assert node.query("SELECT count(), sum(k) FROM d") == "41\t820\n"
        node.query("DROP TABLE d SYNC")


@pytest.fixture
def orphans_have_no_lifetime():
    """With marks of the recovery, the age of an object counts from the newest one, and then the objects of a test would be too young."""
    node2.query("SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime")
    yield
    node2.query("SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime")


def test_sweep_deletes_only_what_nobody_can_own(orphans_have_no_lifetime):
    """Sweeps run every second and do not wait for the objects to get old. One server hangs between the upload of a part and its
    commit until its epoch is closed, and another one is killed at the same point. In between, the bucket gets objects that look
    like the ones of the table."""
    path = "/clickhouse/tables/0c8e5b52-6f0d-4f1c-8f7e-3f0f8a5b9d21/s1"
    last_cleaning = f"SELECT value FROM system.zookeeper WHERE path = '{path}' AND name = 'last_cleaning'"
    # Longer than the timeout of a session.
    timeout = 180

    def wait_for(node, query, expected):
        node.query_with_retry(query, retry_count=timeout * 2, sleep_time=0.5, check_callback=lambda result: result.strip() == str(expected))
        assert node.query(query).strip() == str(expected)

    def list_objects():
        objects = cluster.minio_client.list_objects(cluster.minio_bucket, "data/", recursive=True)
        return {item.object_name for item in objects if f"/{incarnation}/" in item.object_name and "/recovery/" not in item.object_name}

    def wait_for_sweep(node):
        now = node.query("SELECT toUnixTimestamp(now())").strip()
        node.query("SYSTEM START CLEANUP s")
        wait_for(node, f"SELECT toUInt64OrZero(extract(value, 'swept: ([0-9]+)')) > {now} FROM ({last_cleaning})", 1)

    def put(name):
        cluster.minio_client.put_object(cluster.minio_bucket, name, io.BytesIO(b"x"), 1)

    def epoch_of(replica):
        return node2.query(f"SELECT extract(value, 'epoch: ([0-9a-f]+)') FROM system.zookeeper WHERE path = '{path}/members' AND name = '{replica}'").strip()

    def count_closed(epoch):
        return f"SELECT count() FROM system.zookeeper WHERE path = '{path}/closed_epochs' AND name = '{epoch}'"

    for node in (node1, node2):
        node.query(
            f"CREATE TABLE s (k UInt64) ENGINE = SharedMergeTree('{path}', '{{replica}}') ORDER BY k SETTINGS storage_policy = 's3', "
            "cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0, "
            "shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_inactive_replica_cutoff_seconds = 1, "
            "shared_merge_tree_sweep_period = 1, shared_merge_tree_orphaned_objects_lifetime = 0"
        )
    incarnation = node1.query(f"SELECT substring(name, 7) FROM system.zookeeper WHERE path = '{path}' AND name LIKE 'table-%'").strip()
    node2.query("INSERT INTO s VALUES (0)")
    live = list_objects()
    assert len(live) == 1

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        # The server hangs until its epoch is closed and its object is gone. Then the insert must not succeed with it.
        epoch = epoch_of(1)
        node1.query("SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit")
        insert = pool.submit(node1.query_and_get_answer_with_error, "INSERT INTO s VALUES (1)")
        node1.query("SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE")
        assert len(list_objects()) == 2
        wait_for_sweep(node2)
        assert len(list_objects()) == 2
        with cluster.pause_container("node1"):
            wait_for(node2, count_closed(epoch), 1)
            wait_for_sweep(node2)
            assert list_objects() == live
        node1.query("SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit")
        _, error = insert.result()
        expected = "1\t0" if error else "2\t1"
        node1.query_with_retry("SYSTEM SYNC REPLICA s", retry_count=timeout, sleep_time=1)
        for node in (node1, node2):
            node.query("SYSTEM SYNC REPLICA s")
            assert node.query("SELECT count(), sum(k) FROM s").strip() == expected
        if error:
            node1.query("INSERT INTO s VALUES (1)")
        wait_for_sweep(node2)
        live = list_objects()
        assert len(live) == 2

        # Killed at the same point.
        epoch = epoch_of(1)
        node1.query("SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit")
        insert = pool.submit(node1.query_and_get_answer_with_error, "INSERT INTO s VALUES (2)")
        node1.query("SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE")
        node1.stop_clickhouse(kill=True)
        insert.result()
        assert len(list_objects()) == 3
        wait_for(node2, count_closed(epoch), 1)
        wait_for_sweep(node2)
        assert list_objects() == live

    # Nobody knows for sure that these belong to nobody: a number that the open epoch has not given out yet, one more object of a live
    # part, names that the engine never writes, and objects of other tables.
    epoch = epoch_of(2)
    key = next(key for key in live if f"/{epoch}/" in key)
    directory = key.rsplit("/", 1)[0]
    shard_directory = key.split(f"{incarnation}/")[0]
    uid = f"{epoch}-i1000000"
    shard = zlib.crc32(uid.encode()) % 16
    foreign = {
        f"{shard_directory[:-3]}{shard:02x}/{incarnation}/{epoch}/i1000000/0",
        f"{directory}/7",
        f"{directory}/07",
        f"{shard_directory}{incarnation}/x",
    }
    other_table = f"{shard_directory}{'e' * 32}/{epoch}/i0/0"
    for name in foreign | {other_table}:
        put(name)
    wait_for_sweep(node2)
    assert list_objects() == live | foreign
    cluster.minio_client.stat_object(cluster.minio_bucket, other_table)

    # An epoch that Keeper does not know: it has lost writes, so nothing is deleted any more, not even a late object of the dead server.
    uid = f"{'e' * 32}-i0"
    unknown = f"{shard_directory[:-3]}{zlib.crc32(uid.encode()) % 16:02x}/{incarnation}/{'e' * 32}/i0/0"
    put(unknown)
    node2.query("SYSTEM START CLEANUP s")
    wait_for(node2, f"SELECT value LIKE '%Keeper%lost writes%' FROM ({last_cleaning})", 1)
    node2.query("INSERT INTO s VALUES (3)")
    node2.query("OPTIMIZE TABLE s SETTINGS optimize_throw_if_noop = 1")
    node2.wait_for_log_line("so nothing of it is deleted, so [0-9]* entries of the log have to stay", timeout=timeout)
    # The two parts, the new one, and the one of the merge.
    assert len(list_objects() - foreign - {unknown}) == 4
    assert live <= list_objects()

    # The next epoch looks again.
    for name in foreign | {other_table, unknown}:
        cluster.minio_client.remove_object(cluster.minio_bucket, name)
    node2.restart_clickhouse()
    node1.start_clickhouse()
    for node in (node1, node2):
        node.query_with_retry("SYSTEM SYNC REPLICA s", retry_count=timeout, sleep_time=1)
        assert node.query("SELECT count(), sum(k) FROM s") == "3\t4\n"
    end = time.monotonic() + timeout
    while len(list_objects()) != 1:
        assert time.monotonic() < end
        time.sleep(0.1)
    for node in (node1, node2):
        assert node.query("SELECT count(), sum(k) FROM s") == "3\t4\n"
        node.query("DROP TABLE s SYNC")


def execute_while_table_restarts(table, statement, content, expected, insert):
    """node2 executes the statement while `SYSTEM RESTART REPLICA` has taken the table out of the catalog of node1. It inserts rows after the
    statement, when the content is as expected. Then the table is back on node1."""

    failpoint = "FAILPOINT restart_replica_pause_after_detach"
    node1.query(f"SYSTEM ENABLE {failpoint}")
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        try:
            restart = pool.submit(node1.query, f"SYSTEM RESTART REPLICA `{table}`")
            node1.query(f"SYSTEM WAIT {failpoint} PAUSE")
            assert node1.query(f"SELECT count() FROM system.tables WHERE database = 'default' AND name = '{table}'") == "0\n"
            running = pool.submit(node2.query, statement)
            assert node2.query_with_retry(content, retry_count=300, sleep_time=0.2, check_callback=lambda rows: rows == expected) == expected
            node2.query(insert)
        finally:
            # Otherwise the pool would wait for the restart for ever.
            node1.query(f"SYSTEM DISABLE {failpoint}")
        restart.result()
        running.result()


def test_truncate_of_a_view_while_its_inner_table_restarts():
    """One of the two servers executes a TRUNCATE with ON CLUSTER. `SYSTEM RESTART REPLICA` has taken the inner table out of the catalog of the
    other one, which must not truncate it once more when the table is back."""
    try:
        node1.query("CREATE TABLE source ON CLUSTER both (k UInt64) ENGINE = MergeTree ORDER BY k")
        node1.query(
            "CREATE MATERIALIZED VIEW v ON CLUSTER both ENGINE = SharedMergeTree('/clickhouse/tables/{uuid}/s1', '{replica}') ORDER BY k "
            "SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, "
            "shared_merge_tree_disable_merges_and_mutations_assignment = 1 AS SELECT k FROM source"
        )
        inner = ".inner_id." + node1.query("SELECT uuid FROM system.tables WHERE database = 'default' AND name = 'v'").strip()
        node2.query("INSERT INTO source VALUES (1)")
        execute_while_table_restarts(
            inner, "TRUNCATE TABLE v ON CLUSTER both", "SELECT count() FROM v", "0\n", "INSERT INTO source VALUES (2), (3)"
        )
        for node in (node1, node2):
            node.query(f"SYSTEM SYNC REPLICA `{inner}`")
            assert node.query("SELECT k FROM v ORDER BY k") == "2\n3\n"
    finally:
        for table in ("v", "source"):
            node1.query(f"DROP TABLE IF EXISTS {table} ON CLUSTER both SYNC")


def test_partition_commands_of_a_view():
    """A materialized view hands commands for partitions to its inner table, which both servers share. So only one of them may execute such a
    statement with ON CLUSTER. The second one would add all rows once more, or take away what was inserted since."""
    engine = "ENGINE = SharedMergeTree('/clickhouse/tables/{uuid}/s1', '{replica}') PARTITION BY p ORDER BY k"
    settings = (
        "SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, "
        "shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    node1.query("CREATE TABLE source ON CLUSTER both (p UInt8, k UInt64) ENGINE = Null")
    node1.query(f"CREATE TABLE other ON CLUSTER both (p UInt8, k UInt64) {engine} {settings}")
    node1.query(f"CREATE MATERIALIZED VIEW v ON CLUSTER both {engine} {settings} AS SELECT p, k FROM source")
    node1.query("CREATE TABLE alias ON CLUSTER both ENGINE = Alias('default', 'v')")
    inner = ".inner_id." + node1.query("SELECT uuid FROM system.tables WHERE database = 'default' AND name = 'v'").strip()
    content = "SELECT p, groupArray(k) FROM (SELECT * FROM v ORDER BY ALL) GROUP BY p ORDER BY p"
    node1.query("INSERT INTO other SELECT number, number FROM numbers(6)")

    # Without any fault.
    for partition in range(6):
        node1.query(f"ALTER TABLE v ON CLUSTER both ATTACH PARTITION {partition} FROM other")
    assert node1.query(content) == "0\t[0]\n1\t[1]\n2\t[2]\n3\t[3]\n4\t[4]\n5\t[5]\n"
    part = node1.query(f"SELECT name FROM system.parts WHERE table = '{inner}' AND active AND partition = '5'").strip()
    node1.query(f"ALTER TABLE v ON CLUSTER both DETACH PART '{part}'")

    # One server is late. The queue executes one entry after the other, so the last one shows that all of them are done.
    node2.stop_clickhouse()
    for command in ("DROP PARTITION 0", "DETACH PARTITION 1", "REPLACE PARTITION 2 FROM other", "MOVE PARTITION 3 TO TABLE other"):
        node1.query(f"ALTER TABLE v ON CLUSTER both {command}", settings={"distributed_ddl_task_timeout": 0})
    assert node1.query_with_retry(content, retry_count=300, sleep_time=0.2, check_callback=lambda rows: rows == "2\t[2]\n4\t[4]\n")
    assert node1.query(content) == "2\t[2]\n4\t[4]\n"
    node1.query("INSERT INTO source SELECT number, 100 FROM numbers(4)")
    node2.start_clickhouse()
    node2.query("DROP TABLE IF EXISTS nothing ON CLUSTER both")
    node2.query(f"SYSTEM SYNC REPLICA `{inner}`")
    for node in (node1, node2):
        assert node.query(content) == "0\t[100]\n1\t[100]\n2\t[2,100]\n3\t[100]\n4\t[4]\n"

    # Through an alias of the view, while the inner table is not in the catalog of one server.
    execute_while_table_restarts(
        inner,
        "ALTER TABLE alias ON CLUSTER both DROP PARTITION 4",
        "SELECT count() FROM v WHERE p = 4",
        "0\n",
        "INSERT INTO source VALUES (4, 100)",
    )
    for node in (node1, node2):
        node.query(f"SYSTEM SYNC REPLICA `{inner}`")
        assert node.query(content) == "0\t[100]\n1\t[100]\n2\t[2,100]\n3\t[100]\n4\t[100]\n"

    # In a `Replicated` database with one shard. One command alone would not go through its log, except for MOVE PARTITION.
    for node in (node1, node2):
        node.query("CREATE DATABASE views ENGINE = Replicated('/clickhouse/databases/views', 's1', '{replica}')")
    node1.query("CREATE TABLE views.source (p UInt8, k UInt64) ENGINE = Null")
    node1.query(f"CREATE MATERIALIZED VIEW views.v ENGINE = SharedMergeTree PARTITION BY p ORDER BY k {settings} AS SELECT p, k FROM views.source")
    node1.query(f"CREATE TABLE views.other (p UInt8, k UInt64) ENGINE = SharedMergeTree PARTITION BY p ORDER BY k {settings}")
    content = content.replace("FROM v", "FROM views.v")
    node1.query("ALTER TABLE views.v ATTACH PARTITION 4 FROM default.other, ATTACH PARTITION 5 FROM default.other")
    node2.query("SYSTEM SYNC DATABASE REPLICA views")
    assert node1.query(content) == "4\t[4]\n5\t[5]\n"
    node2.query("DETACH DATABASE views SYNC")
    node1.query("ALTER TABLE views.v MOVE PARTITION 4 TO TABLE views.other", settings={"distributed_ddl_output_mode": "none_only_active"})
    node1.query("INSERT INTO views.source VALUES (4, 100)")
    node2.query("ATTACH DATABASE views")
    node2.query("SYSTEM SYNC DATABASE REPLICA views")
    assert node1.query(content) == "4\t[100]\n5\t[5]\n"
    # A command that changes the view itself reaches both servers.
    node1.query("ALTER TABLE views.v MODIFY COMMENT 'new'")
    node2.query("SYSTEM SYNC DATABASE REPLICA views")
    for node in (node1, node2):
        assert node.query("SELECT comment FROM system.tables WHERE database = 'views' AND name = 'v'") == "new\n"
    for node in (node2, node1):
        node.query("DROP DATABASE views SYNC")
    for table in ("alias", "v", "other", "source"):
        node1.query(f"DROP TABLE {table} ON CLUSTER both SYNC")


def test_another_server_executes_the_statement_meanwhile():
    """node1 stands before the commit of a statement with ON CLUSTER for longer than its session lives, for example because its virtual machine is
    frozen. node2 takes the statement over. When node1 goes on in a new session, Keeper refuses its commit, so the row that was inserted since
    stays. The statement is reported without an error."""
    node1.query(
        "CREATE TABLE taken ON CLUSTER both (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{uuid}/s1', '{replica}') ORDER BY k "
        "SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, "
        "shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    node1.query("INSERT INTO taken VALUES (1)")
    # So that node1 is the first one.
    node2.stop_clickhouse()
    failpoint = "FAILPOINT smt_drop_partition_pause_before_commit"
    node1.query(f"SYSTEM ENABLE {failpoint}")
    node1.query("ALTER TABLE taken ON CLUSTER both DROP PARTITION tuple()", settings={"distributed_ddl_task_timeout": 0})
    node1.query(f"SYSTEM WAIT {failpoint} PAUSE")
    node2.start_clickhouse()
    node1.query("SYSTEM RECONNECT ZOOKEEPER")
    count = "SELECT count() FROM taken"
    assert node2.query_with_retry(count, retry_count=300, sleep_time=0.2, check_callback=lambda rows: rows == "0\n") == "0\n"
    node2.query("INSERT INTO taken VALUES (2)")
    node1.query(f"SYSTEM DISABLE {failpoint}")

    # The queue executes one entry after the other, so this waits for the statement on both servers.
    node1.query("DROP TABLE IF EXISTS nothing ON CLUSTER both")
    for node in (node1, node2):
        node.query("SYSTEM SYNC REPLICA taken")
        assert node.query("SELECT k FROM taken") == "2\n"
    reports = "SELECT count() FROM system.distributed_ddl_queue WHERE query LIKE '%taken ON CLUSTER%DROP PARTITION%' AND status = 'Finished' AND exception_code = 0"
    assert node1.query(reports) == "2\n"
    node1.query("DROP TABLE taken ON CLUSTER both SYNC")


def test_replicas_in_two_shards_of_a_cluster():
    """The two servers have the same table, but the cluster lists them as two shards, so each one gets every statement. The first one executes it
    for both. The other one was down, and must not execute the old statements when it comes back."""
    node1.query(
        "CREATE TABLE sharded ON CLUSTER shards (p UInt8, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{uuid}/s1', '{replica}') "
        "PARTITION BY p ORDER BY p SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
    )
    node1.query("INSERT INTO sharded VALUES (1, 0), (2, 0)")
    node2.stop_clickhouse()
    rows = "SELECT p, v FROM sharded ORDER BY p"
    for command, expected in (("DROP PARTITION 2", "1\t0\n"), ("UPDATE v = v + 1 WHERE 1", "1\t1\n")):
        node1.query(f"ALTER TABLE sharded ON CLUSTER shards {command}", settings={"distributed_ddl_task_timeout": 0})
        assert node1.query_with_retry(rows, retry_count=300, sleep_time=0.2, check_callback=lambda result: result == expected) == expected
    node1.query("INSERT INTO sharded VALUES (2, 5)")
    node2.start_clickhouse()

    # The queue executes one entry after the other, so this waits for the statements on both servers.
    node1.query("DROP TABLE IF EXISTS nothing ON CLUSTER both")
    node1.query("SYSTEM SYNC REPLICA sharded")
    assert node1.query("SELECT count() FROM system.mutations WHERE table = 'sharded'") == "1\n"
    for node in (node1, node2):
        node.query("SYSTEM SYNC REPLICA sharded")
        assert node.query(rows) == "1\t1\n2\t5\n"
    node1.query("DROP TABLE sharded ON CLUSTER shards SYNC")


def test_another_server_wants_the_name_of_a_table_without_a_session():
    """Keeper has no memory for a new session of the table, but its server shows that it is alive. Another server that wants its name waits for
    the next sign, and does not get it."""
    path = "/clickhouse/tables/7b1d0a52-93c4-4e0f-8a56-2f6c1e9d3b70/s1"
    create = f"CREATE TABLE {{}} (k UInt64) ENGINE = SharedMergeTree('{path}', '1') ORDER BY k SETTINGS storage_policy = 's3'"
    node1.query(create.format("owner"))
    get_epoch = f"SELECT extract(value, 'epoch: ([0-9a-f]+)') FROM system.zookeeper WHERE path = '{path}/members' AND name = '1'"
    epoch = node1.query(get_epoch).strip()

    def wait_for(query, expected):
        node1.query_with_retry(query, retry_count=240, sleep_time=0.5, check_callback=lambda result: result.strip() == expected)
        assert node1.query(query).strip() == expected

    node1.query("SYSTEM ENABLE FAILPOINT smt_join_out_of_memory")
    node1.query("SYSTEM RECONNECT ZOOKEEPER")
    wait_for(f"SELECT version > 0 FROM system.zookeeper WHERE path = '{path}/epochs/{epoch}' AND name = 'alive'", "1")
    assert "its owner has shown up again" in node2.query_and_get_error(create.format("another"))
    node1.query("SYSTEM DISABLE FAILPOINT smt_join_out_of_memory")
    wait_for("SELECT is_readonly FROM system.replicas WHERE table = 'owner'", "0")
    assert node1.query(get_epoch).strip() == epoch
    node1.query("DROP TABLE owner SYNC")


def test_alter_of_a_table_with_its_own_disk():
    """The configuration of the server names a storage policy for all tables, and this table names a disk. The policy of the server was taken for
    a change of the storage, so every ALTER was refused."""
    config = "/etc/clickhouse-server/config.d/default_policy.xml"
    # The other tables of the server keep their disk.
    policy = "<other><volumes><main><disk>default</disk></main></volumes></other>"
    node1.exec_in_container(
        [
            "bash",
            "-c",
            f"echo '<clickhouse><storage_configuration><policies>{policy}</policies></storage_configuration>"
            f"<merge_tree><storage_policy>other</storage_policy></merge_tree></clickhouse>' > {config}",
        ]
    )
    try:
        node1.restart_clickhouse()
        node1.query(
            "CREATE TABLE a (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/8c2e4f60-1d7b-4a93-b5c8-0e6f9a3d7b21/s1', '1') ORDER BY k "
            "SETTINGS disk = 's3'"
        )
        for _ in range(2):
            node1.query("ALTER TABLE a MODIFY SETTING old_parts_lifetime = 100")
            node1.query("ALTER TABLE a ADD COLUMN IF NOT EXISTS v UInt64")
            node1.query("SYSTEM RESTART REPLICA a")
        assert "BAD_ARGUMENTS" in node1.query_and_get_error("ALTER TABLE a MODIFY SETTING disk = 'default'")
        assert "BAD_ARGUMENTS" in node1.query_and_get_error("ALTER TABLE a RESET SETTING disk")
        assert node1.query("SELECT name FROM system.columns WHERE database = 'default' AND table = 'a' ORDER BY name") == "k\nv\n"
        node1.query("DROP TABLE a SYNC")
    finally:
        node1.exec_in_container(["rm", "-f", config])
        node1.restart_clickhouse()


def test_keeper_is_too_old():
    """With an older Keeper, the other replicas would not see new rows, and no error would say so. So no table works with it, also not `t`, which
    the audit after the test needs again."""
    keepers = ["zoo1", "zoo2", "zoo3"]
    reason = "requires ClickHouse Keeper 26.10 or newer"

    def turn_flag(is_on):
        # A Keeper before version 26.10 does not have this flag. Since then, it is on by default.
        for i in range(1, 4):
            directory = os.path.join(f"{cluster.keeper_instance_dir_prefix}{i}", "config", f"keeper_config{i}.d")
            with open(os.path.join(directory, "list_with_options.yaml"), "w") as config:
                config.write(f"keeper_server:\n    feature_flags:\n        list_with_options: {int(is_on)}\n")
        cluster.kill_zookeeper_nodes(keepers)
        cluster.start_zookeeper_nodes(keepers)
        cluster.wait_zookeeper_nodes_to_start(keepers)

    def create(table, shard):
        return (
            f"CREATE TABLE {table} (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/5e0c7a14-2d8b-4f36-9b1e-c83f6a7d2e95/{shard}', '{{replica}}') "
            "ORDER BY k SETTINGS storage_policy = 's3', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        )

    def wait_for_all_tables(node, condition):
        query = f"SELECT count() > 0 AND countIf(NOT ({condition})) = 0 FROM system.replicas WHERE database = 'default'"
        node.query_with_retry(query, retry_count=240, sleep_time=0.5, check_callback=lambda result: result == "1\n")
        assert node.query(query) == "1\n"

    for node in (node1, node2):
        node.query(create("refused", "s1"))
    node1.query("INSERT INTO refused VALUES (1)")
    node2.query("SYSTEM SYNC REPLICA refused")

    turn_flag(False)
    # One server gets a new session, and the other one starts with such a Keeper.
    node2.restart_clickhouse()
    for node in (node1, node2):
        wait_for_all_tables(node, f"is_readonly AND position(zookeeper_exception, '{reason}') > 0")
        for statement in ("SELECT * FROM refused", "INSERT INTO refused VALUES (2)"):
            error = node.query_and_get_error(statement)
            assert "TABLE_IS_READ_ONLY" in error and reason in error
        error = node.query_and_get_error(create("another", "s2"))
        assert "SUPPORT_IS_DISABLED" in error and reason in error

    turn_flag(True)
    for node in (node1, node2):
        wait_for_all_tables(node, "NOT is_readonly")
    node1.query("INSERT INTO refused VALUES (2)")
    node2.query("SYSTEM SYNC REPLICA refused")
    for node in (node1, node2):
        assert node.query("SELECT sum(k) FROM refused") == "3\n"
    for node in (node2, node1):
        node.query("DROP TABLE refused SYNC")


def test_objects_of_dropped_tables_are_deleted():
    """The server that drops the last replica is killed in the middle, and the one that goes on is killed before it deletes the first
    objects. Tables that the tests above have dropped go, too. The table `t` stays, the audit after the test reads all of it."""
    uuid = "3b9d6c02-7a15-4e8b-a4d7-9c1f5e2a8b60"
    path = f"/clickhouse/tables/{uuid}/s1"
    config = "/etc/clickhouse-server/config.d/dropped_tables_lifetime.xml"
    setting = "shared_merge_tree_dropped_tables_lifetime"
    timeout = 180

    def wait_for(node, query, expected):
        node.query_with_retry(query, retry_count=timeout * 2, sleep_time=0.5, check_callback=lambda result: result.strip() == expected)
        assert node.query(query).strip() == expected

    def write_config(node, seconds):
        # The other setting counts after a restart, for the table that the server was dropping.
        delay = "<database_atomic_delay_before_drop_table_sec>0</database_atomic_delay_before_drop_table_sec>"
        node.exec_in_container(["bash", "-c", f"echo '<clickhouse><{setting}>{seconds}</{setting}>{delay}</clickhouse>' > {config}"])

    def reload_config(node, seconds):
        node.query("SYSTEM RELOAD CONFIG")
        assert node.query(f"SELECT value FROM system.server_settings WHERE name = '{setting}'") == f"{seconds}\n"

    def count_objects():
        objects = cluster.minio_client.list_objects(cluster.minio_bucket, "data/", recursive=True)
        return sum(f"/{incarnation}/" in item.object_name for item in objects)

    def wait_for_deletion(node, expected):
        """Until only these dropped tables have objects of parts."""
        incarnations = node.query("SELECT incarnation FROM system.shared_merge_tree_dropped").split()
        assert len(incarnations) == 26
        end = time.monotonic() + timeout
        while True:
            objects = cluster.minio_client.list_objects(cluster.minio_bucket, "data/", recursive=True)
            names = [item.object_name for item in objects if "/recovery/" not in item.object_name]
            if {i for i in incarnations if any(f"/{i}/" in name for name in names)} == expected:
                return
            assert time.monotonic() < end
            time.sleep(0.1)

    def create(name, table_path):
        for node in (node1, node2):
            node.query(
                f"CREATE TABLE {name} (k UInt64) ENGINE = SharedMergeTree('{table_path}', '{{replica}}') ORDER BY k SETTINGS "
                "storage_policy = 's3', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
            )

    def incarnation_of():
        return f"SELECT substring(name, 7) FROM system.zookeeper WHERE path = '{path}' AND name LIKE 'table-%'"

    create("x", path)
    incarnation = node1.query(incarnation_of()).strip()
    dropped = f"SELECT state, last_error LIKE '%that says that it was dropped%' FROM system.shared_merge_tree_dropped WHERE incarnation = '{incarnation}'"
    for k in range(3):
        node1.query(f"INSERT INTO x VALUES ({k})")
    # A table that can be recovered has more objects here from the beginning.
    recovery = f"data/recovery/{incarnation}/start-0000000001"
    cluster.minio_client.put_object(cluster.minio_bucket, recovery, io.BytesIO(b"x"), 1)
    assert count_objects() == 5
    node2.query("DROP TABLE x SYNC")

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        node1.query("SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_cleanup")
        drop = pool.submit(node1.query_and_get_answer_with_error, "DROP TABLE x SYNC")
        wait_for(node2, dropped, "removing records\t0")
        node1.stop_clickhouse(kill=True)
        drop.result()

    # The time has passed, but the other server neither finishes the drop nor deletes anything: the last records of a table that can be
    # recovered may be only in Keeper.
    write_config(node2, 0)
    reload_config(node2, 0)
    wait_for(node2, dropped, "removing records\t1")
    wait_for_deletion(node2, {incarnation})
    assert node2.query(f"SELECT count() FROM system.zookeeper WHERE path = '{path}' AND name = 'dropping-{incarnation}'") == "1\n"
    assert count_objects() == 5

    # Now it goes on. It leaves the parent, because it does not know who has created it.
    node2.query("SYSTEM ENABLE FAILPOINT smt_dropped_table_pause_before_delete")
    cluster.minio_client.remove_object(cluster.minio_bucket, recovery)
    node2.query("SYSTEM WAIT FAILPOINT smt_dropped_table_pause_before_delete PAUSE")
    assert node2.query(f"SELECT numChildren FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '{uuid}'") == "0\n"
    assert count_objects() == 4
    node2.stop_clickhouse(kill=True)

    # Its lease ends with its session. The registrations stay for a day, with the marker of each table, because an upload can be late.
    write_config(node1, 0)
    node1.start_clickhouse()
    wait_for_deletion(node1, set())
    assert count_objects() == 1
    assert node1.query(dropped) == "deleting objects\t0\n"
    wait_for(node1, "SELECT count() FROM system.dropped_tables WHERE table = 'x'", "0")
    node2.start_clickhouse()

    # Nothing goes before the time has passed.
    for node in (node1, node2):
        node.exec_in_container(["rm", config])
        reload_config(node, 86400)
    # The audit does not expect two dropped tables with one path.
    path = f"/clickhouse/tables/{uuid}/s2"
    create("y", path)
    incarnation = node1.query(incarnation_of()).strip()
    node1.query("INSERT INTO y VALUES (1)")
    for node in (node1, node2):
        node.query("DROP TABLE y SYNC")
    assert node1.query(f"SELECT path, state, last_error FROM system.shared_merge_tree_dropped WHERE incarnation = '{incarnation}'") == f"{path}\tdeleting objects\t\n"
    assert count_objects() == 2
