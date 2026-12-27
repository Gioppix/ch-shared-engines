import concurrent.futures
import time

import pytest

from helpers.cluster import ClickHouseCluster

# What the tests of this file leave behind, all of them up to this one: dropped tables, and their objects. That is one marker for
# each dropped table, one object for each part that was written, nothing else. The audit after each test compares these numbers.
RETAINED = {
    "test_backup_of_replicas_at_different_positions": (2, 7),
    "test_replicated_database": (3, 10),
    "test_drop_replica_of_a_database": (8, 19),
    "test_deletion_is_switched_off": (9, 21),
}

cluster = ClickHouseCluster(__file__)

for replica in (1, 2):
    cluster.add_instance(
        f"node{replica}",
        main_configs=["configs/storage.xml", "configs/cluster.xml"],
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


def test_backup_of_replicas_at_different_positions():
    """Both replicas take part in the BACKUP, but one of them has applied less of the log. The backup has the parts of one position:
    the sources of a merge together with its result would be the same rows twice."""
    # The default form of a path, which the audit expects of a dropped table.
    path = "/clickhouse/tables/0d9c4b7e-6a15-4f3c-8b2d-1e7f5a9c3b20/s1"
    for node in (node1, node2):
        node.query(
            f"CREATE TABLE b (k UInt64) ENGINE = SharedMergeTree('{path}', '{{replica}}') "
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

    # Each replica drops its own table, and the last one the data. The statement does not wait for the end of this on node2.
    node1.query("DROP TABLE r.t SYNC")
    nodes = f"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '{uuid}'"
    node1.query_with_retry(nodes, retry_count=60, sleep_time=1, check_callback=lambda result: result == "0\n")
    assert node1.query(nodes) == "0\n"

    for node in (node1, node2):
        node.query("DROP DATABASE r SYNC")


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
    for number, (database, shard, _, on_node1) in enumerate(databases):
        node2.query(f"DROP DATABASE {database} SYNC")
        if database == "same_shard":
            # The way back for node2.
            node2.query(f"CREATE DATABASE {database} ENGINE = Replicated('/clickhouse/databases/{database}', '{shard}', '{{replica}}')")
            node2.query(f"SYSTEM SYNC DATABASE REPLICA {database}")
            assert node2.query(f"SELECT k FROM {database}.t") == "1\n"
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
