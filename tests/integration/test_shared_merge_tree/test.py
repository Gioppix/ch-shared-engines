import concurrent.futures

import pytest

from helpers.cluster import ClickHouseCluster

# What the tests of this file leave behind, all of them up to this one: dropped tables, and their objects. That is one marker for
# each dropped table, one object for each part that was written, nothing else. The audit after each test compares these numbers.
RETAINED = {
    "test_replicated_database": (1, 3),
    "test_drop_replica_of_a_database": (6, 12),
}

cluster = ClickHouseCluster(__file__)

for replica in (1, 2):
    cluster.add_instance(
        f"node{replica}",
        main_configs=["configs/storage.xml"],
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
