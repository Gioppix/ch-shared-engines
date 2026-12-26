import concurrent.futures

import pytest

from helpers.cluster import ClickHouseCluster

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
    merge them as soon as the session of the dead server has ended. The tables stay for the audit of the object storage."""
    for node in (node1, node2):
        node.query(
            "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/merge/t', '{replica}') "
            "ORDER BY k SETTINGS storage_policy = 's3'"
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

    def create_database(node, replica):
        node.query(f"CREATE DATABASE r ENGINE = Replicated('/clickhouse/databases/r', 's1', '{replica}')")

    create_database(node1, "r1")
    create_database(node2, "r2")
    node1.query("CREATE TABLE r.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3'")
    node1.query("INSERT INTO r.t VALUES (1)")
    node2.query("INSERT INTO r.t VALUES (2)")
    for node in (node1, node2):
        node.query("SYSTEM SYNC REPLICA r.t")
        assert node.query("SELECT k FROM r.t ORDER BY k") == "1\n2\n"

    path = node1.query("SELECT zookeeper_path FROM system.replicas WHERE database = 'r' AND table = 't'").strip()
    members = f"SELECT name FROM system.zookeeper WHERE path = '{path}/members' ORDER BY name"
    assert node1.query(members) == "r1\nr2\n"

    node2.query("DROP DATABASE r SYNC")
    assert node1.query(members) == "r1\n"
    create_database(node2, "r2")
    node2.query("SYSTEM SYNC DATABASE REPLICA r")
    assert node1.query(members) == "r1\nr2\n"
    assert node2.query("SELECT k FROM r.t ORDER BY k") == "1\n2\n"

    # Each replica drops its own table, and the last one the data.
    uuid = path.split("/")[-2]
    node1.query("DROP TABLE r.t SYNC")
    assert node1.query(f"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '{uuid}'") == "0\n"

    for node in (node1, node2):
        node.query("DROP DATABASE r SYNC")
