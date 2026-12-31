import time

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

for replica in (1, 2):
    cluster.add_instance(
        f"node{replica}",
        main_configs=["configs/storage.xml", "configs/session_timeout.xml", "configs/without_recovery.xml"],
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


def test_wait_for_the_timeout_granted_by_keeper():
    """A server that asks Keeper for a session of 3 seconds gets one of 10 seconds. Its replica can come back within the
    granted time, so nobody may take or remove the name before that."""
    path = "/clickhouse/tables/session_timeout/t"
    for node in (node1, node2):
        node.query(
            f"CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('{path}', '{{replica}}') "
            "ORDER BY k SETTINGS storage_policy = 's3'"
        )
        assert node.contains_in_log("Server adjusted requested session timeout from 3000 ms to 10000 ms")

    epoch = node1.query(
        f"SELECT extract(value, 'epoch: ([0-9a-f]+)') FROM system.zookeeper WHERE path = '{path}/members' AND name = '2'"
    ).strip()
    assert (
        node1.query(
            f"SELECT extract(value, 'session timeout: ([0-9]+)') FROM system.zookeeper WHERE path = '{path}/epochs' AND name = '{epoch}'"
        )
        == "10000\n"
    )

    drop = "SYSTEM DROP REPLICA '2' FROM TABLE t"
    assert "TABLE_WAS_NOT_DROPPED" in node1.query_and_get_error(drop)
    node2.stop_clickhouse(kill=True)

    node1.query_with_retry(
        f"SELECT countIf(name = 'active') FROM system.zookeeper WHERE path = '{path}/epochs/{epoch}'",
        retry_count=120,
        sleep_time=0.5,
        check_callback=lambda count: count == "0\n",
    )
    start = time.monotonic()
    node1.query(drop)
    # The timeout of the session, and a third of it for the next sign of life.
    assert time.monotonic() - start >= 13.3
    assert node1.query(f"SELECT name FROM system.zookeeper WHERE path = '{path}/members'") == "1\n"

    node2.start_clickhouse()
    assert node2.query("SELECT is_readonly FROM system.replicas WHERE table = 't'") == "1\n"
    for node in (node2, node1):
        node.query("DROP TABLE t SYNC")
