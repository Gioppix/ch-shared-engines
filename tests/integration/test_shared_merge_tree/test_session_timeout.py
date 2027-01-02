import os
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


def turn_flag(is_on):
    """A Keeper before version 26.10 does not have the feature flag `list_with_options`. Since then, it is on by default."""
    keepers = ["zoo1", "zoo2", "zoo3"]
    for i in range(1, 4):
        directory = os.path.join(f"{cluster.keeper_instance_dir_prefix}{i}", "config", f"keeper_config{i}.d")
        with open(os.path.join(directory, "list_with_options.yaml"), "w") as config:
            config.write(f"keeper_server:\n    feature_flags:\n        list_with_options: {int(is_on)}\n")
    cluster.kill_zookeeper_nodes(keepers)
    cluster.start_zookeeper_nodes(keepers)
    cluster.wait_zookeeper_nodes_to_start(keepers)


def test_keeper_is_too_old():
    """With an older Keeper, the other replicas would not see new rows, and no error would say so. So a table does not work with it at all."""

    def create(table):
        return (
            f"CREATE TABLE {table} (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/old_keeper/{table}', '{{replica}}') "
            "ORDER BY k SETTINGS storage_policy = 's3'"
        )

    def wait_for(node, condition):
        query = f"SELECT {condition} FROM system.replicas WHERE table = 't'"
        assert node.query_with_retry(query, retry_count=240, sleep_time=0.5, check_callback=lambda result: result == "1\n") == "1\n"

    for node in (node1, node2):
        node.query(create("t"))
    node1.query("INSERT INTO t VALUES (1)")
    node2.query("SYSTEM SYNC REPLICA t")

    turn_flag(False)
    # One server gets a new session, and the other one starts with such a Keeper.
    node2.restart_clickhouse()
    reason = "requires ClickHouse Keeper 26.10 or newer"
    for node in (node1, node2):
        wait_for(node, f"is_readonly AND position(zookeeper_exception, '{reason}') > 0")
        for statement in ("SELECT * FROM t", "INSERT INTO t VALUES (2)"):
            error = node.query_and_get_error(statement)
            assert "TABLE_IS_READ_ONLY" in error and reason in error
        error = node.query_and_get_error(create("another"))
        assert "SUPPORT_IS_DISABLED" in error and reason in error

    turn_flag(True)
    for node in (node1, node2):
        wait_for(node, "NOT is_readonly")
    node1.query("INSERT INTO t VALUES (2)")
    node2.query_with_retry("SELECT sum(k) FROM t", retry_count=240, sleep_time=0.5, check_callback=lambda result: result == "3\n")
    assert node2.query("SELECT sum(k) FROM t") == "3\n"
    for node in (node2, node1):
        node.query("DROP TABLE t SYNC")
