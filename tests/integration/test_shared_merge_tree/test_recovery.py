"""Tables that can be recovered from the object storage. They stay after a test, because the audit reads all that is stored about them."""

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


def test_statement_is_reported_when_it_can_be_recovered():
    """The server that has committed the `TRUNCATE` of a `Replicated` database dies before the object storage has the entry of the log. The
    other replica of the shard writes it and reports the statement, and the first one does that after its restart. Nobody executes
    it again, so the row that was inserted later stays."""
    database = "/clickhouse/databases/recovery"
    for node in (node1, node2):
        node.query(f"CREATE DATABASE recovery ENGINE = Replicated('{database}', 's1', '{{replica}}')")
    # With such a long period, only statements write the log to the object storage.
    node1.query(
        "CREATE TABLE recovery.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3', "
        "shared_merge_tree_recovery_period_seconds = 10000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    node1.query("INSERT INTO recovery.t VALUES (1)")

    last_entry = f"SELECT max(name) FROM system.zookeeper WHERE path = '{database}/log'"
    before = node2.query(last_entry).strip()
    failpoint = "FAILPOINT smt_recovery_throw_before_position"
    for node in (node1, node2):
        node.query(f"SYSTEM ENABLE {failpoint}")

    def wait_for(query, expected):
        node2.query_with_retry(query, retry_count=600, sleep_time=0.2, check_callback=lambda result: result == expected)
        assert node2.query(query) == expected

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        truncate = pool.submit(node1.query_and_get_error, "TRUNCATE TABLE recovery.t")
        wait_for(f"SELECT max(name) != '{before}' FROM system.zookeeper WHERE path = '{database}/log'", "1\n")
        entry = f"{database}/log/{node2.query(last_entry).strip()}"
        wait_for(f"SELECT count() FROM system.zookeeper WHERE path = '{entry}' AND name = 'committed'", "1\n")
        node1.stop_clickhouse(kill=True)
        truncate.result()

        insert = pool.submit(node2.query, "INSERT INTO recovery.t VALUES (2)")
        wait_for("SELECT k FROM recovery.t", "2\n")
        reports = f"SELECT name FROM system.zookeeper WHERE path = '{entry}/finished' ORDER BY name"
        assert node2.query(reports) == ""
        node2.query(f"SYSTEM DISABLE {failpoint}")
        insert.result()

    wait_for(reports, "s1|2\n")
    node1.start_clickhouse()
    wait_for(reports, "s1|1\ns1|2\n")
    node1.query_with_retry("SYSTEM SYNC REPLICA recovery.t", retry_count=60, sleep_time=1)
    assert node1.query("SELECT k FROM recovery.t") == "2\n"
