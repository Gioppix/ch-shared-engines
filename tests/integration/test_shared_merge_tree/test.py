import concurrent.futures
import time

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

# For the audit after each test: how many dropped tables the tests of this module have left behind so far, and how many objects of
# them, the marker of each table included.
RETAINED = {"test_deletion_is_switched_off": (1, 2)}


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
            "ORDER BY k SETTINGS storage_policy = 's3', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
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
