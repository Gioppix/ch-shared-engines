"""Keeper loses everything, and `SYSTEM RESTORE REPLICA` brings the table back from the object storage."""

import concurrent.futures
import io
import re
import time

import pytest
from kazoo.exceptions import NoNodeError, NotEmptyError

from helpers.cluster import ClickHouseCluster
from helpers.network import PartitionManager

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

ROWS = "SELECT p, k, v, extra FROM t ORDER BY ALL"


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def lose_keeper():
    keepers = ["zoo1", "zoo2", "zoo3"]
    for node in (node1, node2):
        node.stop_clickhouse(kill=True)
    for keeper in keepers:
        cluster.exec_in_container(cluster.get_container_id(keeper), ["bash", "-c", "rm -rf /var/lib/clickhouse-keeper/*"], user="root")
    cluster.kill_zookeeper_nodes(keepers)
    cluster.start_zookeeper_nodes(keepers)
    cluster.wait_zookeeper_nodes_to_start(keepers)
    for node in (node1, node2):
        node.start_clickhouse()


def delete_nodes(zk, path):
    """The servers go on writing below it, also between the list of the children and the deletion of their parent."""
    deadline = time.monotonic() + 120
    while zk.exists(path):
        try:
            zk.delete(path, recursive=True)
        except (NoNodeError, NotEmptyError):
            assert time.monotonic() < deadline, f"{path} is still there"


def lose_nodes():
    """The servers keep running, although the runbook says to stop them. An empty Keeper refuses their sessions, because they have seen newer
    transactions, so this one only loses its nodes."""
    zk = cluster.get_kazoo_client("zoo1")
    for name in zk.get_children("/"):
        if name not in ("keeper", "zookeeper"):
            delete_nodes(zk, f"/{name}")
    zk.stop()
    zk.close()
    for node in (node1, node2):
        # The nodes do not go all at once, so the server can have seen some of them, and then it names another reason.
        readonly = "SELECT is_readonly FROM system.replicas WHERE table = 't'"
        assert node.query_with_retry(readonly, check_callback=lambda result: result == "1\n", retry_count=200, sleep_time=0.5) == "1\n"
        assert "Nothing was recovered" in node.query_and_get_error("SYSTEM RESTORE REPLICA t FORCE")
        node.query("DETACH TABLE t")
        node.query("ATTACH TABLE t")


def bring_back_after_drop():
    """As if the lost table had been dropped, and as if a later version had brought it back as the present one."""
    present = node1.query("SELECT substring(name, 7) FROM system.zookeeper WHERE path = '/clickhouse/tables/t' AND name LIKE 'table-%'").strip()

    def read(name):
        return cluster.minio_client.get_object(cluster.minio_bucket, f"data/recovery/{name}").read().decode()

    def write(name, text):
        cluster.minio_client.put_object(cluster.minio_bucket, f"data/recovery/{name}", io.BytesIO(text.encode()), len(text))

    lost, root_id = re.search(r"^predecessor: ([0-9a-f]{32})\t([0-9a-f]{32})\t", read(f"{present}/predecessors"), re.M).groups()
    end = read(f"{lost}/end")
    assert f"successor: {present}\n" in end
    write(f"{lost}/after-drop", end)
    write(f"{lost}/end", f"format version: 1\ndecision: dropped\nroot id: {root_id}\n")

    def put_back():
        write(f"{lost}/end", end)
        cluster.minio_client.remove_object(cluster.minio_bucket, f"data/recovery/{lost}/after-drop")

    return put_back


def restore():
    """The servers have stopped less than five minutes ago, and both restore the table at the same time."""
    for node in (node1, node2):
        assert "TABLE_IS_READ_ONLY" in node.query_and_get_error("INSERT INTO t VALUES (9, 9, '', 0)")
        empty = "CREATE TABLE empty (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/t', 'empty{replica}') ORDER BY k SETTINGS storage_policy = 's3'"
        assert "still has the data of the table" in node.query_and_get_error(empty)
    assert "It seems to be there under another Keeper" in node1.query_and_get_error("SYSTEM RESTORE REPLICA t")
    assert node1.query("SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = 't'", ignore_error=True) in ("", "0\n")
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        for result in [pool.submit(node.query, "SYSTEM RESTORE REPLICA t FORCE") for node in (node1, node2)]:
            result.result()


def test_keeper_is_lost_twice():
    for node in (node1, node2):
        node.query(
            "CREATE TABLE t (p UInt8, k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/t', '{replica}') "
            # With such a long period, only statements write the log to the object storage.
            "PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000, "
            "enable_block_number_column = 1, enable_block_offset_column = 1"
        )
    insert = "INSERT INTO t (p, k, v) SELECT 1, number, 'a' FROM numbers(10)"
    node1.query(insert, settings={"insert_deduplication_token": "first"})
    node2.query("INSERT INTO t SELECT 1, number + 10, 'b' FROM numbers(10)")
    node1.query("INSERT INTO t SELECT 2, number, 'c' FROM numbers(10)")
    node1.query("OPTIMIZE TABLE t PARTITION 1 FINAL")
    node1.query("ALTER TABLE t DETACH PARTITION 2")
    node1.query("INSERT INTO t SELECT 3, number, 'd' FROM numbers(10)")
    node1.query("ALTER TABLE t ADD COLUMN extra UInt64 DEFAULT 5")
    node1.query("ALTER TABLE t DELETE WHERE k = 3", settings={"mutations_sync": 2})
    # It returns when the object storage has everything before it, too.
    node1.query("ALTER TABLE t MODIFY COLUMN extra UInt64 DEFAULT 6", settings={"alter_sync": 2})
    expected = node1.query(ROWS)
    assert expected.count("\n") == 28
    # The object storage does not know that these were committed.
    node1.query("INSERT INTO t SELECT 1, number, 'h', 7 FROM numbers(10)")
    unconfirmed = "INSERT INTO t (p, k, v, extra) SETTINGS insert_deduplication_token = 'unconfirmed' SELECT 4, number, 'i', 8 FROM numbers(10)"
    node2.query(unconfirmed)
    # Before it returns, this `ALTER` writes the log to the object storage itself. It cannot, but the other server uses its column already.
    alter = "ALTER TABLE t ADD COLUMN late UInt8 DEFAULT 1"
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    with PartitionManager() as network:
        network.add_rule(
            {
                "instance": node1,
                "chain": "OUTPUT",
                "protocol": "tcp",
                "destination_port": cluster.minio_port,
                "action": "REJECT --reject-with tcp-reset",
            }
        )
        unfinished = pool.submit(node1.query_and_get_error, alter)
        has_column = "SELECT count() FROM system.columns WHERE table = 't' AND name = 'late'"
        assert node2.query_with_retry(has_column, check_callback=lambda result: result == "1\n", retry_count=120, sleep_time=0.5) == "1\n"
        node2.query("INSERT INTO t SELECT 5, number, 'j', 9, 2 FROM numbers(10)")
        node1.stop_clickhouse(kill=True)

    for attempt, lose in enumerate((lose_keeper, lose_nodes)):
        lose()
        restore()
        for node in (node1, node2):
            node.query_with_retry("SYSTEM SYNC REPLICA t", retry_count=60, sleep_time=1)
            assert node.query(ROWS) == expected
            # Also after the second loss, although nothing knows their epochs any more. The copies of the slower server are not among them.
            detached = "SELECT partition_id, reason, count() FROM system.detached_parts WHERE table = 't' GROUP BY ALL ORDER BY ALL"
            assert node.query(detached) == "1\tunconfirmed\t1\n2\t\t1\n4\tunconfirmed\t1\n5\tunconfirmed\t1\n"

        # The tokens are still known, and everything that changes the table works.
        node2.query(insert, settings={"insert_deduplication_token": "first"})
        assert node2.query(ROWS) == expected
        # Another block each time, otherwise it is a duplicate of the one before the second loss.
        node2.query(f"INSERT INTO t VALUES (3, 100, 'f', {attempt})")
        # The other columns stay where they are, in the objects of the table before.
        node1.query("ALTER TABLE t UPDATE extra = extra WHERE 1", settings={"mutations_sync": 2})
        assert node2.query(f"{ROWS.replace('ORDER', 'WHERE k != 100 ORDER')}") == expected
        node1.query("OPTIMIZE TABLE t FINAL", settings={"alter_sync": 2})
        node1.query("ALTER TABLE t UPDATE v = 'g' WHERE k = 100", settings={"mutations_sync": 2})
        assert node1.query("SELECT v FROM t WHERE k = 100") == "g\n"
        node1.query("ALTER TABLE t DELETE WHERE k = 100", settings={"mutations_sync": 2})
        assert node1.query(ROWS) == expected
        if attempt == 0:
            put_back = bring_back_after_drop()

    unfinished.result()
    pool.shutdown()
    node2.query("ALTER TABLE t ATTACH PARTITION 2")
    assert node2.query("SELECT count() FROM t WHERE p = 2") == "10\n"

    def attach(partition):
        name = node1.query(f"SELECT name FROM system.detached_parts WHERE table = 't' AND partition_id = '{partition}'").strip()
        return f"ALTER TABLE t ATTACH PART '{name}' SETTINGS allow_attach_unconfirmed_parts = 1"

    node1.query(attach(4))
    # The client repeats it only now.
    node1.query(unconfirmed)
    assert node1.query("SELECT count(), sum(extra) FROM t WHERE p = 4") == "10\t80\n"
    assert "because an ALTER was lost" in node1.query_and_get_error(attach(5))
    node1.query(alter)
    node1.query(attach(5))
    assert node1.query("SELECT count(), sum(late) FROM t WHERE p = 5") == "10\t20\n"
    # The audit after the test knows only what this version writes.
    put_back()


def test_replicated_database():
    """A server that has missed a `CREATE TABLE` repeats it after `SYSTEM RESTORE DATABASE REPLICA`. Then the table must not begin again empty."""
    for node in (node1, node2):
        # `lose_nodes` has deleted the node of the session, too, and then the next commit fails once.
        node.query("SYSTEM RECONNECT ZOOKEEPER")
        node.query("CREATE DATABASE db ENGINE = Replicated('/clickhouse/databases/db', 's', '{replica}')")
    node2.stop_clickhouse(kill=True)
    node1.query(
        "CREATE TABLE db.t (k UInt64) ENGINE = SharedMergeTree PARTITION BY k ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000",
        settings={"distributed_ddl_task_timeout": 0},
    )
    node1.query("INSERT INTO db.t VALUES (1), (2)")
    # It returns when the object storage has everything before it, too.
    node1.query("ALTER TABLE db.t DROP PARTITION 2")

    lose_keeper()
    assert "Then use SYSTEM RESTORE DATABASE REPLICA db first" in node1.query_and_get_error("SYSTEM RESTORE REPLICA db.t FORCE")
    for node in (node1, node2):
        node.query("SYSTEM RESTORE DATABASE REPLICA db")
    node2.wait_for_log_line("Cannot create a table at .* because the object storage still has the data of the table")
    node1.query("SYSTEM RESTORE REPLICA db.t FORCE")
    node2.query("SYSTEM SYNC DATABASE REPLICA db")
    for node in (node1, node2):
        assert node.query("SELECT k FROM db.t") == "1\n"
    node2.query("INSERT INTO db.t VALUES (3)")
    node1.query("SYSTEM SYNC REPLICA db.t")
    assert node1.query("SELECT k FROM db.t ORDER BY k") == "1\n3\n"

    # The table of the other test was lost, too.
    for node in (node1, node2):
        for table in node.query("SELECT name FROM system.tables WHERE database = 'default' AND engine = 'SharedMergeTree'").split():
            node.query(f"SYSTEM RESTORE REPLICA {table} FORCE")
