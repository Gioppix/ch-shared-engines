"""Tables that can be recovered from the object storage. They stay after a test, because the audit reads all that is stored about them."""

import concurrent.futures

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

for replica in (1, 2, 3):
    cluster.add_instance(
        f"node{replica}",
        main_configs=["configs/storage.xml"],
        macros={"replica": str(replica), "one": "one_table" if replica < 3 else "own_table"},
        with_minio=True,
        with_zookeeper=True,
        keeper_required_feature_flags=["multi_read", "check_not_exists", "create_if_not_exists", "check_stat"],
        stay_alive=True,
    )

node1 = cluster.instances["node1"]
node2 = cluster.instances["node2"]
node3 = cluster.instances["node3"]


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def wait_for(node, query, expected):
    result = node.query_with_retry(query, retry_count=600, sleep_time=0.2, check_callback=lambda value: value == expected)
    assert result == expected
    assert node.query(query) == expected


def test_statement_is_reported_when_it_can_be_recovered():
    """The initiator dies before it confirms the recovery position. Its peer can finish the report.
    Neither server may repeat the `TRUNCATE` and remove a row inserted after it."""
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

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        truncate = pool.submit(node1.query_and_get_error, "TRUNCATE TABLE recovery.t")
        wait_for(node2, f"SELECT max(name) != '{before}' FROM system.zookeeper WHERE path = '{database}/log'", "1\n")
        entry = f"{database}/log/{node2.query(last_entry).strip()}"
        wait_for(node2, f"SELECT count() FROM system.zookeeper WHERE path = '{entry}' AND name = 'committed'", "1\n")
        node1.stop_clickhouse(kill=True)
        truncate.result()

        insert = pool.submit(node2.query, "INSERT INTO recovery.t VALUES (2)")
        wait_for(node2, "SELECT k FROM recovery.t", "2\n")
        reports = f"SELECT name FROM system.zookeeper WHERE path = '{entry}/finished' ORDER BY name"
        assert node2.query(reports) == ""
        node2.query(f"SYSTEM DISABLE {failpoint}")
        insert.result()

    wait_for(node2, reports, "s1|2\n")
    node1.start_clickhouse()
    wait_for(node2, reports, "s1|1\ns1|2\n")
    node1.query_with_retry("SYSTEM SYNC REPLICA recovery.t", retry_count=60, sleep_time=1)
    assert node1.query("SELECT k FROM recovery.t") == "2\n"


def test_only_replica_of_a_shard_restarts_before_reporting():
    """The second shard has no other replica to finish its report while it is down."""
    database = "/clickhouse/databases/two_shards"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE two_shards ENGINE = Replicated('{database}', 's{shard}', '{{replica}}')")
    node1.query(
        "CREATE TABLE two_shards.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3', "
        "shared_merge_tree_recovery_period_seconds = 10000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    )
    for node in (node1, node2):
        node.query("INSERT INTO two_shards.t VALUES (1)")

    node2.query("SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        truncate = pool.submit(node1.query, "TRUNCATE TABLE two_shards.t", settings={"distributed_ddl_output_mode": "throw"})
        wait_for(node2, "SELECT count() FROM two_shards.t", "0\n")
        entry = node1.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{database}/log'").strip()
        reports = f"SELECT name FROM system.zookeeper WHERE path = '{database}/log/{entry}/finished' ORDER BY name"
        wait_for(node1, reports + " LIMIT 1", "s1|1\n")
        node2.query("INSERT INTO two_shards.t VALUES (2)")
        node2.stop_clickhouse(kill=True)
        try:
            assert node1.query(reports) == "s1|1\n"
            assert not truncate.done()
        finally:
            node2.start_clickhouse()
        truncate.result()

    assert node1.query(reports) == "s1|1\ns2|2\n"
    assert node1.query("SELECT count() FROM two_shards.t") == "0\n"
    node2.query_with_retry("SYSTEM SYNC REPLICA two_shards.t", retry_count=60, sleep_time=1)
    assert node2.query("SELECT k FROM two_shards.t") == "2\n"


def sync_database(node, database):
    node.query_with_retry(f"SYSTEM SYNC DATABASE REPLICA {database}", retry_count=60, sleep_time=1)


def test_each_shard_executes_an_update_once():
    """`v = v + 1` adds 2 if a shard executes the statement twice, and nothing if the statement is lost."""
    path = "/clickhouse/databases/updates"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE updates ENGINE = Replicated('{path}', 's{shard}', '{{replica}}')")
    node1.query(
        "CREATE TABLE updates.t (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    for node in (node1, node2):
        node.query("INSERT INTO updates.t VALUES (1, 0, 'a')")

    update = "ALTER TABLE updates.t UPDATE v = v + 1 WHERE 1"
    # A statement returns when its own shard has executed it.
    settings = {"distributed_ddl_task_timeout": 0}

    def check(updates):
        for node in (node1, node2):
            sync_database(node, "updates")
            wait_for(node, "SELECT count() FROM system.mutations WHERE database = 'updates' AND NOT is_done", "0\n")
            assert node.query("SELECT v FROM updates.t") == f"{updates}\n"
        entry = node1.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{path}/log'").strip()
        reports = f"SELECT name FROM system.zookeeper WHERE path = '{path}/log/{entry}/finished' ORDER BY name"
        wait_for(node1, reports, "s1|1\ns2|2\n")

    # The other shard is down.
    node2.stop_clickhouse(kill=True)
    node1.query(update, settings=settings)
    node1.query("ALTER TABLE updates.t ADD COLUMN c UInt64 DEFAULT v * 10", settings=settings)
    node1.query("ALTER TABLE updates.t MODIFY COLUMN s LowCardinality(String)", settings=settings)
    node2.start_clickhouse()
    check(1)
    for node in (node1, node2):
        assert node.query("SELECT *, toTypeName(s) FROM updates.t") == "1\t1\ta\t10\tLowCardinality(String)\n"

    # It dies before its commit.
    node2.query("SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit")
    node1.query(update, settings=settings)
    node2.query("SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE")
    node2.stop_clickhouse(kill=True)
    node2.start_clickhouse()
    check(2)

    # It dies after its commit, before the report.
    node2.query("SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position")
    node1.query(update, settings=settings)
    wait_for(node2, "SELECT v FROM updates.t", "3\n")
    node2.stop_clickhouse(kill=True)
    node2.start_clickhouse()
    check(3)

    # The server that got the statement dies there.
    node1.query("SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(node1.query_and_get_error, update, settings=settings)
        wait_for(node2, "SELECT v FROM updates.t", "4\n")
        node1.stop_clickhouse(kill=True)
        result.result()
    node1.start_clickhouse()
    check(4)

    # The database is stopped there, and started again.
    node2.query("SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position")
    node1.query(update, settings=settings)
    wait_for(node2, "SELECT v FROM updates.t", "5\n")
    node2.query("DETACH DATABASE updates SYNC")
    node2.query("SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position")
    node2.query("ATTACH DATABASE updates")
    check(5)


def test_shard_cannot_execute_an_alter_yet():
    """A replica of the database gives up after some errors and skips the entry. It must not do that if its shard would lose the change."""
    path = "/clickhouse/databases/obstacle"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(
            f"CREATE DATABASE obstacle ENGINE = Replicated('{path}', 's{shard}', '{{replica}}') "
            "SETTINGS max_retries_before_automatic_recovery = 2"
        )
    node1.query(
        "CREATE TABLE obstacle.t (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    for node in (node1, node2):
        node.query("INSERT INTO obstacle.t VALUES (1, 0, 'a')")

    settings = {"distributed_ddl_task_timeout": 0, "lock_acquire_timeout": 1}
    columns = "SELECT groupArray(name) FROM system.columns WHERE database = 'obstacle' AND table = 't'"
    stands_still = "The queue of the database stands still at the entry"

    # An `ALTER` with a mutation waits for the earlier ones, and in the second shard this one is not done for a while.
    node2.query("SYSTEM STOP MERGES obstacle.t")
    node1.query("ALTER TABLE obstacle.t UPDATE v = v + 1 WHERE 1", settings=settings)
    node1.query("ALTER TABLE obstacle.t DROP COLUMN s", settings=settings | {"alter_sync": 1})
    node2.wait_for_log_line(stands_still, timeout=120, repetitions=2)
    assert node2.query(columns) == "['k','v','s']\n"
    node2.query("SYSTEM START MERGES obstacle.t")
    sync_database(node2, "obstacle")
    assert node2.query(columns) == "['k','v']\n"
    wait_for(node2, "SELECT * FROM obstacle.t", "1\t1\n")

    # The way out of a queue that stands still for ever: the replica skips everything, and its tables stay.
    node2.query("SYSTEM STOP MERGES obstacle.t")
    node1.query("ALTER TABLE obstacle.t MODIFY COLUMN v String", settings=settings)
    node1.query("ALTER TABLE obstacle.t ADD COLUMN c UInt64 DEFAULT 7", settings=settings)
    entry = node1.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{path}/log'").strip()
    node2.wait_for_log_line(f"{stands_still} {entry}", timeout=120)
    node2.stop_clickhouse()
    node1.query_with_retry("SYSTEM DROP DATABASE REPLICA 's2|2' FROM DATABASE obstacle", retry_count=60, sleep_time=1)
    node2.start_clickhouse()
    node2.query("SYSTEM RESTORE DATABASE REPLICA obstacle")
    sync_database(node2, "obstacle")
    assert node2.contains_in_log(f"This replica skips the entry {entry}, but no replica of the shard s2 has executed this query")
    # Also if the entry is not in the log of the database any more.
    differs = "has another structure in the shard s2 than in the definition of the database"
    assert node2.count_in_log(differs) == "1\n"
    reports = f"SELECT name FROM system.zookeeper WHERE path = '{path}/log/{entry}/finished' ORDER BY name"
    assert node2.query(reports) == "s1|1\n"
    assert node2.query("SELECT * FROM obstacle.t") == "1\t1\n"

    # The statement can be repeated for the shard that has missed it.
    node1.query("ALTER TABLE obstacle.t ADD COLUMN IF NOT EXISTS c UInt64 DEFAULT 7")
    for node in (node1, node2):
        wait_for(node, "SELECT *, toTypeName(v) FROM obstacle.t", "1\t1\t7\tString\n")

    # The only server of the shard is lost, together with an `ALTER` that it has not executed.
    data_path = node2.query("SELECT 'store/' || substring(toString(uuid), 1, 3) || '/' || toString(uuid) FROM system.tables WHERE database = 'obstacle'").strip()
    node2.stop_clickhouse()
    node1.query("ALTER TABLE obstacle.t ADD COLUMN d UInt64 DEFAULT 8", settings=settings)
    entry = node1.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{path}/log'").strip()
    node1.query_with_retry("SYSTEM DROP DATABASE REPLICA 's2|2' FROM DATABASE obstacle", retry_count=60, sleep_time=1)
    node2.exec_in_container(["bash", "-c", f"cd /var/lib/clickhouse && rm -rf metadata/obstacle.sql metadata/obstacle {data_path}"], user="root")
    node2.start_clickhouse()

    # A new shard has missed nothing, because its tables are made from the newest definition.
    node2.query(f"CREATE DATABASE new_shard ENGINE = Replicated('{path}', 's3', '1')")
    sync_database(node2, "new_shard")
    assert node2.query("SELECT groupArray(name) FROM system.columns WHERE database = 'new_shard'") == "['k','v','c','d']\n"
    assert not node2.contains_in_log("no replica of the shard s3 has executed this query")
    assert not node2.contains_in_log("has another structure in the shard s3")
    node2.query("DROP DATABASE new_shard SYNC")

    # A new server in the old shard finds the old table there.
    node2.query(f"CREATE DATABASE obstacle ENGINE = Replicated('{path}', 's2', 'successor')")
    sync_database(node2, "obstacle")
    assert node2.contains_in_log(f"This replica skips the entry {entry}, but no replica of the shard s2 has executed this query")
    # A new file since the last start of the server.
    assert node2.count_in_log(differs) == "1\n"
    assert node2.query("SELECT * FROM obstacle.t") == "1\t1\t7\n"
    node1.query("ALTER TABLE obstacle.t ADD COLUMN IF NOT EXISTS d UInt64 DEFAULT 8")
    for node in (node1, node2):
        wait_for(node, "SELECT * FROM obstacle.t", "1\t1\t7\t8\n")


def test_shard_is_down_for_too_many_statements():
    """The shard skips what it has missed. It must not take the changes away from the others then, and its log has to say what is lost."""
    path = "/clickhouse/databases/missed"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE missed ENGINE = Replicated('{path}', 's{shard}', '{{replica}}')")
    node1.query(
        "CREATE TABLE missed.t (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    node1.query("CREATE TABLE missed.unchanged (k UInt64, e Decimal(10,2) EPHEMERAL) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3'")
    for node in (node1, node2):
        node.query("INSERT INTO missed.t VALUES (1, 0)")
    sync_database(node2, "missed")
    node2.stop_clickhouse()
    entries = []
    for change in (
        "ADD COLUMN a UInt64 DEFAULT 5",
        "MODIFY SETTING old_parts_lifetime = 600",
        "MODIFY COMMENT 'new comment'",
        "COMMENT COLUMN v 'a value'",
        "UPDATE v = v + 1 WHERE 1",
        "ADD COLUMN b UInt64 DEFAULT 6",
    ):
        node1.query(f"ALTER TABLE missed.t {change}", settings={"distributed_ddl_task_timeout": 0, "mutations_sync": 1})
        entries.append(node1.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{path}/log'").strip())
    # As the cleaner of the database does it after a while. The first server has read the old value, so its own cleaner does not remove more.
    keeper = cluster.get_kazoo_client("zoo1")
    keeper.set(f"{path}/logs_to_keep", b"1")
    for entry in keeper.get_children(f"{path}/log"):
        if entry <= entries[0]:
            keeper.delete(f"{path}/log/{entry}", recursive=True)
    keeper.stop()
    node2.start_clickhouse()
    sync_database(node2, "missed")

    # The cleaner of the database runs once in a minute. If the statements took longer than that, it has removed more entries.
    number = int(entries[0].removeprefix("query-"))
    assert node2.contains_in_log(f"The entries {number} to [0-9]* were removed from the log of the database before any replica of the shard s2")
    for entry in entries[4:]:
        assert node2.contains_in_log(f"This replica skips the entry {entry}, but no replica of the shard s2 has executed this query")
    assert node2.contains_in_log("The table missed.t .* has another structure in the shard s2 than in the definition of the database")
    assert not node2.contains_in_log("The table missed.unchanged .* has another structure")
    # Every replica changes these for itself, so it takes them from the definition.
    local_changes = """
        SELECT create_table_query LIKE '%old_parts_lifetime = 600%', comment,
            (SELECT groupArray((name, comment)) FROM system.columns WHERE database = 'missed' AND comment != '')
        FROM system.tables WHERE database = 'missed' AND name = 't'
    """
    assert node2.query(local_changes) == node1.query(local_changes) == "1\tnew comment\t[('v','a value')]\n"
    # Each of them would write the definition of this shard into the database.
    for change in ("ADD COLUMN c UInt64", "MODIFY COMMENT 'a comment'"):
        assert "so the shard has missed an ALTER" in node2.query_and_get_error(f"ALTER TABLE missed.t {change}"), change

    node1.query("ALTER TABLE missed.t ADD COLUMN IF NOT EXISTS a UInt64 DEFAULT 5, ADD COLUMN IF NOT EXISTS b UInt64 DEFAULT 6")
    node2.query("ALTER TABLE missed.t ADD COLUMN c UInt64 DEFAULT 7")
    node2.query("ALTER TABLE missed.t MODIFY COMMENT 'a comment'")
    wait_for(node1, "SELECT * FROM missed.t", "1\t1\t5\t6\t7\n")
    wait_for(node2, "SELECT * FROM missed.t", "1\t0\t5\t6\t7\n")


def test_replica_recovers_before_its_table_has_the_new_structure():
    """A replica that has missed too many statements takes settings and comments from the definition. Right after a start, its table can still have
    the old structure. The comment of a new column must not be lost then."""
    path = "/clickhouse/databases/behind"
    for node in (node1, node2):
        node.query(f"CREATE DATABASE behind ENGINE = Replicated('{path}', 's1', '{{replica}}') SETTINGS logs_to_keep = 1")
    node1.query(
        "CREATE TABLE behind.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    node1.query("INSERT INTO behind.t VALUES (1)")
    sync_database(node2, "behind")
    node2.stop_clickhouse()
    for change in ("ADD COLUMN c UInt64 DEFAULT 5", "COMMENT COLUMN c 'a value'", "MODIFY SETTING old_parts_lifetime = 600"):
        node1.query(f"ALTER TABLE behind.t {change}", settings={"distributed_ddl_task_timeout": 0})

    # The table of node2 gets no session with Keeper before the recovery has come to it, so it has the structure of its file.
    config = "/etc/clickhouse-server/config.d/no_session.xml"
    failpoint = "smt_join_out_of_memory"
    active = f"<clickhouse><fail_points_active><{failpoint}>true</{failpoint}></fail_points_active></clickhouse>"
    node2.exec_in_container(["bash", "-c", f"echo '{active}' > {config}"])
    node2.start_clickhouse()
    node2.wait_for_log_line(r"\(behind\).*All tables are created successfully", timeout=60)
    node2.exec_in_container(["rm", config])
    node2.query(f"SYSTEM DISABLE FAILPOINT {failpoint}")
    sync_database(node2, "behind")
    definition = """
        SELECT create_table_query LIKE '%old_parts_lifetime = 600%',
            (SELECT groupArray((name, default_expression, comment)) FROM system.columns WHERE database = 'behind')
        FROM system.tables WHERE database = 'behind'
    """
    assert node2.query(definition) == node1.query(definition) == "1\t[('k','',''),('c','5','a value')]\n"


def test_shards_with_one_table():
    """The path of the table is the same in two of the shards, because a macro has the same value on both servers. Both execute each statement."""
    nodes = (node1, node2, node3)
    for shard, node in enumerate(nodes, start=1):
        node.query(f"CREATE DATABASE one_table ENGINE = Replicated('/clickhouse/databases/one_table', 's{shard}', '{{replica}}')")
    sync_database(node2, "one_table")
    node2.query("DETACH DATABASE one_table SYNC")
    node1.query(
        "CREATE TABLE one_table.t (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{one}', '{replica}') PARTITION BY k ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000",
        settings={"database_replicated_allow_replicated_engine_arguments": 1, "distributed_ddl_task_timeout": 0},
    )
    node1.query("INSERT INTO one_table.t VALUES (1, 0)")
    node1.query("TRUNCATE TABLE one_table.t", settings={"distributed_ddl_task_timeout": 0})
    node1.query("INSERT INTO one_table.t VALUES (2, 0)")
    # The second shard is late. It would remove the new row.
    node2.query("ATTACH DATABASE one_table")
    sync_database(node2, "one_table")
    node1.query("SYSTEM SYNC REPLICA one_table.t")
    assert node1.query("SELECT * FROM one_table.t") == "2\t0\n"

    # From whatever shard a statement comes, it is executed once in the table of the first two shards, and once in the one of the third shard.
    node3.query("INSERT INTO one_table.t VALUES (3, 0)")
    settings = {"mutations_sync": 1, "distributed_ddl_task_timeout": 60}
    update = "ALTER TABLE one_table.t UPDATE v = v + 1 WHERE 1"
    for node in (node1, node2):
        node.query(update, settings=settings)
    # Both execute the statement of the third shard at the same time. The slower one is refused, and has to report the statement nevertheless.
    # Both have to look into the table before the first commit. Otherwise the slower one finds the statement there and does not begin.
    for node in (node1, node2):
        node.query("SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit")
    node3.query(update, settings={"mutations_sync": 1, "distributed_ddl_task_timeout": 0})
    for node in (node1, node2):
        node.query("SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE")
    node2.query("SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit")
    log = "/clickhouse/databases/one_table/log"
    entry = node3.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{log}'").strip()
    reports = f"SELECT name FROM system.zookeeper WHERE path = '{log}/{entry}/finished' ORDER BY name"
    wait_for(node1, reports, "s2|2\ns3|3\n")
    node1.query("SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit")
    wait_for(node1, reports, "s1|1\ns2|2\ns3|3\n")
    node1.query("ALTER TABLE one_table.t ADD COLUMN c UInt64 DEFAULT 5", settings=settings)
    node3.query("ALTER TABLE one_table.t ADD COLUMN d UInt64 DEFAULT 6", settings=settings)
    node2.query("ALTER TABLE one_table.t DELETE WHERE v != 3", settings=settings)
    for node, expected in zip(nodes, ("2\t3\t5\t6\n", "2\t3\t5\t6\n", "3\t3\t5\t6\n")):
        wait_for(node, "SELECT * FROM one_table.t", expected)

    # The first shard stops before the first of its two commits, and goes on when the second one has finished the statement.
    node1.query("INSERT INTO one_table.t (k, v) VALUES (4, 4)")
    for node in (node1, node2):
        node.query("SYSTEM ENABLE FAILPOINT smt_drop_partition_pause_before_commit")
    node3.query("TRUNCATE TABLE one_table.t", settings={"distributed_ddl_task_timeout": 0})
    for node in (node1, node2):
        node.query("SYSTEM WAIT FAILPOINT smt_drop_partition_pause_before_commit PAUSE")
    node2.query("SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit")
    entry = node3.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{log}'").strip()
    reports = f"SELECT name FROM system.zookeeper WHERE path = '{log}/{entry}/finished' ORDER BY name"
    wait_for(node1, reports, "s2|2\ns3|3\n")
    node2.query("INSERT INTO one_table.t (k, v) VALUES (2, 0), (4, 0)")
    node1.query("SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit")
    wait_for(node1, reports, "s1|1\ns2|2\ns3|3\n")
    for node, expected in zip(nodes, ("2\t0\t5\t6\n4\t0\t5\t6\n", "2\t0\t5\t6\n4\t0\t5\t6\n", "")):
        wait_for(node, "SELECT * FROM one_table.t ORDER BY k", expected)


@pytest.mark.parametrize("name", ["older", "older_and_not_asked"])
def test_replica_repeats_statements_that_are_older_than_the_table(name):
    """A new replica of the shard has made the tables from the newest definition. The old one was away and comes back with the log from before that.
    The tables find out that they contain the statements, also if `DDLWorker` has not asked them."""
    path = f"/clickhouse/databases/{name}"
    database = f"ENGINE = Replicated('{path}', '{{shard}}', '{{replica}}')"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE {name} {database.replace('{shard}', f's{shard}')}")
    sync_database(node2, name)
    node2.query(f"DETACH DATABASE {name} SYNC")

    statements = {
        "truncated": f"TRUNCATE TABLE {name}.truncated",
        "deleted": f"DELETE FROM {name}.deleted WHERE 1",
        "updated": f"ALTER TABLE {name}.updated UPDATE v = v + 1 WHERE 1",
        "target": f"ALTER TABLE {name}.target DELETE WHERE v = 0",
        "moved": f"ALTER TABLE {name}.moved MOVE PARTITION 1 TO TABLE {name}.target",
    }
    if name == "older":
        # Without the question of `DDLWorker`, this one fails, because the column exists.
        statements["altered"] = f"ALTER TABLE {name}.altered ADD COLUMN c UInt64 DEFAULT 5"
    settings = {"distributed_ddl_task_timeout": 0}
    for table, statement in statements.items():
        # `MOVE PARTITION` is refused for tables that can be recovered.
        period = 0 if table in ("moved", "target") else 10000
        node1.query(
            f"CREATE TABLE {name}.{table} (k UInt64, v UInt64) ENGINE = SharedMergeTree PARTITION BY k ORDER BY k "
            f"SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = {period}",
            settings=settings,
        )
        node1.query(statement, settings=settings)

    # The same server becomes the second replica of the other shard. It is the first one there that has the tables.
    node1.query(f"DROP DATABASE {name} SYNC")
    node1.query(f"CREATE DATABASE {name} {database.replace('{shard}', 's2')}")
    sync_database(node1, name)
    for table in statements:
        node1.query(f"INSERT INTO {name}.{table} (k, v) VALUES (1, 0)")

    if name != "older":
        node2.query("SYSTEM ENABLE FAILPOINT ddl_worker_does_not_ask_the_table")
    node2.query(f"ATTACH DATABASE {name}")
    sync_database(node2, name)
    for table in statements:
        expected = "1\t0\t5\n" if table == "altered" else "1\t0\n"
        for node in (node1, node2):
            node.query(f"SYSTEM SYNC REPLICA {name}.{table}")
            assert node.query(f"SELECT * FROM {name}.{table}") == expected, table

    # Statements from after that are executed.
    node2.query(f"TRUNCATE TABLE {name}.truncated")
    node1.query(f"ALTER TABLE {name}.updated UPDATE v = v + 1 WHERE 1", settings={"mutations_sync": 2})
    assert node1.query(f"SELECT count() FROM {name}.truncated") == "0\n"
    assert node2.query(f"SELECT * FROM {name}.updated") == "1\t1\n"
    node2.query("SYSTEM DISABLE FAILPOINT ddl_worker_does_not_ask_the_table")


def test_new_replicas_of_a_shard_read_different_definitions():
    """The one with the older definitions comes later to the table that the other one has made, and then to the statements between the two."""
    database = "ENGINE = Replicated('/clickhouse/databases/definitions', '{}', '{{replica}}')"
    settings = {"distributed_ddl_task_timeout": 0}
    node1.query(f"CREATE DATABASE definitions {database.format('s1')}")
    node1.query(
        "CREATE TABLE definitions.t (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    node2.query("SYSTEM ENABLE FAILPOINT database_replicated_pause_before_creating_tables")
    try:
        node2.query(f"CREATE DATABASE definitions {database.format('s2')}")
        node2.query("SYSTEM WAIT FAILPOINT database_replicated_pause_before_creating_tables PAUSE")
        node1.query("ALTER TABLE definitions.t ADD COLUMN c UInt64 DEFAULT 5", settings=settings)
        node1.query("TRUNCATE TABLE definitions.t", settings=settings)
        node1.query("DROP DATABASE definitions SYNC")
        node1.query(f"CREATE DATABASE definitions {database.format('s2')}")
        sync_database(node1, "definitions")
        node1.query("INSERT INTO definitions.t (k, v) VALUES (1, 0)")
    finally:
        node2.query("SYSTEM DISABLE FAILPOINT database_replicated_pause_before_creating_tables")
    sync_database(node2, "definitions")
    for node in (node1, node2):
        node.query("SYSTEM SYNC REPLICA definitions.t")
        assert node.query("SELECT * FROM definitions.t") == "1\t0\t5\n"


def test_new_replica_of_a_database_does_not_wait_for_the_object_storage():
    """It creates its tables without a query, so nobody could end the wait, and the server could not stop. The join is written later."""
    path = "/clickhouse/databases/no_wait"
    node1.query(f"CREATE DATABASE no_wait ENGINE = Replicated('{path}', 's1', 'r1')")
    node1.query(
        "CREATE TABLE no_wait.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    table = node1.query("SELECT zookeeper_path FROM system.replicas WHERE database = 'no_wait'").strip()
    node2.query("SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write")
    try:
        node2.query(f"CREATE DATABASE no_wait ENGINE = Replicated('{path}', 's1', 'r2')")
        wait_for(node2, "SELECT count() FROM system.replicas WHERE database = 'no_wait' AND NOT is_readonly", "1\n")
    finally:
        node2.query("SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write")
    missing = (
        f"SELECT (SELECT toInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '{table}/log') - "
        f"(SELECT toInt64(extract(value, 'position: ([0-9]*)')) FROM system.zookeeper WHERE path = '{table}' AND name = 'recovery')"
    )
    wait_for(node1, missing, "0\n")
    node1.query("INSERT INTO no_wait.t VALUES (1)")


def test_drop_does_not_wait_for_the_object_storage():
    """The server drops many tables at once and waits for all of them, so one whose object storage does not answer may not hold up the others."""
    node1.query(
        "CREATE TABLE away (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/away', 'r1') ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000;"
        "CREATE TABLE away_without (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/away_without', 'r1') ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 0;"
        "INSERT INTO away VALUES (1);"
        "INSERT INTO away_without VALUES (1);"
        "CREATE TABLE other (k UInt64) ENGINE = MergeTree ORDER BY k"
    )
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        with cluster.pause_container("minio1"):
            # What was proven about Keeper before does not count in a new session.
            node1.query("SYSTEM RECONNECT ZOOKEEPER")
            drops = [pool.submit(node1.query, f"DROP TABLE {table} SYNC") for table in ("away", "away_without")]
            # Both have been shut down, which waits for everything that runs in the background. Now the server tries to drop them again and again.
            wait_for(node1, "SELECT count() FROM system.tables WHERE database = 'default' AND name LIKE 'away%'", "0\n")
            node1.query("DROP TABLE other SYNC", timeout=180)
            assert not any(drop.done() for drop in drops)
        # They are repeated by themselves.
        for drop in drops:
            drop.result(timeout=180)
    assert node1.query("SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name LIKE 'away%'") == "0\n"


def test_server_stops_without_the_object_storage():
    """The cleaner of dropped tables asks the object storage before it deletes, and the server waits for it when it stops."""
    node1.query(
        "CREATE TABLE cleaned (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/cleaned', 'r1') ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000;"
        "INSERT INTO cleaned VALUES (1);"
        "DROP TABLE cleaned SYNC"
    )
    for replica, node in ((1, node1), (2, node2)):
        node.query(
            f"CREATE TABLE stays (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/stays', 'r{replica}') ORDER BY k "
            "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 0"
        )
    node2.query("INSERT INTO stays VALUES (1)")
    with cluster.pause_container("minio1"):
        # Now it has to ask again. A drop that ends wakes it.
        node1.query("SYSTEM RECONNECT ZOOKEEPER")
        node1.query("SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime")
        node1.query("DROP TABLE stays SYNC")
        # Only new lines, because another test has left some.
        node1.wait_for_log_line("Failed to make request to: .*recovery_cross", timeout=120, look_behind_lines=0)
        # The tasks wait for one request each at most, which takes up to 30 seconds. Without that, it would be 500 requests.
        assert node1.stop_clickhouse(stop_wait_sec=180), "The server did not stop by itself"
    node1.start_clickhouse()
    node2.query("DROP TABLE stays SYNC")


def test_statement_after_the_database_was_restored():
    """The log starts from the beginning again, so a new statement has a smaller number than the one from which the table was created."""
    path = "/clickhouse/databases/restored"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE restored ENGINE = Replicated('{path}', 's{shard}', '{{replica}}')")
    for _ in range(5):
        node1.query("CREATE TABLE restored.other (k UInt64) ENGINE = Memory")
        node1.query("DROP TABLE restored.other SYNC")
    node1.query(
        "CREATE TABLE restored.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
    for node in (node1, node2):
        node.query("INSERT INTO restored.t VALUES (1)")

    keeper = cluster.get_kazoo_client("zoo1")
    keeper.delete(path, recursive=True)
    keeper.stop()
    for node in (node1, node2):
        node.query("SYSTEM RESTORE DATABASE REPLICA restored")
    for node in (node1, node2):
        sync_database(node, "restored")

    node1.query("TRUNCATE TABLE restored.t")
    table = node2.query("SELECT zookeeper_path FROM system.replicas WHERE database = 'restored'").strip()
    created = node2.query(
        "SELECT extract(value, 'x-database entry: [^0-9]+[0-9]+[^0-9]+([0-9]+)') FROM system.zookeeper "
        f"WHERE path = '{table}' AND name LIKE 'table-%'"
    )
    statement = node2.query(f"SELECT max(name) FROM system.zookeeper WHERE path = '{path}/log'").strip()
    assert int(statement.removeprefix("query-")) < int(created)
    for node in (node1, node2):
        assert node.query("SELECT count() FROM restored.t") == "0\n"


def test_replica_executes_the_create_after_an_alter():
    """The database repeats the `CREATE` on a replica that was down, when the others have altered the table already."""
    path = "/clickhouse/databases/late"
    for node in (node1, node2):
        node.query(f"CREATE DATABASE late ENGINE = Replicated('{path}', 's1', '{{replica}}')")
    node2.stop_clickhouse(kill=True)
    settings = {"distributed_ddl_task_timeout": 0}
    node1.query(
        "CREATE TABLE late.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000",
        settings=settings,
    )
    node1.query("INSERT INTO late.t VALUES (1)")
    node1.query("ALTER TABLE late.t ADD COLUMN v UInt64 DEFAULT k * 10", settings=settings)
    node1.query("ALTER TABLE late.t RENAME COLUMN v TO w", settings=settings)
    node2.start_clickhouse()
    sync_database(node2, "late")
    assert node2.query("SELECT * FROM late.t") == "1\t10\n"

    # When the statement returns, the other replica has the new structure too.
    node1.query("ALTER TABLE late.t ADD COLUMN x UInt64 DEFAULT 5")
    assert node2.query("SELECT * FROM late.t") == "1\t10\t5\n"

    # Each replica also has it in the file with the definition, and the database does not take the replica for a lost one after that.
    definition = "SHOW CREATE TABLE late.t"
    wait_for(node2, definition, node1.query(definition))
    node2.restart_clickhouse()
    sync_database(node2, "late")
    assert node2.query(definition) == node1.query(definition)
    assert not node2.contains_in_log("(late): Replica seems to be lost")
