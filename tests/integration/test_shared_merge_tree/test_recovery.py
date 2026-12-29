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
    node2.query("DETACH DATABASE updates")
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
    assert node2.count_in_log(differs) == "2\n"
    assert node2.query("SELECT * FROM obstacle.t") == "1\t1\t7\n"
    node1.query("ALTER TABLE obstacle.t ADD COLUMN IF NOT EXISTS d UInt64 DEFAULT 8")
    for node in (node1, node2):
        wait_for(node, "SELECT * FROM obstacle.t", "1\t1\t7\t8\n")


def test_shard_is_down_for_too_many_statements():
    """The shard skips what it has missed. It must not take the changes away from the others then, and its log has to say what is lost."""
    path = "/clickhouse/databases/missed"
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE missed ENGINE = Replicated('{path}', 's{shard}', '{{replica}}') SETTINGS logs_to_keep = 1")
    node1.query(
        "CREATE TABLE missed.t (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000"
    )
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
    # As the cleaner of the database does it after a while.
    keeper = cluster.get_kazoo_client("zoo1")
    keeper.delete(f"{path}/log/{entries[0]}", recursive=True)
    keeper.stop()
    node2.start_clickhouse()
    sync_database(node2, "missed")

    number = int(entries[0].removeprefix("query-"))
    assert node2.contains_in_log(f"The entries {number} to {number} were removed from the log of the database before any replica of the shard s2")
    for entry in entries[4:]:
        assert node2.contains_in_log(f"This replica skips the entry {entry}, but no replica of the shard s2 has executed this query")
    assert node2.contains_in_log("The table missed.t .* has another structure in the shard s2 than in the definition of the database")
    # Every replica changes these for itself, so it takes them from the definition.
    local_changes = """
        SELECT create_table_query LIKE '%old_parts_lifetime = 600%', comment,
            (SELECT groupArray((name, comment)) FROM system.columns WHERE database = 'missed' AND comment != '')
        FROM system.tables WHERE database = 'missed'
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


def test_shards_with_one_table():
    """If the path of the table is the same in both shards, each of them would execute a statement, and `v + 1` would be added twice."""
    for shard, node in enumerate((node1, node2), start=1):
        node.query(f"CREATE DATABASE one_table ENGINE = Replicated('/clickhouse/databases/one_table', 's{shard}', '{{replica}}')")
    node1.query(
        "CREATE TABLE one_table.t (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/one_table', '{replica}') ORDER BY k "
        "SETTINGS storage_policy = 's3', shared_merge_tree_recovery_period_seconds = 10000",
        settings={"database_replicated_allow_replicated_engine_arguments": 1},
    )
    node1.query("INSERT INTO one_table.t VALUES (1, 0)")
    for statement in (
        "ALTER TABLE one_table.t UPDATE v = v + 1 WHERE 1",
        "DELETE FROM one_table.t WHERE 1",
        "ALTER TABLE one_table.t ADD COLUMN c UInt64",
        "TRUNCATE TABLE one_table.t",
    ):
        assert "belong to the shards 's1' and 's2'" in node1.query_and_get_error(statement), statement
    # Nothing got into the log of the database, so the queue of the other shard goes on.
    node1.query("ALTER TABLE one_table.t MODIFY COMMENT 'one table'")
    for node in (node1, node2):
        sync_database(node, "one_table")
        wait_for(node, "SELECT * FROM one_table.t", "1\t0\n")
        assert node.query("SELECT count() FROM system.mutations WHERE database = 'one_table'") == "0\n"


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
