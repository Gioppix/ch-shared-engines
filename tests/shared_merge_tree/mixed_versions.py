#!/usr/bin/env python3
"""Run an older and a newer server on the same `SharedMergeTree` tables, and check that each reads what the other writes.

Pass the HTTP ports of two servers of a disposable test cluster with one Keeper and the policy `s3_cache`. In each direction one server
writes every kind of log entry of the frozen format, for packed and for full parts, and the other one follows.

With `--recovery` it does the same with tables that can be recovered from the object storage. Both versions have to know this feature.

With `--switch COMMAND` the older server is updated and downgraded in place, too. `COMMAND new` and `COMMAND old` have to restart it with
that program and return. The tables stay for `reconcile.py`.

With `--updates` as well, the older version is one without lightweight updates: the first one is refused as long as that version has the table,
and afterwards that version refuses the table.
"""

import argparse
import http.client
import shlex
import subprocess
import time
import uuid


class Server:
    def __init__(self, port):
        self.port = port
        self.read_revision()

    def read_revision(self):
        self.revision = f"port {self.port}"
        self.revision = self.query("SELECT value FROM system.build_options WHERE name = 'GIT_HASH'")
        if not self.revision:
            raise RuntimeError(f"No build revision on port {self.port}")

    def query(self, sql):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=120)
        try:
            connection.request("POST", "/?wait_end_of_query=1&select_sequential_consistency=1&enable_filesystem_cache=0", sql)
            response = connection.getresponse()
            result = response.read().decode().rstrip("\n")
            if response.status != 200:
                raise RuntimeError(f"{self.revision} {sql}\n{result}")
            return result
        finally:
            connection.close()

    def expect(self, sql, expected):
        result = self.query(sql)
        if result != expected:
            raise AssertionError(f"{self.revision} {sql}\nExpected {expected!r}, got {result!r}")


def exercise(writer, reader, packed, recovery):
    table = "upgrade_" + uuid.uuid4().hex
    other = table + "_other"
    print(f"{writer.revision} -> {reader.revision}, {table}, packed={packed}, recovery={recovery}", flush=True)

    def path(name):
        return f"/clickhouse/tables/{name}"

    def rows(name, expected):
        for server in (reader, writer):
            server.query(f"SYSTEM SYNC REPLICA {name}")
            server.expect(f"SELECT p, k, v FROM {name} ORDER BY p, k", expected)

    # Keep every entry until we have observed its type and its author in Keeper.
    for name in (table, other):
        for replica, server in (("writer", writer), ("reader", reader)):
            server.query(f"""
                CREATE TABLE {name} (p UInt8, k UInt64, v Int64)
                ENGINE = SharedMergeTree('{path(name)}', '{replica}') PARTITION BY p ORDER BY k
                SETTINGS storage_policy = 's3_cache', min_rows_for_full_part_storage = 0,
                    min_bytes_for_full_part_storage = {2**40 if packed else 0},
                    shared_merge_tree_recovery_period_seconds = {30 if recovery else 0}, old_parts_lifetime = 0,
                    shared_merge_tree_dropped_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0
            """)
            server.query(f"SYSTEM STOP CLEANUP {name}")
            server.query(f"SYSTEM STOP MERGES {name}")

    write = writer.query
    write(f"INSERT INTO {table} VALUES (1, 1, 10)")
    write(f"INSERT INTO {table} VALUES (1, 2, 20)")
    rows(table, "1\t1\t10\n1\t2\t20")
    write(f"ALTER TABLE {table} UPDATE v = 0 WHERE p = 1 SETTINGS mutations_sync = 0")
    write(f"KILL MUTATION WHERE database = currentDatabase() AND table = '{table}' FORMAT Null")
    write(f"SYSTEM START MERGES {table}")
    write(f"OPTIMIZE TABLE {table} FINAL")
    write(f"ALTER TABLE {table} UPDATE v = v + 1 WHERE p = 1 SETTINGS mutations_sync = 2")
    original = "1\t1\t11\n1\t2\t21"
    rows(table, original)
    write(f"ALTER TABLE {table} DETACH PARTITION 1")
    rows(table, "")
    write(f"ALTER TABLE {table} ATTACH PARTITION 1")
    rows(table, original)
    write(f"INSERT INTO {other} VALUES (1, 3, 30)")
    write(f"ALTER TABLE {table} REPLACE PARTITION 1 FROM {other}")
    rows(table, "1\t3\t30")
    write(f"ALTER TABLE {other} DROP PARTITION 1")
    # A move is refused if one of the tables has recovery.
    if not recovery:
        write(f"ALTER TABLE {table} MOVE PARTITION 1 TO TABLE {other}")
        rows(table, "")
        rows(other, "1\t3\t30")
        write(f"ALTER TABLE {other} MOVE PARTITION 1 TO TABLE {table}")
        rows(table, "1\t3\t30")
        rows(other, "")
    write(f"ALTER TABLE {table} ADD COLUMN extra UInt64 DEFAULT k + 1")
    reader.query(f"SYSTEM SYNC REPLICA {table}")
    reader.expect(f"SELECT extra FROM {table}", "4")
    write(f"INSERT INTO {table} (p, k, v) VALUES (2, 4, 40)")
    write(f"ALTER TABLE {table} DROP PARTITION 2")
    rows(table, "1\t3\t30")

    def entries():
        return set(reader.query(f"""
            SELECT extract(value, 'type: ([a-z ]+)') FROM system.zookeeper
            WHERE path = '{path(table)}/log' AND position(value, 'replica: writer\\n') > 0
        """).splitlines())

    expected = {"create", "insert", "mutation", "forget mutation", "mutate", "merge", "detach", "attach",
                "replace", "move in", "move out", "alter", "drop"}
    if recovery:
        expected -= {"move in", "move out"}
    seen = entries()
    if expected - seen:
        raise AssertionError(f"Missing log entries from {writer.revision}: {expected - seen}")

    # Only the writer cleans. With a removal at the head, it has to append an empty entry.
    write(f"SYSTEM START CLEANUP {table}")
    deadline = time.monotonic() + 120
    while "empty" not in entries():
        if time.monotonic() > deadline:
            raise TimeoutError(f"No empty entry in {entries()}")
        time.sleep(0.2)
    write(f"SYSTEM STOP CLEANUP {table}")
    write(f"DETACH TABLE {table} SYNC")
    reader.query(f"SYSTEM SYNC REPLICA {table}")
    if "close epoch" not in entries():
        raise AssertionError("Missing close epoch")
    write(f"ATTACH TABLE {table}")
    reader.query(f"DETACH TABLE {table} SYNC")
    reader.query(f"ATTACH TABLE {table}")
    rows(table, "1\t3\t30")
    reader.expect(f"SELECT extra FROM {table}", "4")
    print("Verified", sorted(seen | {"empty", "close epoch"}), flush=True)
    return table


def restart(command, program, old, new):
    """The older server goes on with another program. Returns until when its tables have to be ready."""
    subprocess.run([*shlex.split(command), program], check=True)
    deadline = time.monotonic() + 300
    while True:
        try:
            old.read_revision()
            break
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)
    if (old.revision == new.revision) != (program == "new"):
        raise AssertionError(f"The server has the revision {old.revision} after the switch to the {program} program")
    return deadline


def wait_until_writable(server, table, deadline):
    """A table is loaded in the background, and until then it is readonly."""
    while server.query(f"SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '{table}'") != "0":
        if time.monotonic() > deadline:
            raise TimeoutError(f"{table} stays readonly on {server.revision}")
        time.sleep(0.2)


def switch(command, program, old, new, tables):
    """The same replicas go on with another program."""
    deadline = restart(command, program, old, new)
    for table in tables:
        wait_until_writable(old, table, deadline)
        for writer, reader in ((old, new), (new, old)):
            before = int(writer.query(f"SELECT count() FROM {table}"))
            writer.query(f"INSERT INTO {table} (p, k, v) SELECT 1, max(k) + 1, 0 FROM {table}")
            writer.query(f"OPTIMIZE TABLE {table} FINAL")
            reader.query(f"SYSTEM SYNC REPLICA {table}")
            reader.expect(f"SELECT count(), countIf(extra = k + 1) FROM {table}", f"{before + 1}\t{before + 1}")
    print(f"Verified {len(tables)} tables after the switch to {old.revision}", flush=True)


def check_updates(command, old, new):
    table = "updated_" + uuid.uuid4().hex
    for replica, server in (("old", old), ("new", new)):
        server.query(f"""
            CREATE TABLE {table} (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{table}', '{replica}') ORDER BY k
            SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1
        """)
    insert = f"INSERT INTO {table} VALUES (1, 10), (2, 20), (3, 30)"
    old.query(insert)

    def update(server, key):
        server.query(f"UPDATE {table} SET v = v + 1 WHERE k = {key} SETTINGS enable_lightweight_update = 1")

    def check_rows(servers, expected):
        for server in servers:
            server.query(f"SYSTEM SYNC REPLICA {table}")
            server.expect(f"SELECT groupArray(v) FROM (SELECT v FROM {table} ORDER BY k)", expected)

    def expect_error(function, text):
        try:
            function()
        except RuntimeError as error:
            if text not in str(error):
                raise
        else:
            raise AssertionError(f"No error with {text!r}")

    # The refused one changes nothing, so both versions go on with the table.
    expect_error(lambda: update(new, 1), "has an older version")
    check_rows((old, new), "[10,20,30]")

    deadline = restart(command, "new", old, new)
    wait_until_writable(old, table, deadline)
    update(old, 1)
    update(new, 2)
    check_rows((old, new), "[11,21,30]")

    deadline = restart(command, "old", old, new)
    while True:
        try:
            expect_error(lambda: old.query(insert), "'lightweight updates'")
            break
        except RuntimeError:
            # Readonly for another reason as long as the table was not looked at.
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)
    update(new, 3)
    check_rows((new,), "[11,21,31]")

    deadline = restart(command, "new", old, new)
    wait_until_writable(old, table, deadline)
    check_rows((old, new), "[11,21,31]")
    print(f"Verified lightweight updates of {table}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--old-port", type=int, required=True)
    parser.add_argument("--new-port", type=int, required=True)
    parser.add_argument("--recovery", action="store_true")
    parser.add_argument("--switch", metavar="COMMAND")
    parser.add_argument("--updates", action="store_true")
    args = parser.parse_args()
    if args.updates and not args.switch:
        parser.error("--updates needs --switch")
    old, new = Server(args.old_port), Server(args.new_port)
    if old.revision == new.revision:
        raise ValueError(f"Both servers have revision {old.revision}")
    tables = [
        exercise(writer, reader, packed, recovery)
        for recovery in ((False, True) if args.recovery else (False,))
        for writer, reader in ((old, new), (new, old))
        for packed in (True, False)
    ]
    if args.switch:
        for program in ("new", "old"):
            switch(args.switch, program, old, new, tables)
        if args.updates:
            check_updates(args.switch, old, new)


if __name__ == "__main__":
    main()
