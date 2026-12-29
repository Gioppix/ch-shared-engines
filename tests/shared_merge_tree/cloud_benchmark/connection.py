"""ClickHouse over HTTP(S) with the standard library only. One persistent connection for each client."""
import http.client
import json
import os
import time
import urllib.parse
import uuid


class ClickHouseError(RuntimeError):
    pass


class CannotMeasure(Exception):
    """Neither side has failed, but the scripts cannot measure what a class says. It ends the session, so that it never counts against one side."""


# Text that must not get into the results, because they can be published, for example the address of a bucket: {text: what is shown}
hidden = {}


class Client:
    """`name` stands for the server in messages. Its address does not get into them."""

    def __init__(self, name, address, secure, user, password, database, timeout=7200):
        self.name, (host, port) = name, address.rsplit(":", 1)
        hidden[host] = f"<{name}>"
        self.connection = (http.client.HTTPSConnection if secure else http.client.HTTPConnection)(host, int(port), timeout=timeout)
        self.headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": password}
        self.database = database
        self.last_used = None

    def execute(self, sql, settings=None, query_id=None, data=None):
        """Returns (body, seconds). The time runs from sending the request to the last byte of the response."""
        params = {"database": self.database, "query_id": query_id or str(uuid.uuid4()), **(settings or {})}
        body = sql.encode()
        if data is not None:
            params["query"], body = sql, data
        # The server closes an idle connection after a few seconds. Opening a new one, with its TLS handshake, is not measured.
        if self.last_used is None or time.monotonic() - self.last_used > 2:
            self.connection.close()
            self.connection.connect()
        start = time.perf_counter()
        try:
            self.connection.request("POST", "/?" + urllib.parse.urlencode(params), body, self.headers)
            response = self.connection.getresponse()
            result = response.read()
        except (OSError, http.client.HTTPException):
            # The state of the connection is unknown.
            self.connection.close()
            self.last_used = None
            raise
        seconds = time.perf_counter() - start
        self.last_used = time.monotonic()
        # An exception after the first byte of the result comes with the status 200.
        if response.status != 200 or b"__exception__" in result[-32768:]:
            text = result[-2000:].decode(errors="replace").strip()
            for private, shown in hidden.items():
                text = text.replace(private, shown)
            raise ClickHouseError(f"{self.name}: {text}")
        return result, seconds

    def rows(self, sql, settings=None):
        body, _ = self.execute(sql + " FORMAT JSONEachRow", {"output_format_json_quote_64bit_integers": 0, **(settings or {})})
        return [json.loads(line) for line in body.splitlines()]

    def value(self, sql, settings=None):
        return next(iter(self.rows(sql, settings)[0].values()))


# Different for two servers on one machine, too.
SERVER = "concat(hostName(), ':', toString(tcpPort()))"


class Side:
    """One of the two systems. The configuration has the name of the environment variable with the password, never the password.

    {"hosts": ["address:port", ...], "secure": false, "user": "default", "password_env": "NAME", "database": "compare",
     "cluster": "name for clusterAllReplicas", "on_cluster": true, "expect_engine": "SharedMergeTree", "engine": "...", "table_settings": {},
     "settings": {}, "empty_caches": ["command", "argument"], "pin_cores": ["command"], "unpin_cores": ["command"], "limits": ["command"], "other_caches": ["DISTRIBUTED CACHE"], "parts_limit": 1000000}

    `on_cluster` is false where the database replicates DDL itself. `{table}` in `engine` is replaced. `empty_caches` is a command that brings
    all replicas into the cold state in the steps `restart` and `fresh_replicas`, and returns when they answer. `limits` prints one line of JSON for
    each server, from `limits.py show`. `parts_limit` is the largest value of
    `parts_to_delay_insert` and `parts_to_throw_insert` that the side accepts. The smaller one of both sides is used for both.
    """

    def __init__(self, name, config):
        self.name, self.config = name, config
        self.hosts, self.cluster = config["hosts"], config["cluster"]
        self.engine, self.expect_engine = config.get("engine", "MergeTree"), config["expect_engine"]
        self.table_settings, self.settings = config.get("table_settings", {}), config.get("settings", {})
        self.password = os.environ[config["password_env"]] if "password_env" in config else ""
        self.numbers = {}
        self.client = self.connect()
        self.replicas = self.client.value(f"SELECT count() FROM clusterAllReplicas('{self.cluster}', system.one)")

    def connect(self, index=0):
        return Client(self.name, self.hosts[index % len(self.hosts)], self.config.get("secure", False), self.config.get("user", "default"),
                      self.password, self.config["database"])

    def replica_of(self, client):
        """The number of the replica that answers on this connection. Behind a balancer, each new connection can lead to another one."""
        server = client.value(f"SELECT {SERVER}")
        if server not in self.numbers:
            self.numbers = {row["server"]: row["replica"] for row in self.everywhere(f"_shard_num AS replica, {SERVER} AS server", "system.one", "1")}
        return self.numbers[server]

    def connect_to(self, wanted, first=0):
        """A connection to a replica for which wanted(number) is true, and this number. Whether there is one depends on the balancer."""
        for index in range(first, first + 100):
            client = self.connect(index)
            replica = self.replica_of(client)
            if wanted(replica):
                return client, replica
        raise CannotMeasure(f"{self.name}: none of 100 connections leads to the replica that is needed")

    @property
    def on_cluster(self):
        return f" ON CLUSTER '{self.cluster}'" if self.config.get("on_cluster", True) else ""

    def system(self, command, table=""):
        """A SYSTEM command on every replica."""
        self.client.execute(f"SYSTEM {command} ON CLUSTER '{self.cluster}' {table}".rstrip(), {"distributed_ddl_output_mode": "throw"})

    def everywhere(self, columns, table, where):
        """Rows of a system table of every replica."""
        return self.client.rows(f"SELECT {columns} FROM clusterAllReplicas('{self.cluster}', {table}) WHERE {where}")

    def create(self, table, columns, settings=None):
        assignments = ", ".join(f"{key} = " + (f"'{value}'" if isinstance(value, str) else str(value))
                                for key, value in {"default_compression_codec": "ZSTD(1)", **self.table_settings, **(settings or {})}.items())
        self.client.execute(f"CREATE TABLE {table}{self.on_cluster} ({columns}) ENGINE = {self.engine.replace('{table}', table)}"
                            + (f" SETTINGS {assignments}" if assignments else ""))
        found = self.client.value(f"SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = '{table}'")
        if found != self.expect_engine:
            raise RuntimeError(f"{self.name}: expected the engine {self.expect_engine}, found {found}")

    def drop(self, table):
        self.client.execute(f"DROP TABLE IF EXISTS {table}{self.on_cluster} SYNC")

    def sync(self, table):
        """Waits until the first replica has every acknowledged insert."""
        self.client.execute(f"SYSTEM SYNC REPLICA {table}")

    def parts(self, table):
        """The largest number of active parts on any replica."""
        return max(row["c"] for row in self.everywhere("_shard_num AS replica, count() AS c", "system.parts",
                                                       f"active AND database = '{self.config['database']}' AND table = '{table}' GROUP BY replica"))

    def fingerprint(self, table):
        self.sync(table)
        return self.client.rows(f"SELECT count() AS rows, toString(groupBitXor(sipHash64(*))) AS hash FROM {table}")[0]
