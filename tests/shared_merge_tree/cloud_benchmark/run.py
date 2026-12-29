#!/usr/bin/env python3
"""Runs one session of workloads.json on both sides and stores every single result.

  run.py --sides sides.json --rig small --session 1 --out results/1            the measurement
  run.py --sides sides.json --rig small --session 1 --out results/1 --rehearsal    a hundredth of the data and few runs, never a result
  run.py ... --only clickbench_hot,merge       some classes

sides.json has the keys "ours" and "cloud", see `Side` in connection.py. Start the same command again to continue an interrupted session:
each unit (one item in one round, on both sides) is written when it is finished, and finished units are skipped.
"""
import argparse
import collections
import hashlib
import json
import math
import multiprocessing
import os
from pathlib import Path
import random
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
import uuid

from connection import ClickHouseError, Side, hidden
from limits import differences

HERE = Path(__file__).resolve().parent
WRONG_REPLICA = "the query or an insert ran on the wrong replica"
# These need connections to a certain replica.
CHOOSE_REPLICAS = {"read_while_inserting", "large_insert"}
PINNED = "lookup_hot, our servers on as many cores"
CACHES = ["FILESYSTEM CACHE", "PAGE CACHE", "MARK CACHE", "PRIMARY INDEX CACHE", "UNCOMPRESSED CACHE", "INDEX MARK CACHE",
          "INDEX UNCOMPRESSED CACHE", "QUERY CONDITION CACHE", "QUERY CACHE"]
COUNTERS = ["ReadBufferFromS3Bytes", "CachedReadBufferReadFromSourceBytes", "DiskS3GetObject", "DiskS3PutObject", "ZooKeeperTransactions",
            "OSCPUVirtualTimeMicroseconds", "SelectedParts"]
SECONDS_FOR_THE_LAST_REQUEST = 60
NO_MERGES = {"max_bytes_to_merge_at_max_space_in_pool": 1, "max_bytes_to_merge_at_min_space_in_pool": 1}


def percentile(values, level):
    ordered = sorted(values)
    position = level * (len(ordered) - 1)
    low, high = math.floor(position), math.ceil(position)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def download(source):
    """A file of ClickBench. Its license does not allow a copy in this repository."""
    text = urllib.request.urlopen(source["url"], timeout=60).read()
    if hashlib.sha256(text).hexdigest() != source["sha256"]:
        raise RuntimeError(f"{source['url']} has changed")
    return text.decode()


def build_options(side):
    """Keep the CPU and optimization flags, without local paths from the compiler command."""
    builds = {}
    for row in side.everywhere("_shard_num AS replica, name, value", "system.build_options",
                               "name IN ('GIT_HASH', 'BUILD_TYPE', 'SYSTEM_PROCESSOR', 'CXX_COMPILER_VERSION', 'CXX_FLAGS') OR startsWith(name, 'USE_')"):
        name, value = row["name"], row["value"]
        if name == "CXX_FLAGS":
            value = [flag for flag in value.split() if flag.startswith(("-march=", "-mcpu=", "-mtune=", "-O", "-flto"))]
        builds.setdefault(row["replica"], {})[name] = value
    for replica, options in builds.items():
        for name in ("USE_EMBEDDED_COMPILER", "USE_VECTORSCAN"):
            if options.get(name) not in ("ON", "1"):
                print(f"Warning: {name} is not enabled on replica {replica} of our server", file=sys.stderr)
    return builds


def closed_loop_in_processes(count, phases, step):
    """Like `closed_loop`, but with one process for each core of this machine. The threads of one Python process send only about 3,000 requests per
    second together, so most of 32 clients would wait for each other and not for the server.

    `phases` are the seconds of each phase, for example a warm-up and the measurement. A client goes through all of them in the same process and calls
    step(client, phase), so it keeps its connection. That matters behind a balancer, where a new connection can lead to a replica that is not warmed
    up. Nothing that `step` changes gets back to the caller. Returns (milliseconds of each call, errors, seconds) for each phase. After an error, only
    this client stops, but then no later phase does anything."""
    number = min(count, os.cpu_count())
    context = multiprocessing.get_context("fork")
    # Everybody comes twice before each phase: first all have ended the last one, then all begin. If a process dies, nobody waits for ever.
    barrier, longest_wait = context.Barrier(count + 1), max(phases) + SECONDS_FOR_THE_LAST_REQUEST
    ends, failed = context.Array("d", len(phases)), context.Value("b", 0)

    def process(first, pipe):
        results = [([], []) for _ in phases]

        def loop(index):
            for phase, (times, errors) in enumerate(results):
                barrier.wait(longest_wait)
                # Between the two, nobody changes it.
                runs = not failed.value
                barrier.wait(longest_wait)
                while runs and time.perf_counter() < ends[phase]:
                    try:
                        times.append(step(index, phase) * 1000)
                    except Exception as error:
                        errors.append(repr(error)[:300])
                        runs, failed.value = False, 1
            barrier.wait(longest_wait)
        threads = [threading.Thread(target=loop, args=(index,)) for index in range(first, count, number)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        pipe.send(results)

    pipes, processes, seconds = [], [], []
    try:
        for first in range(number):
            ours, theirs = context.Pipe(duplex=False)
            processes.append(context.Process(target=process, args=(first, theirs), daemon=True))
            processes[-1].start()
            # So that a process that dies at the end is an EOFError.
            theirs.close()
            pipes.append(ours)
        barrier.wait(longest_wait)
        for phase, length in enumerate(phases):
            start = time.perf_counter()
            ends[phase] = start + length
            barrier.wait(longest_wait)
            barrier.wait(longest_wait)
            seconds.append(time.perf_counter() - start)
        found = [pipe.recv() for pipe in pipes]
    finally:
        for one in processes:
            one.terminate()
            one.join()
    return [([value for results in found for value in results[phase][0]], [error for results in found for error in results[phase][1]], seconds[phase])
            for phase in range(len(phases))]


def closed_loop(count, seconds, step):
    """`count` clients, each calls step(client) again when it has returned. Returns (milliseconds of each call, errors, seconds)."""
    times, errors, barrier, end = [[] for _ in range(count)], [], threading.Barrier(count + 1), [0.0]

    def loop(index):
        barrier.wait()
        while time.perf_counter() < end[0]:
            try:
                times[index].append(step(index) * 1000)
            except Exception as error:
                errors.append(repr(error)[:300])
                return

    threads = [threading.Thread(target=loop, args=(index,)) for index in range(count)]
    for thread in threads:
        thread.start()
    end[0] = time.perf_counter() + seconds
    start = time.perf_counter()
    barrier.wait()
    for thread in threads:
        thread.join()
    return [value for values in times for value in values], errors, time.perf_counter() - start


def together(functions):
    """Calls all functions at the same time. Raises the first error."""
    errors = []

    def call(function):
        try:
            function()
        except Exception as error:
            errors.append(error)

    threads = [threading.Thread(target=call, args=(function,)) for function in functions]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors:
        raise errors[0]


class Session:
    def __init__(self, args):
        text = (HERE / "workloads.json").read_bytes()
        self.list = json.loads(text)
        self.classes = {item["id"]: item for item in self.list["classes"]}
        self.rig, self.rehearsal, self.cold_step = self.list["rigs"][args.rig], args.rehearsal, args.cold_step
        self.sides = {name: Side(name, config) for name, config in json.loads(args.sides.read_text()).items()}
        if set(self.sides) != {"ours", "cloud"}:
            raise ValueError("the sides must be ours and cloud")
        for side in self.sides.values():
            if side.replicas != self.rig["replicas"] and not args.rehearsal:
                raise ValueError(f"{side.name} has {side.replicas} replicas, the rig has {self.rig['replicas']}")
        self.sides["ours"].settings = {**self.list["settings"]["ours_only"], **self.sides["ours"].settings}
        # The way of measuring changes the numbers too, so report.py does not combine sessions of different versions.
        driver = b"".join((HERE / name).read_bytes() for name in ("run.py", "connection.py"))
        self.identity = {"workloads_sha256": hashlib.sha256(text).hexdigest(), "driver_sha256": hashlib.sha256(driver).hexdigest(),
                         "session": args.session, "rig": args.rig, "rehearsal": args.rehearsal}
        self.seed = args.session
        versions = {name: side.client.value("SELECT version()") for name, side in self.sides.items()}
        older = min((tuple(map(int, version.split(".")[:2])) for version in versions.values()))
        self.settings = {**self.list["settings"]["all"], "max_threads": self.rig["cpus"],
                         "max_memory_usage": int(self.rig["memory_gib"] * 0.8 * 2**30), "compatibility": f"{older[0]}.{older[1]}"}
        self.check_settings()
        self.merges_run, self.one_address = args.merges_cannot_be_stopped, args.replicas_cannot_be_asked
        limit = min(side.config.get("parts_limit", 1000000) for side in self.sides.values())
        self.many_parts_allowed = {"parts_to_delay_insert": limit, "parts_to_throw_insert": limit}
        self.hits_source, self.rehearsal_files = args.hits_source, args.rehearsal_files
        self.reuse_tables = args.rehearsal and args.reuse_tables
        if args.hits_source:
            hidden[args.hits_source.split("://")[-1].split("/")[0]] = "<source of hits>"
        if not args.rehearsal:
            if not all(config.get("secure") for config in (side.config for side in self.sides.values())):
                raise ValueError("both sides must be reached with TLS")
            if not args.hits_source:
                raise ValueError("--hits-source is needed: a bucket in the region that both sides read")
        args.out.mkdir(parents=True, exist_ok=True)
        self.path = args.out / "results.jsonl"
        self.done = self.read_finished()
        facts = {name: side.client.rows("SELECT version() AS version, (SELECT value FROM system.settings WHERE name = 'max_threads') AS default_threads")[0]
                 | {"replicas": side.replicas, "settings": side.config.get("settings", {}), "table_settings": side.table_settings}
                 for name, side in self.sides.items()}
        facts["ours"]["build_options"] = build_options(self.sides["ours"])
        # The rule of the control queries can have lowered it.
        facts["ours"]["cpu_limit"] = sorted(float(row["value"]) for row in self.sides["ours"].everywhere("value", "system.asynchronous_metrics", "metric = 'CGroupMaxCPU'"))
        limits = self.limits()
        self.check_limits(limits)
        self.write([{"facts": facts, "limits": limits, "started": time.time(), "cold_step": args.cold_step}])

    def limits(self):
        """The limits of each of our servers. report.py refuses a session in which nobody kept them."""
        command = self.sides["ours"].config.get("limits")
        if not command:
            if not self.rehearsal:
                raise ValueError("the side ours needs the command `limits`")
            return []
        servers = [json.loads(line) for line in subprocess.run(command, check=True, capture_output=True, text=True).stdout.splitlines()]
        if len(servers) != self.sides["ours"].replicas:
            raise RuntimeError(f"the command `limits` answered for {len(servers)} servers")
        return servers

    def check_settings(self):
        """What workloads.json sets, sides.json may not change for our side."""
        fixed = {*self.settings, *self.list["settings"]["ours_only"], "default_compression_codec",
                 *(name for item in self.list["classes"] for name in (*item.get("settings", {}), *item.get("table_settings", {})))}
        config = self.sides["ours"].config
        if changed := sorted(fixed & {*config.get("settings", {}), *config.get("table_settings", {})}):
            raise ValueError(f"sides.json changes settings of workloads.json for our side: {', '.join(changed)}")

    def check_replicas(self):
        """Before hours of measurement: whether the connections of both sides lead to every replica."""
        for side in self.sides.values():
            found = set()
            while len(found) < side.replicas:
                found.add(side.connect_to(lambda number: number not in found, first=len(found))[1])

    def check_limits(self, servers):
        for number, server in enumerate(servers, 1):
            if not server["accounts_kept"]:
                raise RuntimeError(f"limits.py does not run on our server {number}")
            if wrong := differences(server, self.rig):
                raise RuntimeError(f"our server {number} does not have the limits of the rig: {', '.join(wrong)}")

    def read_finished(self):
        """The finished units. Removes the rest of an interrupted write."""
        if not self.path.exists():
            return set()
        kept, done = [], set()
        for line in self.path.read_text().splitlines(keepends=True):
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                break
            if {key: record.get(key) for key in self.identity} != self.identity:
                raise RuntimeError(f"{self.path} belongs to another session, rig or version of workloads.json, run.py or connection.py")
            kept.append(line)
            if "unit" in record:
                done.add(tuple(record["unit"]))
        self.path.write_text("".join(kept))
        return done

    def write(self, records):
        with self.path.open("a") as file:
            file.write("".join(json.dumps({**self.identity, **record}) + "\n" for record in records))

    def server_times(self, side, prefix):
        """Of the queries whose id begins with the prefix: the times in the server in ms, and how many each replica has executed. The time in the
        client has the way through the balancer of Cloud in it, and the balancer decides about the replica."""
        side.system("FLUSH LOGS")
        rows = side.everywhere("_shard_num AS replica, dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds) / 1000 AS ms",
                               "system.query_log", "type = 'QueryFinish' AND is_initial_query AND event_date >= today() - 1 "
                                                   f"AND startsWith(query_id, '{prefix}')")
        return [row["ms"] for row in rows], dict(collections.Counter(str(row["replica"]) for row in rows))

    def small(self, number, factor=100, least=1):
        """The number itself, or a small part of it in a rehearsal."""
        return max(least, number // factor) if self.rehearsal else number

    def unit(self, name, item, round_number, measure):
        """measure() returns {side: [record, ...]} with `value` in ms, or it raises. One line for both sides, so that no half unit is left."""
        key = (name, item, round_number)
        if key in self.done:
            return
        start = time.time()
        results = measure(random.Random(f"{self.seed}-{name}-{item}-{round_number}"))
        self.write([{"unit": key, "class": name, "item": item, "round": round_number, "started": start, "seconds": time.time() - start, "results": results}])
        self.done.add(key)
        print(f"{name} | {item[:60]} | {round_number} | " + ", ".join(
            f"{side} " + (f"{statistics.median(r['value'] for r in rows if not r.get('invalid')):.1f} ms" if any(not r.get("invalid") for r in rows)
                          else str(rows[0].get("invalid"))[:150]) for side, rows in results.items()), flush=True)

    def alternate(self, rng, measure):
        """measure(side) for both sides, the first one is random. An error of a query is a result, not the end of the session."""
        results = {}
        for name in rng.sample(sorted(self.sides), 2):
            try:
                results[name] = measure(self.sides[name])
            except ClickHouseError as error:
                results[name] = [{"value": None, "invalid": f"failed: {error}"[:400]}]
        return results

    # Cache states

    def drop_caches(self, side, table):
        """Returns why the state is not cold, or None."""
        # Downloads that the previous query has started go on after the drop, so the cache must be empty twice in a row.
        empty, end = 0, time.monotonic() + 30
        while empty < 2 and time.monotonic() < end:
            if any(row["value"] for row in side.everywhere("value", "system.metrics", "metric = 'FilesystemCacheSize'")):
                empty = 0
                side.system("DROP FILESYSTEM CACHE")
            else:
                empty += 1
            time.sleep(0.05)
        # `other_caches` has the caches that only this side has, for example DISTRIBUTED CACHE on Cloud. An error means that this step is not allowed.
        for cache in [*CACHES, *side.config.get("other_caches", [])]:
            side.system(f"DROP {cache}")
        side.system("UNLOAD PRIMARY KEY", f"{side.config['database']}.{table}")
        # A server writes its own logs through this cache at any time, so the last drop comes right before the look.
        for _ in range(10):
            if not (reason := self.why_not_cold(side, table)):
                return None
            side.system("DROP FILESYSTEM CACHE")
        return reason

    def why_not_cold(self, side, table):
        if any(row["value"] for row in side.everywhere("value", "system.metrics", "metric = 'FilesystemCacheSize'")):
            return "the filesystem cache is not empty"
        if any(row["value"] for row in side.everywhere("primary_key_bytes_in_memory AS value", "system.parts",
                                                       f"active AND database = '{side.config['database']}' AND table = '{table}'")):
            return "a primary key is in memory"
        return None

    def add_counters(self, side, records, state):
        """Evidence from the query logs of all replicas."""
        side.system("FLUSH LOGS")
        ids = ", ".join(f"'{record['query_id']}'" for record in records)
        found = {row["id"]: row for row in side.everywhere(
            "initial_query_id AS id, max(is_initial_query) AS initial, "
            "maxIf(dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds), is_initial_query) / 1000 AS server_ms, "
            + ", ".join(f"sum(ProfileEvents['{name}']) AS {name}" for name in COUNTERS), "system.query_log",
            f"type = 'QueryFinish' AND event_date >= today() - 1 AND initial_query_id IN ({ids}) GROUP BY id")}
        for record in records:
            row = found.get(record["query_id"])
            if not row or not row["initial"]:
                record["invalid"] = record.get("invalid") or "not in the query log"
                continue
            record["server_ms"], record["counters"] = row["server_ms"], {name: row[name] for name in COUNTERS}
            # On a filesystem cache miss the cache and the S3 reader can count the same bytes.
            record["read_from_s3"] = row["ReadBufferFromS3Bytes"]

    def timed(self, side, sql, settings):
        side.client.execute("SELECT 1")
        query_id = f"compare-{uuid.uuid4()}"
        settings = {name: side.cluster if value == "{cluster}" else value for name, value in settings.items()}
        _, seconds = side.client.execute(sql + " FORMAT Null", {**self.settings, **settings, **side.settings}, query_id)
        return {"value": seconds * 1000, "query_id": query_id}

    def reads(self, name, table, queries, state, runs, settings, rows=1, in_server=False):
        """Each query `runs` times on both sides in turn. {n} is a random row, the same on both sides. With `in_server` the time in the server
        decides, and that of the client is kept next to it."""
        if state == "cold" and self.cold_step != "drop":
            return self.cold_passes(name, table, queries, runs, settings, rows)
        for item, sql in queries.items():
            def measure(rng):
                values = [rng.randrange(rows) for _ in range(runs + 2)]
                text = [sql.replace("{table}", table).replace("{n}", str(value)) for value in values]
                records = {side: [] for side in self.sides}
                failed = {}
                if state == "hot":
                    for side in self.sides.values():
                        try:
                            for index in (runs, runs + 1):
                                self.timed(side, text[index], settings)
                            look = [self.timed(side, text[runs], settings)]
                            self.add_counters(side, look, state)
                            # A cache miss still warrants warming up even if the source is not S3.
                            missed = look[0].get("read_from_s3") or look[0].get("counters", {}).get("CachedReadBufferReadFromSourceBytes")
                            for _ in range(5 if missed else 0):
                                self.timed(side, text[runs + 1], settings)
                        except ClickHouseError as error:
                            failed[side.name] = f"failed: {error}"[:400]
                for run in range(runs):
                    for side_name in rng.sample(sorted(self.sides), 2):
                        side = self.sides[side_name]
                        if side_name in failed:
                            continue
                        invalid = self.drop_caches(side, table) if state == "cold" else None
                        try:
                            records[side_name].append({**self.timed(side, text[run], settings), "invalid": invalid})
                        except ClickHouseError as error:
                            failed[side_name] = f"failed: {error}"[:400]
                for side_name, side in self.sides.items():
                    if side_name in failed:
                        records[side_name] = [{"value": None, "invalid": failed[side_name]}]
                    else:
                        self.add_counters(side, records[side_name], state)
                        for record in records[side_name] if in_server else ():
                            record |= {"client_value": record["value"], "value": record.get("server_ms")}
                return records
            self.unit(name, item, 0, measure)

    def cold_passes(self, name, table, queries, runs, settings, rows):
        """For the steps that empty the caches only once: after each, every query once, in the same random order on both sides."""
        for number in range(runs):
            if all((name, item, number) in self.done for item in queries):
                continue
            order = random.Random(f"{self.seed}-{name}-{number}").sample(sorted(queries), len(queries))
            together([lambda side=side: subprocess.run(side.config["empty_caches"], check=True) for side in self.sides.values()])
            for side in self.sides.values():
                side.client = side.connect()
            for item in order:
                def measure(rng):
                    text = queries[item].replace("{table}", table).replace("{n}", str(rng.randrange(rows)))

                    def one(side):
                        records = [self.timed(side, text, settings)]
                        self.add_counters(side, records, "cold")
                        return records
                    return self.alternate(rng, one)
                self.unit(name, item, number, measure)

    # Data

    def fill_lookup(self, side, table, rows, block=None):
        """Rows are a function of their number. With `block` each block of that many rows becomes a part."""
        select = self.list["data"]["lookup"]["select"].format(first=0, count=rows)
        settings = {"async_insert": 0, "max_memory_usage": self.settings["max_memory_usage"]}
        if block:
            settings |= {"max_block_size": block, "max_insert_block_size": block, "min_insert_block_size_rows": 1, "min_insert_block_size_bytes": 1,
                         "preferred_block_size_bytes": 0}
        side.client.execute(f"INSERT INTO {table} {select}", {**settings, **side.settings})

    def lookup_table(self, side, table, rows, parts=None, settings=None, merges_run=False):
        side.drop(table)
        side.create(table, self.list["data"]["lookup"]["columns"], {**({**NO_MERGES, **self.many_parts_allowed} if parts and not merges_run else {}), **(settings or {})})
        self.fill_lookup(side, table, rows, rows // parts if parts else None)
        if parts and not merges_run and side.parts(table) != parts:
            raise RuntimeError(f"{side.name}: {side.parts(table)} parts in {table}, expected {parts}")

    def hits_table(self, side, table):
        definition = download(self.list["data"]["hits"]["table"])
        # Only the columns and the key. The engine and the settings belong to the side.
        columns = definition[definition.index("(") + 1:definition.rindex(")", 0, definition.index("ENGINE"))]
        side.drop(table)
        side.create(table, columns)

    def load_hits(self, side, table, replicas):
        """The files divided between so many replicas. Returns the seconds, the inserts that each replica has executed, and why the run is invalid."""
        source = self.hits_source or self.list["data"]["hits"]["source"]
        files = self.rehearsal_files if self.rehearsal else 100
        groups = [group for index in range(replicas) if (group := range(files)[index::replicas])]
        prefix, clients, used = f"compare-{uuid.uuid4()}", [], set()
        for index in range(len(groups)):
            client, replica = side.connect_to(lambda number: number not in used, first=index)
            clients.append(client)
            used.add(replica)

        def insert(index):
            names = ",".join(map(str, groups[index]))
            address = source.replace("{0..99}", "{" + names + "}" if len(groups[index]) > 1 else names)
            clients[index].execute(f"INSERT INTO {table} SELECT * FROM url('{address}', 'Parquet')",
                                   {"async_insert": 0, "max_memory_usage": self.settings["max_memory_usage"], **side.settings}, f"{prefix}-{index}")
        start = time.perf_counter()
        together([lambda index=index: insert(index) for index in range(len(groups))])
        seconds, found = time.perf_counter() - start, self.server_times(side, prefix)[1]
        return seconds, found, None if len(found) == len(groups) else f"the inserts ran on {len(found)} replicas instead of {len(groups)}"

    def freeze(self, side, table):
        end = time.monotonic() + 3600
        while True:
            try:
                side.client.execute(f"OPTIMIZE TABLE {table} FINAL", {"alter_sync": 2, "optimize_throw_if_noop": 0})
                break
            except ClickHouseError as error:
                # A service can give up while merges that it has started by itself still run.
                if "TIMEOUT_EXCEEDED" not in str(error) or time.monotonic() > end:
                    raise
        if not self.merges_run:
            side.system("STOP MERGES", f"{side.config['database']}.{table}")

    def wait_for_same_parts(self, table):
        """Neither side stops merges if one cannot. The reads start when the number of parts has been the same for 10 minutes on both. The list of a
        session that makes no claim can have a shorter time."""
        count = lambda: {name: side.parts(table) for name, side in self.sides.items()}
        parts, since = count(), time.monotonic()
        while time.monotonic() - since < self.small(self.list["data"].get("seconds_with_the_same_parts", 600), 60):
            time.sleep(1)
            if (now := count()) != parts:
                parts, since = now, time.monotonic()

    def prepare(self, table, load):
        """A table for the reads, on both sides with the same rows. A finished one stays for the next start of the session."""
        def measure(rng):
            results = {}
            for name, side in self.sides.items():
                found = f"SELECT sum(total_rows) FROM system.tables WHERE database = currentDatabase() AND name = '{table}'"
                if not (self.reuse_tables and side.client.value(found)):
                    load(side)
                self.freeze(side, table)
            if self.merges_run:
                self.wait_for_same_parts(table)
            for name, side in self.sides.items():
                results[name] = [{"value": 0, "parts": side.parts(table), **side.fingerprint(table)}]
            if len({(rows[0]["rows"], rows[0]["hash"]) for rows in results.values()}) != 1:
                raise RuntimeError(f"{table} differs: {results}")
            return results
        self.unit("prepare", table, 0, measure)

    def prepare_hits(self):
        def load(side):
            self.hits_table(side, "hits")
            self.load_hits(side, "hits", 1)
        self.prepare("hits", load)

    def prepare_lookup(self):
        rows = self.small(self.list["data"]["lookup"]["rows"])
        self.prepare("lookup", lambda side: self.lookup_table(side, "lookup", rows))
        return rows

    # Classes

    def clickbench_queries(self):
        lines = [line.rstrip(";") for line in download(self.list["data"]["hits"]["queries"]).splitlines() if line.strip()]
        if len(lines) != self.list["data"]["hits"]["queries"]["count"]:
            raise RuntimeError(f"{len(lines)} queries")
        return lines

    def clickbench(self, name, settings=None):
        item = self.classes[name]
        self.prepare_hits()
        queries = {f"Q{number}": line.replace(" hits", " {table}", 1) for number, line in enumerate(self.clickbench_queries())}
        self.reads(name, "hits", queries, item["state"], self.small(item["runs_per_session"], 5, 2), settings or {})

    def answers(self):
        """The measured runs discard their results. Here each query runs once more on both sides, and the report names the answers that differ. A LIMIT
        can choose between rows with equal keys, so then the whole result without the LIMIT is compared."""
        self.prepare_hits()
        for number, sql in enumerate(self.clickbench_queries()):
            def measure(rng):
                def one(side):
                    body, seconds = side.client.execute(sql + " FORMAT TSV", {**self.settings, **side.settings})
                    # Rows with equal keys can come in any order.
                    return [{"value": seconds * 1000, "hash": hashlib.sha256(b"\n".join(sorted(body.splitlines()))).hexdigest(), "rows": body.count(b"\n")}]

                def without_limit(side):
                    whole = re.sub(r"\s+LIMIT\s+\d+(\s+OFFSET\s+\d+)?\s*$", "", sql)
                    return side.client.rows(f"SELECT count() AS rows, toString(groupBitXor(sipHash64(*))) AS hash FROM ({whole})", {**self.settings, **side.settings})
                results = self.alternate(rng, one)
                if "LIMIT" in sql and len({rows[0].get("hash") for rows in results.values()}) > 1 and not any(rows[0].get("invalid") for rows in results.values()):
                    for name, rows in self.alternate(rng, without_limit).items():
                        results[name][0] |= {"whole": rows[0].get("hash"), "whole_rows": rows[0].get("rows"), "whole_failed": rows[0].get("invalid")}
                return results
            self.unit("answers", f"Q{number}", 0, measure)

    def defaults(self):
        """Three classes with the defaults of each side, because that is what a user sees. They do not count. One cold pass is enough for that."""
        rows = self.prepare_lookup()
        self.prepare_hits()
        settings, self.settings = self.settings, {"log_queries": 1}
        try:
            lookups = {f"L{number}": sql for number, sql in enumerate(self.classes["lookup_cold"]["items"])}
            hits = {f"Q{number}": line.replace(" hits", " {table}", 1) for number, line in enumerate(self.clickbench_queries())}
            self.reads("clickbench_hot, defaults", "hits", hits, "hot", self.small(5, 5, 2), {})
            self.reads("clickbench_cold, defaults", "hits", hits, "cold", 1, {})
            self.reads("lookup_cold, defaults", "lookup", lookups, "cold", self.small(5, 5, 2), {}, rows)
        finally:
            self.settings = settings

    def after_restart(self):
        """One pass of the cold classes after the step `restart`, next to them if they use the step `drop`. It does not count."""
        if self.cold_step != "drop" or not all("empty_caches" in side.config for side in self.sides.values()):
            return
        rows = self.prepare_lookup()
        self.prepare_hits()
        lookups = {f"L{number}": sql for number, sql in enumerate(self.classes["lookup_cold"]["items"])}
        hits = {f"Q{number}": line.replace(" hits", " {table}", 1) for number, line in enumerate(self.clickbench_queries())}
        self.cold_passes("lookup_cold, after a restart", "lookup", lookups, 1, {}, rows)
        self.cold_passes("clickbench_cold, after a restart", "hits", hits, 1, {}, 1)

    def clickbench_hot(self):
        self.clickbench("clickbench_hot")

    def clickbench_cold(self):
        self.clickbench("clickbench_cold")

    def clickbench_all_replicas(self):
        self.clickbench("clickbench_all_replicas", {"enable_parallel_replicas": 1, "max_parallel_replicas": self.rig["replicas"], "cluster_for_parallel_replicas": "{cluster}"})

    def clickbench_clients(self):
        """Each client runs all queries once, in an order of its own that is the same on both sides."""
        item = self.classes["clickbench_clients"]
        self.prepare_hits()
        lines = self.clickbench_queries()
        for number in range(self.small(item["rounds_per_session"], 3)):
            def measure(rng):
                orders = [rng.sample(lines, len(lines)) for _ in range(item["clients"])]

                def one(side):
                    times, connections, prefix = [], [side.connect(index) for index in range(item["clients"])], f"compare-{uuid.uuid4()}"

                    def client(index):
                        for sql in orders[index]:
                            times.append(connections[index].execute(
                                sql + " FORMAT Null", {**self.settings, **side.settings}, f"{prefix}{uuid.uuid4()}")[1] * 1000)
                    start = time.perf_counter()
                    together([lambda index=index: client(index) for index in range(item["clients"])])
                    seconds = time.perf_counter() - start
                    return [{"value": seconds * 1000, "p95": percentile(times, 0.95), "replicas": self.server_times(side, prefix)[1]}]
                return self.alternate(rng, one)
            self.unit("clickbench_clients", f"{item['clients']} clients", number, measure)

    def lookup_cold(self):
        item, rows = self.classes["lookup_cold"], self.prepare_lookup()
        self.reads("lookup_cold", "lookup", {f"L{number}": sql for number, sql in enumerate(item["items"])}, "cold",
                   self.small(item["runs_per_session"], 5, 2), {}, rows)

    def lookup_hot(self, name="lookup_hot", rounds=None):
        item, rows = self.classes["lookup_hot"], self.prepare_lookup()
        for clients in item["clients"]:
            for number in range(rounds or self.small(item["rounds_per_session"], 3)):
                def measure(rng):
                    seed = rng.random()

                    def one(side):
                        connections = [side.connect(index) for index in range(clients)]
                        prefix = f"compare-{uuid.uuid4()}"
                        # The warm-up reads other rows than the measurement, and its queries do not count.
                        seeds = [[random.Random(f"{seed}-{index}{phase}") for index in range(clients)] for phase in ("-warm", "")]

                        def step(index, phase):
                            row = seeds[phase][index].randrange(rows)
                            body, seconds = connections[index].execute(item["query"].replace("{table}", "lookup").replace("{n}", str(row)) + " FORMAT TSV",
                                                                       {**self.settings, "max_threads": 1, **side.settings}, f"{prefix if phase else ''}{uuid.uuid4()}")
                            if body != f"{row}\n".encode():
                                raise RuntimeError(f"wrong answer for {row}")
                            return seconds
                        (_, warm_up_errors, _), measured = closed_loop_in_processes(
                            clients, [self.small(10, 5), self.small(item["seconds"], 10)], step)
                        if warm_up_errors:
                            raise ClickHouseError(f"lookup warm-up: {warm_up_errors[0]}")
                        return self.latencies(*measured, clients, self.server_times(side, prefix))
                    return self.alternate(rng, one)
                self.unit(name, f"{clients} clients", number, measure)

    def pinned_cores(self):
        """One round of lookup_hot with our servers on as many cores as their quota has CPUs, because with many clients the kind of the limit
        decides the percentiles. It does not count."""
        config = self.sides["ours"].config
        if "pin_cores" not in config:
            return
        subprocess.run(config["pin_cores"], check=True)
        try:
            self.lookup_hot(PINNED, rounds=1)
        finally:
            subprocess.run(config["unpin_cores"], check=True)

    @staticmethod
    def latencies(times, errors, seconds, clients, server=None):
        """The times of `server_times` decide if they are given. Those of the client are kept next to them."""
        in_server, replicas = server or (None, None)
        invalid = f"failed: {errors[0]}" if errors else None if times else "failed: no answer in time"
        if in_server is not None and not invalid and len(in_server) != len(times):
            invalid = f"{len(in_server)} of {len(times)} queries are in the query log"
        decides = times if in_server is None else in_server
        record = {f"p{level}": percentile(decides, level / 100) if decides else None for level in (50, 95, 99)}
        if in_server is not None:
            record |= {f"client_p{level}": percentile(times, level / 100) if times else None for level in (50, 95, 99)} | {"replicas": replicas}
        return [{"value": record["p50"], **record, "per_second": len(times) / seconds, "count": len(times), "clients": clients, "invalid": invalid}]

    def large_insert(self):
        replicas = self.rig["replicas"] if not self.rehearsal else min(side.replicas for side in self.sides.values())
        for item, count in (("one replica", 1), ("all replicas", replicas)):
            for number in range(self.small(self.classes["large_insert"]["rounds_per_session"], 3)):
                def measure(rng):
                    def one(side):
                        records = []
                        # An invalid run is measured again.
                        while not records or (records[-1]["invalid"] and len(records) < 3):
                            self.hits_table(side, "hits_load")
                            seconds, found, invalid = self.load_hits(side, "hits_load", count)
                            records.append({"value": seconds * 1000, **side.fingerprint("hits_load"), "replicas": found, "invalid": invalid})
                            side.drop("hits_load")
                        return records
                    results = self.alternate(rng, one)
                    # The last run of each side is the one that counts.
                    if len({rows[-1].get("hash") for rows in results.values() if not rows[-1].get("invalid")}) > 1:
                        raise RuntimeError(f"the rows differ: {results}")
                    return results
                self.unit("large_insert", item, number, measure)
        self.prepare_hits()
        for number in range(self.small(self.classes["large_insert"]["rounds_per_session"], 3)):
            def copy(rng):
                def one(side):
                    self.hits_table(side, "hits_load")
                    start = time.perf_counter()
                    side.client.execute("INSERT INTO hits_load SELECT * FROM hits", {"async_insert": 0, "max_memory_usage": self.settings["max_memory_usage"], **side.settings})
                    seconds, rows = time.perf_counter() - start, side.fingerprint("hits_load")
                    invalid = None if rows == side.fingerprint("hits") else "failed: the rows differ"
                    side.drop("hits_load")
                    return [{"value": seconds * 1000, **rows, "invalid": invalid}]
                return self.alternate(rng, one)
            self.unit("large_insert", "from a table", number, copy)

    def small_insert(self):
        item = self.classes["small_insert"]
        for number in range(self.small(item["rounds_per_session"], 3)):
            for rows in item["rows"]:
                for clients in item["clients"]:
                    for asynchronous in item["async_insert"]:
                        def measure(rng):
                            bodies = ["".join(f"{rng.getrandbits(63)}\t2026-01-01 00:00:00.000\t{rng.randrange(100000)}\t{rng.random():.6f}\t{rng.getrandbits(256):064x}\n"
                                              for _ in range(rows)).encode() for _ in range(clients)]

                            def one(side):
                                side.drop("small")
                                side.create("small", self.list["data"]["small"]["columns"].replace(", ORDER BY", ", PRIMARY KEY"))
                                connections, prefix = [side.connect(index) for index in range(clients)], f"compare-{uuid.uuid4()}"

                                def step(index):
                                    # The rows repeat, so a token of its own keeps the deduplication from dropping an insert.
                                    return connections[index].execute("INSERT INTO small FORMAT TSV", {
                                        "async_insert": asynchronous, "wait_for_async_insert": 1, **side.settings, "insert_deduplication_token": str(uuid.uuid4())},
                                        f"{prefix}{uuid.uuid4()}", bodies[index])[1]
                                times, errors, seconds = closed_loop(clients, self.small(item["seconds"], 10), step)
                                records = self.latencies(times, errors, seconds, clients, self.server_times(side, prefix))
                                stored = side.fingerprint("small")["rows"]
                                if not errors and stored != len(times) * rows:
                                    records[0]["invalid"] = f"failed: {stored} rows stored, {len(times) * rows} acknowledged"
                                side.drop("small")
                                return records
                            return self.alternate(rng, one)
                        self.unit("small_insert", f"{rows} rows, {clients} clients, async_insert {asynchronous}", number, measure)

    def insert_visible(self):
        count = self.small(self.classes["insert_visible"]["inserts_per_session"], 10)

        def measure(rng):
            def one(side):
                side.drop("visible")
                side.create("visible", self.list["data"]["small"]["columns"].replace(", ORDER BY", ", PRIMARY KEY"))
                writers, times = [side.connect(index) for index in range(len(side.hosts))], []

                def way_to_the_server(index):
                    """With one address for all replicas, each question has a new connection."""
                    start = time.perf_counter()
                    (side.connect(index) if self.one_address else side.client).execute("SELECT 1")
                    return (time.perf_counter() - start) * 1000
                way = statistics.median(way_to_the_server(index) for index in range(50))
                for number in range(1, count + 1):
                    writers[number % len(writers)].execute("INSERT INTO visible FORMAT TSV", {"async_insert": 0, **side.settings},
                                                           data=f"{number}\t2026-01-01 00:00:00.000\t1\t1\tx\n".encode())
                    start = time.perf_counter()
                    in_a_row = 0
                    while True:
                        if self.one_address:
                            # One after the other on our side, by the balancer on the other one. The first of the 20 answers has the time.
                            in_a_row = in_a_row + 1 if side.connect(in_a_row).value(f"SELECT count() FROM visible WHERE id = {number}") else 0
                            if in_a_row == 1:
                                end = time.perf_counter()
                            if in_a_row == 20:
                                break
                        elif len(side.everywhere("_shard_num AS replica, count() AS c", f"{side.config['database']}.visible", f"id = {number} GROUP BY replica")) == side.replicas:
                            end = time.perf_counter()
                            break
                        if time.perf_counter() - start > 60:
                            raise ClickHouseError(f"row {number} is not on all replicas after 60 s")
                    times.append(max(0.0, (end - start) * 1000 - way))
                side.drop("visible")
                return self.latencies(times, [], sum(times) / 1000, 1)
            return self.alternate(rng, one)
        self.unit("insert_visible", "one row", 0, measure)

    def merge(self):
        item = self.classes["merge"]
        rows, parts, target = self.small(item["rows"], 10), item["parts"], 20
        for number in range(self.small(item["rounds_per_session"], 3)):
            for kind in ("optimize", "background"):
                def measure(rng):
                    def one(side):
                        self.lookup_table(side, "merging", rows, parts)
                        before, start = side.fingerprint("merging"), time.perf_counter()
                        if kind == "optimize":
                            side.client.execute("OPTIMIZE TABLE merging FINAL", {"alter_sync": 2, "optimize_throw_if_noop": 1})
                        else:
                            side.client.execute(f"ALTER TABLE merging{side.on_cluster} RESET SETTING {', '.join(NO_MERGES)}")
                            while side.parts("merging") > target:
                                if time.perf_counter() - start > 3600:
                                    raise ClickHouseError(f"{side.parts('merging')} parts after an hour")
                                time.sleep(0.05)
                        seconds, left = time.perf_counter() - start, side.parts("merging")
                        invalid = None if side.fingerprint("merging") == before else "failed: the rows have changed"
                        side.drop("merging")
                        return [{"value": seconds * 1000, "parts": left, "invalid": invalid}]
                    return self.alternate(rng, one)
                self.unit("merge", kind, number, measure)

    def mutation(self):
        item = self.classes["mutation"]
        rows = self.small(item["rows"], 10)
        # The change of (rows, sum of v) that each statement must make.
        expected = [(0, rows // 100), (0, rows // 2), (-rows // 100, None), (-rows // 100, None), (-rows // 2, None), (0, rows // 100)]
        for number in range(self.small(item["rounds_per_session"], 3)):
            for index, sql in enumerate(item["items"]):
                def measure(rng):
                    def one(side):
                        def state():
                            side.sync("mutating")
                            return side.client.rows("SELECT count() AS c, sum(v) AS s FROM mutating")[0]
                        self.lookup_table(side, "mutating", rows, item["parts"], item["table_settings"])
                        before, start = state(), time.perf_counter()
                        side.client.execute(sql.replace("{table}", "mutating"), {"mutations_sync": 2, "lightweight_deletes_sync": 2})
                        seconds, after = time.perf_counter() - start, state()
                        change = (after["c"] - before["c"], after["s"] - before["s"])
                        right = change[0] == expected[index][0] and expected[index][1] in (None, change[1])
                        side.drop("mutating")
                        return [{"value": seconds * 1000, "invalid": None if right else f"failed: changed by {change}"}]
                    return self.alternate(rng, one)
                self.unit("mutation", f"M{index}", number, measure)

    def many_parts(self):
        item = self.classes["many_parts"]
        for parts in item["parts"][:2] if self.rehearsal else item["parts"]:
            table, rows = f"parts_{parts}", parts * item["rows_per_part"]

            def load(rng):
                results = {}
                for name, side in self.sides.items():
                    self.lookup_table(side, table, rows, parts, merges_run=self.merges_run)
                    results[name] = [{"value": 0, "parts": side.parts(table), **side.fingerprint(table)}]
                return results
            self.unit("prepare", table, 0, load)
            query = {f"{parts} parts": self.classes["lookup_hot"]["query"]}
            runs = self.small(15, 5, 2)
            self.reads("many_parts", table, {f"{key}, hot": sql for key, sql in query.items()}, "hot", runs, {}, rows, in_server=True)
            self.reads("many_parts", table, {f"{key}, cold": sql for key, sql in query.items()}, "cold", runs, {}, rows)
            self.unit("parts after the reads", table, 0, lambda rng: {name: [{"value": 0, "parts": side.parts(table)}] for name, side in self.sides.items()})

    def read_while_inserting(self):
        item = self.classes["read_while_inserting"]
        rows = self.small(item["rows"], 10)
        sql = item["query"].replace("{table}", "mixed").replace("10000000", str(rows))
        for number in range(self.small(item["rounds_per_session"], 3)):
            def measure(rng):
                def one(side):
                    side.drop("mixed")
                    side.create("mixed", self.list["data"]["lookup"]["columns"], self.many_parts_allowed)
                    self.fill_lookup(side, "mixed", rows)
                    side.sync("mixed")
                    stop, first, lock, failed = threading.Event(), [rows], threading.Lock(), []
                    of_query, of_inserts = f"compare-{uuid.uuid4()}", f"compare-{uuid.uuid4()}"
                    # The query runs on the replica that is warm, and all inserts on one other replica.
                    reader, at = side.connect_to(lambda _: True)
                    answer = reader.execute(sql, {**self.settings, **side.settings})[0]
                    writer, target = side.connect_to(lambda number: number != at or side.replicas == 1, len(side.hosts) - 1)
                    clients = [writer, *(side.connect_to(lambda number: number == target, len(side.hosts) - 1)[0] for _ in range(3))]

                    def insert(client):
                        while not stop.is_set():
                            with lock:
                                offset, first[0] = first[0], first[0] + 10000
                            try:
                                client.execute("INSERT INTO mixed " + self.list["data"]["lookup"]["select"].format(first=offset, count=10000),
                                               {"async_insert": 0, "max_threads": 1, **side.settings}, f"{of_inserts}{uuid.uuid4()}")
                            except Exception as error:
                                failed.append(repr(error)[:300])
                                return

                    def step(_):
                        body, seconds = reader.execute(sql, {**self.settings, **side.settings}, f"{of_query}{uuid.uuid4()}")
                        if body != answer:
                            raise RuntimeError(f"the answer has changed from {answer} to {body}")
                        return seconds
                    writers = [threading.Thread(target=insert, args=(client,)) for client in clients]
                    for writer in writers:
                        writer.start()
                    times, errors, seconds = closed_loop(1, self.small(item["seconds"], 10), step)
                    stop.set()
                    for writer in writers:
                        writer.join()
                    side.drop("mixed")
                    record = {**self.latencies(times, errors + failed, seconds, 1)[0], "inserted_rows": first[0] - rows,
                              "replicas_of_query": self.server_times(side, of_query)[1], "replicas_of_inserts": self.server_times(side, of_inserts)[1]}
                    # With a third replica, a new connection of the reader could lead to one that is not warm.
                    if not record["invalid"] and side.replicas > 1 and (
                            record["replicas_of_query"].keys() != {str(at)} or str(at) in record["replicas_of_inserts"]):
                        record["invalid"] = WRONG_REPLICA
                    return record

                def until_valid(side):
                    records = [one(side)]
                    while records[-1]["invalid"] == WRONG_REPLICA and len(records) < 3:
                        records.append(one(side))
                    return records
                return self.alternate(rng, until_valid)
            self.unit("read_while_inserting", "scan", number, measure)

    def control(self):
        runs = self.small(self.list["control"]["runs_per_session"], 5, 2)
        one_core = self.list["control"]["one_core"]
        queries = [(f"C{number}", sql, {}) for number, sql in enumerate(self.list["control"]["queries"])] + [("one core", one_core["query"], one_core["settings"])]
        for item, sql, settings in queries:
            def measure(rng):
                results = {name: [] for name in self.sides}
                for _ in range(runs):
                    for name in rng.sample(sorted(self.sides), 2):
                        results[name].append(self.timed(self.sides[name], sql, settings))
                return results
            self.unit("control", item, 0, measure)
        for clients in (1, 32):
            def way(rng):
                def one(side):
                    connections = [side.connect(index) for index in range(clients)]
                    return self.latencies(*closed_loop_in_processes(clients, [self.small(10, 5)], lambda index, _: connections[index].execute("SELECT 1")[1])[0], clients)
                return self.alternate(rng, one)
            self.unit("way to the server", f"SELECT 1, {clients} clients", 0, way)

    def noise(self):
        """One side against itself under two names."""
        self.prepare_hits()
        side = self.sides["ours"]
        for number, line in enumerate(self.clickbench_queries()):
            def measure(rng):
                self.timed(side, line, {})
                results = {"ours": [], "ours again": []}
                for _ in range(self.small(5, 5, 2)):
                    for name in rng.sample(sorted(results), 2):
                        results[name].append(self.timed(side, line, {}))
                return results
            self.unit("noise", f"Q{number}", 0, measure)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sides", type=Path, required=True)
    parser.add_argument("--rig", choices=["small", "full"], required=True)
    parser.add_argument("--session", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--rehearsal", action="store_true")
    parser.add_argument("--rehearsal-files", type=int, default=1, help="how many of the 100 files of ClickBench a rehearsal loads")
    parser.add_argument("--reuse-tables", action="store_true", help="only for a rehearsal: a table for reads that is there already is not loaded again")
    parser.add_argument("--only", help="classes, separated by commas")
    parser.add_argument("--cold-step", choices=["drop", "restart", "fresh_replicas"], default="drop")
    parser.add_argument("--hits-source", help="address of the 100 files in the region, with {0..99}")
    parser.add_argument("--merges-cannot-be-stopped", action="store_true", help="Cloud does not support SYSTEM STOP MERGES by its documentation. Then neither side stops them, and many_parts uses its second way")
    parser.add_argument("--replicas-cannot-be-asked", action="store_true", help="the second way of insert_visible, for both sides")
    args = parser.parse_args()
    session = Session(args)
    known = ["control", "noise", "answers", *session.classes, "defaults", "pinned_cores", "after_restart"]
    chosen = args.only.split(",") if args.only else known
    if set(chosen) - set(known):
        parser.error(f"unknown classes {sorted(set(chosen) - set(known))}")
    if CHOOSE_REPLICAS & set(chosen):
        session.check_replicas()
    for name in chosen:
        getattr(session, name)()
    limits = session.limits()
    session.write([{"finished": chosen, "limits": limits, "at": time.time()}])
    # The results stay, but report.py refuses them.
    session.check_limits(limits)


if __name__ == "__main__":
    main()
