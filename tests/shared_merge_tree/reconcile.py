#!/usr/bin/env python3
"""Read-only end-of-test audit of a quiescent Keeper root and dedicated S3 bucket."""

import argparse
import os
import re
import sys
import threading
import time
import zlib
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import redirect_stdout
from dataclasses import replace
from graphlib import TopologicalSorter
from heapq import heappop, heappush
from io import StringIO

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from kazoo.client import KazooClient
from kazoo.exceptions import NoNodeError

from records import (
    FENCE,
    HEX,
    KEY,
    NUMBER,
    PARTITION,
    UID,
    check_replacement,
    lines,
    match,
    number,
    packed_file,
    packed_places,
    part_name,
    read_insert_tokens,
    read_log,
    read_manifest,
    read_part,
    read_predecessors,
    read_retired,
    read_segment,
    read_start,
    read_state,
    read_delta,
    record,
    require,
    siphash128,
    small_file,
)


# The entry of an incarnation in the index by path.
INDEX_KEY = rf"recovery_index/([0-9a-f]{{8}})/({HEX})"
# The sign of life of a root, which one of its servers writes every 30 seconds.
ALIVE_KEY = rf"recovery_cross/({HEX})/alive"
# The marks of a root. There is a new one every 30 seconds, and old ones are deleted.
MARK_KEY = rf"recovery_cross/({HEX})/mark-([0-9]{{20}})"
# Both in another place of the bucket, where all tables are gone. The servers go on writing them until they stop.
ELSEWHERE = rf"(?:.+/)?(?:{ALIVE_KEY}|{MARK_KEY})"
# Of the objects below `recovery/<incarnation>/`, these are never deleted.
PERMANENT_NAME = rf"end|after-drop|predecessors|attempt-{HEX}|(?:start|generation)-0{{9}}1"
# The objects that a `CREATE` writes before the table exists, all at once.
FIRST_NAME = rf"first-0{{9}}1-0{{20}}-{HEX}"
START_NAME = "start-0000000001"

# Merges of an ordinary, aggregating, replacing, graphite or coalescing table keep at least one row.
# Those of a collapsing or summing one, or with one of the `REMOVING_KEYS`, can remove them all.
KEEPING_MODES = {"0", "3", "5", "6", "8"}
REMOVING_MODES = {"1", "2", "7"}
REMOVING_KEYS = {"ttl", "is_deleted column"}
KEEPING_KEYS = {
    "metadata format version",
    "date column",
    "sampling expression",
    "index granularity",
    "mode",
    "sign column",
    "primary key",
    "data format version",
    "partition key",
    "sorting key",
    "indices",
    "projections",
    "granularity bytes",
    "constraints",
    "merge parameters format version",
    "version column",
    "columns to sum",
    "graphite hash",
}


def covered_blocks(blocks, ranges):
    """Find the earliest covering void for each block, even when ranges overlap."""
    remaining = sorted(ranges, reverse=True)
    active = []
    covered = {}
    for block in sorted(blocks):
        while remaining and remaining[-1][0] <= block:
            _, end, zxid = remaining.pop()
            heappush(active, (zxid, end))
        while active and active[0][1] < block:
            heappop(active)
        if active:
            covered[block] = active[0][0]
    return covered


def mutated_blocks(text):
    """The partitions of a mutation, each with the number below which all of its blocks are mutated."""
    count, blocks = match(
        r"format version: 1\ncreate time: [^\n]*\nsource replica: [^\n]*\nblock numbers count: (\d+)\n"
        r"((?:[^\t\n]+\t\d+\n)*)commands: [\s\S]*",
        text,
    )
    rows = [line.split("\t") for line in blocks.splitlines()]
    require(len(rows) == number(count), f"{len(rows)} partitions in the mutation {text!r}")
    return {partition: number(end, 31) for partition, end in rows}


def keep_session(client, stop):
    """`kazoo` sends no ping while it is busy, and the leader does not see the reads that a follower answers."""
    while not stop.wait(2):
        client.sync_async("/")


class KeeperSnapshot:
    def __init__(self, client, root):
        self.client = client
        self.root = root
        self.versions = {}
        self.data_versions = {}
        self.created = {}
        self.absent = set()
        self.cleaned = {}
        self.removable = set()

    def missing(self, path):
        stat = self.client.exists(path)
        if stat is not None:
            self.remember(path, stat)
            return False
        self.absent.add(path)
        return True

    def remember(self, path, stat):
        require(stat is not None, f"node disappeared {path}")
        version = stat.czxid, stat.mzxid, stat.pzxid, stat.cversion
        known = self.versions.setdefault(path, version)
        # The children of these nodes are compared one by one at the end.
        same = known[:2] == version[:2] if path in self.cleaned else known == version
        require(same, f"changed node {path}")

    def children(self, path, *, allow_ephemeral=False):
        names, stat = self.client.get_children(path, include_data=True)
        self.remember(path, stat)
        require(allow_ephemeral or stat.ephemeralOwner == 0, f"wrong Keeper lifetime for {path}")
        return sorted(names)

    def cleaned_children(self, path, allowed):
        """List children that a cleaner can change meanwhile. `allowed` compares them with those at the end."""
        self.cleaned[path] = None
        names = self.children(path)
        self.cleaned[path] = set(names), allowed
        return names

    def removable_fields(self, path, *args):
        """Read a record that a cleaner can remove at any time. If it is gone, return nothing."""
        try:
            fields = self.fields(path, *args)
        except NoNodeError:
            return None
        self.removable.add(path)
        return fields

    def lease(self, path):
        """Read the epoch of the present cleaner. It can go, and another one can come, at any time."""
        try:
            data, stat = self.client.get(path)
        except NoNodeError:
            return None
        require(stat.ephemeralOwner != 0, f"wrong Keeper lifetime for {path}")
        return record(lines(data), {"epoch": 1})["epoch"]

    def last_cleaning(self, path):
        """Read how the last round of a cleaner has ended. The node appears after the first round and changes at any time."""
        try:
            data, stat = self.client.get(path)
        except NoNodeError:
            return
        require(stat.ephemeralOwner == 0, f"wrong Keeper lifetime for {path}")
        times, errors = ("finished", "swept"), ("error", "sweep error")
        fields = record(lines(data), {"replica": 1}, optional=dict.fromkeys(times + errors, 1))
        require(fields["replica"], "no replica")
        require("swept" in fields or "sweep error" not in fields, "sweep error without a sweep")
        for name in fields.keys() & set(times):
            number(fields[name], 63)
        for name in fields.keys() & set(errors):
            size = len(fields[name].encode(errors="surrogateescape"))
            require(0 < size <= 1000, f"{name} of {size} bytes")

    def check_lifetime_of_lease(self, path):
        """Without its content. Who deletes the objects of a dropped table has no epoch of it."""
        stat = self.client.exists(path)
        require(stat is None or stat.ephemeralOwner != 0, f"wrong Keeper lifetime for {path}")

    def lightweight_updates(self, path):
        """Check the locks of lightweight updates. The first one creates the parents, and locks come and go at any time."""
        running = f"{path}/in_progress"
        for parent in (path, running):
            stat = self.client.exists(parent)
            if stat is None and parent == path:
                return
            require(stat is not None, f"missing {parent}")
            require(stat.ephemeralOwner == 0, f"wrong Keeper lifetime for {parent}")
        names = set(self.client.get_children(path)) - {"in_progress", "lock"}
        require(not names, f"unexpected nodes {sorted(names)}")
        locks = [f"{path}/lock"]
        for name in self.client.get_children(running):
            sequence(name, "update")
            locks.append(f"{running}/{name}")
        for lock in locks:
            stat = self.client.exists(lock)
            require(stat is None or stat.ephemeralOwner != 0, f"wrong Keeper lifetime for {lock}")

    def created_after_update(self, path, other):
        created, _, _, _ = self.versions[path]
        _, updated, _, _ = self.versions[other]
        return created > updated

    def created_together(self, path, other):
        return self.versions[path][0] == self.versions[other][0]

    def creation_id(self, path):
        return self.versions[path][0]

    def observed_creation_id(self, path):
        if path in self.versions:
            return self.creation_id(path)
        return None

    def was_rewritten(self, path):
        created, modified, _, _ = self.versions[path]
        return created != modified

    def get(self, path, *, ephemeral=False):
        data, stat = self.client.get(path)
        self.remember(path, stat)
        require((stat.ephemeralOwner != 0) == ephemeral, f"wrong Keeper lifetime for {path}")
        self.created[path] = stat.ctime / 1000
        self.data_versions[path] = stat.version
        return data

    def fields(self, path, *args, ephemeral=False, **kwargs):
        return record(lines(self.get(path, ephemeral=ephemeral)), *args, **kwargs)

    def compare(self, paths):
        for path in paths:
            self.remember(path, self.client.exists(path))

    def changes(self):
        """Compare all nodes with what was read. Return each path that is different now, with the reason."""
        self.client.sync(self.root)
        for path in list(self.versions):
            stat = self.client.exists(path)
            if stat is not None or path not in self.removable:
                try:
                    self.remember(path, stat)
                except ValueError as error:
                    yield path, str(error)
        for path, listed in self.cleaned.items():
            if listed is None:
                continue
            names, allowed = listed
            try:
                same = allowed(names, set(self.client.get_children(path)))
            except NoNodeError:
                same = False
            if not same:
                yield path, f"changed children of {path}"
        for path in self.absent:
            if self.client.exists(path) is not None:
                yield path, f"node appeared {path}"

    def verify(self):
        for _, reason in self.changes():
            raise ValueError(reason)


class Bucket:
    def __init__(self, endpoint, bucket):
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            config=Config(signature_version=UNSIGNED, s3={"addressing_style": "path"}),
        )

    def read(self, key, size=None):
        if size == 0:
            return b""
        options = {} if size is None else {"Range": f"bytes=0-{size - 1}"}
        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key, **options)
            with response["Body"] as stream:
                return stream.read()
        except Exception as error:
            # Not a `ValueError`, which says that the content is wrong. Without the content the audit cannot go on.
            raise RuntimeError(f"cannot read {key} ({type(error).__name__}): {error}") from error

    def inventory(self):
        objects = {}
        uploads = {}
        for op, group in (("list_objects_v2", "Contents"), ("list_multipart_uploads", "Uploads")):
            truncated = True
            for page in self.client.get_paginator(op).paginate(Bucket=self.bucket):
                truncated = page["IsTruncated"]
                entries = page.get(group, [])
                if group == "Contents":
                    require(page["KeyCount"] == len(entries), f"partial {op} page")
                for item in entries:
                    key = item["Key"]
                    if group == "Contents":
                        require(key not in objects, f"duplicate object {key}")
                        objects[key] = (item["Size"], item["LastModified"], item["ETag"])
                    else:
                        upload = (key, item["UploadId"])
                        require(upload not in uploads, f"duplicate upload {key}")
                        uploads[upload] = item["Initiated"]
            require(not truncated, f"incomplete {op}")
        return objects, uploads


def owner_of(key):
    shard, incarnation, epoch, suffix, index = match(KEY, key)
    number(suffix[1:])
    return incarnation, f"{epoch}-{suffix}", number(index), int(shard, 16)


def sequence(name, kind):
    (suffix,) = match(rf"{kind}-([0-9]{{10,19}})", name)
    seq = int(suffix)
    require(seq < 1 << 63 and suffix == f"{seq:010d}", f"invalid {kind} sequence {name}")
    return seq


MARKER_PREFIXES = ("table-", "dropping-", "recovering-", "abandoning-")
TABLE_MARKER = rf"(?:table|dropping)-({HEX})"


def validate_path(path):
    require(path.startswith("/"), f"invalid Keeper path {path!r}")
    for component in path.split("/")[1:]:
        require(
            component not in {"", ".", "..", "replicas", "dropped", "format"}
            and not component.startswith(MARKER_PREFIXES),
            f"invalid Keeper path {path!r}",
        )


SEVERAL_TABLES = "several tables"


class Findings(list):
    """What the audit has found, and which table each finding is about: an incarnation, `SEVERAL_TABLES` or None."""

    def __init__(self):
        super().__init__()
        self.owners = []
        self.about = None

    def append(self, finding):
        super().append(finding)
        self.owners.append(self.about)


def without_age(finding):
    return re.sub(r" age=-?[0-9.]+s$", "", finding)


class Audit:
    def __init__(
        self, keeper, bucket, endpoints, prefix, gc_seconds, allow_waiting=False, expect_retained_drops=False
    ):
        require(
            not expect_retained_drops or (gc_seconds == 0 and not allow_waiting),
            "expected retention requires zero GC interval and no waiting incarnations",
        )
        self.k = keeper
        self.bucket = bucket
        self.endpoints = endpoints
        self.prefix = prefix
        self.gc_seconds = gc_seconds
        self.allow_waiting = allow_waiting
        self.expect_retained_drops = expect_retained_drops
        self.retained = {}
        self.tables = {}
        self.dropped = {}
        # Incarnations in `dropped_tables` that were not dropped here: replaced by a recovered table, or never published.
        self.released = {}
        # Dropped tables that can come back until `after-drop` says that they are deleted.
        self.returnable = set()
        self.deleted = set()
        self.reclaimable = {}
        self.shards = {}
        self.parts = {}
        self.cleaning = set()
        self.refs = {}
        self.epochs = {}
        self.root_ids = {}
        # The tables with the feature `recovery`, and what their first state has to contain.
        self.recovery = {}
        self.recovery_objects = defaultdict(dict)
        # The entries in the index by path, each with its hash, and the sizes of the blobs of dropped tables.
        self.path_index = defaultdict(list)
        self.dropped_blobs = defaultdict(dict)
        # A table that was recovered after a loss of Keeper names all its earlier incarnations. `lost` maps each of them to the next one.
        # Their blobs stay where they are, and the parts of the present table refer to them.
        self.predecessors = {}
        self.lost = {}
        self.lost_paths = {}
        self.lost_blobs = defaultdict(dict)
        self.borrowed = {}
        # What a lost incarnation was at its end, and with what the next one has begun.
        self.final_states = {}
        # For each lost incarnation the marks of its epochs, and the inserts that its chain has.
        self.known_inserts = {}
        self.first_states = {}
        self.older_tokens = defaultdict(list)
        self.state_epochs = {}
        self.unused_copies = []
        # Recoveries that were not finished, because another one was faster.
        self.attempts = set()
        # The epochs that have written something in an incarnation, or still can.
        self.authors = {}
        # The objects of tables that have no node any more.
        self.removed = defaultdict(dict)
        self.proofs = defaultdict(list)
        # Incarnations that Keeper has never had, each with the objects of its `CREATE`.
        self.unfinished = {}
        self.log_texts = defaultdict(dict)
        self.insert_tokens = {}
        self.errors = Findings()
        self.inventory = None
        # The objects of a running merge are in no record yet.
        self.running = {}
        # The tables that have changed since they were read, with the reason. None stands for anything else.
        self.changed = {}
        # The objects that show that a root is in use. Only their time changes.
        self.signs_of_life = set()
        self.marks = {}
        self.signs_elsewhere = set()
        self.lost_roots = set()
        # Findings of earlier readings that nothing has made doubtful.
        self.kept = {}

    def identity(self, inc, fields):
        require(
            (fields["incarnation"], fields["root id"], fields["root"], number(fields["shards"]))
            == (inc, self.root_ids[inc], self.k.root, self.shards[inc]),
            f"identity mismatch for {inc}",
        )

    def check_reserved_children(self, path, inc=None):
        # These names let `ReplicatedMergeTree` mistake the directory for its own table.
        names = (
            self.k.cleaned_children(
                path,
                lambda old, new: (
                    old - new <= {"cleaner"} and new - old <= {"cleaner", "last_cleaning", "lightweight_updates"}
                ),
            )
            if inc
            else self.k.children(path)
        )
        for name in names:
            if name in {"replicas", "dropped"}:
                self.errors.append(f"reserved node {path}/{name}")
            if inc and name.startswith(MARKER_PREFIXES) and name != f"table-{inc}":
                self.errors.append(f"unexpected marker {path}/{name}")

    def registry(self):
        self.check_reserved_children(self.k.root)
        self.root_id = self.k.fields(f"{self.k.root}/id", {"root id": 1})["root id"]
        match(HEX, self.root_id)
        creating = f"{self.k.root}/creating"
        for name in self.k.children(creating):
            sequence(name, "create")
            path = f"{creating}/{name}"
            require(self.k.get(path, ephemeral=True) == b"", f"nonempty creation fence {path}")
        for kind in ("tables", "dropped_tables"):
            path = f"{self.k.root}/{kind}"
            for inc in self.k.children(path):
                match(HEX, inc)
                require(inc not in self.tables, f"duplicate incarnation {inc}")
                optional = {}
                if kind == "dropped_tables":
                    optional = {"foreign": 1, "returnable": 1}
                    names = self.k.cleaned_children(f"{path}/{inc}", lambda old, new: old ^ new <= {"cleaner"})
                    require(set(names) <= {"cleaner"}, f"unexpected nodes {names} of dropped incarnation {inc}")
                fields = self.k.fields(
                    f"{path}/{inc}",
                    dict.fromkeys(
                        (
                            "incarnation",
                            "root id",
                            "T",
                            "object storage",
                            "endpoint",
                            "bucket",
                            "prefix",
                            "shards",
                        ),
                        1,
                    ),
                    optional,
                )
                for key in optional:
                    require(fields.get(key, "1") == "1", f"unexpected {key} of {inc}")
                require(not {"foreign", "returnable"} <= fields.keys(), f"both foreign and returnable for {inc}")
                validate_path(fields["T"])
                require(
                    fields["object storage"] == "s3"
                    and fields["endpoint"].rstrip("/") in self.endpoints
                    and fields["bucket"] == self.bucket.bucket
                    and fields["prefix"].rstrip("/") == self.prefix.rstrip("/"),
                    f"wrong storage for {inc}",
                )
                require(fields["incarnation"] == inc, f"wrong registry incarnation {inc}")
                match(HEX, fields["root id"])
                self.root_ids[inc] = fields["root id"]
                self.shards[inc] = number(fields["shards"])
                require(1 <= self.shards[inc] <= 256, "invalid shard count")
                if "foreign" in fields:
                    self.released[inc] = fields["T"]
                    continue
                require(self.root_ids[inc] == self.root_id, f"registry identity mismatch {inc}")
                self.tables[inc] = fields["T"]
                if "returnable" in fields:
                    self.returnable.add(inc)
                if kind == "dropped_tables":
                    self.dropped[inc] = self.k.created[f"{path}/{inc}"]

        # Dropped incarnations release their path even while GC still has work.
        paths = [self.k.root + "/"]
        paths.extend(table + "/" for inc, table in self.tables.items() if inc not in self.dropped)
        paths.sort()
        for parent, path in zip(paths, paths[1:]):
            require(not path.startswith(parent), f"overlapping Keeper paths {parent} and {path}")

        path = f"{self.k.root}/refs"
        for owner in self.k.children(path):
            match(UID, owner)
            for referrer in self.k.children(f"{path}/{owner}"):
                match(UID, referrer)
                fields = self.k.fields(
                    f"{path}/{owner}/{referrer}", {"incarnation": 1, "T": 1, "own blobs": 1, "own bytes": 1}
                )
                self.refs[(owner, referrer)] = (
                    fields["incarnation"],
                    fields["T"],
                    number(fields["own blobs"]),
                    number(fields["own bytes"]),
                )

    def is_initial(self, inc, uid):
        """Whether the recovery that has created this incarnation has made this clone. The epoch in its uid has never joined."""
        return inc in self.predecessors and uid[33] == "c" and uid[:32] not in self.authors[inc]

    def is_overtaken(self, inc, uid):
        """Whether a recovery has made this copy (see is_initial) of an insert, but another one was faster. It closes its epoch before its first copy, and
        nobody can close another one before the table is there. The state of the table only has the epochs of the faster one. A sweep of the
        table deletes the copy later."""
        if uid[:32] in self.state_epochs.get(inc, {uid[:32]}):
            return False
        table = self.tables[inc]
        closed = self.k.observed_creation_id(f"{table}/closed_epochs/{uid[:32]}")
        published = self.k.observed_creation_id(f"{table}/table-{inc}")
        return closed is not None and published is not None and closed < published

    def register(self, inc, kind, part):
        require(part.uid not in self.parts, f"duplicate uid {part.uid} in {kind}")
        self.parts[part.uid] = inc, kind, part

    def jobs(self, table, partitions):
        require(self.k.children(f"{table}/jobs") == partitions, f"unpaired partition parents in {table}")
        for partition in partitions:
            match(PARTITION, partition)
            folder = f"{table}/jobs/{partition}"
            require(not self.k.get(folder), f"nonempty jobs parent {folder}")
            for fence in self.k.children(folder):
                match(FENCE, fence)
                number(fence[34:])
                path = f"{folder}/{fence}"
                fields = self.k.fields(
                    path,
                    dict.fromkeys(("type", "uid", "target", "created"), 1),
                    repeated={"input": 1},
                    ephemeral=True,
                )
                require(fields["type"] in {"merge", "mutate"}, f"invalid job type in {path}")
                (counter,) = match(rf"{fence[:32]}-m({NUMBER})", fields["uid"])
                number(counter)
                self.running[fields["uid"]] = path
                number(fields["created"], 63)
                target = part_name(fields["target"])
                require(target.partition == partition, f"wrong job partition in {path}")
                check_replacement(fields["type"], target, [part_name(name) for (name,) in fields["input"]])

    def replicas(self, table, opened, closed):
        owners = {}
        for name in self.k.children(f"{table}/members"):
            require(name not in {"dropped", "replicas"}, f"reserved replica name {name} in {table}")
            path = f"{table}/members/{name}"
            required = {"epoch": 1, "server": 1, "table uuid": 1}
            fields = self.k.fields(path, required, optional={"database replica": 3})
            for key in required:
                match(HEX, fields[key])
            if "database replica" in fields:
                database, shard, replica = fields["database replica"]
                require(database.startswith("/") and shard and replica, f"invalid database replica in {path}")
            require(fields["table uuid"] != "0" * 32, f"zero table uuid in {path}")
            epoch = fields["epoch"]
            if epoch not in opened and epoch not in closed:
                self.errors.append(f"unknown epoch {epoch} in {path}")
            if epoch in owners:
                self.errors.append(f"duplicate replica for epoch {epoch} in {table}")
            owners[epoch] = name, fields["server"]
        for epoch in opened:
            match(HEX, epoch)
            path = f"{table}/epochs/{epoch}"
            fields = self.k.fields(
                path,
                dict.fromkeys(("replica", "server", "host", "supported layout", "created", "session timeout"), 1),
                optional={"data directory": 1},
                repeated={"supported feature": 1},
            )
            match(HEX, fields["server"])
            number(fields["created"], 63)
            require(number(fields["supported layout"]) >= 1, f"unsupported layout in {path}")
            require(number(fields["session timeout"], 31) > 0, f"zero session timeout in {path}")
            if "data directory" in fields:
                match(HEX, fields["data directory"])
                require(fields["data directory"] != "0" * 32, f"zero data directory in {path}")
            if owners.get(epoch) != (fields["replica"], fields["server"]):
                self.errors.append(f"wrong replica for {path}")
            children = set(self.k.children(path))
            require(children - {"active"} == {"position", "alive"}, f"invalid epoch children in {path}")
            alive = f"{path}/alive"
            require(self.k.get(alive) == b"" and not self.k.children(alive), f"invalid sign of life in {path}")
            require(self.k.created_together(path, alive), f"separate creation of {alive}")
            if "active" in children:
                active = self.k.fields(f"{path}/active", {"server": 1}, ephemeral=True)
                if active["server"] != fields["server"]:
                    self.errors.append(f"wrong active server for {path}")
        return set(owners)

    def positions(self, inc, table):
        positions = {}
        in_use = set()
        opened = set(self.k.children(f"{table}/epochs"))
        path = f"{table}/closed_epochs"
        recent = set(self.k.children(path))
        fields = self.k.fields(path, {}, repeated={"epoch": 1})
        compacted = {epoch for (epoch,) in fields["epoch"]}
        require(len(compacted) <= 10000, f"too many compacted epochs in {table}")
        require(not recent & compacted, f"duplicate closure in {table}")
        for epoch in compacted:
            match(HEX, epoch)
        closed = recent | compacted
        require(not opened & closed, f"epoch both open and closed in {table}")
        self.epochs[inc] = opened | closed
        registered = self.replicas(table, opened, closed)
        for epoch in recent:
            match(HEX, epoch)
            fields = self.k.fields(f"{table}/closed_epochs/{epoch}", {"created": 1})
            number(fields["created"], 63)
        for epoch in opened:
            path = f"{table}/epochs/{epoch}/position"
            fields = self.k.fields(
                path,
                {"writes": 1, "applied": 1, "resolved": 4},
                repeated={"in use": 1},
            )
            require(self.k.created_together(f"{table}/epochs/{epoch}", path), f"separate creation of {path}")
            number(fields["writes"])
            positions[path] = -1 if fields["applied"] == "-1" else number(fields["applied"], 63)
            for value in fields["resolved"]:
                number(value)
            for (seq,) in fields["in use"]:
                in_use.add(number(seq, 63))
        return positions, in_use, closed, registered

    def read_recovery(self, inc, table, features, closed, registered, entries):
        path = f"{table}/recovery"
        fields = self.k.fields(path, {"generation": 1, "state": 1, "position": 1}, {"id": 1})
        if not features:
            require(
                fields == {"generation": "0", "state": "off", "position": "0"},
                f"unsupported recovery mode {table}",
            )
            return
        # It cannot be turned off and on again yet.
        require(
            fields["state"] in {"starting", "on"} and fields["generation"] == "1",
            f"unsupported recovery mode {table}",
        )
        require("id" in fields, f"missing id in {path}")
        position = number(fields["position"], 63)
        if not position:
            (creator,) = match(rf"({HEX})-f0", fields["id"])
            if creator not in closed or (0 in entries and entries[0].epoch != creator):
                self.errors.append(f"recovery of {table} starts with {fields['id']}, which has not created it")
        # Nobody joins before the first state counts. Otherwise a commit could be lost that was confirmed.
        if fields["state"] == "starting" and (registered or len(closed) != 1 or set(entries) != {0}):
            self.errors.append(f"epochs or commits before recovery is on in {table}")
        late = set()
        is_replaced = not self.k.missing(f"{table}/replaced")
        if is_replaced:
            replaced = self.k.fields(f"{table}/replaced", {"generation": 1})
            require(replaced["generation"] == fields["generation"], f"wrong generation in {table}/replaced")
            stopped = self.k.creation_id(f"{table}/replaced")
            late = {seq for seq in entries if self.k.creation_id(f"{table}/log/log-{seq:010d}") > stopped}
            # A replica can still join, so that queries work, and closes its earlier epoch.
            for seq in sorted(late):
                if entries[seq].closed is None:
                    self.errors.append(f"commit {seq} after {table} was replaced")
        mutations = f"{table}/mutations"
        numbers = self.k.fields(mutations, {"next": 1}, optional={"altered": 1})
        self.recovery[inc] = {
            "state": fields["state"],
            "features": features,
            "position": position,
            "id": fields["id"],
            "entries": entries,
            "closed": closed,
            "late": late,
            "replaced": is_replaced,
            "metadata": self.k.get(f"{table}/metadata").decode(errors="surrogateescape"),
            "columns": self.k.get(f"{table}/columns").decode(errors="surrogateescape"),
            "metadata version": self.k.data_versions[f"{table}/metadata"],
            "mutations": {
                name: self.k.get(f"{mutations}/{name}").decode(errors="surrogateescape")
                for name in self.k.children(mutations)
            },
            "next": number(numbers["next"]),
            "altered": number(numbers.get("altered", "0")),
        }
        for entry in entries.values():
            for part in entry.additions:
                if part.uid[33] == "i":
                    self.insert_tokens[part.uid] = entry.tokens

    def read_entries(self, inc, table, closed, registered):
        names = self.k.children(f"{table}/log")
        entries = {}
        closed_in_log = {}
        finished = defaultdict(int)
        for seq, name in sorted((sequence(name, "log"), name) for name in names):
            path = f"{table}/log/{name}"
            self.log_texts[inc][seq] = self.k.get(path)
            entry = read_log(self.log_texts[inc][seq], seq, is_recovered=inc in self.predecessors)
            if entry.epoch not in self.epochs[inc]:
                self.errors.append(f"unknown log author {entry.epoch} in {path}")
            elif entry.epoch in closed_in_log:
                self.errors.append(f"write after closure of {entry.epoch} in {path}")

            # An epoch can close itself. Only a retained entry proves
            # where the closure falls in the log, even across a gap.
            if seq == 0:
                if entry.epoch not in closed:
                    self.errors.append(f"open creation epoch {entry.epoch} in {path}")
                if entry.epoch in registered:
                    self.errors.append(f"registered creation epoch {entry.epoch} in {table}")
                closed_in_log[entry.epoch] = seq
            if entry.closed is not None:
                if entry.closed not in closed:
                    self.errors.append(f"missing closure for {entry.closed} in {path}")
                if entry.closed in closed_in_log:
                    self.errors.append(f"repeated closure of {entry.closed} in {path}")
                closed_in_log[entry.closed] = seq
            # A cleaner may delete the objects of finished attempts that no record names. The author has built this entry and
            # all before it while this attempt was open.
            for kind, mark in entry.resolved.items():
                finished[entry.epoch, kind] = max(finished[entry.epoch, kind], mark)
            for part in entry.additions + entry.detached:
                mark = finished[entry.epoch, part.uid[33]]
                if number(part.uid[34:]) < mark:
                    self.errors.append(
                        f"addition of {part.uid} in {path}, although all below {mark} were finished"
                    )
            entries[seq] = entry
        require(entries, f"missing log head for {table}")
        return entries, closed_in_log

    def read_token(self, path, inc, partitions):
        fields = self.k.removable_fields(path, {"name": 1, "uid": 1, "block": 1})
        if fields is None:
            return None
        require(not self.k.was_rewritten(path), f"rewritten token {path}")
        # Only an insert in this incarnation can own a token, or one in an earlier incarnation of a recovered table.
        uid = fields["uid"]
        epoch, kind, counter = match(rf"({HEX})-([ic])({NUMBER})", uid)
        number(counter)
        # Or an insert that a recovery has found, and that was attached after it.
        require(kind == "i" or inc in self.predecessors, f"token of an attached part in {path}")
        require(epoch in self.epochs[inc] or inc in self.predecessors, f"unknown token epoch in {path}")
        name = fields["name"]
        info = part_name(name)
        require(not info.patch and info.partition in partitions, f"invalid token partition in {path}")
        require(info.first == info.last == number(fields["block"], 31), f"wrong token block in {path}")
        require(info.level <= 1 and not info.mutation, f"invalid token part in {path}")
        return uid, name, info, self.k.creation_id(path)

    def keeps_rows(self, table, partitions):
        """Whether no merge can ever have left a part of this table without rows."""
        paths = f"{table}/metadata", f"{table}/mutations"
        data, _ = (self.k.get(path) for path in paths)
        text = data.decode(errors="surrogateescape")
        schema = dict(line.partition(": ")[::2] for line in text.removesuffix("\n").split("\n"))
        # Anything unknown would switch the check of the tokens off, and nobody would see it.
        unknown = schema.keys() - KEEPING_KEYS - REMOVING_KEYS
        known = (
            schema.get("metadata format version") == "1" and schema.get("mode") in KEEPING_MODES | REMOVING_MODES
        )
        require(known and not unknown, f"unknown schema of {table} {sorted(unknown)}")
        # A former TTL or a mutation may have deleted rows as well.
        return (
            schema["mode"] in KEEPING_MODES
            and not schema.keys() & REMOVING_KEYS
            and not any(self.k.was_rewritten(path) for path in paths)
            and not any(partition.startswith("patch-") for partition in partitions)
        )

    def merges_without_rows(self, inc, table, partitions, entries):
        merges = [(seq, entry) for seq, entry in entries.items() if entry.unused_uid]
        if not merges or not self.keeps_rows(table, partitions):
            return
        additions = [part for entry in entries.values() for part in entry.additions]
        rows = {part.uid: int(part.metadata["rows"]) for part in additions}
        # A part from another table can bring rows that a lightweight delete has marked there.
        proven = len(entries) == max(entries) + 1 and all(part.uid[33] != "c" for part in additions)
        # Nor is it known what a lost incarnation has brought.
        proven = proven and inc not in self.predecessors
        for seq, entry in merges:
            if any(rows.get(part.uid, 1) for part in entry.removals):
                if proven:
                    self.errors.append(f"merge lost all rows without a reason in {table} at {seq}")
                else:
                    print(f"merge without rows of unknown origin in {table} at {seq}")

    def tokens(self, inc, table, partitions, entries, closed_in_log, voids, live):
        folder = f"{table}/deduplication_hashes"
        hashes = self.k.cleaned_children(folder, set.issuperset)
        if not hashes:
            return

        # A hash can be reused after a drop. Only the newest retained
        # insert of that hash can still own the token.
        inserts = {}
        removals = {}
        latest = {}
        gaps = []
        capacity = []
        log_voids = defaultdict(list)
        previous, previous_id = 0, 0
        for seq, entry in entries.items():
            zxid = self.k.creation_id(f"{table}/log/log-{seq:010d}")
            require(zxid >= previous_id, f"log creation order in {table} at {seq}")
            # Entry zero can only be a table creation.
            if seq > previous + 1:
                gaps.append((previous_id, zxid, seq))
                capacity.append(seq - previous - 1)
            previous, previous_id = seq, zxid
            for part in entry.additions:
                if part.uid[33] == "i" or entry.tokens:
                    inserts[part.uid] = part.name, seq
            for token in entry.tokens:
                latest[token] = seq
            for part in entry.removals:
                removals[part.uid] = seq
            for partition, start, end in entry.voids:
                log_voids[partition].append((start, end, zxid))

        upper = [end for _, end, _ in gaps]
        trimmed = {}
        transactions = {}
        names = {}
        blocks = defaultdict(dict)
        births = {}
        for token in hashes:
            path = f"{folder}/{token}"
            if (fields := self.read_token(path, inc, partitions)) is None:
                continue
            uid, name, info, birth = fields
            births[uid] = birth
            owners = blocks[info.partition]
            require(owners.setdefault(info.first, uid) == uid, f"conflicting token block in {path}")
            if uid[:32] not in self.epochs[inc]:
                # The recovery took it over from the lost incarnation, before the first entry of this log.
                require(birth < self.k.creation_id(f"{table}/table-{inc}"), f"late token of a lost incarnation in {path}")
                continue
            names[name] = uid
            if uid in inserts:
                original, seq = inserts[uid]
                require(original == name and latest.get(token) == seq, f"wrong token origin in {path}")
                log = f"{table}/log/log-{seq:010d}"
                require(self.k.created_together(path, log), f"separate token creation in {path}")
            else:
                # A trimmed insert must fit between retained entries, both
                # by creation transaction id and after any earlier use.
                index = bisect_right(upper, birth)
                require(index < len(gaps), f"no gap for token {path}")
                lower, _, after = gaps[index]
                require(lower < birth and latest.get(token, 0) < after, f"stale token {path}")
                if uid in removals:
                    require(after <= removals[uid], f"token created after removal in {path}")
                if uid[:32] in closed_in_log:
                    require(after <= closed_in_log[uid[:32]], f"token created after closure in {path}")
                origin = name, birth
                require(trimmed.setdefault(uid, origin) == origin, f"inconsistent tokens for {uid}")
                # All hashes in one asynchronous insert share a single log slot.
                if birth not in transactions:
                    require(capacity[index] > 0, f"too many token transactions in gap before {after}")
                    capacity[index] -= 1
            require(transactions.setdefault(birth, uid) == uid, f"multiple token owners at {birth}")
            opened = self.k.observed_creation_id(f"{table}/epochs/{uid[:32]}")
            closed = self.k.observed_creation_id(f"{table}/closed_epochs/{uid[:32]}")
            if opened is not None:
                require(opened < birth, f"token created before join in {path}")
            if closed is not None:
                require(birth < closed, f"token created after closure in {path}")
            if uid in self.parts:
                owner, kind, part = self.parts[uid]
                require(owner == inc and part.name == name, f"wrong token owner in {path}")
                if kind == "parts":
                    require(
                        self.k.created_together(path, f"{table}/parts/{name}"),
                        f"separate token and part in {path}",
                    )

        def check_owner(part):
            # Its token names the part of the lost incarnation.
            if self.is_initial(inc, part.uid):
                return
            require(names.get(part.name, part.uid) == part.uid, f"conflicting token name {part.name}")
            if part.uid[33] in "ic":
                p = part.info
                owner = blocks[p.partition].get(p.first)
                require(owner is None or owner == part.uid, f"conflicting token owner for {part.name}")

        for entry in entries.values():
            for part in entry.additions:
                check_owner(part)
            for part in entry.removals:
                if part.uid not in entry.from_detached:
                    check_owner(part)
        for owner, kind, part in self.parts.values():
            if owner == inc and (kind == "parts" or (kind == "retired" and part.uid[33] != "c")):
                check_owner(part)
        for partition, owners in blocks.items():
            dropped = covered_blocks(owners, log_voids[partition])
            for block, zxid in dropped.items():
                require(
                    births[owners[block]] < zxid, f"token created after void in {table}/{partition} at {block}"
                )
            missing = dropped.keys() - covered_blocks(dropped, voids[partition]).keys()
            require(not missing, f"missing void for token blocks {sorted(missing)} in {table}/{partition}")
        if self.keeps_rows(table, partitions):
            for partition, owners in blocks.items():
                kept = [(start, end, 0) for start, end, _ in live[partition]] + voids[partition]
                lost = owners.keys() - covered_blocks(owners, kept).keys()
                # Those from before a recovery are looked at later, see check_older_tokens.
                older = {block for block in lost if owners[block][:32] not in self.epochs[inc]}
                self.older_tokens[inc].append((table, partition, older))
                if lost := lost - older:
                    self.errors.append(f"no part or void for token blocks {sorted(lost)} in {table}/{partition}")

    def check_older_tokens(self, inc):
        """Not all mutations of the lost incarnation are known, so its merges may have left no rows.
        But what the first state had must be there, if no mutation in it was left to do for the part."""
        state, parts = self.first_states[inc]
        ranges = defaultdict(list)
        for kind, part in parts.values():
            if kind == "parts":
                # A part without rows can go at any time. Others have the mutations up to the version in the name.
                version = part.info.mutation if int(part.metadata["rows"]) else -1
                ranges[part.info.partition].append((part.info.first, part.info.last, version))
        ends, marked = defaultdict(int), defaultdict(int)
        for _, text in state["mutation"]:
            # A lightweight delete only marks the rows. They go with the next merge, also long after this mutation.
            for numbers in (ends, marked) if "_row_exists" in text else (ends,):
                for partition, end in mutated_blocks(text).items():
                    numbers[partition] = max(numbers[partition], end)
        for table, partition, blocks in self.older_tokens[inc]:
            lost = covered_blocks(blocks, ranges[partition])
            mutated = {
                block
                for block, version in lost.items()
                if version < 0 or max(block, version) < ends[partition] or block < marked[partition]
            }
            if mutated:
                print(
                    f"no part for token blocks {sorted(mutated)} in {table}/{partition},"
                    " a mutation from before the recovery can have deleted their rows"
                )
            if lost := lost.keys() - mutated:
                self.errors.append(f"no part or void for token blocks {sorted(lost)} in {table}/{partition}")

    def read_table(self, inc, table):
        self.check_reserved_children(table, inc)
        marker = self.k.fields(
            f"{table}/table-{inc}", dict.fromkeys(("incarnation", "root", "root id", "shards"), 1)
        )
        self.identity(inc, marker)
        layout = self.k.fields(f"{table}/format", {"layout version": 1}, repeated={"feature": 1})
        features = [name for (name,) in layout["feature"]]
        require(
            layout["layout version"] == "1" and features in ([], ["recovery"]), f"unsupported table format {table}"
        )
        cleaning = self.k.fields(f"{table}/cleaning", {}, repeated={"uid": 1})
        for (uid,) in cleaning["uid"]:
            match(UID, uid)
            self.cleaning.add((inc, uid))
        mutations = self.k.fields(f"{table}/mutations", {"next": 1}, optional={"altered": 1})
        number(mutations["next"])
        # Read last, so that an `ALTER` meanwhile can only raise it.
        self.k.get(f"{table}/metadata")
        if "altered" in mutations:
            altered, version = number(mutations["altered"]), self.k.data_versions[f"{table}/metadata"]
            require(altered, f"mutations of {table} with altered 0")
            if altered > version:
                self.errors.append(f"altered {altered} of {table} above metadata version {version}")
        ranges = defaultdict(list)
        part_versions = []
        for kind in ("parts", "detached", "retired"):
            for name in self.k.children(f"{table}/{kind}"):
                path = f"{table}/{kind}/{name}"
                data = self.k.get(path)
                part = read_retired(data) if kind == "retired" else read_part(lines(data))
                require(name == (part.name if kind == "parts" else part.uid), f"misnamed record {path}")
                self.register(inc, kind, part)
                if kind != "retired" and "unconfirmed" in part.metadata:
                    require(kind == "detached" and inc in self.predecessors, f"unconfirmed part {path}")
                # Nobody reads the version of a retired part, and an insert from before a recovery can have the one of an ALTER that was lost.
                elif kind != "retired" and part.metadata is not None:
                    part_versions.append((path, number(part.metadata["metadata version"])))
                if kind == "detached":
                    require(part.uid[33] == "c", f"invalid detached uid {part.uid}")
                    require(not part.info.patch, f"detached patch {part.uid}")
                if kind == "retired":
                    self.reclaimable[part.uid] = self.k.created[path]
                if kind == "parts":
                    ranges[part.info.partition].append((part.info.first, part.info.last, name))
        # Read after the parts, for the same reason.
        self.k.get(f"{table}/metadata")
        version = self.k.data_versions[f"{table}/metadata"]
        for path, part_version in part_versions:
            if part_version > version:
                self.errors.append(f"metadata version {part_version} of {path} above the one of the table, {version}")
        voids = defaultdict(list)
        partitions = self.k.children(f"{table}/block_numbers")
        self.jobs(table, partitions)
        require(ranges.keys() <= set(partitions), f"missing partition parents in {table}")
        for partition in partitions:
            path = f"{table}/block_numbers/{partition}"
            fields = self.k.fields(path, {"base": 1}, repeated={"void": 2})
            require(self.k.created_together(path, f"{table}/jobs/{partition}"), f"creation mismatch for {path}")
            number(fields["base"], 63)
            require(not (fields["void"] and partition.startswith("patch-")), "void in patch partition")
            for start, end in fields["void"]:
                require(number(start, 63) <= number(end, 63), "invalid void range")
                voids[partition].append((int(start), int(end), self.k.creation_id(path)))
        for partition, intervals in ranges.items():
            intervals.sort()
            for left, right in zip(intervals, intervals[1:]):
                if left[1] >= right[0]:
                    self.errors.append(f"overlap in {table} between {left} and {right}")
            if partition.startswith("patch-"):
                continue
            # A merge can span a hole. Its endpoints still come from
            # inputs that were present when the merge was selected.
            endpoints = (block for start, end, _ in intervals for block in (start, end))
            covered = covered_blocks(endpoints, voids[partition])
            for start, end, name in intervals:
                for block in (start, end):
                    if block in covered:
                        self.errors.append(f"void ranges cover endpoint {block} of {table}/{name}")
                        break

        positions, in_use, closed, registered = self.positions(inc, table)
        entries, closed_in_log = self.read_entries(inc, table, closed, registered)
        self.authors[inc] = (self.epochs[inc] - closed) | {entry.epoch for entry in entries.values()}
        for owner, kind, part in self.parts.values():
            # A recovery keeps the name of a part, whatever it has gone through.
            if owner == inc and kind == "parts" and not self.is_initial(inc, part.uid):
                part.check_live()
        self.read_recovery(inc, table, features, closed, registered, entries)
        # A cleaner can trim an entry as soon as a server has written that it does not need it any more. So what is found
        # below is only true if the positions were still the same when the log was read. The log cannot be read first,
        # because a position can be above a head that was read before.
        self.k.compare(positions)
        head = max(entries)
        require(max(positions.values(), default=0) <= head, f"position above head in {table}")
        # A joining replica with applied = -1 starts from its snapshot.
        # It prevents new cleanup but cannot bring back a trimmed prefix.
        # An entry that recovery has not written yet has to stay, whatever the replicas have applied.
        written = self.recovery[inc]["position"] if inc in self.recovery else head
        low = min([*positions.values(), written])
        replay = min([pos for pos in positions.values() if pos >= 0] + [written])
        # A join creates the epoch and position together. If this happened
        # after the cleaning write, an entry could already have drained.
        cleaning_low = min(
            [
                pos
                for path, pos in positions.items()
                if pos >= 0 or not self.k.created_after_update(path, f"{table}/cleaning")
            ]
            + [written]
        )
        if sum(seq > replay for seq in entries) != head - replay:
            self.errors.append(f"log gap above {replay} in {table}")
        if not in_use.issubset(entries):
            self.errors.append(f"missing in-use log entries {in_use - entries.keys()} in {table}")
        added = set()
        removed = {}
        names = set()
        complete = True
        previous = head + 1
        for seq in reversed(entries):
            complete = complete and seq + 1 == previous
            previous = seq
            entry = entries[seq]
            if uid := entry.unused_uid:
                require(uid not in added | removed.keys() | self.parts.keys(), f"uid reused in log {uid}")
                added.add(uid)
            for kind, group in (("parts", entry.additions), ("detached", entry.detached)):
                for part in group:
                    require(part.uid not in added, f"uid reused in log {part.uid}")
                    added.add(part.uid)
                    if part.uid in removed:
                        require(removed[part.uid] == kind, f"wrong removal source for {part.uid}")
                    if kind == "parts":
                        require(part.name not in names, f"name reused in log {part.name}")
                        names.add(part.name)
                    current = self.parts.get(part.uid)
                    # A hole below the applied positions may have contained
                    # the removal. A contiguous suffix needs no such guess.
                    if not complete and seq <= replay and not current:
                        continue
                    if current and (current[1] == "remove" or (current[1] == "retired" and not complete)):
                        require(
                            current[0] == inc and current[2] == replace(part, metadata=None),
                            f"inconsistent removal of {part.uid}",
                        )
                        # The addition still describes individual keys, even
                        # when only a summary remains at the removal.
                        self.parts[part.uid] = inc, current[1], part
                    elif current != (inc, kind, part):
                        self.errors.append(f"unexplained {kind} addition {part.uid} at {seq}")
                    else:
                        self.parts[part.uid] = inc, kind, part
            for part in entry.removals:
                require(part.uid not in added, f"removal before addition {part.uid}")
                removed[part.uid] = "detached" if part.uid in entry.from_detached else "parts"
                self.register(inc, "remove", part)
                cleaning = (inc, part.uid) in self.cleaning
                if seq <= (cleaning_low if cleaning else low) and seq not in in_use:
                    self.reclaimable[part.uid] = self.k.created[f"{table}/log/log-{seq:010d}"]
                elif cleaning:
                    self.errors.append(f"cleaning undrained entry {seq} of {table}")
        if complete and previous == 0:
            for uid, (owner, _, _) in self.parts.items():
                if owner == inc and uid not in added and not self.is_initial(inc, uid):
                    self.errors.append(f"no addition for {uid} in complete log of {table}")
        self.merges_without_rows(inc, table, partitions, entries)
        self.tokens(inc, table, set(partitions), entries, closed_in_log, voids, ranges)

    def references(self):
        expected = {}
        graph = TopologicalSorter()
        # The nodes of both tables and the references are not read at the same time.
        self.errors.about = SEVERAL_TABLES
        for uid, (inc, kind, part) in self.parts.items():
            graph.add(uid, *part.deps)
            for owner, (source, count, size) in part.deps.items():
                expected[owner, uid] = inc, self.tables[inc], count, size
                if source in self.predecessors.get(inc, ()):
                    blobs = self.borrowed.setdefault((source, owner), (count, size))
                    if blobs != (count, size):
                        self.errors.append(f"owner metadata mismatch {source}/{owner}")
                    continue
                if source != inc:
                    self.errors.append(f"cross-table dependency {source}/{owner} of {uid}")
                if owner in self.parts:
                    location, _, record_owner = self.parts[owner]
                    if (source, count, size) != (location, record_owner.count, record_owner.size):
                        self.errors.append(f"owner metadata mismatch {source}/{owner}")
                else:
                    self.errors.append(f"missing dependency {source}/{owner} of {uid}")
        graph.prepare()
        for pair in expected.keys() | self.refs.keys():
            if expected.get(pair) != self.refs.get(pair):
                if pair not in expected and self.is_released_later(*pair):
                    holder = self.refs[pair][0]
                    print(f"pending reference {pair} of {'the lost table ' if holder in self.lost else ''}{holder}")
                    continue
                self.errors.append(
                    f"reference mismatch {pair} expected {expected.get(pair)}, found {self.refs.get(pair)}"
                )

    def is_released_later(self, owner, referrer):
        """Whether somebody still has to remove a reference that no part has. It only keeps objects longer."""
        holder = self.refs[owner, referrer][0]
        # Only the nodes of the table were lost, and not its root. Or it was dropped and can still come back.
        if holder in self.returnable or holder in self.lost and f"{self.prefix}recovery/{holder}/table" in self.objects:
            return True
        # Whoever cleans the owner removes all references that were given up, also when nothing is left of the holder.
        return holder not in self.tables and owner in self.cleaned_uids

    def add_recovery_object(self, inc, name, path):
        """Whether an object below `recovery/<incarnation>/` can belong there."""
        if inc in self.attempts:
            # Nothing reads them. They go with the table that somebody wanted to recover, or with the one that was recovered.
            print(f"pending {path}")
            return True
        if inc not in self.tables and inc not in self.unregistered and inc not in self.lost:
            if re.fullmatch(rf"scratch-{HEX}", name):
                self.proofs[inc].append(path)
                return True
            # The node of a dropped table goes last, and what was decided stays for ever.
            if not re.fullmatch(PERMANENT_NAME, name):
                return False
            self.removed[inc][name] = path
        elif name == "end":
            # Every table can have it, whether recovery is on or not.
            if inc not in self.tables and inc not in self.lost:
                return False
            self.recovery_objects[inc][name] = path
        elif inc not in self.recovery and inc not in self.dropped and inc not in self.lost:
            return False
        elif name == "predecessors":
            return inc in self.predecessors
        elif re.fullmatch(rf"attempt-{HEX}", name):
            # Whoever recovers a table writes this first of all, also if the table is dropped at the same time.
            return inc in self.lost or inc in self.dropped
        elif name == "after-drop":
            if inc not in self.dropped:
                return False
            fields = record(lines(self.bucket.read(path)), {"decision": 1, "root id": 1}, {"successor": 1})
            require(fields == {"decision": "deleted", "root id": self.root_id}, f"unsupported decision in {path}")
            self.deleted.add(inc)
        elif re.fullmatch(rf"scratch-{HEX}", name):
            # It decides nothing. It stays if the process ends while it proves that conditions are respected.
            print(f"pending {path}")
        elif re.fullmatch(
            rf"(?:start|generation)-0{{9}}1|first-0{{9}}1-0{{20}}-{HEX}|delta-0{{9}}1-[0-9]{{20}}"
            rf"|base-0{{9}}1-[0-9]{{20}}-{HEX}|segment-0{{9}}1-[0-9]{{20}}-{HEX}-{NUMBER}",
            name,
        ):
            self.recovery_objects[inc][name] = path
        else:
            return False
        if inc in self.retained:
            self.retained[inc].append(path)
        return True

    def check_recovery_objects(self):
        for inc in sorted(
            self.recovery.keys()
            | self.recovery_objects.keys()
            | self.path_index.keys()
            | self.dropped.keys()
            | self.lost.keys()
        ):
            self.errors.about = inc
            table = self.recovery.get(inc)
            objects = dict(self.recovery_objects[inc])
            end = objects.pop("end", None)
            # Each server writes the index by path before its first commit, and `start` is older than that and is never deleted.
            had_recovery = table or objects or self.path_index.get(inc) or inc in self.lost
            if end or had_recovery:
                self.check_end(inc, end)
            if not had_recovery:
                continue
            is_cleaned = inc in self.dropped or inc in self.lost and (
                inc in self.released or f"{self.prefix}recovery/{inc}/table" not in self.objects
            )
            if end and is_cleaned and not self.path_index.get(inc) and not self.expect_retained_drops:
                if not any(owner == inc for owner, _ in [*self.dropped_blobs, *self.lost_blobs]):
                    self.check_last_steps(inc, objects)
                    continue
            deltas = {
                number(name[-20:].lstrip("0") or "0", 63): name for name in objects if name.startswith("delta-")
            }
            deltas = {start: objects.pop(name) for start, name in deltas.items()}
            decision = objects.pop("generation-0000000001", None)
            if decision:
                how = record(lines(self.bucket.read(decision)), {"decision": 1})["decision"]
                require(how == "closed", f"unsupported decision {how} in {decision}")
                print(f"closed generation {decision}")
            elif table and table["replaced"]:
                self.errors.append(f"{inc} was replaced, but its generation is not closed")
            elif inc in self.lost:
                self.errors.append(f"{inc} was recovered, but its generation is not closed")
            start = objects.pop("start-0000000001", None)
            first = read_start(self.bucket.read(start)) if start else None
            if not first and (not table or table["state"] == "on"):
                self.errors.append(f"missing start of the recovery of {inc}")
            # What a base replaces is ignored for good, also if a slow server writes or deletes it now.
            replaced = max((self.position_of(name) for name in objects if name.startswith("base-")), default=0)
            if first and first not in objects and not replaced:
                self.errors.append(f"missing first state {first} of {inc}")
            older = {name: path for name, path in objects.items() if self.position_of(name) < replaced}
            all_deltas = deltas
            deltas = {start: path for start, path in deltas.items() if start >= replaced}
            objects = {name: path for name, path in objects.items() if self.position_of(name) >= replaced}
            segments = {name: objects.pop(name) for name in list(objects) if name.startswith("segment-")}
            state = parts = None
            if replaced:
                bases = {name: self.read_base(inc, name, path, segments) for name, path in sorted(objects.items())}
                # Everybody takes the one with the smallest id. Others at this position describe the same table.
                chosen, *others = bases
                state, parts = bases[chosen]
                for name in others:
                    self.compare_bases(inc, chosen, bases[chosen], name, bases[name])
                self.check_second_copy(inc, table, first, older, all_deltas, chosen, state)
            else:
                chosen = first
                if inc in self.predecessors:
                    # Of the servers that recover the table, only one has the state that counts. The others stay.
                    read = {name: self.read_base(inc, name, path, segments) for name, path in sorted(objects.items())}
                    if first in read:
                        state, parts = self.first_states[inc] = read[first]
                        self.check_first_entry(inc, table, first, state)
                        self.check_older_tokens(inc)
                else:
                    if first in objects:
                        state = read_state(self.bucket.read(objects[first]))
                    # Two servers can turn recovery on at the same time. The state of the slower one never counts, and it stays.
                    for path in objects.values():
                        self.check_first_state(inc, table, path, state)
            if state:
                self.state_epochs[inc] = {epoch for epoch, *_ in state["epoch"]}
                ends = self.check_chain(inc, table, state, parts or {}, deltas)
                for name in sorted(segments):
                    # The base of a slow server can still come, or never.
                    if self.position_of(name) not in ends:
                        self.errors.append(f"{name} of {inc} is not at an end of the chain")
                    print(f"pending {segments[name]}")
        for inc, uid, path, timestamp in self.unused_copies:
            self.errors.about = inc
            if self.is_overtaken(inc, uid):
                print(f"pending copy of a slower recovery {path}")
            else:
                self.orphan(path, timestamp)
        for inc, successor in sorted(self.lost.items()):
            self.errors.about = inc
            self.compare_with_successor(inc, successor)
            if inc in self.final_states and successor in self.first_states:
                self.check_offered_inserts(inc, successor)

    def compare_with_successor(self, inc, successor):
        """A recovered table begins with what the chain of the lost one says, but its parts are clones that refer to the same blobs."""
        if inc not in self.final_states or successor not in self.first_states:
            print(f"not compared {inc} with {successor}, which has a newer state")
            return
        lost, schema, mutations = self.final_states[inc]
        first, clones = self.first_states[successor]

        def describe(kind, part, deps):
            own = {"uid", "own blobs", "own bytes", "dep", "unconfirmed"}
            content = sorted((key, repr(value)) for key, value in part.metadata.items() if key not in own)
            if "unconfirmed" in part.metadata:
                # The recovery changes the status if the client has repeated the insert since.
                content.append(("unconfirmed", part.metadata["unconfirmed"][1:]))
            return kind, part.name, sorted(deps.items()), content

        expected = []
        statuses = {}
        for uid, (kind, part) in lost.items():
            own = {uid: (inc, part.count, part.size)} if part.count else {}
            deps = part.deps | own
            expected.append(describe(kind, part, deps))
            if "unconfirmed" in part.metadata:
                # Its objects belong to one owner, see read_part.
                statuses[next(iter(deps))] = part.metadata["unconfirmed"][0]
        found = []
        newest = defaultdict(lambda: -1)
        for _, part in lost.values():
            newest[part.info.partition] = max(newest[part.info.partition], part.info.last)
        for uid, (kind, part) in clones.items():
            if "unconfirmed" in part.metadata and part.count:
                # The copy of an insert that the chain does not have.
                if kind != "detached" or part.info.first <= newest[part.info.partition]:
                    self.errors.append(f"unconfirmed {part.name} is in {kind} of the first state of {successor}, but {inc} had newer parts")
                # With another ALTER than the lost one, its indexes and projections can have other expressions than those of the table.
                version = schema["metadata version"]
                expected_version = [str(version)] if number(part.metadata["metadata version"]) > version else []
                if list(part.metadata["unconfirmed"][2:]) != expected_version:
                    self.errors.append(f"unconfirmed {part.name} does not say that {inc} had the metadata version {version}")
                continue
            if uid[33] != "c" or part.count:
                self.errors.append(f"{uid} in the first state of {successor} is no clone")
            if "unconfirmed" in part.metadata:
                status, before = part.metadata["unconfirmed"][0], statuses.get(next(iter(part.deps), None))
                if status not in ("duplicate", before):
                    self.errors.append(f"unconfirmed {part.name} was {before} in {inc}, but is {status} in the first state of {successor}")
            found.append(describe(kind, part, part.deps))
        for missing in sorted(part for part in expected if part not in found):
            self.errors.append(f"{missing[1]} was in {missing[0]} of {inc}, but the first state of {successor} does not have it")
        for extra in sorted(part for part in found if part not in expected):
            self.errors.append(f"{extra[1]} is in {extra[0]} of the first state of {successor}, but {inc} did not have it")
        if len(expected) != len(found):
            self.errors.append(f"{inc} had {len(expected)} parts, but the first state of {successor} has {len(found)}")
        numbers = {"metadata version": number(first["metadata version"])}
        numbers |= {"next": number(first["next"]), "altered": number(first.get("altered", "0"))}
        numbers["features"] = [name for (name,) in first["feature"]]
        present = {"metadata": first["metadata"], "columns": first["columns"], "mutations": dict(first["mutation"])} | numbers
        for key, value in {**schema, **mutations}.items():
            if value != present[key]:
                self.errors.append(f"other {key} in the first state of {successor} than in the chain of {inc}")

    def read_finished_insert(self, inc, uid):
        """The number of its objects and the bytes of its files. Nothing if it has not finished, or if one of its objects is damaged."""
        sizes = self.lost_blobs[inc, uid]
        last = max(sizes)
        if len(sizes) != last + 1:
            return None
        directory = f"{self.shard(inc, uid):02x}/{inc}/{uid[:32]}/{uid[33:]}/"
        content = self.bucket.read(f"{self.prefix}{directory}{last}")
        try:
            if not last:
                places = packed_places(content)
                is_complete = b"insert_tokens.txt" in places and max(map(sum, places.values())) == len(content)
                return (1, sizes[0]) if is_complete else None
            blobs = read_manifest(content, uid)
        except ValueError:
            return None
        size_of = {f"{directory}{index}": size for index, size in sizes.items()}
        if any(size_of.get(key) != number(size) for key, size, _ in blobs):
            return None
        if any(path == "data.packed" for _, _, path in blobs):
            return last + 1, sum(number(size) for _, size, _ in blobs)
        return last + 1, sum(sizes.values()) - sizes[last]

    def check_offered_inserts(self, inc, successor):
        """Nobody knows whether an insert was confirmed that has finished, but is newer than the chain. So a recovery has to offer it."""
        marks, committed = self.known_inserts[inc]
        generation = f"{self.prefix}recovery/{inc}/generation-0000000001"
        if generation not in self.objects:
            # Found already.
            return
        closed = self.objects[generation][1]
        offered = Counter()
        for _, part in self.first_states[successor][1].values():
            if part.count and "unconfirmed" in part.metadata:
                # The manifest of the copy has other keys, so it can have another size.
                is_packed = part.metadata["storage"] == "packed"
                size = sum(number(size) for _, size, _ in part.blobs) if is_packed else part.size - number(part.manifest[1])
                offered[part.count, size, number(part.metadata["unconfirmed"][1])] += 1
        expected = defaultdict(list)
        for owner, uid in sorted(self.lost_blobs):
            if owner != inc or uid[33] != "i" or uid in committed or number(uid[34:]) < marks.get(uid[:32], 0):
                continue
            insert = self.read_finished_insert(inc, uid)
            if not insert:
                print(f"pending insert {uid} of the lost table {inc}, which has not finished or is damaged")
                continue
            # When the upload has ended. Amazon S3 names the start of a multipart upload instead. There, an insert that has finished after the
            # recovery began could look older than that.
            written = max(self.blob_time(inc, uid, index) for index in self.lost_blobs[inc, uid])
            if written >= closed:
                # The recovery can have listed the objects before. The table could not confirm it any more.
                print(f"pending insert {uid} of the lost table {inc}, which has finished after the recovery began")
            else:
                expected[*insert, int(written.timestamp())].append(uid)
        for insert, uids in expected.items():
            if len(uids) > offered[insert]:
                self.errors.append(
                    f"{inc} had {len(uids)} finished inserts with {insert[0]} objects and {insert[1]} bytes of {insert[2]} that are not in its chain, "
                    f"but the first state of {successor} offers only {offered[insert]}: {', '.join(uids[:10])}"
                )

    def blob_time(self, inc, uid, index):
        return self.objects[f"{self.prefix}{self.shard(inc, uid):02x}/{inc}/{uid[:32]}/{uid[33:]}/{index}"][1]

    def check_first_entry(self, inc, table, name, state):
        """Entry 0 of a recovered table is made from the state that counts, and from nothing else."""
        if table and 0 in table["entries"]:
            entry = dict(lines(self.log_texts[inc][0]))
            keys = "id", "created", "replica", "metadata", "columns", "metadata version"
            wrong = [key for key in keys if entry[key] != (state.get(key),)]
            if wrong or entry["type"] != ("recovered",) or entry["first"] != (name,):
                self.errors.append(f"entry 0 of {inc} is not the one of {name}: {', '.join(wrong) or 'type or first'}")
        allowed = {"closed"}
        if {tuple(epoch)[1] for epoch in state["epoch"]} != allowed or state["committed"]:
            self.errors.append(f"{name} of {inc} has epochs or inserts of the lost table")

    def check_last_steps(self, inc, objects):
        """When no blob is left, the entry in the index goes first, then the chain, `table` and the node."""
        if "start-0000000001" not in objects:
            self.errors.append(f"missing start of the recovery of {inc}")
        if inc in self.returnable and inc not in self.deleted:
            self.errors.append(f"the objects of {inc} were deleted before `after-drop` was written")
        state = "pending" if f"{self.prefix}recovery/{inc}/table" in self.objects else "late"
        for name, path in sorted(objects.items()):
            if not re.fullmatch(PERMANENT_NAME, name):
                print(f"{state} {path}")

    def read_end(self, inc):
        path = f"{self.prefix}recovery/{inc}/end"
        if path not in self.objects:
            return None
        return record(lines(self.bucket.read(path)), {"decision": 1, "root id": 1}, {"successor": 1})

    def read_decision(self, inc):
        """What was decided about an incarnation. One that was dropped can still come back until `after-drop` is written."""
        end = self.read_end(inc)
        path = f"{self.prefix}recovery/{inc}/after-drop"
        if end and end["decision"] == "dropped" and path in self.objects:
            after = record(lines(self.bucket.read(path)), {"decision": 1, "root id": 1}, {"successor": 1})
            return after if "successor" in after else {**end, "decision": "deleted"}
        return end

    def find_root(self, inc):
        """The id of the root that may delete the objects of an incarnation, or None if nobody may."""
        end = self.read_decision(inc)
        if not end:
            # Another recovery of the same table was faster, or it was dropped.
            path = f"{self.prefix}recovery/{inc}/predecessors"
            if path not in self.objects:
                return None
            *_, (source, _, _) = read_predecessors(self.bucket.read(path))
            end = self.read_decision(source)
            if not end or end["decision"] == "dropped" or end.get("successor") == inc:
                return None
        seen = set()
        while "successor" in end and end["successor"] not in seen:
            seen.add(end["successor"])
            following = self.read_decision(end["successor"])
            if not following:
                # Then it is in use, and its root knows it.
                return end["root id"] if end["successor"] in self.tables else None
            end = following
        return None if "successor" in end else end["root id"]

    def check_removed(self):
        """What is left for ever of a table with recovery."""
        for inc, objects in sorted(self.removed.items()):
            is_complete = "start-0000000001" in objects if "end" in objects else "predecessors" in objects
            is_known = is_complete and self.find_root(inc) == self.root_id
            for path in objects.values():
                if is_known:
                    print(f"permanent {path}")
                else:
                    self.orphan(path, self.objects[path][1].timestamp())

    def check_proofs(self):
        """`CREATE` proves that conditions are respected before it writes anything else.

        If it is killed there, this one object stays for ever, and nothing else has the id of this incarnation.
        """
        for inc, paths in sorted(self.proofs.items()):
            others = [path for path in self.objects if inc in path and path not in paths]
            for path in paths:
                size, modified = self.objects[path][:2]
                if len(paths) == 1 and size <= len("first") and not others:
                    print(f"unfinished CREATE {inc} before its first object {path}")
                else:
                    self.orphan(path, modified.timestamp())

    def check_end(self, inc, path):
        """The decision how an incarnation ended. It is written before the registration of the dropped table."""
        if not path:
            if inc in self.dropped:
                self.errors.append(f"missing end of the recovery of {inc}, which was dropped")
            if inc in self.lost:
                self.errors.append(f"missing end of {inc}, which was recovered as {self.lost[inc]}")
            return
        fields = record(lines(self.bucket.read(path)), {"decision": 1, "root id": 1}, {"successor": 1})
        decision = fields["decision"]
        require(decision in {"dropped", "successor"}, f"unsupported decision {decision} in {path}")
        require(("successor" in fields) == (decision == "successor"), f"unexpected successor in {path}")
        for key in ("root id", "successor"):
            match(HEX, fields.get(key, "0" * 32))
        if inc in self.lost:
            successor = self.lost[inc]
            if (decision, fields["root id"], fields.get("successor")) != ("successor", self.root_ids[successor], successor):
                self.errors.append(f"{inc} was recovered as {successor}, but {path} says something else")
        elif inc not in self.dropped:
            self.errors.append(f"{inc} is still there, but {path} says {decision}")
        elif decision != "dropped":
            self.errors.append(f"{inc} was dropped, but {path} says {decision}")
        elif fields["root id"] != self.root_ids[inc]:
            self.errors.append(f"{path} was written for another root")

    def check_path_index(self, inc, is_needed):
        """`CREATE` finds the lost tables at its path with these entries. Each replica writes it before its first commit."""
        table = self.lost_paths[inc] if inc in self.lost else self.tables[inc]
        found = self.path_index[inc]
        if is_needed and not found:
            self.errors.append(f"missing entry of {inc} in the index by path")
        for digest, path in found:
            data, end = self.bucket.read(path), b"end\n"
            require(data.endswith(b"\n" + end), f"an entry in the index by path that was cut: {path}")
            named = record(lines(data[: -len(end)]), {"path": 1})["path"]
            if named != table or digest != f"{zlib.crc32(table.encode(errors='surrogateescape')):08x}":
                self.errors.append(f"{path} is for {named}, but the table is {table}")

    @staticmethod
    def position_of(name):
        """The position in the name of a state or a segment."""
        return int(name.split("-")[2])

    def read_base(self, inc, name, path, segments):
        """The state and its parts, each with its kind. Takes the segments of this base."""
        state = read_state(self.bucket.read(path))
        place = {"incarnation": inc, "generation": "1", "position": str(self.position_of(name))}
        if wrong := [key for key, value in place.items() if state[key] != value]:
            self.errors.append(f"wrong {', '.join(wrong)} in {name} of {inc}")
        prefix = f"segment-{name.partition('-')[2]}-"
        records = {}
        for index in range(number(state.get("segments", "0"))):
            segment = segments.pop(f"{prefix}{index}", None)
            if not segment:
                self.errors.append(f"missing {prefix}{index} of {inc}")
                continue
            for uid, part in read_segment(self.bucket.read(segment)).items():
                if uid in records:
                    self.errors.append(f"{uid} is twice in the segments of {name} of {inc}")
                records[uid] = (str(index), part)
        if extra := [other for other in segments if other.startswith(prefix)]:
            self.errors.append(f"{name} of {inc} does not know {sorted(extra)}")
        parts = {}
        listed = [("parts", row) for row in state["part"]]
        listed += [("detached", (expected, uid, index)) for uid, expected, index in state["detached"]]
        for kind, (expected, uid, index) in listed:
            if uid in parts:
                self.errors.append(f"{uid} is twice in {name} of {inc}")
            found, part = records.pop(uid, (None, None))
            if found != index or part.name != expected:
                self.errors.append(f"{uid} of {name} of {inc} is not in its segment")
            else:
                parts[uid] = (kind, part)
        if records:
            self.errors.append(f"{sorted(records)} are in the segments of {name} of {inc}, but not in the base")
        highest = {partition: number(block) for partition, block in state["partition"]}
        for kind, part in parts.values():
            info = part.info
            if (kind == "parts" or "unconfirmed" in part.metadata) and not info.patch and highest.get(info.partition, -1) < info.last:
                self.errors.append(f"{name} of {inc} has no block number for {part.name}")
        return state, parts

    def compare_bases(self, inc, name, base, other_name, other):
        """Servers can have different windows for tokens, and can spread the parts over segments in another way."""
        ignored = {"token", "token window", "segments", "part", "detached", "definition"}
        for key in sorted((base[0].keys() | other[0].keys()) - ignored):
            if sorted(base[0].get(key, [])) != sorted(other[0].get(key, [])):
                self.errors.append(f"{name} and {other_name} of {inc} have a different {key}")
        if base[1] != other[1]:
            self.errors.append(f"{name} and {other_name} of {inc} have different parts")

    def check_second_copy(self, inc, table, first, older, deltas, newest, newest_state):
        """If the newest base is damaged and somebody takes it away, the state before it counts. So that one is complete, and the deltas
        lead from it to the newest one. What is older than that can be incomplete."""
        states = [name for name in older if name == first or name.startswith("base-")]
        if not states:
            return
        # Everybody takes the one with the smallest id.
        name = min(states, key=lambda state: (-self.position_of(state), state))
        segments = {other: path for other, path in older.items() if other.startswith("segment-")}
        state, _ = self.read_base(inc, name, older[name], segments)
        end, last_id = self.position_of(name), state["id"]
        target = self.position_of(newest)
        while end < target:
            if end not in deltas:
                self.errors.append(f"{name} of {inc} is no second copy of {newest}: there is no delta after {end}")
                return
            path = deltas[end]
            from_id, texts = read_delta(self.bucket.read(path))
            require(min(texts) == end + 1, f"{path} begins with entry {min(texts)}")
            if from_id != last_id:
                self.errors.append(f"{path} follows {from_id}, but the second copy has {last_id} there")
            for seq, text in texts.items():
                if table and text != self.log_texts[inc].get(seq, text):
                    self.errors.append(f"entry {seq} of {path} is not the one in the log")
            end = max(texts)
            last_id = read_log(texts[end], end, is_recovered=inc in self.predecessors).id
        if (end, last_id) != (target, newest_state["id"]):
            self.errors.append(f"{name} of {inc} is no second copy of {newest}: its deltas lead to {end} with the id {last_id}")

    def check_chain(self, inc, table, state, parts, deltas):
        """Each delta goes on where the one before has ended, and it has the same entries as the log, byte by byte."""
        beginning = number(state["position"], 63)
        ids = {beginning: state["id"]}
        ends = [beginning]
        chain = {}
        while (path := deltas.pop(ends[-1], None)) is not None:
            from_id, texts = read_delta(self.bucket.read(path))
            require(min(texts) == ends[-1] + 1, f"{path} begins with entry {min(texts)}")
            if from_id != ids[ends[-1]]:
                self.errors.append(f"{path} follows {from_id}, but the chain has {ids[ends[-1]]} there")
            for seq, text in texts.items():
                chain[seq] = read_log(text, seq, is_recovered=inc in self.predecessors)
                ids[seq] = chain[seq].id
                if table and text != self.log_texts[inc].get(seq, text):
                    self.errors.append(f"entry {seq} of {path} is not the one in the log")
            ends.append(max(texts))
        for path in deltas.values():
            self.errors.append(f"{path} is not in the chain, which ends at {ends[-1]}")
        entries_after_first = {**chain, **(table["entries"] if table else {})}
        self.check_path_index(
            inc, inc in self.predecessors or any(e.closed is None for s, e in entries_after_first.items() if s)
        )
        if inc in self.lost:
            parts, _, schema, mutations = self.fold(inc, state, parts, chain)
            self.final_states[inc] = parts, schema, mutations
            self.known_inserts[inc] = self.find_known_inserts(state, chain)
            return ends
        if not table:
            self.check_dropped_state(inc, state, parts, chain)
            return ends
        # A writer can stop after its delta. The next one goes on from there, so there is never a second one.
        position = table["position"]
        if position not in ends[-2:]:
            self.errors.append(f"recovery of {inc} is at {position}, but its chain has the ends {ends[-2:]}")
        elif table["id"] != ids[position]:
            self.errors.append(f"recovery of {inc} is at {table['id']}, but its chain has {ids[position]} there")
        if lost := [seq for seq in chain if seq > position and seq not in table["entries"]]:
            self.errors.append(f"entries {lost} of {inc} are in a delta, but not in the log")
        if late := sorted(table["late"] & chain.keys()):
            self.errors.append(f"entries {late} of {inc} are in a delta, but were committed after it was replaced")
        self.check_fold(inc, table, state, parts, chain)
        return ends

    @staticmethod
    def find_known_inserts(state, chain):
        """Every insert with a lower number than the mark of its epoch is in the chain, or it can never be confirmed."""
        marks = {epoch: number(mark) for epoch, _, mark in state["epoch"]}
        committed = {uid for (uid,) in state["committed"]}
        for entry in chain.values():
            marks[entry.epoch] = max(marks.get(entry.epoch, 0), entry.resolved["i"])
            committed.add(entry.id)
        return marks, committed

    def check_fold(self, inc, table, base, parts, chain):
        """What a recovery would restore, continued by the rest of the log, has to be what Keeper has."""
        beginning = number(base["position"], 63)
        entries = {seq: entry for seq, entry in {**table["entries"], **chain}.items() if seq > beginning}
        if sorted(entries) != list(range(beginning + 1, beginning + len(entries) + 1)):
            # Found as a gap in the log already.
            return
        state, closed, schema, mutations = self.fold(inc, base, parts, entries)
        found = {
            uid: (kind, part)
            for uid, (owner, kind, part) in self.parts.items()
            if owner == inc and kind in ("parts", "detached")
        }
        for uid in sorted(state.keys() | found.keys()):
            if state.get(uid) != found.get(uid):
                where = (
                    "only in Keeper"
                    if uid not in state
                    else "missing in Keeper"
                    if uid not in found
                    else "different"
                )
                self.errors.append(f"{uid} of {inc} is {where}, compared with the chain of its recovery")
        for key, value in {**schema, **mutations}.items():
            if value != table[key]:
                self.errors.append(f"other {key} of {inc} in Keeper than in the chain of its recovery")
        if missing := sorted(closed - table["closed"]):
            self.errors.append(f"epochs {missing} of {inc} are closed only in the chain of its recovery")

    def fold(self, inc, base, parts, entries):
        """The parts with their kinds, the closed epochs, the schema and the mutations after these entries."""
        state = dict(parts)
        closed = {epoch for epoch, is_closed, _ in base["epoch"] if is_closed == "closed"}
        keys = "metadata", "columns", "metadata version"
        schema = {key: base[key] for key in keys} | {"metadata version": number(base["metadata version"])}
        # `T/format` names them, too, and the recovered table gets them from here.
        schema["features"] = [name for (name,) in base["feature"]]
        pending = {mutation: text for mutation, text in base["mutation"]}
        mutations = {"mutations": pending, "next": number(base["next"]), "altered": number(base.get("altered", "0"))}
        for seq, entry in sorted(entries.items()):
            if entry.schema:
                schema |= dict(zip(keys, entry.schema, strict=True))
            if entry.mutation:
                name, text = entry.mutation
                pending[name] = text
                mutations["next"] = number(name.lstrip("0") or "0") + 1
                if entry.schema:
                    mutations["altered"] = schema["metadata version"]
            for name in entry.forgotten:
                if pending.pop(name, None) is None:
                    self.errors.append(f"entry {seq} removes the mutation {name}, which the chain of {inc} does not have")
            for part in entry.removals:
                kind, _ = state.pop(part.uid, (None, None))
                if kind != ("detached" if part.uid in entry.from_detached else "parts"):
                    self.errors.append(
                        f"entry {seq} removes {part.uid}, which the chain of {inc} does not have there"
                    )
            for kind, group in (("parts", entry.additions), ("detached", entry.detached)):
                state |= {part.uid: (kind, part) for part in group}
            closed |= {entry.closed} - {None}
        return state, closed, schema, mutations

    def check_dropped_state(self, inc, base, parts, chain):
        """The chain describes the table at the moment of its drop. As long as its objects are kept, its rows can come back."""
        state, *_ = self.fold(inc, base, parts, chain)
        errors = []
        for uid, (kind, part) in sorted(state.items()):
            # Blobs that it has borrowed from another table are only there as long as that table has them.
            needed = {uid: (part.count, part.size)}
            needed |= {dep: (count, size) for dep, (source, count, size) in part.deps.items() if source == inc}
            for owner, (count, size) in needed.items():
                sizes = self.dropped_blobs.get((inc, owner), {})
                if len(sizes) != count or max(sizes, default=-1) >= count:
                    errors.append(
                        f"{part.name} was in {kind} of {inc} at its drop, but {owner} has {len(sizes)} of {count} blobs"
                    )
                elif sum(sizes.values()) != size:
                    errors.append(f"{part.name} was in {kind} of {inc} at its drop, but {owner} has wrong total bytes")
        # The blobs of an insert that has failed, or of a part from before the base. Or an entry is missing at the end of the chain.
        known = state.keys() | {
            part.uid for entry in chain.values() for part in [*entry.additions, *entry.detached]
        }
        left = {uid for owner, uid in self.dropped_blobs if owner == inc}
        for uid in sorted(left - known):
            print(f"not in the chain of dropped {inc}: {uid}")
        # After its lifetime all blobs go, except those that another table uses. The audit does not know the lifetime.
        used = {owner for owner, _ in self.refs}
        may_delete = inc in self.deleted or inc not in self.returnable
        if errors and left & known <= used and may_delete and not self.expect_retained_drops:
            print(f"deleted the blobs of dropped {inc}, except for {len(left & known)} parts that are in use")
        else:
            for error in errors:
                self.errors.append(error)

    def check_first_state(self, inc, table, path, chosen):
        fields = dict(read_state(self.bucket.read(path)))
        (creator,) = match(rf"({HEX})-f0", fields["id"])
        del fields["token window"]
        # The statement of one replica, no other one has to agree with it.
        fields.pop("definition", None)
        if table and creator not in table["closed"]:
            self.errors.append(f"{path} begins with {fields['id']}, which has not created the table")
        # Whether the chosen state has the right ones shows when the chain is compared with Keeper.
        schema = {key: (chosen or fields)[key] for key in ("metadata", "columns")}
        expected = schema | {
            "incarnation": inc,
            "generation": "1",
            "position": "0",
            "id": table["id"] if table and not table["position"] else fields["id"],
            "metadata version": "0",
            "next": "0",
            "epoch": [[creator, "closed", "0"]],
            "feature": [["recovery"]],
        }
        expected |= {key: [] for key in ("mutation", "partition", "part", "detached", "token", "committed")}
        fields = {
            key: [list(row) for row in value] if isinstance(value, list) else value
            for key, value in fields.items()
        }
        for key in sorted(expected.keys() | fields.keys()):
            if fields.get(key, []) != expected.get(key, []):
                self.errors.append(f"wrong {key} in the first state {path}")

    def check_insert(self, part, manifest):
        """With recovery, an insert says in the object storage which tokens it has and which object is which file."""
        if part.metadata["storage"] == "packed":
            (packed,) = (key for key, _, path in part.blobs if path == "data.packed")
            if self.prefix + packed not in self.objects:
                return
            archive = self.bucket.read(self.prefix + packed)
            last = self.prefix + packed.rsplit("/", 1)[0] + f"/{part.count - 1}"
            if part.count > 1 and last in self.objects:
                try:
                    blobs = read_manifest(self.bucket.read(last), part.uid)
                except ValueError as error:
                    self.errors.append(f"last object {last} of the insert is no manifest: {error}")
                else:
                    if sorted(map(tuple, blobs)) != sorted(map(tuple, part.blobs)):
                        self.errors.append(f"manifest {last} disagrees with the record of {part.uid}")
        try:
            if part.metadata["storage"] == "full":
                content = small_file(manifest, "insert_tokens.txt")
            else:
                content = packed_file(archive, "insert_tokens.txt")
            tokens = None if content is None else read_insert_tokens(content)
        except ValueError as error:
            self.errors.append(f"insert_tokens.txt of {part.uid} cannot be read: {error}")
            return
        if tokens is None:
            self.errors.append(f"insert {part.uid} without insert_tokens.txt")
        elif tokens != self.insert_tokens.get(part.uid, tokens):
            self.errors.append(f"insert_tokens.txt of {part.uid} disagrees with its log entry")

    def check_part(self, inc, part):
        manifest = None
        if part.manifest:
            key, size = part.manifest
            if self.prefix + key not in self.objects:
                self.errors.append(f"missing manifest {key} of {part.uid}")
                return
            _, owner, index, _ = owner_of(key)
            require(owner == part.uid or owner in part.deps, f"unknown manifest owner {owner}")
            count = part.count if owner == part.uid else part.deps[owner][1]
            require(index + 1 == count, f"manifest is not last {key}")
            if owner != part.uid:
                require(not part.count, f"own blobs with borrowed manifest {part.uid}")
            manifest = self.bucket.read(self.prefix + key)
            blobs = read_manifest(manifest, owner, part.info.patch)
            blobs.append((key, size, ""))
        else:
            blobs = part.blobs

        if part.metadata["storage"] == "packed":
            archives = [(path, key, number(size)) for key, size, path in blobs if path.endswith("data.packed")]
            heads = [("data.packed", part.metadata["head"][0], part.metadata["metadata hash"])]
            for name, end, digest in part.metadata["projection"]:
                heads.append((f"{name}.proj/data.packed", end, digest))
            require(
                sorted(path for path, _, _ in archives) == sorted(path for path, _, _ in heads),
                f"archives of {part.uid} disagree with its record",
            )
            for (path, key, length), (_, end, digest) in zip(sorted(archives), sorted(heads)):
                last = part.metadata["head"][1] if path == "data.packed" else end
                if int(last) > length:
                    self.errors.append(f"packed head outside {path} for {part.uid}")
                elif self.prefix + key in self.objects:
                    content = self.bucket.read(self.prefix + key, int(end))
                    if siphash128(content) != digest:
                        self.errors.append(f"wrong metadata hash of {path} for {part.uid}")
                    if path == "data.packed" and part.small_files not in (None, content):
                        self.errors.append(f"packed small files mismatch for {part.uid}")
        else:
            if siphash128(manifest) != part.metadata["metadata hash"]:
                self.errors.append(f"wrong metadata hash of the manifest for {part.uid}")
            if part.small_files not in (None, manifest):
                self.errors.append(f"manifest small files mismatch for {part.uid}")

        owners = {}
        seen = set()
        sizes = defaultdict(int)
        for key, size, _ in blobs:
            require(key not in seen, f"duplicate blob {key} of {part.uid}")
            seen.add(key)
            source, owner, index, shard = owner_of(key)
            require(source in self.shards and shard == self.shard(source, owner), f"invalid location {key}")
            if owner == part.uid:
                require(source == inc and index < part.count, f"invalid own key {key}")
            else:
                require(owners.setdefault(owner, source) == source, f"multiple incarnations of {owner}")
                require(owner in part.deps and index < part.deps[owner][1], f"invalid dependency key {key}")
            expected = number(size)
            sizes[owner] += expected
            if self.prefix + key not in self.objects:
                self.errors.append(f"missing blob {key} of {part.uid}")
            elif self.objects[self.prefix + key][0] != expected:
                self.errors.append(f"size mismatch {key} of {part.uid}")
        require(
            owners == {uid: source for uid, (source, _, _) in part.deps.items()},
            f"dependency list disagrees with keys of {part.uid}",
        )
        if inc in self.recovery and part.uid[33] == "i":
            self.check_insert(part, manifest)
        # A file written twice may leave a numbered object out of the
        # manifest. The inventory still has to account for all its bytes.
        if part.uid[33] == "m":
            for dep, (_, _, size) in part.deps.items():
                if sizes[dep] * 2 < size:
                    self.errors.append(f"mutation {part.uid} uses under half the bytes of {dep}")

    def shard(self, inc, uid):
        return zlib.crc32(uid.encode()) % self.shards[inc]

    def orphan(self, key, timestamp):
        age = time.time() - timestamp
        message = f"orphan {key} age={age:.1f}s"
        if self.gc_seconds == 0 or age > self.gc_seconds or age < 0:
            self.errors.append(message)
        else:
            print("pending", message)

    def read_predecessors(self):
        for path in self.objects:
            if re.fullmatch(rf"{re.escape(self.prefix)}recovery/{HEX}/predecessors", path):
                # The sign of life of a lost root stays, also when nothing else is left of its tables.
                self.lost_roots |= {root_id for _, root_id, _ in read_predecessors(self.bucket.read(path))}
        for inc in self.tables:
            path = f"{self.prefix}recovery/{inc}/predecessors"
            if path not in self.objects:
                continue
            self.errors.about = inc
            chain = read_predecessors(self.bucket.read(path))
            names = [lost for lost, _, _ in chain]
            for index, (lost, root_id, shards) in enumerate(chain):
                require(lost not in self.tables and lost not in self.lost, f"{lost} has more than one successor, or is a table here")
                if lost in self.released:
                    found = self.root_ids[lost], self.shards[lost]
                    require(found == (root_id, number(shards)), f"identity mismatch for the released {lost}")
                self.lost[lost] = [*names, inc][index + 1]
                self.root_ids[lost] = root_id
                self.shards[lost] = number(shards)
                if index:
                    self.predecessors[lost] = names[:index]
            self.predecessors[inc] = names
        self.errors.about = None

    def is_attempt(self, inc):
        """Whether somebody has begun to recover a table as `inc`, but another recovery of the same table counts."""
        path = f"{self.prefix}recovery/{inc}/predecessors"
        if path not in self.objects:
            return False
        *_, (source, _, _) = read_predecessors(self.bucket.read(path))
        return source in self.dropped or self.lost.get(source, inc) != inc

    def read_markers(self):
        self.read_predecessors()
        self.unregistered = set()
        unregistered_paths = set()
        for path in self.objects:
            key = path.removeprefix(self.prefix)
            marker = re.fullmatch(rf"recovery/({HEX})/table", key)
            if not path.startswith(self.prefix) or not marker:
                continue
            inc = marker[1]
            self.errors.about = inc if inc in self.tables else None
            fields = record(
                lines(self.bucket.read(path)),
                dict.fromkeys(("incarnation", "T", "root", "root id", "shards", "created"), 1),
            )
            number(fields["created"], 63)
            if inc in self.lost:
                found = fields["incarnation"], fields["root id"], number(fields["shards"])
                require(found == (inc, self.root_ids[inc], self.shards[inc]), f"identity mismatch for the lost {inc}")
                self.lost_paths[inc] = fields["T"]
                continue
            if inc in self.released or inc not in self.tables and self.is_attempt(inc):
                # Of a released one, nobody who has replaced it is left, or it is an attempt.
                print(f"{'released' if inc in self.released else 'lost attempt'} {inc}")
                self.attempts.add(inc)
                self.shards[inc] = number(fields["shards"])
                continue
            if inc not in self.tables:
                table = fields["T"]
                validate_path(table)
                if not self.k.missing(f"{table}/table-{inc}") or not self.k.missing(f"{table}/dropping-{inc}"):
                    self.errors.append(f"missing registry entry for {inc}")
                    continue
                match(HEX, fields["root id"])
                self.root_ids[inc] = fields["root id"]
                self.shards[inc] = number(fields["shards"])
                require(1 <= self.shards[inc] <= 256, "invalid shard count")
                self.unregistered.add(inc)
                unregistered_paths.add(table)
            else:
                require(fields["T"] == self.tables[inc], f"wrong table path for {key}")
            self.identity(inc, fields)
        self.errors.about = None

        # A path known only from an S3 marker gives no proof of ownership.
        # Even there, `format` cannot exist by itself after an interrupted `CREATE`.
        for table in sorted(unregistered_paths.difference(self.tables.values())):
            if not self.k.missing(f"{table}/format"):
                if not any(re.fullmatch(TABLE_MARKER, name) for name in self.k.children(table)):
                    self.errors.append(f"format without table marker in {table}")

    def find_unfinished(self):
        """What a `CREATE` has left that was killed before its request to Keeper: any of the three objects that it writes at once.

        A late request can also bring back one of them after they were deleted. Nobody has ever known such an incarnation, so nothing else in
        the bucket has its id. An entry in the index by path would block the path for ever.
        """
        names = defaultdict(dict)
        others = set()
        for path in self.objects:
            key = path.removeprefix(self.prefix)
            found = re.fullmatch(rf"recovery/({HEX})/(table|{FIRST_NAME}|{START_NAME})", key)
            if path.startswith(self.prefix) and found:
                names[found[1]][found[2]] = path
            others.update(inc for inc in re.findall(HEX, path) if not found or inc != found[1])
        known = self.tables.keys() | self.dropped.keys() | self.released.keys() | self.lost.keys() | self.attempts
        for inc, paths in names.items():
            firsts = [name for name in paths if name.startswith("first-")]
            if inc in known or inc in others or len(firsts) > 1:
                continue
            # A table that was dropped and cleaned without writing `end` leaves just this one. A killed `CREATE` hardly ever does.
            if paths.keys() == {START_NAME} and not self.allow_waiting:
                continue
            if "table" in paths and self.root_ids.get(inc) != self.root_id:
                continue
            if START_NAME in paths:
                named = re.fullmatch(rf"format version: 1\nfirst: ({FIRST_NAME})\n", self.bucket.read(paths[START_NAME]).decode())
                if not named or firsts and firsts != [named[1]]:
                    continue
            if firsts:
                state = self.bucket.read(paths[firsts[0]])
                # The first state of a recovery also says when and by whom it was written.
                if f"\nincarnation: {inc}\n".encode() not in state or b"\ncreated: " in state:
                    continue
            self.unfinished[inc] = set(paths.values())

    def check_keys(self, uploads):
        present = defaultdict(set)
        sizes = defaultdict(int)
        data = set()
        self.find_unfinished()
        unfinished = set().union(*self.unfinished.values())
        refs = {owner for owner, _ in self.refs}
        live_epochs = set().union(*self.epochs.values()) if self.retained else set()
        for path, (size, modified, _) in self.objects.items():
            key = path.removeprefix(self.prefix)
            timestamp = modified.timestamp()
            self.errors.about = self.owner_of_key(key)
            if self.is_sign_elsewhere(path):
                self.signs_elsewhere.add(path)
                continue
            if path.startswith(self.prefix):
                if re.fullmatch(rf"recovery/{HEX}/table", key) or path in unfinished:
                    continue
                recovery = re.fullmatch(
                    rf"recovery/({HEX})/((?:start-|first-|scratch-|delta-|generation-|base-|segment-|attempt-).+|end|after-drop|predecessors)",
                    key,
                )
                if recovery and self.add_recovery_object(*recovery.groups(), path):
                    continue
                alive = re.fullmatch(ALIVE_KEY, key)
                if alive and not size and alive[1] in {self.root_id, *self.root_ids.values(), *self.lost_roots}:
                    self.signs_of_life.add(path)
                    if not self.tables:
                        # One for each root, and nobody deletes it. Without a table, nothing else explains it.
                        print(f"sign of life {path}")
                    continue
                mark = re.fullmatch(MARK_KEY, key)
                if mark and int(mark[2]) and mark[1] in {self.root_id, *self.root_ids.values(), *self.lost_roots}:
                    self.marks[path] = (mark[1], int(mark[2]))
                    continue
                indexed = re.fullmatch(INDEX_KEY, key)
                if indexed and indexed[2] in self.attempts:
                    continue
                if indexed and (indexed[2] in self.recovery or indexed[2] in self.dropped or indexed[2] in self.lost):
                    self.path_index[indexed[2]].append((indexed[1], path))
                    if indexed[2] in self.retained:
                        self.retained[indexed[2]].append(path)
                    continue
                if re.fullmatch(KEY, key):
                    inc, uid, index, shard = owner_of(key)
                    data.add(inc)
                    if inc in self.epochs and uid[:32] not in self.epochs[inc]:
                        self.errors.append(f"unknown epoch {inc}/{uid[:32]} for {path}")
                        continue
                    if inc in self.shards and shard == self.shard(inc, uid):
                        if inc in self.attempts and (uid[33] == "c" or inc in self.released):
                            # It had copied the uncertain inserts.
                            print(f"pending copy of a lost attempt {path}")
                            continue
                        if inc in self.lost:
                            # Those that no part uses any more stay, too, until the table is released.
                            self.lost_blobs[inc, uid][index] = size
                            continue
                        if inc in self.dropped:
                            self.dropped_blobs[inc, uid][index] = size
                        if inc in self.retained and uid[:32] not in live_epochs:
                            self.retained[inc].append(path)
                            continue
                        if inc in self.dropped:
                            timestamp = max(timestamp, self.dropped[inc])
                        if inc in self.unregistered:
                            continue
                        if self.belongs_to_job(inc, uid):
                            continue
                        if uid in self.parts and self.parts[uid][0] == inc and index < self.parts[uid][2].count:
                            present[inc, uid].add(index)
                            sizes[inc, uid] += size
                            continue
                        if inc in self.tables and inc not in self.dropped and self.is_initial(inc, uid):
                            self.unused_copies.append((inc, uid, path, timestamp))
                            continue
            self.orphan(path, timestamp)
        self.errors.about = None
        # Whoever counts the objects does not want the marks, because their number depends only on the time.
        self.objects = {path: found for path, found in self.objects.items() if path not in self.marks and path not in self.signs_elsewhere}
        for (source, owner), (count, size) in sorted(self.borrowed.items()):
            blobs = self.lost_blobs.get((source, owner), {})
            total = sum(blobs.values())
            if len(blobs) != count or max(blobs, default=-1) >= count or total != size:
                self.errors.append(
                    f"{source}/{owner} of a lost table has {len(blobs)} of {count} blobs, {total} of {size} bytes"
                )
        for inc in sorted(self.unfinished):
            print(f"unfinished CREATE {inc}")
        for inc in sorted(self.unregistered - self.unfinished.keys()):
            print(f"waiting {inc} for recovery or release")
            if not self.allow_waiting:
                self.errors.append(f"unexpected waiting incarnation {inc}")
        for inc in self.dropped.keys() | self.released.keys() | self.lost.keys():
            self.errors.about = inc
            if inc in data and f"{self.prefix}recovery/{inc}/table" not in self.objects:
                self.errors.append(f"early table marker removal for {inc}")
        for (key, upload), initiated in uploads.items():
            inc = self.errors.about = self.owner_of_key(key.removeprefix(self.prefix))
            if inc and self.belongs_to_job(inc, owner_of(key.removeprefix(self.prefix))[1]):
                continue
            self.orphan(f"multipart {key} {upload}", initiated.timestamp())

        for uid, (inc, kind, part) in self.parts.items():
            self.errors.about = inc
            if self.gc_seconds and uid in self.reclaimable and uid not in refs and present[inc, uid]:
                age = time.time() - self.reclaimable[uid]
                if age > self.gc_seconds or age < 0:
                    self.errors.append(f"reclaimable {kind} {inc}/{uid} record age={age:.1f}s")
            cleaning = (inc, uid) in self.cleaning
            if cleaning and (kind in ("parts", "detached") or uid in refs):
                self.errors.append(f"cleaning protected uid {uid}")
            if not cleaning and len(present[inc, uid]) != part.count:
                # Avoid enumerating an untrusted count from a removal.
                index = next(i for i in range(len(present[inc, uid]) + 1) if i not in present[inc, uid])
                self.errors.append(
                    f"missing blob {inc}/{uid} index={index}, found {len(present[inc, uid])}/{part.count}"
                )
            elif not cleaning and sizes[inc, uid] != part.size:
                self.errors.append(f"wrong total bytes for {inc}/{uid}")
            if part.metadata is not None and not cleaning:
                self.check_part(inc, part)

    def check_reused_path(self, table, children):
        # A table registered under a different root can now own this path.
        # Inspect only the direct children. Recovery markers are unsupported.
        markers = sorted(name for name in children if name.startswith(MARKER_PREFIXES))
        if not markers:
            if "format" in children:
                self.errors.append(f"format without table marker in {table}")
        elif len(markers) > 1:
            self.errors.append(f"unexpected markers in {table} {markers}")
        else:
            name = markers[0]
            marker = re.fullmatch(TABLE_MARKER, name)
            if not marker or (marker[1] in self.tables and self.tables[marker[1]] != table):
                self.errors.append(f"unexpected marker {table}/{name}")
            elif marker[1] not in self.tables:
                print(f"another registration at {table}/{name}")

    def check_dropped_paths(self):
        paths = defaultdict(list)
        for inc in self.dropped:
            paths[self.tables[inc]].append(inc)
        live = {table for inc, table in self.tables.items() if inc not in self.dropped}
        for table, dropped in paths.items():
            self.errors.about = dropped[0]
            exists = not self.k.missing(table)
            children = set(self.k.children(table, allow_ephemeral=True)) if exists else set()
            if table not in live:
                self.check_reused_path(table, children)
            for inc in dropped:
                self.errors.about = inc
                require(f"dropping-{inc}" not in children, f"unfinished table drop {table}/dropping-{inc}")
                if f"table-{inc}" in children:
                    self.errors.append(f"live marker for dropped incarnation {inc} in {table}")
                    continue
                # The last replica registers the drop before the final multi removes `T`.
                # A new namespace or another table can use the path only after that.
                registry = f"{self.k.root}/dropped_tables/{inc}"
                if exists and self.k.creation_id(table) <= self.k.creation_id(registry):
                    self.errors.append(f"Keeper path {table} survived drop of {inc}")
                    continue
                if self.expect_retained_drops:
                    key = f"{self.prefix}recovery/{inc}/table"
                    if key in self.objects:
                        self.retained[inc] = [key]
                    else:
                        self.errors.append(f"missing table marker {key}")

    def check_marks(self):
        """Keeper has to know the newest mark. Otherwise it has started with an older copy of its data."""
        marks = {number: path for path, (root_id, number) in self.marks.items() if root_id == self.root_id}
        if not marks:
            return
        newest = max(marks)
        # Without `self.k`, because the nodes change all the time. They are newer than the list of the objects.
        client, parent = self.k.client, f"{self.k.root}/marks"
        nodes = []
        for name in client.get_children(parent) if client.exists(parent) else []:
            fields = record(lines(client.get(f"{parent}/{name}")[0]), {"number": 1, "id": 1}, {"previous id": 1})
            nodes.append((number(fields["number"]), fields["id"], fields.get("previous id")))
        if any(announced > newest + 1 for announced, _, _ in nodes):
            return
        ident = record(lines(self.bucket.read(marks[newest])), {"id": 1})["id"]
        if not any((newest, ident) in ((announced, last), (announced - 1, previous)) for announced, last, previous in nodes):
            self.errors.append(f"Keeper does not know the mark {marks[newest]}, so it has started with an older copy of its data")

    def is_mark(self, path):
        found = re.fullmatch(MARK_KEY, path.removeprefix(self.prefix))
        return found and (path in self.marks or found[1] in {root_id for root_id, _ in self.marks.values()} | {self.root_id})

    def is_sign_elsewhere(self, path):
        """All tables have their data below the prefix, `registry` has checked that."""
        found = re.fullmatch(ELSEWHERE, path)
        return found and not path.startswith(self.prefix) and (found[1] or found[2]) == self.root_id

    def belongs_to_job(self, inc, uid):
        if uid not in self.running or uid in self.parts or self.gc_seconds:
            return False
        self.changed[inc] = f"running job {self.running[uid]}"
        return True

    def owner_of_key(self, key):
        found = re.fullmatch(rf"recovery/({HEX})/.+|{INDEX_KEY}", key)
        inc = (found[1] or found[3]) if found else owner_of(key)[0] if re.fullmatch(KEY, key) else None
        return inc if inc in self.tables else None

    def find_changes(self):
        """Fill and return `changed`. What was seen once stays there, because a node can come and go."""
        if self.inventory is not None:
            objects, uploads = self.bucket.inventory()
            keys = {path for path, _ in self.inventory[0].items() ^ objects.items()}
            # A server writes the sign of life again every 30 seconds. An audit of a large table takes longer.
            keys = [path for path in keys if not (path in self.signs_of_life and objects.get(path, [1])[0] == 0)]
            keys = [path for path in keys if not self.is_mark(path) and not self.is_sign_elsewhere(path)]
            keys += [path for (path, _), _ in self.inventory[1].items() ^ uploads.items()]
            for path in sorted(keys):
                owner = self.owner_of_key(path.removeprefix(self.prefix))
                self.changed.setdefault(owner, f"object inventory changed during audit: {path}")
        owners = defaultdict(list)
        for inc, table in self.tables.items():
            owners[table].append(inc)
        for path, reason in self.k.changes():
            while path and path not in owners:
                path = path.rpartition("/")[0]
            # The list of the tables and the references concern every table.
            for owner in owners[path] if path else [None, *self.tables]:
                self.changed.setdefault(owner, reason)
        return self.changed

    def run(self):
        self.inventory = self.bucket.inventory()
        self.objects, uploads = self.inventory
        self.k.client.sync(self.k.root)
        self.registry()
        self.read_markers()
        self.check_dropped_paths()
        for inc, table in self.tables.items():
            if inc not in self.dropped:
                self.errors.about = inc
                self.read_table(inc, table)
                key = f"{self.prefix}recovery/{inc}/table"
                if key not in self.objects:
                    self.errors.append(f"missing table marker {key}")
        cleaned = self.dropped.keys() | self.released.keys()
        keys = (path.removeprefix(self.prefix) for path in self.objects if path.startswith(self.prefix))
        owners = (owner_of(key) for key in keys if re.fullmatch(KEY, key))
        self.cleaned_uids = {uid for inc, uid, _, _ in owners if inc in cleaned}
        self.references()
        self.check_keys(uploads)
        self.check_recovery_objects()
        self.check_marks()
        self.errors.about = None
        self.check_removed()
        self.check_proofs()
        self.errors.about = SEVERAL_TABLES
        for reason in self.find_changes().values():
            raise ValueError(reason)
        # The comparison above allows that a lease has come meanwhile.
        for inc in self.released:
            self.k.check_lifetime_of_lease(f"{self.k.root}/dropped_tables/{inc}/cleaner")
        for inc, table in self.tables.items():
            self.errors.about = inc
            if inc in self.dropped:
                self.k.check_lifetime_of_lease(f"{self.k.root}/dropped_tables/{inc}/cleaner")
                continue
            if (holder := self.k.lease(f"{table}/cleaner")) is not None:
                require(holder in self.epochs[inc], f"unknown cleaner {holder} of {table}")
            for name in ("last_cleaning", "lightweight_updates"):
                try:
                    getattr(self.k, name)(f"{table}/{name}")
                except ValueError as error:
                    # These nodes say nothing about parts and objects, so everything else that was found stays true.
                    self.errors.append(f"invalid {table}/{name}: {error}")
        self.errors.about = None
        found = {without_age(finding) for finding in self.errors}
        for finding in self.kept.values():
            if without_age(finding) not in found:
                self.errors.append(finding)
        if self.expect_retained_drops:
            count = total = 0
            for inc, paths in sorted(self.retained.items()):
                for path in sorted(paths):
                    size = self.objects[path][0]
                    print(f"not deleted {inc} {path} bytes={size}")
                    count += 1
                    total += size
            print(f"retained incarnations={len(self.retained)} objects={count} bytes={total}")
        print(
            f"tables={len(self.tables)} parts={len(self.parts)} refs={len(self.refs)} "
            f"objects={len(self.objects)} uploads={len(uploads)} errors={len(self.errors)}"
        )
        for error in sorted(self.errors):
            print(error)
        return int(bool(self.errors))


def repeat_audit(make, seconds):
    """Audit until nothing has changed from the beginning of a reading to its end. Return the last audit and its status.

    Servers clean and merge also when nobody uses the tables, and what was read before and after a change does not belong
    together. So a finding about a table that has changed meanwhile can be false, and the next reading decides. A finding
    about any other table is true. It stays, also if a server has repaired the state before the next reading. If the audit
    cannot go on because of such a table, it ends.
    """
    end = time.monotonic() + seconds
    kept = {}
    while True:
        audit = make()
        audit.kept = kept
        output = StringIO()
        try:
            with redirect_stdout(output):
                status = audit.run()
        except Exception as error:
            # The reading ends at this table. If it has not changed, its state itself cannot be read.
            about = audit.errors.about
            reason = " ".join(str(error).split()) or type(error).__name__
            changed = {}
            in_time = time.monotonic() < end
            try:
                if in_time:
                    changed = audit.find_changes()
            finally:
                again = changed and (about in changed or about == SEVERAL_TABLES)
                if not again:
                    if not in_time:
                        print(
                            f"audit does not start again: the {seconds} seconds for it are over, "
                            "and nobody has checked whether a change is the reason",
                            file=sys.stderr,
                        )
                    for finding in sorted([*audit.errors, *kept.values()]):
                        print("found by the incomplete audit:", finding, file=sys.stderr)
            if not again:
                raise
        else:
            print(output.getvalue(), end="")
            return audit, status
        if reason not in changed.values():
            print("not counted:", reason, file=sys.stderr)
        for finding, owner in zip(audit.errors, audit.errors.owners):
            if owner in changed or owner == SEVERAL_TABLES:
                print("not counted:", finding, file=sys.stderr)
            else:
                kept[without_age(finding)] = finding
        print("audit starts again:", next(iter(changed.values())), file=sys.stderr, flush=True)
        time.sleep(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default="/clickhouse/shared_merge_tree")
    parser.add_argument("--prefix", default=os.environ.get("SMT_DISK_PREFIX", ""))
    parser.add_argument("--gc-seconds", type=int, default=0)
    parser.add_argument(
        "--allow-waiting", action="store_true", help="allow unregistered markers without a Keeper table"
    )
    parser.add_argument(
        "--expect-retained-drops",
        action="store_true",
        help="expect dropped tables to retain their markers and data",
    )
    parser.add_argument(
        "--repeat-seconds",
        type=int,
        default=60,
        help="how long to begin again if something has changed during the audit",
    )
    args = parser.parse_args()
    require(args.gc_seconds >= 0, "negative GC interval")
    validate_path(args.root)
    prefix = args.prefix.rstrip("/") + "/" if args.prefix else ""
    endpoint = os.environ["SMT_BACKEND_ENDPOINT"].rstrip("/")
    endpoints = {endpoint, os.environ["SMT_S3_ENDPOINT"].rstrip("/")}
    hosts = os.environ["SMT_KEEPER_ENDPOINTS"] + os.environ["SMT_KEEPER_ROOT"].rstrip("/")
    client = KazooClient(hosts=hosts)
    stop = threading.Event()
    try:
        client.start(timeout=10)
        threading.Thread(target=keep_session, args=(client, stop), daemon=True).start()
        bucket = Bucket(endpoint, os.environ["SMT_BUCKET"])

        def make():
            keeper = KeeperSnapshot(client, args.root)
            return Audit(
                keeper,
                bucket,
                endpoints,
                prefix,
                args.gc_seconds,
                args.allow_waiting,
                args.expect_retained_drops,
            )

        return repeat_audit(make, args.repeat_seconds)[1]
    finally:
        stop.set()
        client.stop()
        client.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"incomplete audit ({type(error).__name__}) {error}", file=sys.stderr)
        sys.exit(2)
