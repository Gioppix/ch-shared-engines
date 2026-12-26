#!/usr/bin/env python3
"""Read-only end-of-test audit of a quiescent Keeper root and dedicated S3 bucket."""

import argparse
import os
import re
import sys
import time
import zlib
from collections import defaultdict
from graphlib import TopologicalSorter

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from kazoo.client import KazooClient

from records import (
    FENCE,
    HEX,
    KEY,
    UID,
    lines,
    match,
    number,
    part_range,
    read_log,
    read_manifest,
    read_part,
    read_retired,
    record,
    require,
)


class KeeperSnapshot:
    def __init__(self, client, root):
        self.client = client
        self.root = root
        self.versions = {}
        self.client.sync(root)

    def remember(self, path, stat):
        require(stat is not None, f"node disappeared {path}")
        version = stat.czxid, stat.mzxid, stat.pzxid
        require(self.versions.setdefault(path, version) == version, f"changed node {path}")

    def children(self, path):
        names, stat = self.client.get_children(path, include_data=True)
        self.remember(path, stat)
        return sorted(names)

    def get(self, path):
        data, stat = self.client.get(path)
        self.remember(path, stat)
        return data

    def fields(self, path, *args, **kwargs):
        return record(lines(self.get(path)), *args, **kwargs)

    def verify(self):
        self.client.sync(self.root)
        for path in self.versions:
            self.remember(path, self.client.exists(path))


class Bucket:
    def __init__(self, endpoint, bucket):
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            config=Config(signature_version=UNSIGNED, s3={"addressing_style": "path"}),
        )

    def read(self, key):
        response = self.client.get_object(Bucket=self.bucket, Key=key)
        with response["Body"] as stream:
            return stream.read()

    def inventory(self):
        objects = {}
        uploads = {}
        for op, group in (("list_objects_v2", "Contents"), ("list_multipart_uploads", "Uploads")):
            truncated = True
            for page in self.client.get_paginator(op).paginate(Bucket=self.bucket):
                truncated = page["IsTruncated"]
                for item in page.get(group, []):
                    key = item["Key"]
                    if group == "Contents":
                        require(key not in objects, f"duplicate object {key}")
                        objects[key] = (item["Size"], item["LastModified"], item["ETag"])
                    else:
                        uploads[(key, item["UploadId"])] = item["Initiated"]
            require(not truncated, f"incomplete {op}")
        return objects, uploads


def owner_of(key):
    shard, incarnation, epoch, suffix, index = match(KEY, key)
    return incarnation, f"{epoch}-{suffix}", number(index), int(shard, 16)


def metadata_key(key):
    recovery = (
        r"table|dropped|disabled-[0-9]{10}|claim-[0-9]+(?:-aborted)?|segment-[^/]+"
        r"|base-[0-9]{10}-[0-9]{20}-[^/]+|delta-[0-9]{10}-[0-9]{20}-[0-9]{20}-[^/]+"
    )
    return re.fullmatch(
        rf"recovery/{HEX}/({recovery})|recovery_cross/{HEX}/(closed|cut|op-{FENCE})"
        rf"|recovery_index/[0-9a-f]{{8}}/{HEX}",
        key,
    )


class Audit:
    def __init__(self, keeper, bucket, endpoints, prefix, gc_seconds):
        self.k = keeper
        self.bucket = bucket
        self.endpoints = endpoints
        self.prefix = prefix
        self.gc_seconds = gc_seconds
        self.tables = {}
        self.dropped = set()
        self.shards = {}
        self.parts = {}
        self.cleaning = set()
        self.refs = {}
        self.dropped_owners = {}
        self.root_ids = {}
        self.successors = {}
        self.errors = []

    def identity(self, inc, fields):
        require(
            (fields["incarnation"], fields["root id"], fields["root"], number(fields["shards"]))
            == (inc, self.root_ids[inc], self.k.root, self.shards[inc]),
            f"identity mismatch for {inc}",
        )

    def registry(self):
        self.root_id = self.k.fields(f"{self.k.root}/id", {"root id": 1})["root id"]
        match(HEX, self.root_id)
        for kind in ("tables", "dropped"):
            path = f"{self.k.root}/{kind}"
            for inc in self.k.children(path):
                match(HEX, inc)
                require(inc not in self.tables, f"duplicate incarnation {inc}")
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
                    {"successor": 1} if kind == "dropped" else {},
                )
                require(fields["T"].startswith("/") and not fields["T"].endswith("/"), "invalid Keeper path")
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
                if "successor" in fields:
                    match(HEX, fields["successor"])
                    self.successors[inc] = fields["successor"]
                else:
                    require(self.root_ids[inc] == self.root_id, f"registry identity mismatch {inc}")
                self.tables[inc] = fields["T"]
                self.shards[inc] = number(fields["shards"])
                require(1 <= self.shards[inc] <= 256, "invalid shard count")
                if kind == "dropped":
                    self.dropped.add(inc)

        path = f"{self.k.root}/refs"
        for owner in self.k.children(path):
            match(UID, owner)
            for referrer in self.k.children(f"{path}/{owner}"):
                match(UID, referrer)
                fields = self.k.fields(f"{path}/{owner}/{referrer}", {"incarnation": 1, "T": 1, "own blobs": 1})
                self.refs[(owner, referrer)] = (fields["incarnation"], fields["T"], number(fields["own blobs"]))

    def register(self, inc, kind, part):
        require(part.uid not in self.parts, f"duplicate uid {part.uid} in {kind}")
        self.parts[part.uid] = inc, kind, part

    def positions(self, table):
        positions = []
        in_use = set()
        for epoch in self.k.children(f"{table}/epochs"):
            match(HEX, epoch)
            fields = self.k.fields(
                f"{table}/epochs/{epoch}/position", {"applied": 1, "resolved": 4}, repeated={"in use": 1}
            )
            positions.append(number(fields["applied"]))
            for value in fields["resolved"]:
                number(value)
            for (seq,) in fields["in use"]:
                in_use.add(number(seq))
        recovery = self.k.fields(f"{table}/recovery", {"generation": 1, "state": 1, "position": 1})
        require(recovery["state"] in {"off", "starting", "on", "stopping"}, "invalid recovery state")
        number(recovery["generation"])
        position = number(recovery["position"])
        if recovery["state"] == "on":
            positions.append(position)
        return positions, in_use

    def read_table(self, inc, table):
        marker = self.k.fields(
            f"{table}/table-{inc}", dict.fromkeys(("incarnation", "root", "root id", "shards"), 1)
        )
        self.identity(inc, marker)
        cleaning = self.k.fields(f"{table}/cleaning", {}, repeated={"uid": 1})
        for (uid,) in cleaning["uid"]:
            match(UID, uid)
            self.cleaning.add((inc, uid))
        ranges = defaultdict(list)
        for kind in ("parts", "detached", "retired"):
            for name in self.k.children(f"{table}/{kind}"):
                path = f"{table}/{kind}/{name}"
                data = self.k.get(path)
                part = read_retired(data) if kind == "retired" else read_part(lines(data))
                require(name == (part.name if kind == "parts" else part.uid), f"misnamed record {path}")
                self.register(inc, kind, part)
                if kind == "parts":
                    partition, start, end = part_range(name)
                    ranges[partition].append((start, end, name))
        for partition in self.k.children(f"{table}/block_numbers"):
            fields = self.k.fields(f"{table}/block_numbers/{partition}", {"base": 1}, repeated={"void": 2})
            number(fields["base"])
            for start, end in fields["void"]:
                require(number(start) <= number(end), "invalid void range")
                ranges[partition].append((int(start), int(end), "void"))
        for intervals in ranges.values():
            intervals.sort()
            for left, right in zip(intervals, intervals[1:]):
                if left[1] >= right[0]:
                    self.errors.append(f"overlap in {table} between {left} and {right}")

        positions, in_use = self.positions(table)
        entries = {}
        for name in self.k.children(f"{table}/log"):
            (suffix,) = match(r"log-([0-9]{10})", name)
            entries[int(suffix)] = read_log(self.k.get(f"{table}/log/{name}"))
        head = max(entries, default=0)
        require(max(positions, default=0) <= head, f"position above head in {table}")
        low = min(positions, default=head)
        if sum(seq > low for seq in entries) != head - low:
            self.errors.append(f"log gap above {low} in {table}")
        if not in_use.issubset(entries):
            self.errors.append(f"missing in-use log entries {in_use - entries.keys()} in {table}")
        removed = {}
        added = set()
        for seq in sorted(entries, reverse=True):
            additions, detached, removals = entries[seq]
            for kind, group in (("parts", additions), ("detached", detached)):
                for part in group:
                    require(part.uid not in added, f"uid reused in log {part.uid}")
                    added.add(part.uid)
                    if part.uid in removed:
                        prior = removed[part.uid]
                        require(
                            (prior.name, prior.count, prior.deps) == (part.name, part.count, part.deps),
                            f"inconsistent removal of {part.uid}",
                        )
                    elif seq > low and self.parts.get(part.uid) != (inc, kind, part):
                        self.errors.append(f"unexplained {kind} addition {part.uid} at {seq}")
            for part in removals:
                self.register(inc, "remove", part)
                require(part.uid not in added, f"removal before addition {part.uid}")
                if (inc, part.uid) in self.cleaning and (seq > low or seq in in_use):
                    self.errors.append(f"cleaning undrained entry {seq} of {table}")
                removed[part.uid] = part

    def references(self):
        expected = {}
        graph = TopologicalSorter()
        for uid, (inc, kind, part) in self.parts.items():
            graph.add(uid, *part.deps)
            for owner, (source, count) in part.deps.items():
                expected[owner, uid] = inc, self.tables[inc], count
                if owner in self.parts:
                    if source != self.parts[owner][0] or count != self.parts[owner][2].count:
                        self.errors.append(f"wrong owner incarnation or count {source} for {owner}")
                elif source in self.dropped:
                    require(
                        self.dropped_owners.setdefault((source, owner), count) == count,
                        f"conflicting counts for {owner}",
                    )
                else:
                    self.errors.append(f"missing dependency {source}/{owner} of {uid}")
        graph.prepare()
        for pair in expected.keys() | self.refs.keys():
            if expected.get(pair) != self.refs.get(pair):
                self.errors.append(
                    f"reference mismatch {pair} expected {expected.get(pair)}, found {self.refs.get(pair)}"
                )

    def check_part(self, inc, part):
        if part.manifest:
            key, size = part.manifest
            if self.prefix + key not in self.objects:
                self.errors.append(f"missing manifest {key} of {part.uid}")
                return
            _, owner, index, _ = owner_of(key)
            count = part.count if owner == part.uid else part.deps[owner][1]
            require(index + 1 == count, f"manifest is not last {key}")
            if owner != part.uid:
                require(not part.count, f"own blobs with borrowed manifest {part.uid}")
            blobs = read_manifest(self.bucket.read(self.prefix + key), owner)
            blobs.append((key, size, ""))
        else:
            blobs = part.blobs

        owners = {}
        seen = set()
        own = 0
        for key, size, _ in blobs:
            require(key not in seen, f"duplicate blob {key} of {part.uid}")
            seen.add(key)
            source, owner, index, shard = owner_of(key)
            require(source in self.shards and shard == self.shard(source, owner), f"invalid location {key}")
            if owner == part.uid:
                own += 1
                require(source == inc and index < part.count, f"invalid own key {key}")
            else:
                require(owners.setdefault(owner, source) == source, f"multiple incarnations of {owner}")
                require(owner in part.deps and index < part.deps[owner][1], f"invalid dependency key {key}")
            expected = number(size)
            if self.prefix + key not in self.objects:
                self.errors.append(f"missing blob {key} of {part.uid}")
            elif self.objects[self.prefix + key][0] != expected:
                self.errors.append(f"size mismatch {key} of {part.uid}")
        require(
            owners == {uid: source for uid, (source, _) in part.deps.items()},
            f"dependency list disagrees with keys of {part.uid}",
        )
        require(own == part.count, f"wrong own blob count {part.uid}")

    def shard(self, inc, uid):
        return zlib.crc32(uid.encode()) % self.shards[inc]

    def orphan(self, key, timestamp):
        age = time.time() - timestamp.timestamp()
        message = f"orphan {key} age={age:.1f}s"
        if self.gc_seconds == 0 or age > self.gc_seconds:
            self.errors.append(message)
        else:
            print("pending", message)

    def check_metadata(self, path, key, recovery):
        namespace, group, name = key.split("/")
        if namespace == "recovery_cross":
            return group in self.root_ids.values() or group == self.root_id
        if namespace == "recovery_index":
            if name not in self.tables:
                return False
            table = self.tables[name].encode()
            require(
                group == f"{zlib.crc32(table):08x}" and self.bucket.read(path) == table,
                f"invalid recovery index {path}",
            )
            recovery[name].add("index")
            return True
        if group not in self.tables:
            return False
        recovery[group].add(name)
        return True

    def check_dropped(self, inc, names, data):
        if data or names - {"dropped"}:
            require("dropped" in names, f"missing drop marker for {inc}")
        if data or any(not name.startswith("claim-") and name != "dropped" for name in names):
            require("table" in names, f"early table marker removal for {inc}")
        if inc in self.successors and "table" in names:
            successor = self.successors[inc]
            require(successor != inc and successor in self.tables, f"unknown successor of {inc}")
            claims = []
            for name in names:
                if re.fullmatch(r"claim-[0-9]+", name) and name + "-aborted" not in names:
                    key = f"{self.prefix}recovery/{inc}/{name}"
                    fields = record(lines(self.bucket.read(key)), {"successor": 1, "root id": 1})
                    claims.append((fields["successor"], fields["root id"]))
            require((successor, self.root_id) in claims, f"missing claim for {inc}")

    def check_keys(self, uploads):
        present = defaultdict(set)
        recovery = defaultdict(set)
        data = set()
        refs = {owner for owner, _ in self.refs}
        for path, (_, modified, _) in self.objects.items():
            key = path.removeprefix(self.prefix)
            if path.startswith(self.prefix):
                if metadata_key(key) and self.check_metadata(path, key, recovery):
                    continue
                if re.fullmatch(KEY, key):
                    inc, uid, index, shard = owner_of(key)
                    data.add(inc)
                    if inc in self.tables and shard == self.shard(inc, uid):
                        if index < self.dropped_owners.get((inc, uid), 0):
                            present[inc, uid].add(index)
                            continue
                        if uid in self.parts and self.parts[uid][0] == inc and index < self.parts[uid][2].count:
                            present[inc, uid].add(index)
                            continue
            self.orphan(path, modified)
        for inc in self.dropped:
            self.check_dropped(inc, recovery[inc], inc in data)
        for (inc, uid), count in self.dropped_owners.items():
            if len(present[inc, uid]) != count:
                self.errors.append(f"missing dropped owner {inc}/{uid}")
        for (key, upload), initiated in uploads.items():
            self.orphan(f"multipart {key} {upload}", initiated)

        for uid, (inc, kind, part) in self.parts.items():
            cleaning = (inc, uid) in self.cleaning
            if cleaning and (kind in ("parts", "detached") or uid in refs):
                self.errors.append(f"cleaning protected uid {uid}")
            if not cleaning and len(present[inc, uid]) != part.count:
                # Avoid enumerating an untrusted count from a removal.
                index = next(i for i in range(len(present[inc, uid]) + 1) if i not in present[inc, uid])
                self.errors.append(
                    f"missing blob {inc}/{uid} index={index}, found {len(present[inc, uid])}/{part.count}"
                )
            if kind in ("parts", "detached"):
                self.check_part(inc, part)

    def run(self):
        self.registry()
        self.objects, uploads = self.bucket.inventory()
        for inc, table in self.tables.items():
            key = f"{self.prefix}recovery/{inc}/table"
            if inc in self.dropped:
                dropping = f"{table}/dropping-{inc}"
                require(self.k.client.exists(dropping) is None, f"unfinished table drop {dropping}")
            else:
                self.read_table(inc, table)
                if key not in self.objects:
                    self.errors.append(f"missing table marker {key}")
            if key in self.objects:
                fields = record(
                    lines(self.bucket.read(key)),
                    dict.fromkeys(("incarnation", "T", "root", "root id", "shards", "created"), 1),
                )
                self.identity(inc, fields)
                require(fields["T"] == table, f"wrong table path for {key}")
                number(fields["created"])
        self.references()
        self.check_keys(uploads)
        require((self.objects, uploads) == self.bucket.inventory(), "object inventory changed during audit")
        self.k.verify()
        print(
            f"tables={len(self.tables)} parts={len(self.parts)} refs={len(self.refs)} "
            f"objects={len(self.objects)} uploads={len(uploads)} errors={len(self.errors)}"
        )
        for error in sorted(self.errors):
            print(error)
        return int(bool(self.errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default="/clickhouse/shared_merge_tree")
    parser.add_argument("--prefix", default=os.environ.get("SMT_DISK_PREFIX", ""))
    parser.add_argument("--gc-seconds", type=int, default=0)
    args = parser.parse_args()
    require(args.gc_seconds >= 0, "negative GC interval")
    require(args.root.startswith("/") and not args.root.endswith("/"), "invalid Keeper root")
    prefix = args.prefix.rstrip("/") + "/" if args.prefix else ""
    endpoint = os.environ["SMT_BACKEND_ENDPOINT"].rstrip("/")
    endpoints = {endpoint, os.environ["SMT_S3_ENDPOINT"].rstrip("/")}
    hosts = os.environ["SMT_KEEPER_ENDPOINTS"] + os.environ["SMT_KEEPER_ROOT"].rstrip("/")
    client = KazooClient(hosts=hosts)
    try:
        client.start(timeout=10)
        keeper = KeeperSnapshot(client, args.root)
        bucket = Bucket(endpoint, os.environ["SMT_BUCKET"])
        return Audit(keeper, bucket, endpoints, prefix, args.gc_seconds).run()
    finally:
        client.stop()
        client.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"incomplete audit ({type(error).__name__}) {error}", file=sys.stderr)
        sys.exit(2)
