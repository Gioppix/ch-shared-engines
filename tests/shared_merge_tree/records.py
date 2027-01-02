"""Independent reader for the version 1 `SharedMergeTree` audit records."""

import re
import struct
from collections import defaultdict
from dataclasses import dataclass, field
from io import BytesIO
from typing import NamedTuple

HEX = "[0-9a-f]{32}"
NUMBER = "(?:0|[1-9][0-9]*)"
PARTITION = "[a-zA-Z0-9-]+"
UID = rf"{HEX}-[iumc]{NUMBER}"
FENCE = rf"{HEX}-f{NUMBER}"
KEY = rf"([0-9a-f]{{2}})/({HEX})/({HEX})/([iumc]{NUMBER})/({NUMBER})"
ESCAPES = {"t": "\t", "n": "\n", "r": "\r", "\\": "\\", "0": "\0", "b": "\b", "f": "\f", "'": "'"}
SET_FIELDS = {"epoch", "uid", "feature", "supported feature", "in use", "input", "token", "forget mutation"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def match(pattern, value):
    result = re.fullmatch(pattern, value)
    require(result, f"invalid {value!r} for {pattern}")
    return result.groups()


def number(value, bits=64):
    match(NUMBER, value)
    n = int(value)
    require(n < 1 << bits, f"out of range {value}")
    return n


def siphash128(data):
    """`sipHash128String` of ClickHouse. Its end for 128 bits is not that of the reference."""
    mask = (1 << 64) - 1

    def rounds(count):
        nonlocal v0, v1, v2, v3
        for _ in range(count):
            v0 = v0 + v1 & mask
            v2 = v2 + v3 & mask
            v1 = (v1 << 13 & mask | v1 >> 51) ^ v0
            v3 = (v3 << 16 & mask | v3 >> 48) ^ v2
            v0 = (v0 << 32 & mask | v0 >> 32) + v3 & mask
            v2 = v2 + v1 & mask
            v3 = (v3 << 21 & mask | v3 >> 43) ^ v0
            v1 = (v1 << 17 & mask | v1 >> 47) ^ v2
            v2 = v2 << 32 & mask | v2 >> 32

    v0, v1, v2, v3 = struct.unpack(">4Q", b"somepseudorandomlygeneratedbytes")
    padded = data + bytes(7 - len(data) % 8) + bytes([len(data) % 256])
    for (word,) in struct.iter_unpack("<Q", padded):
        v3 ^= word
        rounds(2)
        v0 ^= word
    v2 ^= 0xFF
    rounds(4)
    return f"{v2 ^ v3:016x}{v0 ^ v1:016x}"


class PartName(NamedTuple):
    partition: str
    first: int
    last: int
    level: int
    mutation: int

    @property
    def patch(self):
        return self.partition.startswith("patch-")


def part_name(name):
    partition, first, last, level, mutation = match(
        rf"({PARTITION})_({NUMBER})_({NUMBER})_({NUMBER})(?:_({NUMBER}))?", name
    )
    require(int(level) < 999_999_999, f"invalid part level {name}")
    if mutation is not None:
        require(number(mutation, 31) != 0, f"invalid mutation {name}")
    require(int(first) <= int(last) < 1 << 31, f"invalid range {name}")
    return PartName(partition, int(first), int(last), int(level), int(mutation or 0))


def check_replacement(kind, target, inputs):
    require(inputs if kind == "merge" else len(inputs) == 1, f"invalid job inputs for {kind}")
    require(all(p.partition == target.partition for p in inputs), f"wrong {kind} partition")
    require(inputs[0].first == target.first and inputs[-1].last == target.last, f"wrong {kind} range")
    if kind == "mutate":
        require(inputs[0].level == target.level, "mutation changes level")
        require(inputs[0].mutation < target.mutation, "mutation version did not advance")
    else:
        require(all(a.last < b.first for a, b in zip(inputs, inputs[1:])), "unordered merge inputs")
        require(all(p.level < target.level for p in inputs), "merge level did not advance")
        require(all(p.mutation <= target.mutation for p in inputs), "merge lost mutation")


def unescape(value):
    def decode(m):
        code = m[1]
        require(code in ESCAPES, f"invalid escape {m[0]!r}")
        return ESCAPES[code]

    # Match the raw bytes that `writeEscapedString` would have escaped
    # as well. They have no escape code and fail the check above.
    return re.sub(r"\\(.?)|[\b\f\r\0']", decode, value)


def lines(data):
    require(data.endswith(b"\n"), "truncated record")
    # Objects of the recovery that older versions have written, too, can be without it.
    optional = b"x-checksum: "
    if optional in data:
        data = verified(data, optional)
    # Escaped files may contain arbitrary non-UTF-8 bytes.
    header, *body = data[:-1].decode(errors="surrogateescape").split("\n")
    require(header == "format version: 1", f"invalid header {header!r}")
    for line in body:
        if not line:
            yield None
            continue
        key, sep, raw = line.partition(": ")
        require(sep and key, f"invalid line {line!r}")
        yield key, tuple(unescape(field) for field in raw.split("\t"))


def record(source, required, optional=(), repeated=(), nested=False):
    """The schema maps each key to its arity, or to several possible ones. Only `remove` has a variable tail."""
    schema = required | dict(optional) | dict(repeated)
    fields = defaultdict(list)
    for line in source:
        if line is None:
            require(nested, "unexpected empty line")
            break
        key, values = line
        if key.startswith("x-"):
            match(r"x-[a-z0-9](?:[a-z0-9 -]*[a-z0-9])?", key)
            continue
        require(key in schema, f"unknown key {key!r}")
        require(key in repeated or key not in fields, f"duplicate {key}")
        arity = schema[key]
        is_valid = len(values) in arity if isinstance(arity, tuple) else len(values) == arity or (arity == -1 and len(values) >= 4)
        require(is_valid, f"invalid {key} fields")
        if key in ("add", "detach"):
            part = read_part(source, nested=key)
            require(values[0] == (part.name if key == "add" else part.uid), f"{key} record mismatch")
            fields[key].append(part)
        elif key in repeated:
            fields[key].append(values)
        else:
            fields[key] = values[0] if arity == 1 else values
    else:
        require(not nested, "missing empty line at end of nested record")
    missing = required.keys() - fields.keys()
    require(not missing, f"missing fields {sorted(missing)}")
    for key in SET_FIELDS.intersection(repeated, fields):
        require(len(set(fields[key])) == len(fields[key]), f"duplicate {key}")
    return fields


@dataclass
class Part:
    name: str
    uid: str
    count: int
    size: int
    deps: dict
    # Removals and retired records contain only the summary above.
    metadata: dict | None = None
    small_files: bytes | None = field(default=None, compare=False)
    info: PartName = field(init=False, compare=False)

    def __post_init__(self):
        match(UID, self.uid)
        number(self.uid[34:])
        p = self.info = part_name(self.name)
        kind = self.uid[33]
        if kind == "i":
            require(not p.patch, f"insert with patch name {self.name}")
            require(p.first == p.last and p.level <= 1 and not p.mutation, f"invalid insert part {self.name}")
        if kind == "u":
            require(p.patch, f"update without patch name {self.name}")
            require(p.first == p.last and p.level == 0 and p.mutation, f"invalid patch part {self.name}")
        require(self.count or kind in "mc", f"no own blobs for {self.uid}")
        require(self.count or not self.size, "positive bytes without any blobs")
        for dep, (incarnation, count, _) in self.deps.items():
            match(UID, dep)
            number(dep[34:])
            require(dep != self.uid, f"self reference {dep}")
            match(HEX, incarnation)
            require(count > 0, f"dependency owns no blobs {dep}")

    def check_live(self):
        # A detached clone can keep its old range and version even in retirement.
        if self.uid[33] == "c":
            p = self.info
            # Only a recovery clones live patches.
            require(not p.patch, f"cloned patch {self.name}")
            require(p.first == p.last and not p.mutation, f"invalid live clone {self.name}")

    @property
    def blobs(self):
        return self.metadata["blob"]

    @property
    def manifest(self):
        return self.metadata.get("manifest")


def dependencies(entries):
    deps = {}
    for uid, incarnation, count, size in entries:
        require(uid not in deps, f"duplicate dependency {uid}")
        deps[uid] = (incarnation, number(count), number(size))
    return deps


INVALIDATED = "invalidated_system_columns.txt"


def check_blobs(blobs):
    for key, size, path in blobs:
        match(KEY, key)
        number(size)
        # A replica needs this file to open a part, so it is in the record or in the manifest.
        require(path != INVALIDATED, f"object for {path}")


def read_part(source, nested=False):
    fields = record(
        source,
        dict.fromkeys(
            (
                "uid",
                "name",
                "rows",
                "bytes",
                "uncompressed bytes",
                "metadata version",
                "checksum",
                "created",
                "storage",
                "metadata hash",
                "own blobs",
                "own bytes",
            ),
            1,
        )
        | {"head": 2},
        {"partition": 1, "manifest": 2, "invalidated columns": 1, "ttl hash": 1, "column ttl hash": 1, "unconfirmed": (2, 3)}
        | ({"small files": 1} if nested == "add" else {}),
        {"minmax": 2, "projection": 3, "blob": 3, "dep": 4},
        nested=nested,
    )
    for key in ("rows", "bytes", "uncompressed bytes", "metadata version", "created"):
        number(fields[key])
    number(fields["created"], 63)
    match(r"[0-9A-F]{32}", fields["checksum"])
    # With which TTLs of the table and of its columns the bounds in the part were calculated.
    for key in ("ttl hash", "column ttl hash"):
        if key in fields:
            match(r"[0-9a-f]{32}", fields[key])
    for _, size, _ in fields["projection"]:
        require(number(size) > 0, "empty head of a projection")
    if "partition" in fields:
        match(r"(?:[a-f0-9]{2})*", fields["partition"])
    require("partition" in fields or not fields["minmax"], "minmax without partition")
    require(len(dict(fields["minmax"])) == len(fields["minmax"]), "duplicate minmax file")
    for filename, data in fields["minmax"]:
        match(r"minmax_.+\.idx", filename)
        match(r"(?:[a-f0-9]{2})*", data)
    start, end = fields["head"]
    require(number(start) <= number(end), "invalid head lengths")
    require(fields["storage"] in ("packed", "full"), "unknown storage")
    if fields["storage"] == "full":
        require(start == end == "0", "full part with nonzero packed offsets")
        require(
            "manifest" in fields and not fields["projection"], "full part without a manifest or with projections"
        )
    if "invalidated columns" in fields:
        patch = part_name(fields["name"]).patch
        require(fields["storage"] == "packed" and not patch, "invalidated columns of a full or a patch part")
        require(fields["invalidated columns"], "empty invalidated columns")
    require(bool(fields["blob"]) != ("manifest" in fields), "expected either blobs or a manifest")
    if "unconfirmed" in fields:
        # A recovery has made it from an insert that was newer than the state. The first one has copied the objects.
        status, written, *recovered = fields["unconfirmed"]
        require(status in ("open", "closed", "duplicate"), "unknown status of an unconfirmed part")
        number(written, 63)
        for version in recovered:
            require(number(version) < number(fields["metadata version"]), "unconfirmed part that is not newer than its table")
        name = part_name(fields["name"])
        require(fields["uid"][33] == "c" and not name.patch, "unconfirmed part of a wrong kind")
        require(name.first == name.last and not name.level and not name.mutation, "unconfirmed part that is no insert")
        require(len(fields["dep"]) == (fields["own blobs"] == "0"), "objects of an unconfirmed part")
    check_blobs(fields["blob"])
    if "manifest" in fields:
        key, size = fields["manifest"]
        match(KEY, key)
        number(size)
    small_files = None
    if "small files" in fields:
        small_files = fields.pop("small files").encode(errors="surrogateescape")
        require(fields["storage"] == "packed" or "manifest" in fields, "no manifest for small files")
        expected = number(start) if fields["storage"] == "packed" else number(fields["manifest"][1])
        require(len(small_files) == expected, "wrong small files length")
    return Part(
        fields["name"],
        fields["uid"],
        number(fields["own blobs"]),
        number(fields["own bytes"]),
        dependencies(fields["dep"]),
        dict(fields),
        small_files,
    )


def read_manifest(data, owner, patch=False):
    header, sep, payload = data.partition(b"\n\n")
    require(sep, "missing manifest delimiter")
    fields = record(lines(header + b"\n"), {"uid": 1}, repeated={"blob": 3, "file": 2})
    require(fields["uid"] == owner, "manifest owner mismatch")
    require(sum(number(size) for _, size in fields["file"]) == len(payload), "manifest payload length mismatch")
    require(len(dict(fields["file"])) == len(fields["file"]), "duplicate file")
    for path, _ in fields["file"]:
        require(path.rsplit("/", 1)[-1] != "data.packed", "inline data.packed")
        require(not patch or path != INVALIDATED, "invalidated columns of a patch part")
    check_blobs(fields["blob"])
    return fields["blob"]


def read_retired(data):
    fields = record(lines(data), {"uid": 1, "name": 1, "own blobs": 1, "own bytes": 1}, repeated={"dep": 4})
    return Part(
        fields["name"],
        fields["uid"],
        number(fields["own blobs"]),
        number(fields["own bytes"]),
        dependencies(fields["dep"]),
    )


STATE_NAME = rf"(first|base)-([0-9]{{10}})-([0-9]{{20}})-({HEX})"


def read_start(data):
    """The object `start-<generation>`. Returns the name of the state that counts."""
    first = record(lines(data), {"first": 1})["first"]
    require(match(STATE_NAME, first)[0] == "first", f"generation starts with {first}")
    return first


def verified(data, key=b"checksum: "):
    """An object of the recovery without its last line, which is a hash of everything before it."""
    # Another version can end in another way.
    require(data.startswith(b"format version: 1\n"), "invalid header of a recovery object")
    content, _, _ = data.rpartition(key)
    require(content.endswith(b"\n"), "missing checksum of a recovery object")
    require(data == content + key + siphash128(content).encode() + b"\n", "wrong checksum of a recovery object")
    return content


def read_delta(data):
    """An object `delta-<generation>-<from>`. Returns the id of the entry before it, and the entries as they were in Keeper."""
    data = verified(data)
    head, _, body = data.partition(b"\n\n")
    fields = record(lines(head + b"\n"), {"from id": 1, "to": 1}, repeated={"entry": 2})
    entries = {}
    for sequence, size in fields["entry"]:
        text, body = body[: number(size)], body[number(size) :]
        require(len(text) == number(size), "a delta that was cut")
        entries[number(sequence, 63)] = text
    require(not body, "a delta with more than its entries")
    numbers = [number(sequence, 63) for sequence, _ in fields["entry"]]
    require(numbers and numbers == list(range(numbers[0], number(fields["to"], 63) + 1)), "a delta with a gap")
    return fields["from id"], entries


FEATURES = {"recovery", "lightweight updates"}


def read_state(data):
    """An object `first-...` or `base-...`, see "The format of a state" in `RECOVERY.md`."""
    end = b"end\n"
    require(data.endswith(b"\n" + end), "a recovery state that was cut")
    fields = record(
        lines(verified(data[: -len(end)])),
        dict.fromkeys(
            (
                "incarnation",
                "generation",
                "position",
                "id",
                "metadata version",
                "metadata",
                "columns",
                "next",
                "token window",
            ),
            1,
        ),
        {"altered": 1, "segments": 1, "definition": 1, "created": 1, "replica": 1},
        {
            "feature": 1,
            "mutation": 2,
            "partition": 2,
            "part": 3,
            "detached": 3,
            "token": 4,
            "epoch": 3,
            "committed": 1,
        },
    )
    require({feature for (feature,) in fields["feature"]} <= FEATURES, "unknown features of a recovery state")
    has_patch = any(name.startswith("patch-") for name, *_ in fields["part"])
    require(not has_patch or ["lightweight updates"] in map(list, fields["feature"]), "patch parts in a recovery state without the feature")
    for key in ("generation", "metadata version", "next", "token window"):
        number(fields[key])
    number(fields["position"], 63)
    if "segments" in fields:
        require(number(fields["segments"]) > 0, "no segments")
    # Only the first state of a recovery says when and by whom it was written.
    require(("created" in fields) == ("replica" in fields), "created and replica")
    if "created" in fields:
        number(fields["created"], 63)
        require((fields["generation"], fields["position"]) == ("1", "0"), "created is only in the first state")
        (author,) = match(rf"({HEX})-f0", fields["id"])
        require(any(epoch[:2] == [author, "closed"] for epoch in map(list, fields["epoch"])), "the author is not closed")
    return fields


def read_segment(data):
    """An object `segment-...` with the records of parts. A state names the parts and the numbers of its segments."""
    end = b"end\n"
    require(data.endswith(b"\n" + end), "a recovery segment that was cut")
    source = lines(verified(data[: -len(end)]))
    parts = {}
    for line in source:
        require(line is not None and line[0] == "part" and len(line[1]) == 1, "expected a part in a segment")
        # The files of a part can be there, too, as in an entry of the log.
        part = read_part(source, nested="add")
        require(
            part.uid == line[1][0] and part.uid not in parts, f"wrong or repeated part {part.uid} in a segment"
        )
        parts[part.uid] = part
    require(parts, "empty segment")
    return parts


def read_predecessors(data):
    """The object `predecessors` of a recovered table: its lost incarnations, the oldest first, with their roots and numbers of shards."""
    end = b"end\n"
    require(data.endswith(b"\n" + end), "predecessors that were cut")
    rows = record(lines(data[: -len(end)]), {}, repeated={"predecessor": 3})["predecessor"]
    require(rows and len({incarnation for incarnation, _, _ in rows}) == len(rows), "no or repeated predecessors")
    for incarnation, root_id, shards in rows:
        match(HEX, incarnation)
        match(HEX, root_id)
        require(1 <= number(shards) <= 256, "invalid shard count")
    return rows


def read_insert_tokens(data):
    """The file `insert_tokens.txt` of an inserted part."""
    tokens = [token for (token,) in record(lines(data), {}, repeated={"token": 1})["token"]]
    require(len(set(tokens)) == len(tokens), "duplicate token of an insert")
    return set(tokens)


def small_file(manifest, name):
    """The contents of a file that has no object. Nothing if the manifest does not have it."""
    header, _, payload = manifest.partition(b"\n\n")
    for path, size in record(lines(header + b"\n"), {"uid": 1}, repeated={"blob": 3, "file": 2})["file"]:
        if path == name:
            return payload[: number(size)]
        payload = payload[number(size) :]
    return None


def packed_places(archive):
    """Offset and size of each file in an archive such as `data.packed`."""
    index = BytesIO(archive)

    def take(size):
        require(size <= len(archive) - index.tell(), "the index of a packed archive was cut")
        return index.read(size)

    version, count = struct.unpack("<BQ", take(9))
    require(version <= 1, f"unknown version {version} of a packed archive")
    places = {}
    for _ in range(count):
        size = shift = 0
        more = True
        while more:
            (byte,) = take(1)
            size |= (byte & 0x7F) << shift
            shift += 7
            more = byte & 0x80
        path = take(size)
        require(path not in places, f"duplicate file {path} in a packed archive")
        places[path] = struct.unpack("<QQ", take(16))
        # The uncompressed size.
        take(8 * version)
    for path, (offset, size) in places.items():
        require(index.tell() <= offset and offset + size <= len(archive), f"{path!r} is outside of its packed archive")
    return places


def packed_file(archive, name):
    """The contents of a file in an archive such as `data.packed`. Nothing if its index does not have it."""
    places = packed_places(archive)
    if name.encode() not in places:
        return None
    offset, size = places[name.encode()]
    return archive[offset : offset + size]


LOG_KEYS = {
    "create": {"metadata", "columns", "metadata version"},
    "recovered": {"metadata", "columns", "metadata version", "first"},
    "insert": {"add", "token"},
    "update": {"add"},
    # With tokens for an insert from before a recovery that nobody knew to be confirmed.
    "attach": {"add", "remove", "token"},
    "merge": {"add", "remove"},
    "mutate": {"add", "remove"},
    "drop": {"remove", "void"},
    "detach": {"remove", "detach", "void"},
    "replace": {"add", "remove", "void"},
    "move out": {"remove", "void", "cross"},
    "move in": {"add", "cross"},
    "alter": {"metadata", "columns", "metadata version", "mutation"},
    "mutation": {"mutation"},
    "forget mutation": {"forget mutation"},
    "close epoch": {"closed"},
    "empty": set(),
}


def check_owners(parts):
    sizes = {}
    sources = {}
    for part in parts:
        sizes.setdefault(part.uid, set()).add((part.count, part.size))
        for owner, (inc, count, size) in part.deps.items():
            sizes.setdefault(owner, set()).add((count, size))
            sources.setdefault(owner, set()).add(inc)
        if part.metadata is not None:
            keys = [part.manifest[0]] if part.manifest else [key for key, _, _ in part.blobs]
            for key in keys:
                _, inc, epoch, suffix, _ = match(KEY, key)
                sources.setdefault(f"{epoch}-{suffix}", set()).add(inc)
    for uid, values in sizes.items():
        require(len(values) == 1, f"inconsistent owner size for {uid}")
    for uid, values in sources.items():
        require(len(values) == 1, f"inconsistent owner incarnation for {uid}")


class LogEntry(NamedTuple):
    additions: list[Part]
    detached: list[Part]
    removals: list[Part]
    epoch: str
    closed: str | None
    from_detached: set[str]
    tokens: set[str]
    voids: list[tuple[str, int, int]]
    unused_uid: str | None
    # For each kind of part, the author has finished every attempt with a lower number.
    resolved: dict[str, int]
    id: str
    # The metadata, the columns and the metadata version, in an entry that changes them.
    schema: tuple[str, str, int] | None
    # The number and the text of a new mutation, and the numbers of those that the entry removes.
    mutation: tuple[str, str] | None
    forgotten: list[str]


def check_ranges(kind, additions, removals, voids):
    if kind == "merge" and not additions:
        inputs = [part.info for part in removals]
        require(len({p.partition for p in inputs}) == 1, "wrong merge partition")
        require(all(a.last < b.first for a, b in zip(inputs, inputs[1:])), "unordered merge inputs")
    elif kind in {"merge", "mutate"}:
        check_replacement(kind, additions[0].info, [part.info for part in removals])
    if kind == "attach":
        require(len(removals) <= 1, "multiple detached inputs")
        require(all(p.uid[33] == "c" for p in removals), "invalid detached uid")
        return {part.uid for part in removals}
    if kind not in {"detach", "replace", "move out", "drop"}:
        return set()
    if kind == "drop" and not voids:
        if any(part.info.patch for part in removals):
            require(all(part.info.patch for part in removals), "mixed drop of live and detached parts")
            return set()
        require(all(part.uid[33] == "c" for part in removals), "invalid detached uid")
        return {part.uid for part in removals}

    # A single range must cover the whole removal. Among ranges that
    # start early enough only the largest end matters.
    by_partition = defaultdict(list)
    for partition, start, end in voids:
        by_partition[partition].append((start, end))
    for ranges in by_partition.values():
        ranges.sort(reverse=True)
    ends = defaultdict(lambda: -1)
    for part in sorted(removals, key=lambda x: x.info):
        p = part.info
        if p.patch:
            continue
        ranges = by_partition[p.partition]
        while ranges and ranges[-1][0] <= p.first:
            ends[p.partition] = max(ends[p.partition], ranges.pop()[1])
        require(ends[p.partition] >= p.last, f"missing void for {part.name}")
    return set()


def read_log(data, sequence, is_recovered=False):
    """An entry of the log. A recovered table can remove clones that no `ATTACH` could have made."""
    common = {"type": 1, "epoch": 1, "id": 1, "resolved": 4, "replica": 1, "created": 1}
    fields = record(
        lines(data),
        common,
        {"closed": 1, "cross": 2, "metadata": 1, "columns": 1, "metadata version": 1, "first": 1, "mutation": 2},
        {"forget mutation": 1, "void": 3, "token": 1, "add": 1, "detach": 1, "remove": -1},
    )
    kind = fields["type"]
    require(kind in LOG_KEYS and fields.keys() - common.keys() <= LOG_KEYS[kind], f"invalid log entry {kind}")
    require((sequence == 0) == (kind in {"create", "recovered"}), f"unexpected {kind} at {sequence}")
    if kind in {"create", "recovered"}:
        require(fields["id"] == fields["epoch"] + "-f0", "invalid creation fence")
    if kind in {"create", "recovered", "alter"}:
        require(LOG_KEYS["create"] <= fields.keys(), f"missing schema in {kind}")
    if kind == "recovered":
        match(rf"first-0000000001-0{{20}}-{HEX}", fields.get("first", ""))
        require(list(fields["resolved"]) == ["0"] * 4, "resolved in recovered")
    # A merge that leaves no rows adds no part. Its id is still the uid of the job.
    unused_uid = fields["id"] if kind == "merge" and not fields["add"] else None
    if unused_uid:
        match(rf"{HEX}-m{NUMBER}", unused_uid)
    elif kind in {"insert", "attach", "merge", "mutate"}:
        require(len(fields["add"]) == 1, f"expected one addition in {kind}")
    if kind == "update":
        require(1 <= len(fields["add"]) <= 1000, "wrong number of patch parts in an update")
    if kind == "drop":
        require(fields["remove"] or fields["void"], "empty drop")
    if kind in {"move in", "move out"}:
        require("cross" in fields, "missing move identity")
    if kind == "close epoch":
        require("closed" in fields, "missing closed epoch")
        match(HEX, fields["closed"])
    if kind == "mutation":
        require("mutation" in fields, "missing mutation")
    if kind == "forget mutation":
        require(fields["forget mutation"], "missing mutation to forget")
    kinds = {"insert": "i", "update": "u", "merge": "m", "mutate": "m"}
    for part in fields["add"] + fields["detach"]:
        require(part.uid[33] == kinds.get(kind, "c"), f"unexpected uid kind in {kind}")
        require(part.uid[33] != "c" or not part.info.patch, f"cloned patch in {kind}")
        require(part.uid[:32] == fields["epoch"], f"wrong epoch for {part.uid} in {kind}")
    if "mutation" in fields:
        match(r"[0-9]{10}", fields["mutation"][0])
    for (mutation,) in fields["forget mutation"]:
        match(r"[0-9]{10}", mutation)
    match(HEX, fields["epoch"])
    require(fields["id"].startswith(fields["epoch"] + "-"), "wrong epoch in log id")
    if kind in {"insert", "attach", "merge", "mutate"}:
        require(unused_uid or fields["id"] == fields["add"][0].uid, "log id differs from added uid")
    else:
        match(FENCE, fields["id"])
    number(fields["id"][34:])
    number(fields["created"], 63)
    resolved = {kind: number(value) for kind, value in zip("iumc", fields["resolved"], strict=True)}
    if "metadata version" in fields:
        number(fields["metadata version"])
    if "cross" in fields:
        match(FENCE, fields["cross"][0])
        match(HEX, fields["cross"][1])
    voids = []
    for partition, start, end in fields["void"]:
        match(PARTITION, partition)
        require(not partition.startswith("patch-"), "void in patch partition")
        first, last = number(start, 63), number(end, 63)
        require(first <= last, "invalid void range")
        voids.append((partition, first, last))
    removals = []
    for name, uid, count, size, *deps in fields["remove"]:
        pairs = dependencies(zip(deps[::4], deps[1::4], deps[2::4], deps[3::4], strict=True))
        removals.append(Part(name, uid, number(count), number(size), pairs))
    additions, detached = fields["add"], fields["detach"]
    require(len({part.name for part in additions}) == len(additions), "duplicate addition name")
    require(len({part.uid for part in additions}) == len(additions), "duplicate addition uid")
    if kind == "detach":
        require(detached and removals and fields["void"], "incomplete detach")
        require(len({part.name for part in removals}) == len(removals), "duplicate detach source")
        require(
            [part.name for part in detached] == [part.name for part in removals],
            "detach name mismatch",
        )
    require(not any("unconfirmed" in part.metadata for part in additions + detached), "unconfirmed part in the log")
    check_owners(additions + detached + removals)
    from_detached = check_ranges(kind, additions, removals, voids)
    for part in additions:
        part.check_live()
    for part in removals:
        if part.uid not in from_detached and not is_recovered:
            part.check_live()
        require(part.uid not in from_detached or not part.info.patch, f"detached patch in {kind}")
    tokens = {token for (token,) in fields["token"]}
    return LogEntry(
        additions,
        detached,
        removals,
        fields["epoch"],
        fields.get("closed"),
        from_detached,
        tokens,
        voids,
        unused_uid,
        resolved,
        fields["id"],
        (fields["metadata"], fields["columns"], number(fields["metadata version"])) if "metadata" in fields else None,
        tuple(fields["mutation"]) if "mutation" in fields else None,
        [mutation for (mutation,) in fields["forget mutation"]],
    )
