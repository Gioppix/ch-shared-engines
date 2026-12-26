"""Independent reader for the version 1 `SharedMergeTree` audit records."""

import re
from collections import defaultdict
from dataclasses import dataclass

HEX = "[0-9a-f]{32}"
NUMBER = "(?:0|[1-9][0-9]*)"
UID = rf"{HEX}-[iumc]{NUMBER}"
FENCE = rf"{HEX}-f{NUMBER}"
KEY = rf"([0-9a-f]{{2}})/({HEX})/({HEX})/([iumc]{NUMBER})/({NUMBER})"
ESCAPES = {"t": "\t", "n": "\n", "r": "\r", "\\": "\\", "0": "\0", "b": "\b", "f": "\f", "'": "'"}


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


def part_range(name):
    partition, first, last, level, mutation = match(
        rf"([a-zA-Z0-9-]+)_(-?{NUMBER})_(-?{NUMBER})_({NUMBER})(?:_({NUMBER}))?", name
    )
    number(level, 32)
    if mutation is not None:
        number(mutation, 32)
    require(-(1 << 63) <= int(first) <= int(last) < 1 << 63, f"invalid range {name}")
    return partition, int(first), int(last)


def unescape(value):
    def decode(m):
        code = m[1]
        if code.startswith("x"):
            return chr(int(code[1:], 16))
        require(code in ESCAPES, f"invalid escape {m[0]!r}")
        return ESCAPES[code]

    return re.sub(r"\\(x[0-9a-fA-F]{2}|.?)", decode, value)


def lines(data):
    header, *body = data.decode().splitlines(keepends=True)
    require(header == "format version: 1\n", f"invalid header {header!r}")
    for line in body:
        require(line.endswith("\n") and "\r" not in line, f"invalid line {line!r}")
        if line == "\n":
            yield None
            continue
        key, sep, raw = line[:-1].partition(": ")
        require(sep and key, f"invalid line {line!r}")
        yield key, tuple(unescape(field) for field in raw.split("\t"))


def record(source, required, optional=(), repeated=(), nested=False):
    """The schema maps each key to its arity. Only `remove` has a variable tail."""
    schema = required | dict(optional) | dict(repeated)
    fields = defaultdict(list)
    for line in source:
        if line is None:
            require(nested, "unexpected empty line")
            break
        key, values = line
        if key.startswith("x-"):
            continue
        require(key in schema, f"unknown key {key!r}")
        require(key in repeated or key not in fields, f"duplicate {key}")
        arity = schema[key]
        require(len(values) == arity or (arity == -1 and len(values) >= 3), f"invalid {key} fields")
        if key in ("add", "detach"):
            part = read_part(source, nested=True)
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
    return fields


@dataclass
class Part:
    name: str
    uid: str
    count: int
    deps: dict
    blobs: list
    manifest: tuple | None = None

    def __post_init__(self):
        match(UID, self.uid)
        number(self.uid[34:])
        part_range(self.name)
        require(self.count or self.uid[33] in "mc", f"no own blobs for {self.uid}")
        for dep, (incarnation, count) in self.deps.items():
            match(UID, dep)
            number(dep[34:])
            require(dep != self.uid, f"self reference {dep}")
            match(HEX, incarnation)
            require(count > 0, f"dependency owns no blobs {dep}")


def dependencies(entries):
    deps = {}
    for uid, incarnation, count in entries:
        require(uid not in deps, f"duplicate dependency {uid}")
        deps[uid] = (incarnation, number(count))
    return deps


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
                "own blobs",
            ),
            1,
        )
        | {"head": 2},
        {"partition": 1, "manifest": 2},
        {"minmax": 2, "blob": 3, "dep": 3},
        nested=nested,
    )
    for key in ("rows", "bytes", "uncompressed bytes", "metadata version", "created"):
        number(fields[key])
    number(fields["created"], 63)
    match(r"[0-9A-F]{32}", fields["checksum"])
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
    require(bool(fields["blob"]) != ("manifest" in fields), "expected either blobs or a manifest")
    for key, size, _ in fields["blob"]:
        match(KEY, key)
        number(size)
    if "manifest" in fields:
        key, size = fields["manifest"]
        match(KEY, key)
        number(size)
    return Part(
        fields["name"],
        fields["uid"],
        number(fields["own blobs"]),
        dependencies(fields["dep"]),
        fields["blob"],
        fields.get("manifest"),
    )


def read_manifest(data, owner):
    header, sep, payload = data.partition(b"\n\n")
    require(sep, "missing manifest delimiter")
    fields = record(lines(header + b"\n"), {"uid": 1}, repeated={"blob": 3, "file": 2})
    require(fields["uid"] == owner, "manifest owner mismatch")
    require(sum(number(size) for _, size in fields["file"]) == len(payload), "manifest payload length mismatch")
    require(len(dict(fields["file"])) == len(fields["file"]), "duplicate file")
    return fields["blob"]


def read_retired(data):
    fields = record(lines(data), {"uid": 1, "name": 1, "own blobs": 1}, repeated={"dep": 3})
    return Part(fields["name"], fields["uid"], number(fields["own blobs"]), dependencies(fields["dep"]), [])


LOG_KEYS = {
    "create": {"metadata", "columns", "metadata version"},
    "insert": {"add", "token"},
    "update": {"add"},
    "attach": {"add", "remove"},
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


def read_log(data, sequence):
    common = {"type": 1, "epoch": 1, "id": 1, "resolved": 4, "replica": 1, "created": 1}
    fields = record(
        lines(data),
        common,
        {"closed": 1, "cross": 2, "metadata": 1, "columns": 1, "metadata version": 1, "mutation": 2},
        {"forget mutation": 1, "void": 3, "token": 1, "add": 1, "detach": 1, "remove": -1},
    )
    kind = fields["type"]
    require(kind in LOG_KEYS and fields.keys() - common.keys() <= LOG_KEYS[kind], f"invalid log entry {kind}")
    require((sequence == 0) == (kind == "create"), f"unexpected {kind} at {sequence}")
    if kind in {"create", "alter"}:
        require(LOG_KEYS["create"] <= fields.keys(), f"missing schema in {kind}")
    if kind in {"insert", "update", "attach", "merge", "mutate"}:
        require(len(fields["add"]) == 1, f"expected one addition in {kind}")
    if kind == "mutate":
        require(len(fields["remove"]) == 1, "expected one mutation input")
    if kind in {"move in", "move out"}:
        require("cross" in fields, "missing move identity")
    if kind == "close epoch":
        match(HEX, fields["closed"])
    if kind == "mutation":
        require("mutation" in fields, "missing mutation")
    if "mutation" in fields:
        number(fields["mutation"][0])
    for (mutation,) in fields["forget mutation"]:
        number(mutation)
    match(HEX, fields["epoch"])
    match(rf"{UID}|{FENCE}", fields["id"])
    number(fields["id"][34:])
    number(fields["created"], 63)
    for value in fields["resolved"]:
        number(value)
    if "metadata version" in fields:
        number(fields["metadata version"])
    if "cross" in fields:
        match(FENCE, fields["cross"][0])
        match(HEX, fields["cross"][1])
    for partition, start, end in fields["void"]:
        require(partition and number(start, 63) <= number(end, 63), "invalid void range")
    removals = []
    for name, uid, count, *deps in fields["remove"]:
        pairs = dependencies(zip(deps[::3], deps[1::3], deps[2::3], strict=True))
        removals.append(Part(name, uid, number(count), pairs, []))
    return fields["add"], fields["detach"], removals
