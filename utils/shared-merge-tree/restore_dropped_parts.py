#!/usr/bin/env python3
"""Rebuilds the parts of a `SharedMergeTree` table that `DROP PARTITION`, `DROP PART`, `TRUNCATE` or `REPLACE PARTITION` has removed.

It works as long as the entry of the statement is in the log of the table and its objects are not being deleted. So first stop the
deletion on all servers, see "Stopping and undoing a deletion" in `src/Storages/SharedMergeTree/ARCHITECTURE.md`.

It changes nothing in Keeper or in the object storage. It writes one directory for each part. Move these to `detached` of a new
`MergeTree` table with the same columns, sorting key, partition key and TTL, but without projections, and attach them. The table can be one
of `clickhouse-local --path DIR`, so that no server is needed. Then move the directory of this table to `user_files` of a
server that has the `SharedMergeTree` table. There, `ATTACH TABLE m FROM 'DIR' (...) ENGINE = MergeTree ...` and
`ALTER TABLE t ATTACH PARTITION ... FROM m` bring the rows back without writing into the materialized views again. The test
`06539_shared_merge_tree_restore_with_attach_from` goes through all steps.

    restore_dropped_parts.py --path /clickhouse/tables/t --list
    restore_dropped_parts.py --path /clickhouse/tables/t --entry log-0000000042 --output parts \\
        --copy 'aws s3 cp s3://bucket/prefix/{key} {file}'
"""

import argparse
import base64
import concurrent.futures
import io
import re
import shlex
import shutil
import subprocess
import sys
import zlib
from pathlib import Path, PurePosixPath

ESCAPES = {"b": 8, "f": 12, "n": 10, "r": 13, "t": 9, "0": 0, "\\": 92, "'": 39}
UID = re.compile(r"([0-9a-f]{32})-([iumc])(0|[1-9][0-9]*)")

ENTRY_KEYS = {
    "type", "epoch", "id", "resolved", "replica", "created", "token", "void", "cross", "metadata", "columns", "metadata version",
    "mutation", "forget mutation", "closed", "remove",
}  # fmt: skip


class Failure(Exception):
    pass


def unescape(field):
    """The fields are escaped as in `TSV`."""
    result = bytearray()
    i = 0
    while i < len(field):
        if field[i] != 92:
            result.append(field[i])
            i += 1
            continue
        escape = chr(field[i + 1]) if i + 1 < len(field) else ""
        if escape not in ESCAPES:
            raise Failure(f"Invalid escape sequence in {field!r}")
        result.append(ESCAPES[escape])
        i += 2
    return bytes(result)


def parse_record(data, keys, what):
    """Returns pairs of a key and its fields. Whatever is not known is an error, because it could change the meaning."""
    if not data.endswith(b"\n"):
        raise Failure(f"{what} is cut")
    lines = data[:-1].split(b"\n")
    if lines[0] != b"format version: 1":
        raise Failure(f"{what} has an unknown format: {lines[0]!r}")
    result = []
    for line in lines[1:]:
        key, separator, value = line.partition(b": ")
        name = key.decode()
        if not separator:
            raise Failure(f"{what} has an invalid line: {line!r}")
        if not name.startswith("x-"):
            if name not in keys:
                raise Failure(f"{what} has an unknown key: {name}")
            result.append((name, [unescape(field) for field in value.split(b"\t")]))
    return result


def get_one(record, key, what):
    values = [fields for name, fields in record if name == key]
    if len(values) != 1 or len(values[0]) != 1:
        raise Failure(f"{what} needs exactly one value of {key}")
    return values[0][0].decode()


def parse_entry(data, what):
    """An entry of the type `replace` also has the records of the new parts, each up to an empty line. They are not needed."""
    lines = []
    is_nested = False
    for line in data.split(b"\n"):
        if line.startswith(b"add: "):
            is_nested = True
        elif is_nested and not line:
            is_nested = False
        elif not is_nested:
            lines.append(line)
    if is_nested:
        raise Failure(f"{what} is cut")
    return parse_record(b"\n".join(lines), ENTRY_KEYS, what)


class Part:
    def __init__(self, fields):
        if len(fields) < 4 or len(fields) % 4:
            raise Failure(f"Invalid removed part: {fields}")
        self.name, self.uid = fields[0].decode(), fields[1].decode()
        self.own_blobs, self.own_bytes = int(fields[2]), int(fields[3])
        if not re.fullmatch(r"[A-Za-z0-9-]+(_[0-9]+){3,4}", self.name):
            raise Failure(f"Invalid removed part: {fields}")
        self.is_patch = self.name.startswith("patch-")
        # The parts whose objects this one uses, too: uid, incarnation, number of objects, bytes.
        self.owners = []
        for i in range(4, len(fields), 4):
            self.owners.append((fields[i].decode(), fields[i + 1].decode(), int(fields[i + 2]), int(fields[i + 3])))
        for uid in self.get_uids():
            if not UID.fullmatch(uid):
                raise Failure(f"Invalid removed part: {fields}")

    def get_uids(self):
        return [self.uid] + [owner[0] for owner in self.owners]

    def get_sources(self, incarnation, shards):
        """Where the files of the part are: the uid of the objects, their keys and their size in total. A part that was attached with
        `ATTACH` has no objects of its own if it is packed. Its archive is one of the objects of the part that was detached."""
        if self.own_blobs or len(self.owners) != 1:
            return self.uid, get_keys(self.uid, incarnation, shards, self.own_blobs), self.own_bytes
        uid, owner_incarnation, blobs, size = self.owners[0]
        if owner_incarnation != incarnation:
            raise Failure(f"The part {self.name} uses objects of another table")
        return uid, get_keys(uid, incarnation, shards, blobs), size


def get_keys(uid, incarnation, shards, count):
    epoch, kind, number = UID.fullmatch(uid).groups()
    shard = zlib.crc32(uid.encode()) % shards
    return [f"{shard:02x}/{incarnation}/{epoch}/{kind}{number}/{i}" for i in range(count)]


class Archive:
    """The packed files of a part or of a projection."""

    def __init__(self, path):
        self.path = path
        self.files = {}
        with open(path, "rb") as file:
            version = file.read(1)
            if version not in (b"\0", b"\1"):
                raise Failure(f"{path} is neither a manifest nor an archive of a part")
            for _ in range(self.read_int(file)):
                name = file.read(read_varint(file)).decode()
                self.files[name] = (self.read_int(file), self.read_int(file))
                if version == b"\1":
                    self.read_int(file)
        size = path.stat().st_size
        if any(offset + length > size for offset, length in self.files.values()):
            raise Failure(f"{path} is cut")

    @staticmethod
    def read_int(file):
        data = file.read(8)
        if len(data) != 8:
            raise Failure(f"{file.name} is cut")
        return int.from_bytes(data, "little")

    def read(self, name):
        if name not in self.files:
            raise Failure(f"{self.path} has no {name}")
        offset, size = self.files[name]
        with open(self.path, "rb") as file:
            file.seek(offset)
            return file.read(size)

    def has_projections(self, decompress):
        return any(name.endswith(b".proj") for name in read_names_of_checksums(self.read("checksums.txt"), decompress))


def read_varint(file):
    result = shift = 0
    while True:
        byte = file.read(1)
        if not byte or shift > 63:
            raise Failure("Invalid number")
        result |= (byte[0] & 127) << shift
        shift += 7
        if byte[0] < 128:
            return result


def read_names_of_checksums(data, decompress):
    header = b"checksums format version: 4\n"
    if not data.startswith(header):
        raise Failure("Unknown format of checksums.txt")
    file = io.BytesIO(decompress(data[len(header) :]))
    names = []
    for _ in range(read_varint(file)):
        names.append(file.read(read_varint(file)))
        # The size and the hash of the file, and the same for its content if it is compressed.
        read_varint(file)
        file.read(16)
        if file.read(1) == b"\1":
            read_varint(file)
            file.read(16)
    if file.read(1) or not all(names):
        raise Failure("Unknown format of checksums.txt")
    return names


class Restorer:
    def __init__(self, table_path, query, copy, decompress):
        """`query` executes SQL with parameters and returns lines. `copy` downloads the object with a key into a file. `decompress`
        reads the format of compressed blocks of ClickHouse."""
        self.table_path = table_path.rstrip("/")
        self.query = query
        self.copy = copy
        self.decompress = decompress

    def read_children(self, path):
        lines = self.query(
            "SELECT base64Encode(name), base64Encode(value) FROM system.zookeeper WHERE path = {path:String}", {"path": path}
        )
        pairs = [line.split("\t") for line in lines]
        return {base64.b64decode(name).decode(): base64.b64decode(value) for name, value in pairs}

    def list_entries(self):
        for name, data in sorted(self.read_children(self.table_path + "/log").items()):
            if b"\ntype: drop\n" in data or b"\ntype: replace\n" in data:
                entry = parse_entry(data, name)
                parts = [Part(fields) for key, fields in entry if key == "remove"]
                yield name, get_one(entry, "created", name), get_one(entry, "type", name), parts

    def read_removed_parts(self, entry_name):
        table = self.read_children(self.table_path)
        if "cleaning" not in table:
            raise Failure(f"There is no table at {self.table_path}")
        markers = [name for name in table if name.startswith("table-")]
        if len(markers) != 1:
            raise Failure(f"{self.table_path} has {len(markers)} markers")
        marker = parse_record(table[markers[0]], {"incarnation", "root", "root id", "shards"}, markers[0])

        entries = self.read_children(self.table_path + "/log")
        if entry_name not in entries:
            raise Failure(f"The log has no entry {entry_name} any more")
        entry = parse_entry(entries[entry_name], entry_name)
        if get_one(entry, "type", entry_name) not in ("drop", "replace"):
            raise Failure(f"{entry_name} is not the entry of a statement that has dropped or replaced parts")
        parts = [Part(fields) for key, fields in entry if key == "remove"]
        if not parts:
            raise Failure(f"{entry_name} has removed no part")

        cleaning = parse_record(table["cleaning"], {"uid"}, "cleaning")
        deleted = {uid for part in parts for uid in part.get_uids()} & {fields[0].decode() for _, fields in cleaning}
        if deleted:
            raise Failure(f"The deletion of the objects has already begun, for example of {sorted(deleted)[0]}")
        return get_one(marker, "incarnation", "the marker"), int(get_one(marker, "shards", "the marker")), parts

    def restore(self, entry_name, output, skip_patch_parts=False, threads=16):
        incarnation, shards, parts = self.read_removed_parts(entry_name)
        patches = [part.name for part in parts if part.is_patch]
        if patches and not skip_patch_parts:
            raise Failure(f"The updates in these patch parts cannot be restored and would be lost: {', '.join(patches)}")
        parts = [part for part in parts if not part.is_patch]

        output = Path(output)
        if output.exists():
            raise Failure(f"{output} exists already")
        # Nobody should attach parts that are not complete.
        unfinished = output.with_name(output.name + ".unfinished")
        unfinished.mkdir(parents=True)
        with concurrent.futures.ThreadPoolExecutor(threads) as pool:
            for part in parts:
                self.restore_part(part, *part.get_sources(incarnation, shards), unfinished / part.name, pool)
        # Nothing was deleted while the objects were copied.
        self.read_removed_parts(entry_name)
        unfinished.rename(output)
        return [part.name for part in parts], patches

    def restore_part(self, part, uid, keys, expected_size, target, pool):
        if not keys:
            raise Failure(f"The part {part.name} has no own objects. Its files belong to several other parts")
        source = target.with_name(target.name + ".objects")
        source.mkdir()
        objects = [source / str(i) for i in range(len(keys))]
        list(pool.map(self.copy, keys, objects))
        size = sum(file.stat().st_size for file in objects)
        if size != expected_size:
            raise Failure(f"The objects of the part {part.name} have {size} bytes instead of {expected_size}")

        target.mkdir()
        with open(objects[-1], "rb") as file:
            is_full = file.read(16) == b"format version: "
        if is_full:
            self.unpack_manifest(part, uid, dict(zip(keys, objects)), objects[-1].read_bytes(), target, pool)
        else:
            archives = [Archive(file) for file in objects]
            # The archive of a projection looks like the one of a part, but it cannot have projections.
            candidates = [archive for archive in archives if len(archives) == 1 or archive.has_projections(self.decompress)]
            if len(candidates) != 1:
                raise Failure(f"Cannot tell which object of the part {part.name} has its files")
            candidates[0].path.rename(target / "data.packed")
        shutil.rmtree(source)

    def unpack_manifest(self, part, uid, own_objects, data, target, pool):
        header, separator, content = data.partition(b"\n\n")
        manifest = parse_record(header + b"\n", {"uid", "blob", "file"}, f"The manifest of {part.name}")
        if not separator or get_one(manifest, "uid", "The manifest") != uid:
            raise Failure(f"The manifest of the part {part.name} is damaged")

        def get_path(name):
            path = PurePosixPath(name.decode())
            if path.is_absolute() or ".." in path.parts:
                raise Failure(f"The part {part.name} has a file with an invalid name: {path}")
            file = target / path
            file.parent.mkdir(parents=True, exist_ok=True)
            return file

        blobs = [(fields[0].decode(), int(fields[1]), get_path(fields[2])) for key, fields in manifest if key == "blob"]

        def place(blob):
            key, size, file = blob
            if key in own_objects:
                own_objects[key].rename(file)
            else:
                self.copy(key, file)
            if file.stat().st_size != size:
                raise Failure(f"The object {key} has not {size} bytes")

        list(pool.map(place, blobs))
        for key, fields in manifest:
            if key == "file":
                size = int(fields[1])
                get_path(fields[0]).write_bytes(content[:size])
                content = content[size:]
        if content:
            raise Failure(f"The manifest of the part {part.name} is damaged")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--path", required=True, help="path of the table in Keeper")
    parser.add_argument("--client", default="clickhouse-client", help="command of the client, with its options")
    parser.add_argument("--compressor", default="clickhouse-compressor", help="command of `clickhouse-compressor`")
    parser.add_argument("--list", action="store_true", help="show the entries that have dropped or replaced parts")
    parser.add_argument("--entry", help="name of the entry of the log")
    parser.add_argument("--output", help="new directory for the parts")
    parser.add_argument("--copy", help="command that copies the object {key} into {file}. The key is without the prefix of the disk")
    parser.add_argument("--skip-patch-parts", action="store_true", help="give up updates that no merge had applied yet")
    args = parser.parse_args()

    def query(sql, parameters):
        options = [f"--param_{name}={value}" for name, value in parameters.items()]
        command = shlex.split(args.client) + options + ["--query", sql]
        return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout.splitlines()

    def copy(key, file):
        command = [word.replace("{key}", key).replace("{file}", str(file)) for word in shlex.split(args.copy)]
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL)

    def decompress(data):
        command = shlex.split(args.compressor) + ["--decompress"]
        return subprocess.run(command, check=True, input=data, stdout=subprocess.PIPE).stdout

    restorer = Restorer(args.path, query, copy, decompress)
    if args.list:
        for name, created, kind, parts in restorer.list_entries():
            print(name, created, kind, " ".join(part.name for part in parts), sep="\t")
        return
    if not args.entry or not args.output or not args.copy:
        parser.error("--entry, --output and --copy are needed")
    names, patches = restorer.restore(args.entry, args.output, args.skip_patch_parts)
    print(f"{len(names)} parts are in {args.output}. Projections were left out")
    if patches:
        print(f"Not restored: {', '.join(patches)}")


if __name__ == "__main__":
    try:
        main()
    except Failure as failure:
        sys.exit(f"Error: {failure}")
