"""Small offline regression cases for the audit. No Keeper or S3 service is used."""

import re
import struct
import threading
import unittest
import zlib
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import BytesIO, StringIO
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import reconcile
from botocore.exceptions import ClientError
from kazoo.exceptions import NoNodeError
from urllib3.exceptions import ProtocolError

from reconcile import Audit, Bucket, KeeperSnapshot, main
from records import lines, packed_file, part_name, read_log, read_manifest, read_part, read_retired, record, siphash128, verified

ROOT = "/root"
INC = "a" * 32
EPOCH = "b" * 32
CREATOR = "c" * 32
# A table that was recovered in another Keeper: its incarnation and its root, who has made its first state, and who has joined.
NEXT = "e" * 32
NEXT_ROOT = "1" * 32
AUTHOR = "8" * 32
WRITER = "9" * 32
JOINED = "f" * 32
CREATE = (
    f"type: create\nepoch: {CREATOR}\nid: {CREATOR}-f0\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 1\n"
    "metadata: schema\ncolumns: a UInt64\nmetadata version: 0\n"
)
UID = f"{EPOCH}-i0"
BLOB = f"00/{INC}/{EPOCH}/i0/0"
TABLE = f"recovery/{INC}/table"
IDENTITY = f"incarnation: {INC}\nroot id: {EPOCH}\nshards: 1\n"
HASH = siphash128(b"d")
PART = (
    f"name: p_1_1_1\nuid: {UID}\nrows: 1\nbytes: 4\nuncompressed bytes: 4\nmetadata version: 0\n"
    f"partition: 00\nchecksum: FAFAFAFAFAFAFAFAFAFAFAFAFAFAFAFA\ncreated: 1\nstorage: packed\nhead: 1\t2\nmetadata hash: {HASH}\nown blobs: 1\nown bytes: 4\nblob: {BLOB}\t4\tdata.packed\n"
)
# When all objects were written, if a test says nothing else.
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
WRITTEN = int(NOW.timestamp())
SCHEMA = b"metadata format version: 1\nmode: 0\nsign column: \nprimary key: a\n"


def encode(text):
    return ("format version: 1\n" + text).encode()


def sealed(data, end=b"end\n"):
    """An object of the recovery with the hash of everything before it, which only the end mark follows."""
    data = data.removesuffix(end)
    return data + f"checksum: {siphash128(data)}\n".encode() + end


def altered(data, *changes, extra=b""):
    """The object with other contents. If it has a checksum, it fits again."""
    checksum = re.search(rb"(?<=\n)checksum: [0-9a-f]{32}\n((?:end\n)?)\Z", data)
    content = data[: checksum.start()] if checksum else data
    for before, after in changes:
        content = content.replace(before, after)
    content += extra
    return sealed(content, checksum[1]) if checksum else content


def pack(files, version=0):
    """An archive such as `data.packed`: version and number of files, their names and places, and then the files."""
    offset = 9 + sum(17 + len(name) + 8 * version for name in files)
    index = struct.pack("<BQ", version, len(files))
    for name, content in files.items():
        index += bytes([len(name)]) + name.encode() + struct.pack("<QQ", offset, len(content)) + bytes(8 * version)
        offset += len(content)
    return index + b"".join(files.values())


def pack_insert(tokens):
    """The first two files are not the one with the tokens, although they contain its text or its name."""
    return pack(
        {
            "data.bin": encode("token: p_9\n") + b"insert_tokens.txt",
            "partition.dat": encode(""),
            "insert_tokens.txt": encode(tokens),
        }
    )


class RecordTest(unittest.TestCase):
    def test_siphash(self):
        # The values are from `lower(hex(reverse(sipHash128(...))))` of a server.
        for size, expected in (
            (0, "f711edcba8b6b5e5e983a656dbc1b532"),
            (1, "3d3c7f02d94fd3a6b66674a890b4162b"),
            (7, "d641d8be4d20e945c138b61f0eb99c90"),
            (8, "f930f1dd122d01d361b497043ded19cc"),
            (200, "60d072af03d521496d73a2e67a817003"),
        ):
            self.assertEqual(siphash128(bytes(i * 37 % 256 for i in range(size))), expected)

    def test_part_limits(self):
        last = (1 << 31) - 1
        self.assertEqual(part_name(f"p-A3_0_{last}_999999998_{last}"), ("p-A3", 0, last, 999999998, last))
        self.assertEqual(part_name("all_3_5_1_4"), ("all", 3, 5, 1, 4))
        for name in (
            "p.q_1_1_0",
            "p_1_0_0",
            "p_-1_1_0",
            "p_-0_1_0",
            "p_01_1_0",
            "p_0_1_999999999",
            "p_1_1_0_0",
            f"p_0_{last + 1}_0",
            f"p_0_{1 << 63}_0",
            f"p_0_1_0_{last + 1}",
        ):
            with self.subTest(name=name), self.assertRaises(ValueError):
                part_name(name)
        for data in (PART.replace("partition: 00\n", ""), PART + "minmax: minmax_p.idx\tab\n"):
            read_part(lines(encode(data)))

    def test_invalid_framing(self):
        for data in (
            b"format version: 1",
            b"format version: 2\nrows: 1\n",
            encode("rows: 1"),
            encode("rows: 1\r\n"),
            encode("rows: 1\0\n"),
            encode("rows: 1\\z\n"),
            encode("rows: 1\\\n"),
            encode("rows\n"),
            encode("rows: 1\n\n"),
            encode("rows: 1\nrows: 1\n"),
            encode("rows: 1\t2\n"),
            encode("x-optional: extra\n"),
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                record(lines(data), {"rows": 1})
        self.assertEqual(record(lines(encode("x-extra: test\nrows: 1\n")), {"rows": 1})["rows"], "1")

    def test_escaped_fields(self):
        raw = b"\b\f\n\r\t\0\\'\x01\x7f\xff"
        escaped = rb"\b\f\n\r\t\0\\\'" + raw[-3:]
        data = b"format version: 1\nx-extra: a\t" + escaped + b"\nfile: " + escaped + b"\n"
        fields = record(lines(data), {"file": 1})
        self.assertEqual(fields["file"].encode(errors="surrogateescape"), raw)
        for key in ("file", "x-extra"):
            for value in ("\b", "\f", "'", "\\x01", "\\v", "\\\\'"):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    record(lines(encode(f"{key}: {value}\n")), {}, {"file": 1})

    def test_extension_names(self):
        for key in ("x-a", "x-0", "x-1-2", "x-a -- b"):
            record(lines(encode(f"{key}: value\n")), {})
        for key in ("x-", "x-A", "x-_a", "x-a-", "x--a", "x- a", "x-a ", "x-a\bb", "x-a\fb", "x-é"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                record(lines(encode(f"{key}: value\n")), {})

    def test_checksum(self):
        """A changed byte is noticed, except in the key of the optional checksum. That is another key then, and the rest is as it was."""
        key = b"x-checksum: "
        content = encode("decision: closed\n")
        optional = content + key + siphash128(content).encode() + b"\n"
        required = sealed(encode("part: x\nend\n"))
        fields = {"decision": ("closed",)}
        self.assertEqual({k: v for k, v in lines(optional)}, fields)
        self.assertEqual({k: v for k, v in lines(content)}, fields)
        self.assertEqual(verified(required.removesuffix(b"end\n")), encode("part: x\n"))
        for data, start in ((optional, len(content)), (required.removesuffix(b"end\n"), None)):
            for i, byte in enumerate(data):
                changed = data[:i] + bytes([byte ^ 1]) + data[i + 1 :]
                with self.subTest(changed=changed):
                    if start is not None and start + 2 <= i < start + len(key) - 2:
                        self.assertEqual(record(lines(changed), {"decision": 1})["decision"], "closed")
                        continue
                    with self.assertRaises(ValueError):
                        if start is None:
                            verified(changed)
                        else:
                            record(lines(changed), {"decision": 1})

    def test_creation_fence_id(self):
        read_log(encode(CREATE), 0)
        with self.assertRaisesRegex(ValueError, "creation fence"):
            read_log(encode(CREATE.replace("-f0", "-f1")), 0)

    def test_first_entry_of_a_recovery(self):
        first = f"first-{1:010d}-{0:020d}-{INC}"
        entry = CREATE.replace("type: create", "type: recovered").replace("version: 0", "version: 3")
        read_log(encode(entry + f"first: {first}\n"), 0)
        for data, sequence in (
            (entry, 0),
            (entry.replace("-f0", "-i5") + f"first: {first}\n", 0),
            (CREATE + f"first: {first}\n", 0),
            (entry + f"first: {first.replace('first', 'base')}\n", 0),
            (entry + f"first: {first.replace('-0000000001-', '-0000000002-')}\n", 0),
            (entry.replace("resolved: 0", "resolved: 1") + f"first: {first}\n", 0),
            (entry + f"first: {first}\n", 1),
        ):
            with self.subTest(data=data, sequence=sequence), self.assertRaises(ValueError):
                read_log(encode(data), sequence)

    def test_invalid_part(self):
        dep = f"dep: {EPOCH}-i5\t{INC}\t1\t4\n"
        for before, after in (
            ("rows: 1", "rows: 01"),
            ("rows: 1", f"rows: {1 << 64}"),
            ("p_1_1_1", "p_2_1_1"),
            ("-i0", "-z0"),
            ("own blobs: 1", "own blobs: 0"),
            ("partition: 00", "partition: 0"),
            ("partition: 00", "minmax: minmax_x.idx\t00"),
            ("FAFA", "aaaa"),
            ("1\t2", "2\t1"),
            ("packed", "unknown"),
            ("storage: packed", "storage: full"),
            (BLOB, "invalid"),
        ):
            with self.subTest(before=before, after=after), self.assertRaises(ValueError):
                read_part(lines(encode(PART.replace(before, after))))
        for extra in (
            "minmax: invalid\t00\n",
            "minmax: minmax_x.idx\t0g\n",
            "minmax: minmax_x.idx\t00\n" * 2,
            dep * 2,
            dep.replace("i5", "i0"),
            dep.replace("i5", "f5"),
            dep.replace(INC, "invalid"),
            dep.replace("\t1\t", "\t0\t"),
            f"manifest: {BLOB}\t4\n",
        ):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                read_part(lines(encode(PART + extra)))
        with self.assertRaises(ValueError):
            read_part(lines(encode(PART.split("blob:")[0] + "manifest: wrong\t4\n")))
        with self.assertRaises(ValueError):
            read_retired(encode(f"uid: {UID}\nname: all_1_1_0\nown blobs: 0\nown bytes: 0\n"))
        with self.assertRaises(ValueError):
            read_retired(encode(f"uid: {EPOCH}-c5\nname: all_1_1_0\nown blobs: 0\nown bytes: 4\n"))

    def test_record_numbers(self):
        for value in ("x", "-1", "01", str(1 << 64)):
            for part in (
                PART.replace("-i0", "-i" + value),
                PART + f"dep: {EPOCH}-m{value}\t{INC}\t1\t4\n",
                PART.replace("\t4\tdata.packed", f"\t{value}\tdata.packed"),
                PART.split("blob: ")[0] + f"manifest: {BLOB}\t{value}\n",
            ):
                with self.subTest(part=part), self.assertRaises(ValueError):
                    read_part(lines(encode(part)))
            for entry in (
                CREATE.replace("metadata version: 0", "metadata version: " + value),
                CREATE.replace("resolved: 0", "resolved: " + value),
            ):
                with self.subTest(entry=entry), self.assertRaises(ValueError):
                    read_log(encode(entry), 0)
        with self.assertRaises(ValueError):
            read_log(encode(CREATE.replace("type: create", "type: alter").replace("-f0", f"-f{1 << 64}")), 1)
        for value in ("x", "-1", "01", str(1 << 63)):
            with self.subTest(created=value), self.assertRaises(ValueError):
                read_part(lines(encode(PART.replace("created: 1", "created: " + value))))
            with self.subTest(created=value), self.assertRaises(ValueError):
                read_log(encode(CREATE.replace("created: 1", "created: " + value)), 0)

    def test_patch_kind(self):
        for name, valid in (("p_1_1_0", "imc"), ("patch-a-p_1_1_0_2", "umc")):
            for kind in "iumc":
                uid = f"{EPOCH}-{kind}0"
                data = encode(f"uid: {uid}\nname: {name}\nown blobs: 1\nown bytes: 4\n")
                with self.subTest(name=name, kind=kind):
                    if kind in valid:
                        read_retired(data)
                    else:
                        with self.assertRaisesRegex(ValueError, "patch"):
                            read_retired(data)

    def test_retired_names(self):
        for kind, good, invalid in (
            ("i", "p_1_1_1", ("p_1_2_1", "p_1_1_2", "p_1_1_0_3")),
            ("u", "patch-a-p_1_1_0_2", ("patch-a-p_1_2_0_2", "patch-a-p_1_1_1_2", "patch-a-p_1_1_0")),
            ("c", "p_1_2_3_4", ()),
        ):
            data = f"uid: {EPOCH}-{kind}0\nname: {good}\nown blobs: 1\nown bytes: 4\n"
            read_retired(encode(data))
            for name in invalid:
                with self.subTest(name=name), self.assertRaises(ValueError):
                    read_retired(encode(data.replace(good, name)))

    def test_manifest(self):
        header = f"uid: {UID}\nfile: x\t1\n"
        self.assertEqual(read_manifest(encode(header + "file: y\t0\n\n") + b"\0", UID), [])
        for data in (
            encode(f"uid: {UID}\nfile: x\t0"),
            encode(header + "\n"),
            encode(f"uid: {UID}\nfile: p.proj/data.packed\t1\n\n1"),
            encode(header.replace(UID, "other") + "\n1"),
            encode(header + "file: x\t0\n\n1"),
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                read_manifest(data, UID)
        columns = encode(f"uid: {UID}\nfile: invalidated_system_columns.txt\t1\n\n") + b"x"
        self.assertEqual(read_manifest(columns, UID), [])
        with self.assertRaisesRegex(ValueError, "patch part"):
            read_manifest(columns, UID, True)
        with self.assertRaisesRegex(ValueError, "object for"):
            read_manifest(encode(f"uid: {UID}\nblob: {BLOB}\t1\tinvalidated_system_columns.txt\n\n"), UID)

    def test_invalidated_columns(self):
        def check(part):
            read_part(lines(encode(part)))

        columns = "invalidated columns: _block_number\\n_block_offset\\n\n"
        check(PART + columns)
        full = PART.replace("storage: packed\nhead: 1\t2", "storage: full\nhead: 0\t0").split("blob: ")[0]
        full += f"manifest: {BLOB}\t4\n"
        check(full)
        patch_part = PART.replace("p_1_1_1", "patch-a-p_1_1_0_2").replace(UID, EPOCH + "-u0")
        check(patch_part)
        for part, message in (
            (full + columns, "full or a patch"),
            (patch_part + columns, "full or a patch"),
            (PART + "invalidated columns: \n", "empty"),
            (PART + f"blob: {BLOB[:-1]}1\t4\tinvalidated_system_columns.txt\n", "object for"),
        ):
            with self.subTest(part=part), self.assertRaisesRegex(ValueError, message):
                check(part)

    def test_log_shape(self):
        def entry(kind, extra="", identity=None):
            return encode(
                f"type: {kind}\nepoch: {EPOCH}\nid: {identity or EPOCH + '-f1'}\n"
                f"resolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n{extra}"
            )

        add = f"add: p_1_1_1\n{PART}\n"
        read_log(entry("drop", "void: p\t1\t1\n"), 1)
        read_log(entry("drop", "void: p\t1\t2\nvoid: p\t1\t2\nvoid: p\t2\t3\n"), 1)
        read_log(entry("insert", add + "token: t\ntoken: u\n", UID), 1)
        read_log(entry("forget mutation", "forget mutation: 0000000001\nforget mutation: 0000000002\n"), 1)
        for data in (
            entry("insert", add + "token: t\ntoken: t\n", UID),
            entry("forget mutation", "forget mutation: 0000000001\n" * 2),
        ):
            with self.subTest(data=data), self.assertRaisesRegex(ValueError, "duplicate"):
                read_log(data, 1)
        for data in (
            entry("empty").replace(b"resolved: 1", b"resolved: 1\t2"),
            entry("mutation", "mutation: 0000000001\tx\ty\tz\n"),
            entry("move in", f"cross: {EPOCH}-f1\t{INC}\tx\ty\n"),
            entry("unknown"),
            entry("close epoch"),
            entry("forget mutation"),
            entry("merge", add.replace("-i0", "-m0"), EPOCH + "-m0"),
            entry("update", add, UID),
            entry("drop"),
            entry("empty", "void: p\t1\t2\n"),
            entry("empty", identity=UID),
            entry("empty", identity=INC + "-f1"),
            entry("empty").replace(EPOCH.encode(), b"invalid"),
            entry("alter"),
            encode(CREATE),
            entry("insert", "", UID),
            entry("update"),
            entry("insert", add, EPOCH + "-i1"),
            entry("insert", add[:-1], UID),
            entry("insert", add[:-1] + "small files: ab\n\n", UID),
            entry(
                "insert",
                add.replace("storage: packed", "storage: full").replace("1\t2", "0\t0")[:-1]
                + "small files: ab\n\n",
                UID,
            ),
            entry("insert", add.replace("add: p", "add: q"), UID),
            entry("mutate", add.replace("-i0", "-m0"), EPOCH + "-m0"),
            entry("close epoch", "closed: wrong\n"),
            entry("mutation"),
            entry("mutation", "mutation: 101\ttext\n"),
            entry("forget mutation", "forget mutation: 123\n"),
            entry("move out"),
            entry("move out", f"cross: {UID}\t{INC}\n"),
            entry("move out", f"cross: {EPOCH}-f1\twrong\n"),
            entry("drop", "void: p\t2\t1\n"),
            entry("drop", "void: p.q\t1\t2\n"),
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                read_log(data, 1)
        with self.assertRaisesRegex(ValueError, "invalid 'invalid'"):
            read_log(entry("empty").replace(EPOCH.encode(), b"invalid"), 1)

    def test_log_ranges(self):
        def log(kind, name, extra=""):
            suffix = {"merge": "m", "mutate": "m", "insert": "i", "update": "u"}.get(kind, "c") + "7"
            uid = f"{EPOCH}-{suffix}"
            identity = f"{EPOCH}-f8" if kind in {"move in", "replace", "update"} else uid
            part = PART.replace("p_1_1_1", name).replace(UID, uid).replace("/i0/", f"/{suffix}/")
            if kind == "move in":
                extra += f"cross: {EPOCH}-f9\t{INC}\n"
            return encode(
                f"type: {kind}\nepoch: {EPOCH}\nid: {identity}\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 1\n"
                f"{extra}add: {name}\n{part}\n"
            )

        remove = f"remove: p_1_1_0\t{UID}\t1\t4\n"
        for kind in ("insert", "attach", "replace", "move in"):
            read_log(log(kind, "p_1_1_1"), 1)
            for name in ("p_1_2_1", "p_1_1_0_1"):
                with self.subTest(kind=kind, name=name), self.assertRaises(ValueError):
                    read_log(log(kind, name), 1)
        for kind in ("attach", "replace", "move in"):
            with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, "patch"):
                read_log(log(kind, "patch-a-p_1_1_0"), 1)
        for kind in ("replace", "move in"):
            first = log(kind, "p_1_1_1")
            second = b"add: " + log(kind, "p_2_2_1").split(b"add: ")[1].replace(b"c7", b"c8")
            read_log(first + second, 1)
            with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, "wrong epoch"):
                read_log(first + second.replace(EPOCH.encode(), CREATOR.encode()), 1)
        read_log(log("insert", "p_0_0_0"), 1)
        read_log(log("attach", "p_1_1_9"), 1)
        detached = remove.replace(UID, EPOCH + "-c1")
        read_log(log("attach", "p_2_2_1", detached), 1)
        read_log(log("attach", "p_4_4_0", detached.replace("p_1_1_0", "p_1_2_2_3")), 1)
        read_log(log("update", "patch-a-p_1_1_0_2"), 1)
        read_log(log("update", "patch-a-p_0_0_0_1"), 1)

        def update(count, uid=lambda i: i + 6):
            data = log("update", "patch-a-p_1_1_0_2")
            for i in range(2, count + 1):
                part = log("update", f"patch-a-p_{i}_{i}_0_2").split(b"add: ")[1]
                data += b"add: " + part.replace(b"u7", f"u{uid(i)}".encode())
            return data

        read_log(update(1000), 1)
        with self.assertRaisesRegex(ValueError, "wrong number of patch parts"):
            read_log(update(1001), 1)
        with self.assertRaisesRegex(ValueError, "duplicate addition uid"):
            read_log(update(2, lambda i: 7), 1)
        read_log(log("merge", "p_1_1_1", remove), 1)
        read_log(log("mutate", "p_1_1_0_2", remove), 1)
        with self.assertRaisesRegex(ValueError, "unexpected uid kind"):
            read_log(log("insert", "p_1_1_1").replace(b"-i7", b"-m7").replace(b"/i7/", b"/m7/"), 1)
        with self.assertRaisesRegex(ValueError, "invalid"):
            read_log(
                log("update", "patch-a-p_1_1_0_2").replace(
                    b"id: " + EPOCH.encode() + b"-f8", b"id: " + EPOCH.encode() + b"-u7"
                ),
                1,
            )
        for data in (
            log("insert", "p_1_1_2"),
            log("insert", "patch-a-p_1_1_0"),
            log("attach", "p_2_2_1", remove),
            log("attach", "p_2_2_1", detached + detached.replace("-c1", "-c2")),
            log("attach", "p_2_2_1", detached.replace("p_1_1_0", "patch-a-p_1_1_0")),
            log("update", "p_1_1_0_2"),
            log("update", "patch-a-p_1_1_0"),
            log("update", "patch-a-p_1_2_0_2"),
            log("update", "patch-a-p_1_1_1_2"),
            log("merge", "p_1_1_0", remove),
            log("mutate", "p_1_2_0_3", remove),
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                read_log(data, 1)

    def test_merge_without_rows(self):
        def log(*inputs, kind="merge", identity=EPOCH + "-m7"):
            removals = "".join(f"remove: {name}\t{EPOCH}-m{i}\t1\t4\n" for i, name in enumerate(inputs))
            return encode(
                f"type: {kind}\nepoch: {EPOCH}\nid: {identity}\nresolved: 2\t0\t8\t0\nreplica: r\ncreated: 1\n{removals}"
            )

        self.assertEqual(read_log(log("p_1_1_1", "p_3_4_1"), 1).unused_uid, EPOCH + "-m7")
        for data, reason in (
            (log(), "wrong merge partition"),
            (log("p_1_1_1", "q_2_2_1"), "wrong merge partition"),
            (log("p_3_3_1", "p_1_1_1"), "unordered"),
            (log("p_1_2_1", "p_2_2_1"), "unordered"),
            (log("p_1_1_1", identity=EPOCH + "-f7"), "invalid"),
            (log("p_1_1_1", identity=EPOCH + "-i7"), "invalid"),
            (log("p_1_1_1", identity=CREATOR + "-m7"), "wrong epoch"),
            (log("p_1_1_1", kind="mutate"), "expected one addition"),
            (log("p_1_1_1") + b"void: p\t1\t1\n", "invalid log entry"),
        ):
            with self.subTest(data=data), self.assertRaisesRegex(ValueError, reason):
                read_log(data, 1)

    def test_void_ranges(self):
        def log(kind, ranges="", name="p_1_2_1", uid=EPOCH + "-m0"):
            extra = f"cross: {EPOCH}-f9\t{INC}\n" if kind == "move out" else ""
            return encode(
                f"type: {kind}\nepoch: {EPOCH}\nid: {EPOCH}-f8\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 1\n"
                f"{ranges}{extra}remove: {name}\t{uid}\t1\t4\n"
            )

        read_log(log("drop", name="patch-a-p_1_1_0_2", uid=EPOCH + "-u0"), 1)
        with self.assertRaisesRegex(ValueError, "patch"):
            read_log(log("drop", name="patch-a-p_1_1_0_2", uid=UID), 1)
        read_log(log("drop", uid=EPOCH + "-c1"), 1)
        patch_part = f"remove: patch-a-p_1_1_0_2\t{EPOCH}-u1\t1\t4\n".encode()
        clone = EPOCH + "-c1"
        with self.assertRaisesRegex(ValueError, "missing void"):
            read_log(log("drop", "void: p\t1\t1\n", uid=clone), 1)
        with self.assertRaisesRegex(ValueError, "mixed drop"):
            read_log(log("drop", uid=clone) + patch_part, 1)
        live = log("drop", "void: p\t1\t2\n", "p_1_1_1", clone)
        self.assertEqual(read_log(live + patch_part, 1).from_detached, set())
        for uid in (UID, EPOCH + "-c1"):
            for name in ("p_1_2_1", "p_1_1_1_2"):
                with self.subTest(uid=uid, name=name), self.assertRaises(ValueError):
                    read_log(log("drop", "void: p\t1\t2\n", name, uid), 1)
        read_log(log("replace", "void: p\t0\t2\nvoid: p\t1\t1\n"), 1)
        for kind in ("drop", "replace", "move out"):
            read_log(log(kind, "void: p\t1\t2\n"), 1)
            for ranges in ("", "void: p\t1\t1\nvoid: p\t2\t2\n", "void: q\t1\t2\n", "void: p\t2\t2\n"):
                with self.subTest(kind=kind, ranges=ranges), self.assertRaises(ValueError):
                    read_log(log(kind, ranges), 1)
        with self.assertRaises(ValueError):
            read_log(log("drop", "void: patch-a-p\t1\t2\n", "patch-a-p_1_1_0_2", EPOCH + "-u0"), 1)

    def test_detach(self):
        clone = EPOCH + "-c1"
        part = (
            PART.replace(UID, clone)
            .replace("own blobs: 1", "own blobs: 0")
            .replace("own bytes: 4", "own bytes: 0")
        )
        entry = (
            f"type: detach\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"void: p\t1\t2\nremove: p_1_1_1\t{UID}\t1\t4\ndetach: {clone}\n{part}dep: {UID}\t{INC}\t1\t4\n\n"
        )
        read_log(encode(entry), 1)
        with self.assertRaisesRegex(ValueError, "patch"):
            read_log(encode(entry.replace("p_1_1_1", "patch-a-p_1_1_1")), 1)
        for before, after in (
            ("void: p\t1\t2\n", ""),
            (entry.split("created: 1\n", 1)[1], ""),
            (entry.split("void: p\t1\t2\n")[1], ""),
            ("remove: p_1", "remove: p_0"),
            (f"{UID}\t1\t4", f"{UID}\t2\t4"),
            (f"{UID}\t1\t4", f"{UID}\t1\t3"),
            (f"\t{INC}\t", f"\t{EPOCH}\t"),
        ):
            with self.subTest(after=after), self.assertRaises(ValueError):
                read_log(encode(entry.replace(before, after)), 1)
        other = entry.split("void: ")[1].split("\n", 1)[1]
        other = other.replace("p_1_1_1", "p_2_2_1").replace(clone, EPOCH + "-c2").replace("-i0", "-i2")
        read_log(encode(entry + other), 1)
        prior = "d" * 32
        with self.assertRaisesRegex(ValueError, "wrong epoch"):
            read_log(encode(entry + other.replace(EPOCH + "-c2", prior + "-c2")), 1)
        read_log(encode(entry.replace(EPOCH + "-i0", prior + "-i0").replace(f"/{EPOCH}/", f"/{prior}/")), 1)
        with self.assertRaisesRegex(ValueError, "duplicate detach source"):
            read_log(encode(entry + other.replace("p_2_2_1", "p_1_1_1")), 1)
        first = "detach: " + entry.split("detach: ")[1]
        second = "detach: " + other.split("detach: ")[1]
        with self.assertRaisesRegex(ValueError, "detach name"):
            read_log(encode(entry.split("detach: ")[0] + second + other.split("detach: ")[0] + first), 1)
        second = entry.split("detach: ")[1].replace(clone, EPOCH + "-c2")
        replace = entry.split("remove:")[0].replace("type: detach", "type: replace")
        add = "add: p_1_1_1\n" + second.split("\n", 1)[1]
        with self.assertRaises(ValueError):
            read_log(encode(replace + add + add.replace("-c2", "-c3")), 1)


class InventoryTest(unittest.TestCase):
    def test_object_read(self):
        bucket = Bucket.__new__(Bucket)
        bucket.client = Mock()
        bucket.bucket = "b"
        self.assertEqual(bucket.read("key", 0), b"")
        bucket.client.get_object.assert_not_called()
        bucket.client.get_object.return_value = {"Body": BytesIO(b"data")}
        self.assertEqual(bucket.read("key"), b"data")
        bucket.client.get_object.assert_called_once_with(Bucket="b", Key="key")
        bucket.client.get_object.return_value = {"Body": BytesIO(b"da")}
        self.assertEqual(bucket.read("key", 2), b"da")
        bucket.client.get_object.assert_called_with(Bucket="b", Key="key", Range="bytes=0-1")

        # The errors of the client do not say which object it was. The first one comes if the connection breaks.
        body = MagicMock()
        body.__enter__.return_value.read.side_effect = ProtocolError("Connection broken")
        bucket.client.get_object.return_value = {"Body": body}
        with self.assertRaisesRegex(RuntimeError, r"^cannot read a/0 \(ProtocolError\): Connection broken$"):
            bucket.read("a/0")
        missing = ClientError({"Error": {"Code": "NoSuchKey", "Message": "gone"}}, "GetObject")
        bucket.client.get_object.side_effect = missing
        with self.assertRaisesRegex(RuntimeError, r"^cannot read a/1 \(ClientError\): .*\(NoSuchKey\).* gone$"):
            bucket.read("a/1")

    def test_keeper_snapshot(self):
        client = Mock()
        snapshot = KeeperSnapshot(client, ROOT)
        snapshot.remember("/t", SimpleNamespace(czxid=1, mzxid=2, pzxid=3, cversion=1))
        client.exists.return_value = None
        with self.assertRaisesRegex(ValueError, "node disappeared"):
            snapshot.verify()
        client.exists.return_value = SimpleNamespace(czxid=1, mzxid=2, pzxid=4, cversion=1)
        with self.assertRaisesRegex(ValueError, "changed node"):
            snapshot.verify()
        client.exists.return_value = SimpleNamespace(czxid=1, mzxid=2, pzxid=3, cversion=2)
        with self.assertRaisesRegex(ValueError, "changed node"):
            snapshot.verify()

        # A cleaner changes the children of a node, but never the node itself.
        cleaned = KeeperSnapshot(client, ROOT)
        client.get_children.return_value = (
            [],
            SimpleNamespace(czxid=1, mzxid=1, pzxid=1, cversion=0, ephemeralOwner=0),
        )
        cleaned.cleaned_children("/t", set.issuperset)
        client.exists.return_value = SimpleNamespace(czxid=2, mzxid=2, pzxid=2, cversion=0)
        with self.assertRaisesRegex(ValueError, "changed node"):
            cleaned.verify()

        client.exists.return_value = None
        missing = KeeperSnapshot(client, ROOT)
        self.assertTrue(missing.missing("/t"))
        client.exists.return_value = SimpleNamespace(czxid=4, mzxid=4, pzxid=4, cversion=1)
        with self.assertRaisesRegex(ValueError, "node appeared"):
            missing.verify()

    def test_listing(self):
        bucket = Bucket.__new__(Bucket)
        bucket.client = Mock()
        bucket.bucket = "b"
        item = {"Key": "a", "Size": 7, "LastModified": 1, "ETag": "etag"}
        upload = {"Key": "b", "UploadId": "id", "Initiated": 1}
        page = {"IsTruncated": False, "Contents": [item], "KeyCount": 1}
        pending = {"IsTruncated": False, "Uploads": [upload]}

        def read(keys, uploads):
            bucket.client.get_paginator.return_value.paginate.side_effect = [keys, uploads]
            return bucket.inventory()

        self.assertEqual(read([page], [pending]), ({"a": (7, 1, "etag")}, {("b", "id"): 1}))
        for keys, uploads in (
            ([page | {"KeyCount": 2}], [pending]),
            ([page | {"IsTruncated": True}], [pending]),
            ([page | {"IsTruncated": True}, page], [pending]),
            ([page], [pending | {"IsTruncated": True}, pending]),
        ):
            with self.subTest(keys=keys, uploads=uploads), self.assertRaises(ValueError):
                read(keys, uploads)

    def test_cli(self):
        for args in (["--gc-seconds", "-1"], ["--root", "relative"]):
            with patch("sys.argv", ["reconcile.py", *args]), patch.dict("os.environ", {}, clear=True):
                with self.assertRaises(ValueError):
                    main()
        env = dict.fromkeys(
            ("SMT_BACKEND_ENDPOINT", "SMT_S3_ENDPOINT", "SMT_KEEPER_ENDPOINTS", "SMT_KEEPER_ROOT", "SMT_BUCKET"),
            "test",
        )
        with (
            patch("sys.argv", ["reconcile.py"]),
            patch.dict("os.environ", env, clear=True),
            patch("reconcile.KazooClient"),
            patch("reconcile.Bucket"),
            patch("reconcile.Audit.run", return_value=0),
        ):
            self.assertEqual(main(), 0)

    def test_findings_of_incomplete_audit(self):
        """A server can repair the state before the audit is repeated, so its findings must not get lost."""

        def run(audit, findings):
            audit.errors.extend(findings)
            raise ValueError("changed node /t/epochs/1/position")

        env = dict.fromkeys(
            ("SMT_BACKEND_ENDPOINT", "SMT_S3_ENDPOINT", "SMT_KEEPER_ENDPOINTS", "SMT_KEEPER_ROOT", "SMT_BUCKET"),
            "test",
        )
        for findings, expected in (
            ([], ""),
            (["b", "a"], "found by the incomplete audit: a\nfound by the incomplete audit: b\n"),
        ):
            with (
                self.subTest(findings=findings),
                patch("sys.argv", ["reconcile.py"]),
                patch.dict("os.environ", env, clear=True),
                patch("reconcile.KazooClient"),
                patch("reconcile.Bucket"),
                patch("reconcile.Audit.run", autospec=True, side_effect=lambda audit: run(audit, findings)),
                redirect_stderr(StringIO()) as output,
            ):
                with self.assertRaisesRegex(ValueError, "changed node"):
                    main()
                self.assertEqual(output.getvalue(), expected)

    def test_session(self):
        """A client that only reads loses its session, so something else has to reach the leader during the audit."""
        renewed = threading.Event()
        env = dict.fromkeys(
            ("SMT_BACKEND_ENDPOINT", "SMT_S3_ENDPOINT", "SMT_KEEPER_ENDPOINTS", "SMT_KEEPER_ROOT", "SMT_BUCKET"),
            "test",
        )
        with (
            patch("sys.argv", ["reconcile.py"]),
            patch.dict("os.environ", env, clear=True),
            patch("reconcile.KazooClient") as factory,
            patch("reconcile.Bucket"),
            patch("reconcile.Audit.run", side_effect=lambda: 0 if renewed.wait(5) else 1),
        ):
            # An interruption of the connection must not end it.
            factory.return_value.connected = False
            factory.return_value.sync_async.side_effect = lambda path: renewed.set()
            self.assertEqual(main(), 0)


class AuditTest(unittest.TestCase):
    recovery_off = "generation: 0\nstate: off\nposition: 0\n"

    def setUp(self):
        self.metadata_version = 2
        self.nodes = {
            "/root/id": f"root id: {EPOCH}\n",
            f"/root/tables/{INC}": IDENTITY + "T: /t\nobject storage: s3\nendpoint: test\nbucket: b\nprefix: \n",
            f"/t/table-{INC}": IDENTITY + "root: /root\n",
            "/t/parts/p_1_1_1": PART,
            "/t/block_numbers/p": "base: 0\n",
            "/t/jobs/p": b"",
            "/t/cleaning": "",
            "/t/metadata": SCHEMA,
            "/t/mutations": "next: 0\n",
            "/t/closed_epochs": "",
            "/t/format": "layout version: 1\n",
            "/t/recovery": self.recovery_off,
            "/t/members/r": f"epoch: {EPOCH}\nserver: {INC}\ntable uuid: {'d' * 32}\n",
            f"/t/epochs/{EPOCH}": (
                f"replica: r\nserver: {INC}\nhost: host\nsupported layout: 1\ncreated: 1\nsession timeout: 30000\n"
            ),
            f"/t/epochs/{EPOCH}/alive": b"",
            f"/t/epochs/{EPOCH}/position": "writes: 0\napplied: 0\nresolved: 1\t0\t0\t0\n",
            "/t/log/log-0000000001": (
                f"type: insert\nepoch: {EPOCH}\nid: {UID}\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 1\n"
                f"add: p_1_1_1\n{PART}\n"
            ),
        }
        self.objects = {TABLE: encode(IDENTITY + "root: /root\nT: /t\ncreated: 1\n"), BLOB: b"data"}

    def audit(
        self,
        *,
        changed=False,
        age=0,
        object_age=0,
        gc_seconds=0,
        allow_waiting=False,
        expect_retained_drops=False,
        upload=None,
        late_join=None,
        inverted=None,
        rewritten=None,
        rewritten_during_log=None,
        creation_ids=None,
        gone=(),
        meanwhile=None,
        rewritten_objects=(),
        repeat=None,
        pause=lambda: None,
        times=None,
        prefix="",
    ):
        now = NOW
        stat = SimpleNamespace(
            czxid=1,
            mzxid=1,
            pzxid=1,
            cversion=1,
            version=2,
            ctime=(now.timestamp() - age) * 1000,
            ephemeralOwner=0,
        )
        metadata = SimpleNamespace(**(vars(stat) | {"version": self.metadata_version}))
        ephemeral = SimpleNamespace(**(vars(stat) | {"ephemeralOwner": 1234}))
        later = SimpleNamespace(**(vars(stat) | {"czxid": 2, "mzxid": 2}))

        # These nodes go after their parent was listed. `meanwhile` changes the nodes before the final check.
        gone = set(gone)
        rewritten_nodes = {rewritten}

        def exists(path):
            if path in gone:
                return None
            if path == "/t" and path not in self.nodes and not any(k.startswith("/t/") for k in self.nodes):
                return None
            optional = path.endswith(("/format", "/replaced")) or any(
                s in path for s in ("/dropping-", "/table-", "/lightweight_updates")
            )
            if optional and path not in self.nodes:
                return None
            job = path.startswith("/t/jobs/") and path.count("/") == 4
            ephemeral_path = path.endswith(("/active", "/cleaner", "/lock")) or path.startswith("/root/creating/")
            ephemeral_path |= "/in_progress/update-" in path
            if (ephemeral_path or job) != (path == inverted):
                return ephemeral
            if path in rewritten_nodes:
                return SimpleNamespace(**(vars(stat) | {"mzxid": 2}))
            if creation_ids and path in creation_ids:
                zxid = creation_ids[path]
                return SimpleNamespace(**(vars(stat) | {"czxid": zxid, "mzxid": zxid}))
            if path.startswith("/root/dropped_tables/"):
                return SimpleNamespace(**(vars(stat) | {"czxid": 0, "mzxid": 0}))
            if path in (f"/t/epochs/{EPOCH}", f"/t/epochs/{EPOCH}/alive", f"/t/epochs/{EPOCH}/position"):
                return SimpleNamespace(**(vars(stat) | {"czxid": 0, "mzxid": 0}))
            if path == "/t/metadata":
                return metadata
            return later if path == late_join else stat

        def get(path):
            if path in gone or path not in self.nodes:
                raise NoNodeError
            if path.startswith("/t/log/"):
                rewritten_nodes.add(rewritten_during_log)
            data = self.nodes[path]
            return data if isinstance(data, bytes) else encode(data), exists(path)

        def get_children(path, include_data=False):
            names = [key.rsplit("/", 1)[1] for key in self.nodes if key.rsplit("/", 1)[0] == path]
            return (names, exists(path)) if include_data else names

        def inventory():
            if meanwhile and bucket.inventory.call_count == 2:
                before = set(self.nodes)
                meanwhile()
                gone.update(before - self.nodes.keys())
            later = modified + timedelta(seconds=30 * (bucket.inventory.call_count - 1))
            seconds = times or {}
            return {
                k: (len(v), later if k in rewritten_objects else modified + timedelta(seconds=seconds.get(k, 0)), "etag")
                for k, v in self.objects.items()
            }, uploads

        client = Mock()
        client.get.side_effect = get
        client.get_children.side_effect = get_children
        client.exists.side_effect = exists
        bucket = Mock(bucket="b")
        bucket.read.side_effect = lambda key, size=None: self.objects[key][:size]
        modified = now - timedelta(seconds=object_age)
        uploads = {(upload, "pending"): modified} if upload else {}
        bucket.inventory.side_effect = [inventory(), ({}, {})] if changed else inventory

        def make():
            audit = Audit(
                KeeperSnapshot(client, ROOT),
                bucket,
                {"test"},
                prefix,
                gc_seconds,
                allow_waiting,
                expect_retained_drops,
            )
            self.found = audit.errors
            return audit

        # `pause` changes the state between two readings.
        self.output = StringIO()
        self.notes = StringIO()
        with (
            redirect_stdout(self.output),
            redirect_stderr(self.notes),
            patch("reconcile.time.time", return_value=now.timestamp()),
            patch("reconcile.time.sleep", side_effect=lambda _: pause()) as self.sleep,
        ):
            if repeat is None:
                audit = make()
                status = audit.run()
            else:
                audit, status = reconcile.repeat_audit(make, repeat)
        return status, "\n".join(audit.errors)

    def add_second_table(self):
        def convert(text):
            for old, new in ((INC, "e" * 32), (EPOCH, "f" * 32), ("/t/", "/u/"), ("T: /t\n", "T: /u\n")):
                text = text.replace(old, new)
            return text.replace(f"root id: {'f' * 32}", f"root id: {EPOCH}")

        for path, data in list(self.nodes.items()):
            if path.startswith(("/t/", "/root/tables/")):
                self.nodes[convert(path)] = data if isinstance(data, bytes) else convert(data)
        for key, data in list(self.objects.items()):
            self.objects[convert(key)] = convert(data.decode()).encode()

    def test_audit_starts_again(self):
        """A cleaner trims the log while the audit reads. The next reading is complete."""
        first = "/t/log/log-0000000001"
        second = (UID.replace("-i0", "-i1"), BLOB.replace("/i0/", "/i1/"), PART.replace("p_1_1_1", "p_2_2_1"))
        part = second[2].replace("-i0", "-i1").replace("/i0/", "/i1/")
        self.nodes["/t/parts/p_2_2_1"] = part
        self.nodes["/t/log/log-0000000002"] = (
            self.nodes[first]
            .replace(PART, part)
            .replace("p_1_1_1", "p_2_2_1")
            .replace(f"id: {UID}", f"id: {second[0]}")
        )
        self.objects[second[1]] = b"data"
        position = f"/t/epochs/{EPOCH}/position"
        self.nodes[position] = self.nodes[position].replace("applied: 0", "applied: 2")
        self.assertEqual(self.audit(repeat=60), (0, ""))
        self.sleep.assert_not_called()

        def trim():
            self.nodes.pop(first)

        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, f"node disappeared {first}"):
            self.audit(meanwhile=trim)
        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, f"node disappeared {first}"):
            self.audit(meanwhile=trim, repeat=0)
        over = self.notes.getvalue()
        self.assertRegex(over, "^audit does not start again: the 0 seconds for it are over, .+\n$")
        with patch.dict(self.nodes):
            self.assertEqual(self.audit(meanwhile=trim, repeat=60), (0, ""))
        self.assertEqual(self.notes.getvalue(), f"audit starts again: node disappeared {first}\n")
        # Only the last reading is printed.
        self.assertEqual(self.output.getvalue(), "tables=1 parts=2 refs=0 objects=3 uploads=0 errors=0\n")

    def test_sign_of_life_during_the_audit(self):
        """A server writes this object again and again. Any other change of it, and the same change of another object, still counts."""
        alive = f"recovery_cross/{EPOCH}/alive"
        unknown = f"recovery_cross/{'9' * 32}/alive"
        with patch.dict(self.objects, {alive: b""}):
            self.assertEqual(self.audit(rewritten_objects=[alive]), (0, ""))
            self.assertEqual(self.audit(rewritten_objects=[alive], repeat=60), (0, ""))
            self.sleep.assert_not_called()
            for path in (BLOB, unknown):
                with (
                    self.subTest(path=path),
                    patch.dict(self.objects, {path: self.objects.get(path, b"")}),
                    self.assertRaisesRegex(ValueError, "object inventory changed"),
                ):
                    self.audit(rewritten_objects=[alive, path])
            for change in (
                lambda: self.objects.pop(alive),
                lambda: self.objects.update({alive: b"x"}),
                lambda: self.objects.update({unknown: b""}),
            ):
                with (
                    self.subTest(change=change),
                    patch.dict(self.objects),
                    self.assertRaisesRegex(ValueError, "object inventory changed"),
                ):
                    self.audit(rewritten_objects=[alive], meanwhile=change)
        with self.assertRaisesRegex(ValueError, "object inventory changed"):
            self.audit(meanwhile=lambda: self.objects.update({alive: b""}))

    def test_marks(self):
        """Keeper announces the marks, and they come and go during an audit. The newest one shows whether Keeper is an older copy."""

        def node(count, ident="a", previous="b"):
            return f"number: {count}\nid: {ident * 32}\n" + (f"previous id: {previous * 32}\n" if count > 1 else "")

        def path(count, root_id=EPOCH):
            return f"recovery_cross/{root_id}/mark-{count:020}"

        def add():
            self.objects.pop(path(6))
            self.objects[path(8)] = encode(f"id: {'c' * 32}\n")
            self.nodes[f"{ROOT}/marks/{'5' * 32}"] = node(8, "c", "a")

        self.assertEqual(self.audit(), (0, ""))
        summary = self.output.getvalue()
        marks = {path(6): encode(f"id: {'b' * 32}\n"), path(7): encode(f"id: {'a' * 32}\n")}
        place, other = (f"{ROOT}/marks/{digit * 32}" for digit in "57")
        older = f"Keeper does not know the mark {path(7)}, so it has started with an older copy of its data"
        for nodes, expected in (
            ({place: node(7)}, ""),
            ({place: node(8, "c", "a")}, ""),
            ({place: node(9, "d", "c")}, ""),
            ({place: node(7), other: node(2, "d", "d")}, ""),
            ({}, older),
            ({place: node(6, "b", "d")}, older),
            ({place: node(7, "c", "b")}, older),
            ({place: node(8, "d", "c")}, older),
        ):
            with self.subTest(nodes=nodes), patch.dict(self.nodes, nodes), patch.dict(self.objects, marks):
                self.assertEqual(self.audit(), (int(bool(expected)), expected))
                errors = f"errors={int(bool(expected))}"
                self.assertEqual(self.output.getvalue(), summary.replace("errors=0", errors) + (expected and expected + "\n"))
        with patch.dict(self.nodes, {place: node(7)}), patch.dict(self.objects, marks):
            self.assertEqual(self.audit(meanwhile=add), (0, ""))
        for key in (path(7, "9" * 32), path(0), "recovery_cross/" + EPOCH + "/mark-7"):
            with self.subTest(key=key), patch.dict(self.objects, {key: marks[path(7)]}):
                self.assertEqual(self.audit()[0], 1)

    def test_signs_in_other_places(self):
        """The servers write marks and signs of life in each place that they have used, also when no table is left there."""
        registry = f"{ROOT}/tables/{INC}"
        self.nodes[registry] = self.nodes[registry].replace("prefix: \n", "prefix: data\n")
        objects = {f"data/{key}": data for key, data in self.objects.items()}
        self.objects.clear()
        self.objects.update(objects)
        self.assertEqual(self.audit(prefix="data/"), (0, ""))
        summary = self.output.getvalue()

        def signs(place, count, root_id=EPOCH):
            directory = f"{place}recovery_cross/{root_id}/"
            return {f"{directory}alive": b"", f"{directory}mark-{count:020}": encode(f"id: {'a' * 32}\n")}

        with patch.dict(self.objects, signs("other/", 3) | signs("", 4)):
            later = signs("other/", 5)
            self.assertEqual(self.audit(prefix="data/", meanwhile=lambda: self.objects.update(later)), (0, ""))
            self.assertEqual(self.output.getvalue(), summary)
        for unknown in (signs("other/", 3, "9" * 32), {"other/recovery/x": b""}, {f"other/recovery_cross/{EPOCH}/x": b""}):
            with self.subTest(unknown=unknown), patch.dict(self.objects, unknown):
                self.assertEqual(self.audit(prefix="data/")[0], 1)

    def test_findings_before_the_audit_starts_again(self):
        """A finding about a table that has changed can be false. About another one it is true and must not get lost."""
        self.add_second_table()
        self.assertEqual(self.audit(), (0, ""))
        self.assertTrue(self.output.getvalue().startswith("tables=2 parts=2 "))
        orphan = BLOB.replace("/i0/", "/i5/")
        for change, reason, counts in (
            (lambda: self.nodes.update({"/t/other": ""}), "changed children of /t", False),
            (lambda: self.nodes.update({"/u/other": ""}), "changed children of /u", True),
            (lambda: self.objects.update({"unknown": b"x"}), "object inventory changed", True),
        ):
            for repaired in (True, False):

                def pause(repaired=repaired):
                    self.objects.pop("unknown", None)
                    if repaired:
                        del self.objects[orphan]

                with (
                    self.subTest(reason=reason, repaired=repaired),
                    patch.dict(self.nodes),
                    patch.dict(self.objects, {orphan: b"data"}),
                ):
                    status, found = self.audit(meanwhile=change, pause=pause, repeat=60)
                    self.sleep.assert_called_once()
                    self.assertIn(f"audit starts again: {reason}", self.notes.getvalue())
                    self.assertEqual(f"not counted: orphan {orphan}" in self.notes.getvalue(), not counts)
                    self.assertEqual(status, int(counts or not repaired))
                    self.assertEqual(found.count(f"orphan {orphan}"), status)
        # The age of the same orphan is different in each reading.
        self.assertEqual(reconcile.without_age(f"orphan {orphan} age=12.5s"), f"orphan {orphan}")

    def test_doubtful_findings(self):
        """The references belong to two tables, and the lists of the tables and of the references to all of them."""
        self.add_second_table()
        owner = f"/root/refs/{UID}"
        other = f"/root/refs/{UID.replace('-i0', '-i7')}"
        orphan = BLOB.replace("/i0/", "/i5/")
        self.nodes[owner] = self.nodes[other] = ""
        self.nodes[f"{owner}/{UID.replace('-i0', '-c1')}"] = (
            f"T: /t\nincarnation: {INC}\nown blobs: 1\nown bytes: 4\n"
        )
        self.objects[orphan] = b"data"

        def repair():
            self.objects.pop(orphan)
            for path in [path for path in self.nodes if path.startswith("/root/refs/")]:
                del self.nodes[path]

        for change, false in (
            (lambda: self.nodes.update({"/u/other": ""}), ["reference mismatch"]),
            (lambda: self.nodes.pop(other), ["reference mismatch", "orphan"]),
        ):
            with self.subTest(false=false), patch.dict(self.nodes), patch.dict(self.objects):
                _, found = self.audit(meanwhile=change, pause=repair, repeat=60)
                self.sleep.assert_called_once()
                for finding in ("reference mismatch", "orphan"):
                    self.assertEqual(f"not counted: {finding}" in self.notes.getvalue(), finding in false)
                    self.assertEqual(finding in found, finding not in false)

    def test_dropped_table_goes(self):
        """The rest of a dropped table can go between two reads of it. This is a change of this table, not damage."""
        self.add_second_table()
        for inc, table in ((INC, "/t"), ("e" * 32, "/u")):
            self.nodes[f"/root/dropped_tables/{inc}"] = self.nodes.pop(f"/root/tables/{inc}")
            self.put_end(inc)
            for path in [path for path in self.nodes if path.startswith(table + "/")]:
                del self.nodes[path]
        for key in [key for key in self.objects if not key.startswith("recovery/")]:
            del self.objects[key]
        self.assertEqual(self.audit(), (0, ""))

        read_markers = Audit.read_markers
        children = KeeperSnapshot.children
        second = TABLE.replace(INC, "e" * 32)

        def lose_object(audit):
            self.objects.pop(second, None)
            read_markers(audit)

        def lose_path(snapshot, path, **options):
            if path == "/t":
                self.nodes.pop(path, None)
            return children(snapshot, path, **options)

        with patch.dict(self.objects), patch.object(Audit, "read_markers", lose_object):
            self.assertEqual(self.audit(repeat=60), (0, ""))
            self.sleep.assert_called_once()
        ids = {"/t": 4, f"/root/dropped_tables/{INC}": 3}
        with patch.dict(self.nodes, {"/t": b""}), patch.object(KeeperSnapshot, "children", lose_path):
            self.assertEqual(self.audit(repeat=60, creation_ids=ids), (0, ""))
            self.sleep.assert_called_once()

    def test_change_that_is_gone(self):
        """A node can come and go between two comparisons. That is a change, not damage."""
        client = Mock()
        audit = Audit(KeeperSnapshot(client, ROOT), Mock(), {"test"}, "", 0)
        client.exists.return_value = None
        self.assertTrue(audit.k.missing("/t"))
        client.exists.return_value = SimpleNamespace(czxid=4, mzxid=4, pzxid=4, cversion=1)
        self.assertEqual(audit.find_changes(), {None: "node appeared /t"})
        client.exists.return_value = None
        self.assertEqual(audit.find_changes(), {None: "node appeared /t"})

    def test_audit_cannot_be_completed(self):
        """Damage does not go away by reading it again. All that was found is printed."""
        self.add_second_table()
        first = f"/t/epochs/{EPOCH}/position"
        second = f"/u/epochs/{'f' * 32}/position"
        healthy = self.nodes[first]
        damaged = self.nodes[second].replace("applied: 0", "applied: 9")
        self.nodes[first] += "in use: 0\n"
        found = "found by the incomplete audit: missing in-use log entries {0} in /t\n"
        with patch.dict(self.nodes, {second: damaged}), self.assertRaisesRegex(ValueError, "position above head"):
            self.audit(repeat=60)
        self.sleep.assert_not_called()
        self.assertEqual(self.notes.getvalue(), found)

        # The same if only another table has changed. A server could repair this one before the next reading.
        with patch.dict(self.nodes, {second: damaged}), self.assertRaisesRegex(ValueError, "position above head"):
            self.audit(meanwhile=lambda: self.nodes.update({"/t/other": ""}), repeat=60)
        self.sleep.assert_not_called()
        self.assertEqual(self.notes.getvalue(), found)

        # If this one has changed, the damage can be an illusion, but it is printed.
        with patch.dict(self.nodes, {first: healthy, second: damaged}):
            self.assertEqual(
                self.audit(
                    meanwhile=lambda: self.nodes.update({"/u/other": ""}),
                    pause=lambda: self.nodes.update({second: healthy.replace("/t/", "/u/")}),
                    repeat=60,
                ),
                (0, ""),
            )
        self.sleep.assert_called_once()
        self.assertRegex(
            self.notes.getvalue(),
            "^not counted: .*position above head.*\naudit starts again: changed children of /u\n$",
        )

        # Here the finding is gone in the second reading, which ends because of other damage.
        def pause():
            self.nodes.update({first: healthy, second: damaged})

        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, "position above head"):
            self.audit(meanwhile=lambda: self.nodes.update({"/u/other": ""}), pause=pause, repeat=60)
        self.sleep.assert_called_once()
        self.assertEqual(self.notes.getvalue(), "audit starts again: changed children of /u\n" + found)

    def test_object_of_running_job(self):
        """A merge has written its part and has not committed it yet. It is an orphan only if the job is gone."""
        job = f"/t/jobs/p/{EPOCH}-f1"
        blob = BLOB.replace("/i0/", "/m7/")
        self.nodes[job] = f"type: merge\nuid: {EPOCH}-m7\ntarget: p_1_1_2\ncreated: 1\ninput: p_1_1_1\n"
        self.assertEqual(self.audit(), (0, ""))
        self.objects[blob] = b"data"
        with self.assertRaisesRegex(ValueError, f"running job {job}"):
            self.audit(repeat=0)
        for discarded in (True, False):

            def pause(discarded=discarded):
                del self.nodes[job]
                if discarded:
                    del self.objects[blob]

            with self.subTest(discarded=discarded), patch.dict(self.nodes), patch.dict(self.objects):
                status, found = self.audit(repeat=60, pause=pause)
                self.assertEqual(self.notes.getvalue(), f"audit starts again: running job {job}\n")
                self.assertEqual((status, found.count(f"orphan {blob}")), (0, 0) if discarded else (1, 1))
        # The same for an upload that is not finished.
        del self.objects[blob]
        with self.assertRaisesRegex(ValueError, f"running job {job}"):
            self.audit(repeat=0, upload=blob)
        del self.nodes[job]
        self.assertIn(f"orphan multipart {blob}", self.audit(repeat=60, upload=blob)[1])

    def test_match(self):
        self.assertEqual(self.audit(), (0, ""))
        with self.assertRaisesRegex(ValueError, "inventory changed"):
            self.audit(changed=True)

    def test_finished_attempts(self):
        """The marks of an entry say which attempts are over. An attempt that is committed by it or later is not."""
        first, second = "/t/log/log-0000000001", "/t/log/log-0000000002"
        insert = self.nodes.pop(first)
        empty = f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 1\t0\t0\t0\n"
        with patch.dict(self.nodes, {first: insert, second: empty}):
            self.assertEqual(self.audit(), (0, ""))
        finding = f"addition of {UID} in {{}}, although all below 1 were finished"
        with patch.dict(self.nodes, {first: empty, second: insert}):
            self.assertEqual(self.audit(), (1, finding.format(second)))
        with patch.dict(self.nodes, {first: insert.replace("resolved: 0", "resolved: 1"), second: empty}):
            self.assertEqual(self.audit(), (1, finding.format(first)))
        # The number is the one of an insert.
        with patch.dict(self.nodes, {first: empty.replace("1\t0\t0\t0", "0\t1\t1\t1"), second: insert}):
            self.assertEqual(self.audit(), (0, ""))
        # Each epoch counts for itself.
        other = "d" * 32
        closed = {f"/t/closed_epochs/{other}": "created: 1\n"}
        with patch.dict(self.nodes, {first: empty.replace(EPOCH, other), second: insert} | closed):
            self.assertEqual(self.audit(), (0, ""))

    def test_altered(self):
        """The last `ALTER` with a mutation cannot be newer than the schema, whose version is 2 here."""
        for text, expected in (
            ("next: 0\naltered: 1\n", ""),
            ("next: 0\naltered: 2\n", ""),
            ("next: 0\naltered: 3\n", "altered 3 of /t above metadata version 2"),
        ):
            with self.subTest(text=text), patch.dict(self.nodes, {"/t/mutations": text}):
                self.assertEqual(self.audit(), (int(bool(expected)), expected))
        for text, message in (
            ("next: 0\naltered: 0\n", "altered 0"),
            ("next: 0\naltered: 1\naltered: 1\n", "duplicate altered"),
            ("next: 0\naltered: -1\n", "invalid"),
            ("altered: 1\n", "missing fields"),
            ("next: x\n", "invalid"),
            ("next: 0\nother: 1\n", "unknown key"),
        ):
            with self.subTest(text=text), patch.dict(self.nodes, {"/t/mutations": text}):
                with self.assertRaisesRegex(ValueError, message):
                    self.audit()

    def test_metadata_version_of_part(self):
        """A part with a version above the one of the table, which is 2 here, would be read as if it had the next `ALTER`s already."""
        for version, expected in (("2", ""), ("3", "metadata version 3 of /t/parts/p_1_1_1 above the one of the table, 2")):
            part = PART.replace("metadata version: 0", f"metadata version: {version}")
            nodes = {path: text.replace(PART, part) for path, text in self.nodes.items() if isinstance(text, str) and PART in text}
            self.assertEqual(len(nodes), 2)
            with self.subTest(version=version), patch.dict(self.nodes, nodes):
                self.assertEqual(self.audit(), (int(bool(expected)), expected))

    def test_set_fields(self):
        for path, line in (
            ("/t/format", "feature: future"),
            (f"/t/epochs/{EPOCH}", "supported feature: future"),
            (f"/t/epochs/{EPOCH}/position", "in use: 1"),
            ("/t/cleaning", f"uid: {EPOCH}-m1"),
        ):
            with self.subTest(path=path), patch.dict(self.nodes, {path: self.nodes[path] + (line + "\n") * 2}):
                with self.assertRaisesRegex(ValueError, "duplicate"):
                    self.audit()
        self.nodes["/t/block_numbers/p"] += "void: 4\t5\nvoid: 4\t5\nvoid: 5\t7\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        self.nodes["/t/closed_epochs"] = f"epoch: {CREATOR}\n"
        with self.assertRaisesRegex(ValueError, "duplicate closure"):
            self.audit()

    def test_features(self):
        layout = self.nodes["/t/format"]
        updates = {"/t/format": layout + "feature: lightweight updates\n"}
        partition = {"/t/block_numbers/patch-a-p": "base: 0\n", "/t/jobs/patch-a-p": b""}
        for nodes in (updates, updates | partition):
            with self.subTest(nodes=nodes), patch.dict(self.nodes, nodes):
                self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.nodes, partition):
            self.assertEqual(self.audit(), (1, "patch partitions without the feature in /t"))
        with patch.dict(self.nodes, {"/t/format": layout + "feature: future\n"}):
            with self.assertRaisesRegex(ValueError, "unsupported table format"):
                self.audit()

    def test_position_changes_while_log_is_read(self):
        """A server does not need an entry any more and writes this, and then a cleaner removes the entry. All is well."""
        position = f"/t/epochs/{EPOCH}/position"
        self.nodes[position] += "in use: 0\n"
        missing = "missing in-use log entries {0} in /t"
        self.assertEqual(self.audit(), (1, missing))
        self.assertEqual(self.found, [missing])
        with self.assertRaisesRegex(ValueError, f"changed node {position}"):
            self.audit(rewritten_during_log=position)
        self.assertEqual(self.found, [])

    def test_tokens(self):
        log = "/t/log/log-0000000001"
        token = "/t/deduplication_hashes/p-1"
        self.nodes[log] += "token: p-1\ntoken: p-2\n"
        value = f"name: p_1_1_1\nuid: {UID}\nblock: 1\n"
        self.nodes[token] = value
        self.nodes["/t/deduplication_hashes/p-2"] = value
        self.assertEqual(self.audit(), (0, ""))
        with self.assertRaisesRegex(ValueError, "separate token creation"):
            self.audit(late_join=log)
        for invalid in (
            value.replace("-i0", "-m0"),
            # Only in a table that was recovered.
            value.replace("-i0", "-c0"),
            value.replace("-i0", f"-i{1 << 64}"),
            value.replace(EPOCH, "d" * 32),
            value.replace("block: 1", "block: 2"),
            value.replace("block: 1", "block: 01"),
            value.replace("p_1_1_1", "p_1_1_0"),
            value.replace("p_1_1_1", "p_1_2_1"),
            value.replace("p_1_1_1", "p_1_1_2"),
            value.replace("p_1_1_1", "p_1_1_1_2"),
            value.replace("p_1_1_1", "patch-a-p_1_1_1"),
            value.replace("p_1_1_1", "q_1_1_1"),
        ):
            with (
                self.subTest(invalid=invalid),
                patch.dict(self.nodes, {token: invalid}),
                self.assertRaises(ValueError),
            ):
                self.audit()
        for kwargs in (
            {"inverted": token},
            {"late_join": token},
            {"rewritten": token},
            {"late_join": "/t/parts/p_1_1_1"},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.audit(**kwargs)
        self.nodes[log] = self.nodes[log].replace("token: p-1\n", "")
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit()

    def test_token_of_a_lost_part(self):
        token = "/t/deduplication_hashes/p-1"
        newer = "/t/log/log-0000000003"
        self.nodes[token] = f"name: p_0_0_0\nuid: {EPOCH}-i2\nblock: 0\n"
        self.nodes[newer] = self.nodes.pop("/t/log/log-0000000001")
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 3\t0\t0\t0\n"
        lost = 1, "no part or void for token blocks [0] in /t/p"
        self.assertEqual(self.audit(late_join=newer), lost)
        for schema, expected in (
            (SCHEMA + b"ttl: d + toIntervalDay(1)\n", (0, "")),
            (SCHEMA + b"is_deleted column: b\n", (0, "")),
            (SCHEMA + b"constraints: ttl\ncolumns to sum: a\n", lost),
            *((SCHEMA.replace(b"mode: 0", f"mode: {mode}".encode()), (0, "")) for mode in (1, 2, 7)),
            *((SCHEMA.replace(b"mode: 0", f"mode: {mode}".encode()), lost) for mode in (3, 5, 6, 8)),
        ):
            with self.subTest(schema=schema), patch.dict(self.nodes, {"/t/metadata": schema}):
                self.assertEqual(self.audit(late_join=newer), expected)
        # An unknown schema must not switch the check off without a word.
        for schema in (
            SCHEMA + b"unknown: 1\n",
            SCHEMA.replace(b"mode: 0", b"mode: 4"),
            SCHEMA.replace(b"mode: 0\n", b""),
            SCHEMA.replace(b"version: 1", b"version: 2"),
        ):
            with (
                self.subTest(schema=schema),
                patch.dict(self.nodes, {"/t/metadata": schema}),
                self.assertRaisesRegex(ValueError, "unknown schema"),
            ):
                self.audit(late_join=newer)
        # A former TTL or a lightweight delete can explain it too.
        for path in ("/t/metadata", "/t/mutations"):
            with self.subTest(path=path):
                self.assertEqual(self.audit(late_join=newer, rewritten=path), (0, ""))
        updated = {
            "/t/format": self.nodes["/t/format"] + "feature: lightweight updates\n",
            "/t/block_numbers/patch-a-p": "base: 0\n",
            "/t/jobs/patch-a-p": b"",
        }
        with patch.dict(self.nodes, updated):
            self.assertEqual(self.audit(late_join=newer), (0, ""))
        self.nodes["/t/block_numbers/p"] += "void: 0\t0\n"
        self.assertEqual(self.audit(late_join=newer), (0, ""))

    def test_token_inside_a_merged_part(self):
        token = "/t/deduplication_hashes/t"
        head = "/t/log/log-0000000005"
        self.nodes.pop("/t/log/log-0000000001")
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes[head] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f5\nresolved: 2\t0\t1\t0\nreplica: r\ncreated: 1\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 4\nresolved: 2\t0\t1\t0\n"
        uid = EPOCH + "-m0"
        key = BLOB.replace("i0", "m0")
        self.objects[key] = self.objects.pop(BLOB)
        path = "/t/parts/p_0_2_1"
        self.nodes[path] = PART.replace(UID, uid).replace(BLOB, key).replace("name: p_1_1_1", "name: p_0_2_1")
        ids = {token: 1, path: 2, head: 5}
        for block, expected in ((1, (0, "")), (3, (1, "no part or void for token blocks [3] in /t/p"))):
            self.nodes[token] = f"name: p_{block}_{block}_0\nuid: {UID}\nblock: {block}\n"
            self.assertEqual(self.audit(creation_ids=ids), expected)

    def test_lightweight_updates(self):
        node = "/t/lightweight_updates"
        running = f"{node}/in_progress"
        lock = f"{node}/lock"
        update = f"{running}/update-0000000003"
        parents = {node: "", running: ""}
        for nodes in (
            parents,
            {**parents, lock: ""},
            {**parents, update: "x\n"},
            {**parents, lock: "", update: "x\n"},
        ):
            with self.subTest(nodes=nodes), patch.dict(self.nodes, nodes):
                self.assertEqual(self.audit(), (0, ""))
                # The locks go while the audit looks at them.
                self.assertEqual(self.audit(gone=nodes.keys() - parents.keys()), (0, ""))
            with self.subTest(arrives=nodes), patch.dict(self.nodes):
                self.assertEqual(self.audit(meanwhile=lambda nodes=nodes: self.nodes.update(nodes)), (0, ""))
        for path in (node, running, lock, update):
            with self.subTest(lifetime=path), patch.dict(self.nodes, {**parents, lock: "", update: ""}):
                self.assertEqual(
                    self.audit(inverted=path), (1, f"invalid {node}: wrong Keeper lifetime for {path}")
                )
        for nodes, error in (
            ({node: ""}, f"missing {running}"),
            ({**parents, f"{node}/locks": ""}, "unexpected nodes ['locks']"),
            ({**parents, f"{running}/update-3": ""}, "invalid"),
            ({**parents, f"{running}/lock": ""}, "invalid"),
        ):
            with self.subTest(error=error), patch.dict(self.nodes, nodes):
                status, found = self.audit()
                self.assertEqual(status, 1)
                self.assertTrue(found.startswith(f"invalid {node}: {error}"), found)
                with patch.dict(self.objects):
                    del self.objects[TABLE]
                    self.assertIn("missing table marker", self.audit()[1])

    def test_last_cleaning(self):
        node = "/t/last_cleaning"
        longest = "\\n" + "e" * 999
        valid = (
            "",
            "finished: 1\n",
            f"error: {longest}\n",
            "finished: 1\nerror: Keeper\\tis away\n",
            "swept: 1\n",
            f"finished: 2\nerror: e\nswept: 1\nsweep error: {longest}\n",
        )
        for fields in valid:
            text = "replica: r\n" + fields
            with self.subTest(fields=fields[:40]), patch.dict(self.nodes, {node: text}):
                self.assertEqual(self.audit(), (0, ""))
            # The first round ends during the audit, or a later one writes the node again.
            with self.subTest(arrives=fields[:40]), patch.dict(self.nodes):
                self.assertEqual(self.audit(meanwhile=lambda text=text: self.nodes.update({node: text})), (0, ""))
        # It is a finding of its own, and nothing else that was found gets lost.
        for invalid, error in (
            ("", "missing"),
            ("finished: 1\n", "missing"),
            ("replica: \n", "no replica"),
            ("replica: r\nreplica: r\n", "duplicate"),
            ("replica: r\nfinished: -1\n", "invalid '-1'"),
            ("replica: r\nfinished: 01\n", "invalid '01'"),
            (f"replica: r\nfinished: {1 << 63}\n", "out of range"),
            ("replica: r\nerror: \n", "error of 0 bytes"),
            (f"replica: r\nerror: {longest}e\n", "error of 1001 bytes"),
            (f"replica: r\nerror: {'ä' * 501}\n", "error of 1002 bytes"),
            ("replica: r\nswept: -1\n", "invalid '-1'"),
            ("replica: r\nswept: 1\nswept: 1\n", "duplicate"),
            ("replica: r\nfinished: 1\nsweep error: e\n", "sweep error without a sweep"),
            ("replica: r\nswept: 1\nsweep error: \n", "sweep error of 0 bytes"),
            (f"replica: r\nswept: 1\nsweep error: {longest}e\n", "sweep error of 1001 bytes"),
            ("replica: r\nrounds: 1\n", "unknown key"),
            (b"replica: r\n", "invalid header"),
        ):
            with self.subTest(invalid=invalid[:40]), patch.dict(self.nodes, {node: invalid}):
                status, found = self.audit()
                self.assertEqual(status, 1)
                self.assertRegex(found, f"^invalid {node}: .*{error}")
                del self.objects[TABLE]
                self.assertIn("missing table marker", self.audit()[1])
                self.objects[TABLE] = encode(IDENTITY + "root: /root\nT: /t\ncreated: 1\n")
        # It stays as long as the table, and it does not belong to a session.
        self.nodes[node] = "replica: r\n"
        self.assertRegex(self.audit(inverted=node)[1], "wrong Keeper lifetime")
        with self.assertRaisesRegex(ValueError, "changed children"):
            self.audit(meanwhile=lambda: self.nodes.pop(node))

    def test_lease(self):
        lease = "/t/cleaner"
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        for holder in (EPOCH, CREATOR):
            self.nodes[lease] = f"epoch: {holder}\n"
            self.assertEqual(self.audit(), (0, ""))
            self.assertEqual(self.audit(gone=[lease]), (0, ""))
        with self.assertRaisesRegex(ValueError, "wrong Keeper lifetime"):
            self.audit(inverted=lease)
        for invalid in ("", f"epoch: {'e' * 32}\n", "epoch: 1\n", f"epoch: {EPOCH}\nuid: {UID}\n"):
            with (
                self.subTest(invalid=invalid),
                patch.dict(self.nodes, {lease: invalid}),
                self.assertRaises(ValueError),
            ):
                self.audit()
        # Another replica can clean at the end, or nobody. Nothing else may come or go.
        with patch.dict(self.nodes):
            self.assertEqual(self.audit(meanwhile=lambda: self.nodes.pop(lease)), (0, ""))
            for holder, options, error in (
                (EPOCH, {}, None),
                (EPOCH, {"inverted": lease}, "wrong Keeper lifetime"),
                ("e" * 32, {}, "unknown cleaner"),
            ):
                self.nodes.pop(lease, None)

                def arrive(holder=holder):
                    self.nodes[lease] = f"epoch: {holder}\n"

                with self.subTest(holder=holder, options=options):
                    if error is None:
                        self.assertEqual(self.audit(meanwhile=arrive), (0, ""))
                    else:
                        with self.assertRaisesRegex(ValueError, error):
                            self.audit(meanwhile=arrive, **options)
        for change in (
            lambda: self.nodes.update({"/t/other": ""}),
            lambda: self.nodes.pop("/t/unread"),
        ):
            with (
                patch.dict(self.nodes, {"/t/unread": ""}),
                self.assertRaisesRegex(ValueError, "changed children"),
            ):
                self.audit(meanwhile=change)

    def test_lease_of_a_dropped_table(self):
        node = f"/root/dropped_tables/{INC}"
        lease = f"{node}/cleaner"
        self.nodes[node] = self.nodes.pop(f"/root/tables/{INC}")
        self.remove_table()
        self.objects.pop(BLOB)
        self.assertEqual(self.audit(), (0, ""))
        # It comes and goes at any time, and its content says nothing about this table.
        with patch.dict(self.nodes):
            self.assertEqual(self.audit(meanwhile=lambda: self.nodes.update({lease: "epoch: 1\n"})), (0, ""))
        with patch.dict(self.nodes, {lease: "epoch: 1\n"}):
            self.assertEqual(self.audit(), (0, ""))
            with self.assertRaisesRegex(ValueError, "wrong Keeper lifetime"):
                self.audit(inverted=lease)
            self.assertEqual(self.audit(meanwhile=lambda: self.nodes.pop(lease)), (0, ""))
        with (
            patch.dict(self.nodes, {f"{node}/other": ""}),
            self.assertRaisesRegex(ValueError, "unexpected nodes"),
        ):
            self.audit()
        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, "changed children"):
            self.audit(meanwhile=lambda: self.nodes.update({f"{node}/other": ""}))

    def test_removed_tokens(self):
        folder = "/t/deduplication_hashes"
        first, second = f"{folder}/p-1", f"{folder}/p-2"
        self.nodes["/t/log/log-0000000001"] += "token: p-1\ntoken: p-2\n"
        self.nodes[first] = self.nodes[second] = f"name: p_1_1_1\nuid: {UID}\nblock: 1\n"
        self.assertEqual(self.audit(gone=[first]), (0, ""))
        with patch.dict(self.nodes):
            self.assertEqual(self.audit(meanwhile=lambda: self.nodes.pop(first)), (0, ""))
        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, "changed children"):
            self.audit(meanwhile=lambda: self.nodes.update({f"{folder}/p-3": self.nodes[first]}))
        # Only a token may go. A part that goes is still a change.
        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, "node disappeared"):
            self.audit(meanwhile=lambda: self.nodes.pop("/t/parts/p_1_1_1"))

    def test_trimmed_insert(self):
        log = "/t/log/log-0000000001"
        token = "/t/deduplication_hashes/p-1"
        self.nodes[token] = f"name: p_0_0_0\nuid: {EPOCH}-i2\nblock: 0\n"
        # A token may outlive its log entry and its part, even after a drop.
        self.nodes["/t/block_numbers/p"] += "void: 0\t0\n"
        self.nodes["/t/log/log-0000000003"] = self.nodes.pop(log)
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 3\t0\t0\t0\n"
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit()
        newer = "/t/log/log-0000000003"
        self.assertEqual(self.audit(late_join=newer), (0, ""))
        with patch.dict(self.nodes, {token: self.nodes[token].replace(EPOCH, "d" * 32)}):
            with self.assertRaisesRegex(ValueError, "unknown token epoch"):
                self.audit(late_join=newer)
        for name in ("p_0_1_0", "p_0_0_0_1", "p_0_0_2", "patch-a-p_0_0_0", "q_0_0_0", "p_1_1_0"):
            with (
                self.subTest(name=name),
                patch.dict(self.nodes, {token: self.nodes[token].replace("p_0_0_0", name)}),
                self.assertRaises(ValueError),
            ):
                self.audit(late_join=newer)
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(rewritten=token, late_join=newer)
        with patch.dict(
            self.nodes,
            {
                "/t/jobs/patch-a-p": b"",
                "/t/block_numbers/patch-a-p": "base: 0\n",
                token: self.nodes[token].replace("p_0", "patch-a-p_0"),
            },
        ):
            with self.assertRaisesRegex(ValueError, "token"):
                self.audit(late_join=newer)
        self.nodes["/t/log/log-0000000003"] += "token: p-1\n"
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(late_join="/t/log/log-0000000003")
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit()
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(late_join=token)
        # A later owner can be real if a later log entry has been trimmed.
        self.nodes["/t/log/log-0000000006"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f6\nresolved: 3\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 2\napplied: 5\nresolved: 3\t0\t0\t0\n"
        self.nodes[token] = f"name: p_2_2_0\nuid: {EPOCH}-i2\nblock: 2\n"
        self.nodes["/t/block_numbers/p"] += "void: 2\t2\n"
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit()
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(late_join=token)
        head = "/t/log/log-0000000006"
        self.assertEqual(self.audit(creation_ids={token: 2, head: 3}), (0, ""))
        for birth in (1, 3, 4):
            with self.subTest(birth=birth), self.assertRaisesRegex(ValueError, "token"):
                self.audit(creation_ids={token: birth, head: 3})

    def test_trimmed_token_owner(self):
        self.nodes["/t/log/log-0000000001"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        token = "/t/deduplication_hashes/p-1"
        self.nodes[token] = f"name: p_1_1_1\nuid: {UID}\nblock: 1\n"
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(late_join="/t/log/log-0000000001")
        log = "/t/log/log-0000000002"
        self.nodes[log] = self.nodes.pop("/t/log/log-0000000001")
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 1\nresolved: 1\t0\t0\t0\n"
        self.assertEqual(self.audit(late_join=log), (0, ""))
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(creation_ids={log: 3, token: 2})
        self.nodes[token] = self.nodes[token].replace("p_1_1_1", "p_1_1_0")
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(late_join=log)

    def test_token_without_insert(self):
        self.nodes["/t/log/log-0000000000"] = CREATE
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        self.nodes["/t/deduplication_hashes/p-1"] = f"name: p_0_0_0\nuid: {EPOCH}-i2\nblock: 0\n"
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit()

    def test_async_tokens(self):
        first = "/t/deduplication_hashes/p-1"
        second = "/t/deduplication_hashes/p-2"
        self.nodes[first] = self.nodes[second] = f"name: p_0_0_0\nuid: {EPOCH}-i2\nblock: 0\n"
        self.nodes["/t/block_numbers/p"] += "void: 0\t0\n"
        start = "/t/log/log-0000000003"
        end = "/t/log/log-0000000004"
        self.nodes[start] = self.nodes.pop("/t/log/log-0000000001")
        self.nodes[end] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f4\nresolved: 3\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 3\t0\t0\t0\n"
        ids = {start: 3, end: 4}
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(creation_ids=ids | {second: 2})
        with self.assertRaisesRegex(ValueError, "order"):
            self.audit(creation_ids={start: 4, end: 3})
        self.nodes[second] = self.nodes[first].replace("p_0_0_0", "p_0_0_1")
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(creation_ids=ids)

    def test_token_transactions(self):
        first = "/t/deduplication_hashes/first"
        second = "/t/deduplication_hashes/second"
        one = "/t/log/log-0000000001"
        three = "/t/log/log-0000000003"
        four = "/t/log/log-0000000004"
        self.nodes[first] = f"name: p_2_2_0\nuid: {EPOCH}-i2\nblock: 2\n"
        self.nodes[second] = f"name: p_3_3_0\nuid: {EPOCH}-i3\nblock: 3\n"
        self.nodes["/t/block_numbers/p"] += "void: 2\t3\n"
        self.nodes[three] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f4\nresolved: 4\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 3\nresolved: 4\t0\t0\t0\n"
        ids = {one: 1, first: 2, second: 3, three: 4}
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(creation_ids=ids)
        self.nodes[four] = self.nodes.pop(three)
        ids[four] = ids.pop(three)
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(creation_ids=ids | {second: 2})
        for name, block in (("p_2_2_1", 2), ("p_1_1_0", 1), ("p_1_1_1", 1)):
            self.nodes[second] = f"name: {name}\nuid: {EPOCH}-i3\nblock: {block}\n"
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "token"):
                self.audit(creation_ids=ids)

    def test_token_name_after_merge(self):
        token = "/t/deduplication_hashes/t"
        head = "/t/log/log-0000000005"
        self.nodes.pop("/t/log/log-0000000001")
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes[head] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f5\nresolved: 2\t0\t1\t0\nreplica: r\ncreated: 1\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 4\nresolved: 2\t0\t1\t0\n"
        uid = EPOCH + "-m0"
        key = BLOB.replace("i0", "m0")
        self.objects[key] = self.objects.pop(BLOB)
        path = "/t/parts/p_1_1_1"
        self.nodes[path] = PART.replace(UID, uid).replace(BLOB, key)
        self.nodes[token] = f"name: p_1_1_0\nuid: {UID}\nblock: 1\n"
        ids = {token: 1, path: 2, head: 5}
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        self.nodes[token] = self.nodes[token].replace("p_1_1_0", "p_1_1_1")
        with self.assertRaisesRegex(ValueError, "token name"):
            self.audit(creation_ids=ids)
        self.nodes.pop(path)
        self.nodes[f"/t/retired/{uid}"] = f"uid: {uid}\nname: p_1_1_1\nown blobs: 1\nown bytes: 4\n"
        with self.assertRaisesRegex(ValueError, "token name"):
            self.audit(creation_ids=ids)
        # A detached clone may keep the insert's name through retirement.
        clone = EPOCH + "-c0"
        self.nodes.pop(f"/t/retired/{uid}")
        self.objects.pop(key)
        self.nodes[f"/t/retired/{clone}"] = f"uid: {clone}\nname: p_1_1_1\nown blobs: 0\nown bytes: 0\n"
        self.nodes["/t/block_numbers/p"] += "void: 1\t1\n"
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))

    def test_token_epoch(self):
        zero = "/t/log/log-0000000000"
        two = "/t/log/log-0000000002"
        four = "/t/log/log-0000000004"
        token = "/t/deduplication_hashes/t"
        old = "e" * 32
        self.nodes["/t/block_numbers/p"] += "void: 2\t2\n"
        self.nodes[zero] = CREATE
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        self.nodes[f"/t/closed_epochs/{old}"] = "created: 1\n"
        self.nodes.pop("/t/log/log-0000000001")
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 3\nresolved: 4\t0\t0\t0\n"
        self.nodes[two] = (
            f"type: close epoch\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\nclosed: {old}\n"
        )
        self.nodes[four] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f4\nresolved: 4\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        ids = {zero: 1, two: 3, four: 5, token: 4, f"/t/closed_epochs/{old}": 3}
        for epoch in (old, CREATOR):
            self.nodes[token] = f"name: p_2_2_0\nuid: {epoch}-i2\nblock: 2\n"
            with self.subTest(epoch=epoch), self.assertRaisesRegex(ValueError, "token"):
                self.audit(creation_ids=ids)
        self.nodes[token] = f"name: p_2_2_0\nuid: {old}-i2\nblock: 2\n"
        self.assertEqual(self.audit(creation_ids=ids | {token: 2}), (0, ""))

    def test_token_lifetime(self):
        token = "/t/deduplication_hashes/t"
        epoch = f"/t/epochs/{EPOCH}"
        old = "e" * 32
        closed = f"/t/closed_epochs/{old}"
        drop = "/t/log/log-0000000004"
        head = "/t/log/log-0000000006"
        self.nodes.pop("/t/log/log-0000000001")
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes[closed] = "created: 1\n"
        self.nodes[epoch + "/position"] = "writes: 1\napplied: 5\nresolved: 2\t0\t1\t0\n"
        self.objects[BLOB.replace("i0", "m0")] = self.objects.pop(BLOB)
        self.nodes[drop] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 2\t0\t1\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{EPOCH}-m0\t1\t4\nvoid: p\t1\t1\n"
        )
        self.nodes["/t/block_numbers/p"] += "void: 1\t1\n"
        self.nodes[head] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f3\nresolved: 2\t0\t1\t0\nreplica: r\ncreated: 1\n"
        )
        # A later overlapping range must not obscure the first drop.
        self.nodes[head] = self.nodes[head].replace("type: empty", "type: drop") + "void: p\t0\t2\n"
        ids = {epoch: 5, epoch + "/position": 5, epoch + "/alive": 5, closed: 28, token: 10, drop: 30, head: 50}
        for author, birth in ((EPOCH, 3), (EPOCH, 5), (EPOCH, 40), (old, 28), (old, 29)):
            self.nodes[token] = f"name: p_1_1_0\nuid: {author}-i0\nblock: 1\n"
            self.assertEqual(self.audit(creation_ids=ids), (0, ""))
            with self.subTest(author=author, birth=birth), self.assertRaisesRegex(ValueError, "token"):
                self.audit(creation_ids=ids | {token: birth})

    def test_token_drop(self):
        one = "/t/log/log-0000000001"
        two = "/t/log/log-0000000002"
        four = "/t/log/log-0000000004"
        token = "/t/deduplication_hashes/t"
        path = "/t/block_numbers/p"
        self.nodes[one] += "token: t\n"
        self.nodes[token] = f"name: p_1_1_1\nuid: {UID}\nblock: 1\n"
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes[two] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{UID}\t1\t4\nvoid: p\t1\t1\n"
        )
        ids = {one: 1, two: 2, token: 1, four: 4}
        for ranges in ("", "void: 0\t0\nvoid: 2\t3\n"):
            self.nodes[path] = "base: 0\n" + ranges
            with self.subTest(ranges=ranges), self.assertRaisesRegex(ValueError, "void"):
                self.audit(creation_ids=ids)
        self.nodes[path] += "void: 0\t1\n"
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        self.nodes.pop(one)
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 3\nresolved: 1\t0\t0\t0\n"
        self.nodes[four] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f4\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        with self.assertRaisesRegex(ValueError, "token"):
            self.audit(creation_ids=ids | {token: 3})
        with patch.dict(self.nodes, {token: self.nodes[token].replace("-i0", "-i2")}):
            with self.assertRaisesRegex(ValueError, "token name"):
                self.audit(creation_ids=ids)
        self.nodes.pop(token)
        self.nodes[path] = "base: 0\n"
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))

    def test_job(self):
        path = f"/t/jobs/p/{EPOCH}-f1"
        job = f"type: mutate\nuid: {EPOCH}-m1\ntarget: p_1_2_1_3\ninput: p_1_2_1\ncreated: 1\n"
        self.nodes[path] = job
        self.assertEqual(self.audit(), (0, ""))
        with self.assertRaisesRegex(ValueError, "wrong Keeper lifetime"):
            self.audit(inverted=path)
        empty = job.replace("input: p_1_2_1\n", "")
        for invalid in (empty, empty.replace("mutate", "merge"), job + "input: p_3_3_0\n"):
            self.nodes[path] = invalid
            with self.subTest(job=invalid), self.assertRaisesRegex(ValueError, "job inputs"):
                self.audit()
        for before, after in (
            ("mutate", "drop"),
            (EPOCH, INC),
            ("-m1", "-i1"),
            ("-m1", "-m01"),
            ("-m1", f"-m{1 << 64}"),
            ("target: p", "target: q"),
            ("input: p_1_2_1", "input: broken"),
            ("input: p_1_2_1", "input: p_1_2_1\ninput: p_1_2_1"),
            ("created: 1", "created: -1"),
        ):
            self.nodes[path] = job.replace(before, after)
            with self.subTest(after=after), self.assertRaises(ValueError):
                self.audit()
        self.nodes.pop(path)
        for fence in (UID, f"{EPOCH}-f{1 << 64}"):
            with patch.dict(self.nodes, {f"/t/jobs/p/{fence}": job}), self.assertRaises(ValueError):
                self.audit()

    def test_drop_of_live_clone(self):
        uid = EPOCH + "-c1"
        addition = "/t/log/log-0000000001"
        removal = "/t/log/log-0000000002"
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes[addition] = (
            self.nodes[addition].replace("type: insert", "type: attach").replace(UID, uid).replace("/i0/", "/c1/")
        )
        self.objects[BLOB.replace("/i0/", "/c1/")] = self.objects.pop(BLOB)
        self.nodes[removal] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{uid}\t1\t4\n"
        )
        with self.assertRaisesRegex(ValueError, "removal source"):
            self.audit()
        self.nodes[removal] += "void: p\t1\t1\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_merge_without_rows(self):
        uid = EPOCH + "-m0"
        one, two = "/t/log/log-0000000001", "/t/log/log-0000000002"
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes[two] = (
            f"type: merge\nepoch: {EPOCH}\nid: {uid}\nresolved: 1\t0\t1\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{UID}\t1\t4\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 1\t0\t1\t0\n"
        self.assertEqual(self.audit(), (0, ""))
        self.assertIn("unknown origin in /t at 2", self.output.getvalue())
        zero = "/t/log/log-0000000000"
        self.nodes[zero] = CREATE
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        lost = 1, "merge lost all rows without a reason in /t at 2"
        self.assertEqual(self.audit(), lost)
        # Rows of a clone can have been deleted in the table that it came from.
        three = "/t/log/log-0000000003"
        clone = EPOCH + "-c5"
        clone_blob = BLOB.replace("/i0/", "/c5/")
        with (
            patch.dict(
                self.nodes,
                {
                    three: self.nodes[one]
                    .replace("type: insert", "type: attach")
                    .replace("p_1_1_1", "p_3_3_1")
                    .replace(UID, clone)
                    .replace(BLOB, clone_blob),
                    "/t/parts/p_3_3_1": PART.replace("p_1_1_1", "p_3_3_1")
                    .replace(UID, clone)
                    .replace(BLOB, clone_blob),
                },
            ),
            patch.dict(self.objects, {clone_blob: b"data"}),
        ):
            self.assertEqual(self.audit(), (0, ""))
            self.assertIn("unknown origin in /t at 2", self.output.getvalue())
        empty = self.nodes[one].replace("rows: 1\n", "rows: 0\n")
        self.assertNotEqual(empty, self.nodes[one])
        with patch.dict(self.nodes, {one: empty}):
            self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t/metadata"] = SCHEMA + b"ttl: d + toIntervalDay(1)\n"
        self.assertEqual(self.audit(), (0, ""))
        # The uid of the job must not come back, and nothing may keep its objects.
        self.nodes["/t/log/log-0000000003"] = self.nodes[two].replace(f"p_1_1_1\t{UID}", f"p_2_2_0\t{EPOCH}-i1")
        with self.assertRaisesRegex(ValueError, "uid reused"):
            self.audit()
        self.nodes.pop("/t/log/log-0000000003")
        self.objects[BLOB.replace("/i0/", "/m0/")] = b"data"
        self.assertRegex(self.audit()[1], "orphan")

    def test_job_ranges(self):
        path = f"/t/jobs/p/{EPOCH}-f1"

        def run(kind, target, *inputs):
            sources = "".join(f"input: {name}\n" for name in inputs)
            self.nodes[path] = f"type: {kind}\nuid: {EPOCH}-m1\ntarget: {target}\n{sources}created: 1\n"
            self.assertEqual(self.audit(), (0, ""))

        run("merge", "p_1_1_1", "p_1_1_0")
        run("merge", "p_1_3_2_2", "p_1_1_1_2", "p_3_3_0")
        run("merge", "p_1_2_1", "p_1_1_0", "p_2_2_0")
        run("mutate", "p_1_1_0_2", "p_1_1_0_1")
        for args in (
            ("drop", "p_1_1_1", "p_1_1_0"),
            ("merge", "q_1_1_1", "q_1_1_0"),
            ("merge", "p_1_1_1"),
            ("merge", "p_1_1_1", "q_1_1_0"),
            ("merge", "p_1_2_1", "p_1_1_0"),
            ("merge", "p_1_2_1", "p_2_2_0"),
            ("merge", "p_1_2_3", "p_1_2_1", "p_2_2_0"),
            ("merge", "p_1_3_3", "p_1_1_0", "p_3_3_0", "p_2_2_0", "p_3_3_1"),
            ("merge", "p_1_2_1", "p_1_1_0", "p_2_2_1"),
            ("merge", "p_1_3_2_1", "p_1_1_1_2", "p_3_3_0"),
            ("mutate", "p_1_1_0_1"),
            ("mutate", "p_1_2_0_1", "p_1_1_0", "p_2_2_0"),
            ("mutate", "p_1_1_0_1", "q_1_1_0"),
            ("mutate", "p_1_1_1_2", "p_1_1_0"),
            ("mutate", "p_1_1_0_2", "p_1_1_0_2"),
            ("mutate", "p_1_1_0_2", "p_1_1_0_3"),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                run(*args)

    def test_patch_parents(self):
        self.nodes["/t/format"] += "feature: lightweight updates\n"
        partition = f"patch-{'e' * 32}-p"
        name = f"{partition}_0_0_0_2"
        uid = EPOCH + "-u0"
        key = BLOB.replace("/i0/", "/u0/")
        part = PART.replace("p_1_1_1", name).replace(UID, uid).replace(BLOB, key)
        self.nodes[f"/t/parts/{name}"] = part
        self.nodes["/t/log/log-0000000002"] = (
            f"type: update\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"add: {name}\n{part}\n"
        )
        self.objects[key] = b"data"
        with self.assertRaisesRegex(ValueError, "missing partition parents"):
            self.audit()
        self.nodes[f"/t/jobs/{partition}"] = b""
        self.nodes[f"/t/block_numbers/{partition}"] = "base: 0\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_partition_parents(self):
        with patch.dict(
            self.nodes, {"/t/jobs/patch-a-p": b"", "/t/block_numbers/patch-a-p": "base: 1\nvoid: 0\t0\n"}
        ):
            with self.assertRaisesRegex(ValueError, "void in patch"):
                self.audit()
        with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, "missing partition parents"):
            self.nodes.pop("/t/jobs/p")
            self.nodes.pop("/t/block_numbers/p")
            self.audit()
        for path in ("/t/jobs/p", "/t/block_numbers/p"):
            with self.subTest(path=path), patch.dict(self.nodes):
                self.nodes.pop(path)
                with self.assertRaisesRegex(ValueError, "partition parents"):
                    self.audit()
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "creation"):
                self.audit(late_join=path)
        with patch.dict(self.nodes, {"/t/jobs/p": b"x"}), self.assertRaisesRegex(ValueError, "nonempty jobs"):
            self.audit()
        with patch.dict(self.nodes, {"/t/jobs/p.q": b"", "/t/block_numbers/p.q": "base: 0\n"}):
            with self.assertRaisesRegex(ValueError, "invalid 'p.q'"):
                self.audit()

    def test_reserved_children(self):
        for parent in (ROOT, "/t"):
            for name in ("dropped", "replicas"):
                path = f"{parent}/{name}"
                with self.subTest(path=path), patch.dict(self.nodes, {path: ""}):
                    self.assertIn(f"reserved node {path}", self.audit()[1])

    def test_table_path(self):
        path = f"/root/tables/{INC}"
        for table in ("/dropped/t", "/t/replicas", "/a/format/t", "/table-old", "/root", "/root/t", "/a//b"):
            data = self.nodes[path].replace("T: /t", f"T: {table}")
            with (
                self.subTest(table=table),
                patch.dict(self.nodes, {path: data}),
                self.assertRaisesRegex(ValueError, "Keeper path"),
            ):
                self.audit()
        other = f"/root/tables/{CREATOR}"
        for table in ("/t", "/t/nested"):
            self.nodes[other] = self.nodes[path].replace(INC, CREATOR).replace("T: /t", f"T: {table}")
            with self.assertRaisesRegex(ValueError, "overlapping Keeper paths"):
                self.audit()

    def test_creation_fence(self):
        parent = "/root/creating"
        path = f"{parent}/create-0000000000"
        with self.assertRaisesRegex(ValueError, "wrong Keeper lifetime"):
            self.audit(inverted=parent)
        self.nodes[path] = b""
        self.assertEqual(self.audit(), (0, ""))
        with self.assertRaisesRegex(ValueError, "wrong Keeper lifetime"):
            self.audit(inverted=path)
        self.nodes[path] = b"extra"
        with self.assertRaisesRegex(ValueError, "nonempty creation fence"):
            self.audit()
        self.nodes.pop(path)
        for bad in ("log-0000000000", "create-0", "create-00000000000"):
            with patch.dict(self.nodes, {f"{parent}/{bad}": b""}), self.assertRaises(ValueError):
                self.audit()

    def test_replaced_blob(self):
        self.objects["untracked"] = self.objects.pop(BLOB)
        status, errors = self.audit()
        self.assertEqual(status, 1)
        self.assertIn("orphan untracked", errors)
        self.assertIn("missing blob", errors)

    def test_cleaning_live_part(self):
        self.nodes["/t/cleaning"] = f"uid: {UID}\n"
        self.assertIn("cleaning protected uid", self.audit()[1])

    def test_void(self):
        self.nodes["/t/block_numbers/p"] += "void: 1\t1\nvoid: 2\t3\n"
        self.assertIn("void ranges cover", self.audit()[1])

    def test_merge_spans_void(self):
        merged = BLOB.replace("/i0/", "/m0/")
        self.objects[merged] = self.objects.pop(BLOB)
        self.nodes["/t/parts/p_1_3_1"] = (
            self.nodes.pop("/t/parts/p_1_1_1")
            .replace("p_1_1_1", "p_1_3_1")
            .replace("-i0", "-m0")
            .replace(BLOB, merged)
        )
        self.nodes["/t/log/log-0000000001"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 4\t0\t1\t0\nreplica: r\ncreated: 2\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 1\nresolved: 4\t0\t1\t0\n"
        self.nodes["/t/block_numbers/p"] += "void: 2\t2\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_immutable_part(self):
        log = "/t/log/log-0000000001"
        self.nodes[log] = self.nodes[log][:-1] + "small files: d\n\n"
        self.assertEqual(self.audit(), (0, ""))
        for field, change in (
            ("rows: 1", "rows: 0"),
            ("partition: 00", "partition: 01"),
            ("FAFA", "0000"),
            ("head: 1\t2", "head: 1\t3"),
            ("metadata version: 0", "metadata version: 1"),
        ):
            with self.subTest(field=field):
                self.nodes["/t/parts/p_1_1_1"] = PART.replace(field, change)
                self.assertIn("unexplained", self.audit()[1])

    def test_ttl_hash(self):
        path = "/t/parts/p_1_1_1"
        log = "/t/log/log-0000000001"

        def check(line, expected):
            part = PART + line
            nodes = {path: part, log: self.nodes[log].replace(PART, part)}
            with self.subTest(line=line), patch.dict(self.nodes, nodes):
                if expected is None:
                    self.assertEqual(self.audit(), (0, ""))
                else:
                    with self.assertRaisesRegex(ValueError, expected):
                        self.audit()

        good = "ttl hash: 0123456789abcdef0123456789abcdef\n"
        check(good, None)
        for bad in (
            good.upper().replace("TTL HASH", "ttl hash"),
            good.replace("0", ""),
            good.replace("\n", "0\n"),
            "ttl hash: \n",
        ):
            check(bad, "")
        check(good + good, "")
        column = "column " + good
        check(column, None)
        check(good + column, None)
        check(column.replace("0", ""), "")
        check(column + column, "")
        # The log says that the part has no such key.
        with patch.dict(self.nodes, {path: PART + good}):
            self.assertIn("unexplained parts addition", self.audit()[1])

    def test_metadata_hash(self):
        path = "/t/parts/p_1_1_1"
        log = "/t/log/log-0000000001"
        second = BLOB[:-1] + "1"
        self.objects[second] = b"123456"

        def check(projections, expected, digest=HASH, blob=f"blob: {second}\t6\ta.proj/data.packed\n"):
            part = (
                PART.replace(HASH, digest)
                .replace("own blobs: 1", "own blobs: 2")
                .replace("own bytes: 4", "own bytes: 10")
            )
            part += blob + "".join(f"projection: {line}\n" for line in projections)
            nodes = {path: part, log: self.nodes[log].replace(PART, part)}
            with self.subTest(projections=projections, digest=digest), patch.dict(self.nodes, nodes):
                if expected is None:
                    self.assertEqual(self.audit(), (0, ""))
                elif isinstance(expected, str):
                    self.assertIn(expected, self.audit()[1])
                else:
                    with self.assertRaisesRegex(ValueError, expected[0]):
                        self.audit()

        good = f"a\t2\t{siphash128(b'12')}"
        whole = f"a\t6\t{siphash128(b'123456')}"
        check([good], None)
        check([whole], None)
        check([good], "wrong metadata hash of data.packed", digest=siphash128(b"da"))
        check([f"a\t3\t{siphash128(b'12')}"], "wrong metadata hash of a.proj/data.packed")
        check([whole.replace("\t6\t", "\t7\t")], "packed head outside a.proj/data.packed")
        check([f"a\t0\t{siphash128(b'')}"], ["empty head"])
        for lines_ in ([], [good, good], [good, good.replace("a", "b", 1)], [good.replace("a", "b", 1)]):
            check(lines_, ["disagree with its record"])
        check([good], ["disagree with its record"], blob=f"blob: {second}\t6\ta.proj/other\n")
        # Without the object there is nothing to compare, and the audit names the reason.
        self.objects.pop(second)
        check([good], f"missing blob {second}")

    def test_head_out_of_bounds(self):
        for key in ("/t/parts/p_1_1_1", "/t/log/log-0000000001"):
            self.nodes[key] = self.nodes[key].replace("head: 1\t2", "head: 1\t4")
        self.assertEqual(self.audit(), (0, ""))
        for key in ("/t/parts/p_1_1_1", "/t/log/log-0000000001"):
            self.nodes[key] = self.nodes[key].replace("head: 1\t4", "head: 1\t5")
        self.assertIn("packed head outside", self.audit()[1])

    def test_removal_keeps_per_object_sizes(self):
        second = BLOB[:-1] + "1"
        self.nodes.pop("/t/parts/p_1_1_1")
        log = "/t/log/log-0000000001"
        self.nodes[log] = (
            self.nodes[log].replace("own blobs: 1", "own blobs: 2").replace("own bytes: 4", "own bytes: 10")[:-1]
            + f"projection: p\t2\t{siphash128(b'12')}\nblob: {second}\t6\tp.proj/data.packed\n\n"
        )
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"remove: p_1_1_1\t{UID}\t2\t10\nvoid: p\t1\t2\n"
        )
        self.objects[second] = b"123456"
        self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.nodes, {log: self.nodes[log].replace("own bytes: 10", "own bytes: 11")}):
            with self.assertRaisesRegex(ValueError, "inconsistent removal"):
                self.audit()
        self.objects[BLOB], self.objects[second] = self.objects[second], self.objects[BLOB]
        self.assertIn("size mismatch", self.audit()[1])
        self.nodes["/t/cleaning"] = f"uid: {UID}\n"
        self.objects.pop(second)
        self.assertIn("cleaning undrained", self.audit()[1])
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 1\t0\t0\t0\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_log_sequence(self):
        self.nodes["/t/log/log-10000000000"] = self.nodes.pop("/t/log/log-0000000001")
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 9999999999\nresolved: 1\t0\t0\t0\n"
        self.assertEqual(self.audit(), (0, ""))
        for suffix in ("010000000000", "9223372036854775808"):
            path = f"/t/log/log-{suffix}"
            self.nodes[path] = self.nodes["/t/log/log-10000000000"]
            with self.assertRaisesRegex(ValueError, "invalid log sequence"):
                self.audit()
            self.nodes.pop(path)

    def test_log(self):
        self.nodes.pop("/t/parts/p_1_1_1")
        self.assertIn("unexplained", self.audit()[1])
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 1\nresolved: 1\t0\t0\t0\n"
        self.nodes["/t/cleaning"] = f"uid: {UID}\n"
        self.nodes[f"/t/retired/{UID}"] = f"uid: {UID}\nname: p_1_1_1\nown blobs: 1\nown bytes: 4\n"
        self.objects.pop(BLOB)
        self.assertIn("unexplained", self.audit()[1])
        # A drained removal may have been trimmed between these entries.
        self.nodes["/t/log/log-0000000003"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f3\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 3\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 2\napplied: 3\nresolved: 1\t0\t0\t0\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_removed_manifest(self):
        manifest_key = BLOB[:-1] + "1"
        manifest = encode(f"uid: {UID}\nblob: {BLOB}\t4\tx.bin\n\n")
        self.objects[manifest_key] = manifest
        total = len(manifest) + 4
        self.nodes.pop("/t/parts/p_1_1_1")
        log = "/t/log/log-0000000001"
        self.nodes[log] = (
            self.nodes[log].split("storage:")[0]
            + f"storage: full\nhead: 0\t0\nmetadata hash: {siphash128(manifest)}\n"
            + f"own blobs: 2\nown bytes: {total}\nmanifest: {manifest_key}\t{len(manifest)}\n\n"
        )
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"remove: p_1_1_1\t{UID}\t2\t{total}\nvoid: p\t1\t1\n"
        )
        self.assertEqual(self.audit(), (0, ""))
        other = manifest.decode().replace("x.bin", "y.bin").replace("\n", "\\n").replace("\t", "\\t")
        with patch.dict(self.nodes, {log: self.nodes[log][:-1] + f"small files: {other}\n\n"}):
            self.assertIn("manifest small files mismatch", self.audit()[1])
        self.objects[manifest_key] = manifest.replace(b"\t4\t", b"\t3\t")
        self.assertIn("size mismatch", self.audit()[1])
        self.assertIn("wrong metadata hash of the manifest", self.audit()[1])
        for change, message in (
            (("head:", f"projection: a\t2\t{HASH}\nhead:"), "full part"),
            ((f"manifest: {manifest_key}\t{len(manifest)}", f"blob: {BLOB}\t4\tx.bin"), "full part"),
        ):
            with patch.dict(self.nodes, {log: self.nodes[log].replace(*change)}):
                with self.subTest(change=change), self.assertRaisesRegex(ValueError, message):
                    self.audit()

    def test_partial_retired_owner(self):
        owner = EPOCH + "-i1"
        removal = EPOCH + "-m5"
        self.nodes[f"/t/retired/{owner}"] = f"uid: {owner}\nname: p_0_0_0\nown blobs: 2\nown bytes: 10\n"
        self.nodes[f"/root/refs/{owner}"] = ""
        self.nodes[f"/root/refs/{owner}/{removal}"] = f"incarnation: {INC}\nT: /t\nown blobs: 2\nown bytes: 10\n"
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f5\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_0_0_0_1\t{removal}\t0\t0\t{owner}\t{INC}\t2\t10\nvoid: p\t0\t0\n"
        )
        prefix = f"00/{INC}/{EPOCH}/i1/"
        self.objects[prefix + "0"] = b"data"
        self.assertIn("missing blob", self.audit()[1])
        self.objects[prefix + "1"] = b"second"
        self.assertEqual(self.audit(), (0, ""))
        self.objects[prefix + "1"] = b"truncated"
        self.assertIn("wrong total bytes", self.audit()[1])

    def test_unknown_epoch(self):
        self.nodes.pop(f"/t/epochs/{EPOCH}")
        self.assertIn(f"unknown epoch {INC}/{EPOCH} for {BLOB}", self.audit()[1])
        self.nodes[f"/t/closed_epochs/{EPOCH}"] = "created: 2\n"
        self.assertEqual(self.audit(), (0, ""))

        self.nodes.pop(f"/t/closed_epochs/{EPOCH}")
        self.nodes["/t/closed_epochs"] = f"epoch: {EPOCH}\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_replica_ownership(self):
        registration = self.nodes.pop("/t/members/r")
        self.assertIn("wrong replica", self.audit()[1])
        self.nodes["/t/members/r"] = registration.replace(INC, EPOCH)
        self.assertIn("wrong replica", self.audit()[1])
        self.nodes["/t/members/r"] = registration
        self.nodes["/t/members/other"] = registration
        self.assertIn("duplicate replica", self.audit()[1])
        self.nodes.pop("/t/members/other")
        self.nodes[f"/t/epochs/{EPOCH}"] = self.nodes[f"/t/epochs/{EPOCH}"].replace("replica: r", "replica: x")
        self.assertIn("wrong replica", self.audit()[1])

    def test_active(self):
        path = f"/t/epochs/{EPOCH}/active"
        self.nodes[path] = f"server: {INC}\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes[path] = f"server: {EPOCH}\n"
        self.assertIn("wrong active server", self.audit()[1])

    def test_session_timeout(self):
        path = f"/t/epochs/{EPOCH}"
        prefix = self.nodes[path].removesuffix("session timeout: 30000\n")
        for timeout in (1, 2147483647):
            self.nodes[path] = prefix + f"session timeout: {timeout}\n"
            self.assertEqual(self.audit(), (0, ""))
        for value in ("", "0", "01", "-1", "2147483648", "1\nsession timeout: 1"):
            self.nodes[path] = prefix + (f"session timeout: {value}\n" if value else "")
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.audit()

    def test_data_directory(self):
        path = f"/t/epochs/{EPOCH}"
        original = self.nodes[path]
        self.nodes[path] += f"data directory: {EPOCH}\n"
        self.assertEqual(self.audit(), (0, ""))
        for value in ("", "0" * 32, EPOCH.upper(), EPOCH[1:], EPOCH + "0", f"{EPOCH}\ndata directory: {INC}"):
            self.nodes[path] = original + f"data directory: {value}\n"
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.audit()

    def test_sign_of_life(self):
        epoch = f"/t/epochs/{EPOCH}"
        alive = epoch + "/alive"
        self.assertEqual(self.audit(rewritten=alive, creation_ids={epoch: 1, epoch + "/position": 1}), (0, ""))
        for child in ("alive", "position"):
            with self.subTest(child=child), self.assertRaisesRegex(ValueError, "separate creation"):
                self.audit(creation_ids={epoch + "/" + child: 2})
            with patch.dict(self.nodes), self.assertRaisesRegex(ValueError, "invalid epoch children"):
                self.nodes.pop(epoch + "/" + child)
                self.audit()
        for extra in ({alive: b"x"}, {alive + "/extra": b""}, {epoch + "/other": b""}):
            with patch.dict(self.nodes, extra), self.assertRaisesRegex(ValueError, "invalid"):
                self.audit()

    def test_replica_invalid(self):
        for path, before, after in (
            ("/t/members/r", "d" * 32, "0" * 32),
            ("/t/members/r", "d" * 32, "invalid"),
            (f"/t/epochs/{EPOCH}", INC, "invalid"),
            (f"/t/epochs/{EPOCH}", "supported layout: 1", "supported layout: 0"),
        ):
            with (
                self.subTest(path=path, after=after),
                patch.dict(self.nodes, {path: self.nodes[path].replace(before, after)}),
            ):
                with self.assertRaises(ValueError):
                    self.audit()

    def test_replica_lifetimes(self):
        epoch = f"/t/epochs/{EPOCH}"
        self.nodes[f"{epoch}/active"] = f"server: {INC}\n"
        for path in ("/t/members/r", epoch, f"{epoch}/position", f"{epoch}/alive", f"{epoch}/active"):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "lifetime"):
                self.audit(inverted=path)

    def test_newer_replica(self):
        path = f"/t/epochs/{EPOCH}"
        self.nodes[path] = self.nodes[path].replace("supported layout: 1", "supported layout: 2")
        self.nodes[path] += "supported feature: future\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_reserved_names(self):
        registration = self.nodes.pop("/t/members/r")
        epoch = f"/t/epochs/{EPOCH}"
        for name in ("dropped", "replicas"):
            changes = {
                f"/t/members/{name}": registration,
                epoch: self.nodes[epoch].replace("replica: r", f"replica: {name}"),
            }
            with self.subTest(name=name), patch.dict(self.nodes, changes):
                with self.assertRaisesRegex(ValueError, "reserved replica"):
                    self.audit()
                self.nodes.pop(epoch)
                self.nodes[f"/t/closed_epochs/{EPOCH}"] = "created: 1\n"
                with self.assertRaisesRegex(ValueError, "reserved replica"):
                    self.audit()

    def test_replica_last_epoch(self):
        self.nodes.pop(f"/t/epochs/{EPOCH}")
        self.nodes.pop(f"/t/epochs/{EPOCH}/position")
        self.nodes.pop(f"/t/epochs/{EPOCH}/alive")
        self.nodes[f"/t/closed_epochs/{EPOCH}"] = "created: 2\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t/members/r"] = self.nodes["/t/members/r"].replace(EPOCH, "c" * 32)
        self.assertIn("unknown epoch", self.audit()[1])
        self.nodes.pop("/t/members/r")
        self.assertEqual(self.audit(), (0, ""))

    def test_replica_requires_table_uuid(self):
        self.nodes["/t/members/r"] = f"epoch: {EPOCH}\nserver: {INC}\n"
        with self.assertRaisesRegex(ValueError, "table uuid"):
            self.audit()

    def test_compacted_limit(self):
        self.nodes["/t/closed_epochs"] = "".join(f"epoch: {i:032x}\n" for i in range(10000))
        self.nodes[f"/t/closed_epochs/{INC}"] = "created: 2\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t/closed_epochs"] += f"epoch: {'c' * 32}\n"
        with self.assertRaisesRegex(ValueError, "too many compacted"):
            self.audit()

    def test_rewritten_file(self):
        for key in ("/t/parts/p_1_1_1", "/t/log/log-0000000001"):
            self.nodes[key] = (
                self.nodes[key].replace("own blobs: 1", "own blobs: 2").replace("own bytes: 4", "own bytes: 9")
            )
        self.assertIn("missing blob", self.audit()[1])
        self.objects[BLOB[:-1] + "1"] = b"extra"
        self.assertEqual(self.audit(), (0, ""))

    def test_initial_position(self):
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 0\napplied: -1\nresolved: 0\t0\t0\t0\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t/log/log-0000000000"] = CREATE
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_registry(self):
        with patch.dict(self.nodes, {"/root/id": "root id: invalid\n"}, clear=True):
            with self.assertRaises(ValueError):
                self.audit()
        path = f"/root/tables/{INC}"
        registry = self.nodes[path]
        for field, change, error in (
            (INC, EPOCH, "wrong registry incarnation"),
            (EPOCH, INC, "registry identity mismatch"),
            (EPOCH, "invalid", "invalid 'invalid'"),
            ("/t", "relative", "invalid Keeper path"),
            ("endpoint: test", "endpoint: other", "wrong storage"),
            ("shards: 1", "shards: 0", "invalid shard count"),
        ):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, error):
                self.nodes[path] = registry.replace(field, change)
                self.audit()
        self.nodes[path] = registry
        self.nodes[f"/root/dropped_tables/{INC}"] = registry
        with self.assertRaisesRegex(ValueError, "duplicate incarnation"):
            self.audit()
        self.nodes.pop(path)
        self.nodes[f"/t/dropping-{INC}"] = IDENTITY
        with self.assertRaisesRegex(ValueError, "unfinished table drop"):
            self.audit()
        self.nodes.pop(f"/t/dropping-{INC}")
        self.nodes.pop(f"/t/table-{INC}")
        self.objects.pop(TABLE)
        self.assertIn("early table marker removal", self.audit()[1])

    def test_storage_identity(self):
        original = self.objects[TABLE]
        self.objects[TABLE] = original.replace(b"T: /t", b"T: /other")
        with self.assertRaisesRegex(ValueError, "wrong table path"):
            self.audit()
        self.objects[TABLE] = original.replace(b"shards: 1", b"shards: 2")
        with self.assertRaisesRegex(ValueError, "identity mismatch"):
            self.audit()
        self.objects.pop(TABLE)
        self.assertIn("missing table marker", self.audit()[1])

    def test_shard_limit(self):
        registry = f"/root/tables/{INC}"
        self.nodes[f"/root/dropped_tables/{INC}"] = self.nodes.pop(registry).replace("shards: 1", "shards: 256")
        self.remove_table()
        end = self.put_end()
        self.objects.pop(BLOB)
        self.objects[TABLE] = self.objects[TABLE].replace(b"shards: 1", b"shards: 256")
        self.assertEqual(self.audit(), (0, ""))
        self.nodes.pop(f"/root/dropped_tables/{INC}")
        self.objects.pop(end)
        self.assertEqual(self.audit(), (0, ""))

    def test_unregistered(self):
        self.nodes.pop(f"/root/tables/{INC}")
        self.objects.pop(BLOB)
        self.assertIn("missing registry entry", self.audit()[1])
        self.nodes.pop(f"/t/table-{INC}")
        self.assertIn("format without", self.audit()[1])
        self.remove_table()
        self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.objects, {TABLE: self.objects[TABLE].replace(EPOCH.encode(), b"c" * 32)}):
            self.assertIn("unexpected waiting", self.audit()[1])
        with patch.dict(self.objects, {f"recovery/{INC}/start-0000000001": b"x"}):
            self.assertIn("unexpected waiting", self.audit(gc_seconds=60)[1])
        self.objects[BLOB] = b"data"
        self.assertIn("unexpected waiting", self.audit()[1])
        self.assertEqual(self.audit(allow_waiting=True), (0, ""))
        with patch.dict(self.nodes, {f"/t/dropping-{INC}": IDENTITY}):
            self.assertIn("missing registry entry", self.audit(allow_waiting=True)[1])
        marker = self.objects[TABLE]
        for original, change in (
            (b"shards: 1", b"shards: 257"),
            (EPOCH.encode(), b"invalid"),
            (b"/t", b"relative"),
        ):
            self.objects[TABLE] = marker.replace(original, change)
            with self.assertRaises(ValueError):
                self.audit()

    def put_end(self, inc=INC, text=f"decision: dropped\nroot id: {EPOCH}\n"):
        """The drop of a table says in the object storage that it has decided."""
        path = f"recovery/{inc}/end"
        self.objects[path] = encode(text)
        return path

    def remove_table(self):
        self.nodes = {path: value for path, value in self.nodes.items() if not path.startswith("/t/")}

    def test_drop_path_reuse(self):
        dropped = f"/root/dropped_tables/{INC}"
        self.nodes[dropped] = self.nodes.pop(f"/root/tables/{INC}")
        self.put_end()
        self.nodes.pop(f"/t/table-{INC}")
        self.objects.pop(BLOB)
        for retain in (True, False):
            for created in (2, 3):
                with self.subTest(retain=retain, created=created):
                    ids = {"/t": created, dropped: 3}
                    self.assertIn("survived drop", self.audit(creation_ids=ids, expect_retained_drops=retain)[1])
        self.remove_table()
        self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t"] = b""
        ids = {"/t": 4, dropped: 3}
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        self.nodes["/t/jobs"] = b""
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        self.assertIn("survived drop", self.audit(creation_ids={"/t": 2, dropped: 3})[1])
        self.nodes["/t/format"] = b""
        self.assertIn("format without", self.audit(creation_ids=ids)[1])
        self.nodes[f"/t/table-{EPOCH}"] = b""
        # The new table can have a cleaner whose epoch the old one never had.
        self.nodes["/t/cleaner"] = f"epoch: {'e' * 32}\n"
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        self.assertIn("another registration", self.output.getvalue())
        with patch.dict(self.nodes, {f"/t/dropping-{CREATOR}": b""}):
            self.assertIn("unexpected markers", self.audit(creation_ids=ids)[1])
        self.nodes.pop(f"/t/table-{EPOCH}")
        self.nodes["/t/table-bad"] = b""
        self.assertIn("unexpected marker", self.audit(creation_ids=ids)[1])

    def test_drop_path_markers(self):
        other = "e" * 32
        dropped = f"/root/dropped_tables/{other}"
        self.nodes[dropped] = self.nodes[f"/root/tables/{INC}"].replace(INC, other)
        self.assertIn("survived drop", self.audit(creation_ids={dropped: 2})[1])
        with patch.dict(self.nodes, {dropped: self.nodes[dropped] + "other: 1\n"}):
            with self.assertRaisesRegex(ValueError, "unknown key 'other'"):
                self.audit()
        for name in ("recovering", "abandoning", "dropping", "table"):
            with self.subTest(name=name), patch.dict(self.nodes, {f"/t/{name}-{EPOCH}": b""}):
                self.assertIn("unexpected marker", self.audit()[1])
        self.nodes.pop(f"/root/tables/{INC}")
        self.remove_table()
        self.objects.clear()
        for name in ("recovering", "abandoning"):
            with self.subTest(name=name), patch.dict(self.nodes, {f"/t/{name}-{EPOCH}": b""}):
                self.assertIn("unexpected marker", self.audit()[1])

    def test_dropped_age(self):
        self.nodes[f"/root/dropped_tables/{INC}"] = self.nodes.pop(f"/root/tables/{INC}")
        self.remove_table()
        # It was created without recovery, so nobody can recover it, and it needs no end.
        self.assertEqual(self.audit(object_age=3600, gc_seconds=60), (0, ""))
        self.assertIn("orphan", self.audit(age=120, object_age=3600, gc_seconds=60)[1])
        self.assertEqual(self.audit(age=120, gc_seconds=60), (0, ""))

    def test_dropped_with_live_marker(self):
        self.nodes[f"/root/dropped_tables/{INC}"] = self.nodes.pop(f"/root/tables/{INC}")
        self.put_end()
        self.objects.pop(BLOB)
        self.assertIn("live marker", self.audit()[1])
        self.nodes[f"/t/table-{EPOCH}"] = self.nodes.pop(f"/t/table-{INC}")
        self.assertEqual(self.audit(), (0, ""))

    def test_retained_drops(self):
        # A live table and two earlier incarnations at the same path.
        self.assertEqual(self.audit(expect_retained_drops=True), (0, ""))
        self.assertTrue(self.output.getvalue().startswith("retained incarnations=0 objects=0 bytes=0\n"))
        retained = []
        for inc in ("d" * 32, "e" * 32):
            self.nodes[f"/root/dropped_tables/{inc}"] = self.nodes[f"/root/tables/{INC}"].replace(INC, inc)
            marker = TABLE.replace(INC, inc)
            self.objects[marker] = self.objects[TABLE].replace(INC.encode(), inc.encode())
            retained += [(inc, marker), (inc, self.put_end(inc))]
        data = f"00/{inc}/{CREATOR}/i9/0"
        self.objects[data] = b"old"
        retained.append((inc, data))
        self.assertIn(f"orphan {data}", self.audit()[1])
        self.assertNotIn("retained", self.output.getvalue())
        self.assertEqual(self.audit(expect_retained_drops=True), (0, ""))
        total = sum(len(self.objects[key]) for _, key in retained)
        self.assertEqual(
            self.output.getvalue().splitlines(),
            [f"not deleted {owner} {key} bytes={len(self.objects[key])}" for owner, key in sorted(retained)]
            + [
                f"retained incarnations=2 objects=5 bytes={total}",
                "tables=3 parts=1 refs=0 objects=7 uploads=0 errors=0",
            ],
        )
        for extra in (
            "01" + data[2:],
            data + "0",
            data.replace(inc, "f" * 32),
            data.replace(CREATOR, EPOCH),
            BLOB.replace("i0", "i1"),
            marker + ".extra",
        ):
            with self.subTest(extra=extra), patch.dict(self.objects, {extra: b"x"}):
                self.assertIn(f"orphan {extra}", self.audit(expect_retained_drops=True)[1])
        for key in (data.replace("i9", f"i{1 << 64}"), data[:-1] + str(1 << 64)):
            with patch.dict(self.objects, {key: b"x"}), self.assertRaisesRegex(ValueError, "out of range"):
                self.audit(expect_retained_drops=True)
        self.assertIn("orphan multipart", self.audit(expect_retained_drops=True, upload=data)[1])
        self.objects.pop(BLOB)
        self.assertIn("missing blob", self.audit(expect_retained_drops=True)[1])

    def test_retention_requires_completed_drop(self):
        for option in ({"gc_seconds": 1}, {"allow_waiting": True}):
            with self.assertRaisesRegex(ValueError, "expected retention"):
                self.audit(expect_retained_drops=True, **option)
        self.nodes[f"/root/dropped_tables/{INC}"] = self.nodes.pop(f"/root/tables/{INC}")
        self.assertIn("live marker", self.audit(expect_retained_drops=True)[1])
        self.nodes.pop(f"/t/table-{INC}")
        with (
            patch.dict(self.nodes, {f"/t/dropping-{INC}": IDENTITY}),
            self.assertRaisesRegex(ValueError, "unfinished"),
        ):
            self.audit(expect_retained_drops=True)
        self.remove_table()
        with patch.dict(self.objects, {TABLE: self.objects[TABLE].replace(EPOCH.encode(), CREATOR.encode())}):
            with self.assertRaisesRegex(ValueError, "identity mismatch"):
                self.audit(expect_retained_drops=True)
        self.objects.pop(TABLE)
        self.assertIn("orphan", self.audit(expect_retained_drops=True)[1])
        self.objects.pop(BLOB)
        self.assertIn("missing table marker", self.audit(expect_retained_drops=True)[1])

    def test_join_after_cleaning(self):
        self.nodes.pop("/t/parts/p_1_1_1")
        self.objects.pop(BLOB)
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{UID}\t1\t4\nvoid: p\t1\t1\n"
        )
        self.nodes["/t/log/log-0000000003"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 2\n"
        )
        self.nodes["/t/cleaning"] = f"uid: {UID}\n"
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 3\nresolved: 2\t0\t0\t0\n"
        self.nodes[f"/t/epochs/{INC}"] = (
            f"replica: s\nserver: {EPOCH}\nhost: host\nsupported layout: 1\ncreated: 1\nsession timeout: 30000\n"
        )
        self.nodes[f"/t/epochs/{INC}/alive"] = b""
        self.nodes["/t/members/s"] = f"epoch: {INC}\nserver: {EPOCH}\ntable uuid: {'e' * 32}\n"
        position = f"/t/epochs/{INC}/position"
        self.nodes[position] = "writes: 0\napplied: -1\nresolved: 0\t0\t0\t0\n"
        self.assertIn("cleaning undrained", self.audit()[1])
        joined = {f"/t/epochs/{INC}{child}": 2 for child in ("", "/alive", "/position")}
        self.assertEqual(self.audit(creation_ids=joined), (0, ""))
        with patch.dict(self.nodes, {position: self.nodes[position].replace("applied: -1", "applied: 0")}):
            self.assertIn("cleaning undrained", self.audit(creation_ids=joined)[1])
        self.nodes[position] += "in use: 2\n"
        self.assertIn("cleaning undrained", self.audit(creation_ids=joined)[1])

    def test_gc_age(self):
        self.nodes.pop("/t/parts/p_1_1_1")
        log = "/t/log/log-0000000001"
        self.nodes[log] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{UID}\t1\t4\nvoid: p\t1\t1\n"
        )
        pos = f"/t/epochs/{EPOCH}/position"
        self.assertEqual(self.audit(age=120, gc_seconds=60), (0, ""))
        self.nodes[pos] = self.nodes[pos].replace("applied: 0", "applied: 1")
        with patch.dict(self.nodes, {pos: self.nodes[pos] + "in use: 1\n"}):
            self.assertEqual(self.audit(age=120, gc_seconds=60), (0, ""))
        self.assertIn("reclaimable remove", self.audit(age=120, gc_seconds=60)[1])
        self.nodes[log] = self.nodes[log].split("remove:")[0].replace("type: drop", "type: empty")
        self.nodes[f"/t/retired/{UID}"] = f"uid: {UID}\nname: p_1_1_1\nown blobs: 1\nown bytes: 4\n"
        self.assertIn("reclaimable retired", self.audit(age=120, gc_seconds=60)[1])
        self.assertEqual(self.audit(age=120), (0, ""))
        self.objects["stray"] = b"data"
        for age in (0, 60):
            self.assertEqual(self.audit(age=age, object_age=age, gc_seconds=60), (0, ""))
        for age in (-1, 61):
            errors = self.audit(age=age, object_age=age, gc_seconds=60)[1]
            self.assertIn("reclaimable retired", errors)
            self.assertIn("orphan stray", errors)

    def test_keeper_numbers(self):
        epoch = f"/t/epochs/{EPOCH}"
        position = epoch + "/position"
        for value in ("x", "-1", "01", str(1 << 64)):
            for field, initial in (("writes", "0"), ("resolved", "1")):
                data = self.nodes[position].replace(f"{field}: {initial}", f"{field}: {value}")
                with (
                    self.subTest(field=field, value=value),
                    patch.dict(self.nodes, {position: data}),
                    self.assertRaises(ValueError),
                ):
                    self.audit()
        for value in ("x", "-1", "01", str(1 << 63)):
            for path, data in (
                (epoch, self.nodes[epoch].replace("created: 1", "created: " + value)),
                (f"/t/closed_epochs/{CREATOR}", f"created: {value}\n"),
                ("/t/block_numbers/p", f"base: {value}\n"),
                (position, self.nodes[position] + f"in use: {value}\n"),
            ):
                with (
                    self.subTest(path=path, value=value),
                    patch.dict(self.nodes, {path: data}),
                    self.assertRaises(ValueError),
                ):
                    self.audit()
            marker = self.objects[TABLE].replace(b"created: 1", b"created: " + value.encode())
            with (
                self.subTest(marker=marker),
                patch.dict(self.objects, {TABLE: marker}),
                self.assertRaises(ValueError),
            ):
                self.audit()

    def turn_recovery_on(self):
        """The table was created with recovery, and has one insert with a token. Returns the name of its first state."""
        archive = pack_insert("token: p_7\n")
        part = PART.replace("own bytes: 4", f"own bytes: {len(archive)}").replace("\t4\t", f"\t{len(archive)}\t")
        part = part.replace(HASH, siphash128(archive[:1]))
        entry = self.nodes["/t/log/log-0000000001"].replace(PART, part)
        first = f"first-0000000001-{0:020d}-{'7' * 32}"
        self.metadata_version = 0
        self.nodes |= {
            "/t/format": "layout version: 1\nfeature: recovery\n",
            "/t/recovery": f"generation: 1\nstate: on\nposition: 0\nid: {CREATOR}-f0\n",
            "/t/columns": b"a UInt64",
            "/t/closed_epochs": f"epoch: {CREATOR}\n",
            "/t/parts/p_1_1_1": part,
            "/t/log/log-0000000001": entry + "token: p_7\n",
            "/t/deduplication_hashes/p_7": f"name: p_1_1_1\nuid: {UID}\nblock: 1\n",
        }
        schema = SCHEMA.decode().replace("\n", "\\n")
        self.objects |= {
            BLOB: archive,
            f"recovery_index/{zlib.crc32(b'/t'):08x}/{INC}": encode("path: /t\nend\n"),
            f"recovery/{INC}/start-0000000001": encode(f"first: {first}\n"),
            f"recovery/{INC}/{first}": sealed(
                encode(
                    f"incarnation: {INC}\nfeature: recovery\ngeneration: 1\nposition: 0\nid: {CREATOR}-f0\nmetadata version: 0\n"
                    f"metadata: {schema}\ncolumns: a UInt64\nnext: 0\ntoken window: 10000\nepoch: {CREATOR}\tclosed\t0\nend\n"
                )
            ),
        }
        return first

    def test_proof_of_a_killed_create(self):
        inc = "9" * 32
        name = f"scratch-{'8' * 32}"
        proof = f"recovery/{inc}/{name}"
        with patch.dict(self.objects, {proof: b"first"}):
            status, text = self.audit()
            self.assertEqual(status, 0, text)
            self.assertIn(f"unfinished CREATE {inc} before its first object {proof}\n", self.output.getvalue())

            # Only what such a `CREATE` can leave. Everything else with the same incarnation is a fault, and the proof, too.
            for key in (
                f"recovery/{inc}/scratch-{'7' * 32}",
                f"recovery/{inc}/first-0000000001-{0:020d}-{'7' * 32}",
                f"recovery/{inc}/end",
                f"recovery/{inc}/unknown",
                f"recovery_index/{zlib.crc32(b'/t'):08x}/{inc}",
                f"00/{inc}/{EPOCH}/i0/0",
            ):
                with self.subTest(key=key), patch.dict(self.objects, {key: b"x"}):
                    status, text = self.audit()
                    self.assertEqual(status, 1, text)
                    self.assertIn(f"orphan {proof}", text)
                    self.assertIn(f"orphan {key}", text)
        for key, content in ((proof, b"longer"), (f"recovery/{inc}/scratch-x", b"first")):
            with self.subTest(key=key, content=content), patch.dict(self.objects, {key: content}):
                status, text = self.audit()
                self.assertEqual(status, 1, text)
                self.assertIn(f"orphan {key}", text)

    def test_recovery_objects(self):
        first = self.turn_recovery_on()
        directory = f"recovery/{INC}/"
        start = f"{directory}start-0000000001"
        self.assertEqual(self.audit(), (0, ""))

        # They belong to nobody if the table does not have the feature.
        with patch.dict(self.nodes, {"/t/format": "layout version: 1\n", "/t/recovery": self.recovery_off}):
            self.assertIn(f"orphan {directory}{first}", self.audit()[1])

        # The state of a server that was slower, and a proof that was interrupted.
        for name in (first.replace("7" * 32, "8" * 32), f"scratch-{'8' * 32}"):
            with (
                self.subTest(name=name),
                patch.dict(self.objects, {directory + name: self.objects[directory + first]}),
            ):
                self.assertEqual(self.audit()[0], 0)
        for name in (
            "start-0000000002",
            "first-0000000001-00000000000000000001-" + "8" * 32,
            "scratch-x",
            "delta-0000000002-00000000000000000000",
            "generation-0000000002",
            "unknown",
        ):
            with self.subTest(name=name), patch.dict(self.objects, {directory + name: b"x"}):
                self.assertIn(f"orphan {directory}{name}", self.audit()[1])

        for name, message in ((first, "missing first state"), ("start-0000000001", "missing start")):
            objects = {key: value for key, value in self.objects.items() if key != directory + name}
            with self.subTest(missing=name), patch.dict(self.objects, objects, clear=True):
                self.assertIn(message, self.audit()[1])

        state = self.objects[directory + first]
        # Without the last line, a cut state would look like the one of a smaller table.
        for size in (len(state) - 1, len(state) - len("end\n"), state.index(b"checksum: "), state.index(b"epoch: ")):
            with (
                self.subTest(size=size),
                patch.dict(self.objects, {directory + first: state[:size]}),
                self.assertRaises(ValueError),
            ):
                self.audit()
        for before, after, key in (
            (f"incarnation: {INC}", f"incarnation: {EPOCH}", "incarnation"),
            ("position: 0", "position: 1", "position"),
            (f"id: {CREATOR}", f"id: {EPOCH}", "id"),
            ("a UInt64", "a UInt32", "columns"),
            ("mode: 0", "mode: 1", "metadata"),
            ("closed\t0", "open\t0", "epoch"),
            ("closed\t0", "closed\t1", "epoch"),
            ("next: 0", "next: 1", "next"),
            ("next: 0\n", f"next: 0\ncommitted: {UID}\n", "committed"),
            ("next: 0\n", f"next: 0\nsegments: 1\npart: p_1_1_1\t{UID}\t0\n", "part"),
            ("feature: recovery\n", "", "feature"),
        ):
            changed = altered(state, (before.encode(), after.encode()))
            self.assertNotEqual(state, changed)
            with self.subTest(after=after), patch.dict(self.objects, {directory + first: changed}):
                is_schema = key in ("columns", "metadata")
                expected = f"other {key} of {INC} in Keeper" if is_schema else f"wrong {key} in the first state"
                self.assertIn(expected, self.audit()[1])
        for key, data in (
            (start, encode("first: base\n")),
            (directory + first, altered(state, (b"columns", b"x"))),
            (directory + first, altered(state, (b"recovery", b"future"))),
        ):
            with self.subTest(data=data), patch.dict(self.objects, {key: data}), self.assertRaises(ValueError):
                self.audit()

    def test_recovery_state(self):
        self.turn_recovery_on()
        node = self.nodes["/t/recovery"]
        for before, after, message in (
            (f"id: {CREATOR}", f"id: {EPOCH}", "has not created it"),
            ("state: on", "state: starting", "before recovery is on"),
        ):
            with self.subTest(after=after), patch.dict(self.nodes, {"/t/recovery": node.replace(before, after)}):
                self.assertIn(message, self.audit()[1])
        for data in (
            self.recovery_off,
            node.replace("state: on", "state: stopping"),
            node.replace("generation: 1", "generation: 2"),
            node.replace("position: 0", "position: 01"),
            node.split("id:")[0],
        ):
            with (
                self.subTest(data=data),
                patch.dict(self.nodes, {"/t/recovery": data}),
                self.assertRaises(ValueError),
            ):
                self.audit()
        with patch.dict(self.nodes, {"/t/recovery": node.replace("position: 0", "position: 1")}):
            self.assertIn(f"recovery of {INC} is at 1, but its chain has the ends [0]", self.audit()[1])
        with patch.dict(self.nodes, {"/t/replaced": "generation: 2\n"}), self.assertRaises(ValueError):
            self.audit()

    def test_recovery_holds_the_log(self):
        """An entry that is not in the object storage yet has to stay, although every replica has applied it."""
        self.turn_recovery_on()
        one, two = "/t/log/log-0000000001", "/t/log/log-0000000002"
        size = len(self.objects[BLOB])
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes.pop("/t/deduplication_hashes/p_7")
        self.nodes[two] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"remove: p_1_1_1\t{UID}\t1\t{size}\nvoid: p\t0\t1\n"
        )
        self.nodes["/t/block_numbers/p"] += "void: 0\t1\n"
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 2\nresolved: 1\t0\t0\t0\n"
        self.assertEqual(self.audit(), (0, ""))
        # Nobody needs entry 0 any more, because the first state contains it.
        with patch.dict(self.nodes):
            self.nodes.pop(one)
            self.assertEqual(self.audit(), (1, "log gap above 0 in /t"))
        with patch.dict(self.nodes, {"/t/cleaning": f"uid: {UID}\n"}):
            self.assertEqual(self.audit(), (1, "cleaning undrained entry 2 of /t"))
        # Such objects are no garbage, no matter how old they are.
        self.assertEqual(self.audit(gc_seconds=10, age=20, object_age=20), (0, ""))
        # Without recovery all of this is allowed.
        off = {"/t/format": "layout version: 1\n", "/t/recovery": self.recovery_off}
        others = {key for key in self.objects if key.startswith("recovery") and key != TABLE}
        with patch.dict(self.nodes, off), patch.dict(self.objects):
            for key in others:
                self.objects.pop(key)
            self.assertIn("reclaimable", self.audit(gc_seconds=10, age=20, object_age=20)[1])
            with patch.dict(self.nodes, {"/t/cleaning": f"uid: {UID}\n"}):
                self.assertEqual(self.audit(), (0, ""))
            self.nodes.pop(one)
            self.assertEqual(self.audit(), (0, ""))

    def write_deltas(self):
        """Entry 1 inserts, 2 drops, 3 inserts again. One delta has the first entry, the other one the rest."""
        self.turn_recovery_on()
        log = "/t/log/log-000000000"
        size = len(self.objects[BLOB])
        uid = UID.replace("-i0", "-i1")
        blob = BLOB.replace("/i0/", "/i1/")
        part = (
            self.nodes.pop("/t/parts/p_1_1_1").replace("p_1_1_1", "p_2_2_1").replace(UID, uid).replace(BLOB, blob)
        )
        self.nodes.pop("/t/deduplication_hashes/p_7")
        common = "resolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
        self.nodes |= {
            f"{log}2": f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\n{common}remove: p_1_1_1\t{UID}\t1\t{size}\nvoid: p\t0\t1\n",
            f"{log}3": f"type: insert\nepoch: {EPOCH}\nid: {uid}\n{common}add: p_2_2_1\n{part}\n",
            "/t/parts/p_2_2_1": part,
            f"/t/epochs/{EPOCH}/position": "writes: 1\napplied: 3\nresolved: 2\t0\t0\t0\n",
            "/t/recovery": f"generation: 1\nstate: on\nposition: 3\nid: {uid}\n",
        }
        self.nodes["/t/block_numbers/p"] += "void: 0\t1\n"
        self.objects[blob] = pack_insert("")
        # The archive is shorter without its token.
        shorter = len(self.objects[blob])
        for path in (f"{log}3", "/t/parts/p_2_2_1"):
            text = self.nodes[path].replace(f"own bytes: {size}", f"own bytes: {shorter}")
            self.nodes[path] = text.replace(f"\t{size}\tdata", f"\t{shorter}\tdata")
        texts = {seq: encode(self.nodes[f"{log}{seq}"]) for seq in (1, 2, 3)}
        self.put_delta(f"{CREATOR}-f0", {1: texts[1]})
        self.put_delta(UID, {2: texts[2], 3: texts[3]})
        return texts

    def put_delta(self, from_id, texts):
        sizes = "".join(f"entry: {seq}\t{len(text)}\n" for seq, text in texts.items())
        path = f"recovery/{INC}/delta-0000000001-{min(texts) - 1:020d}"
        self.objects[path] = (
            sealed(encode(f"from id: {from_id}\nto: {max(texts)}\n{sizes}") + b"\n" + b"".join(texts.values()), b"")
        )
        return path

    def test_recovery_chain(self):
        texts = self.write_deltas()
        recovery = self.nodes["/t/recovery"]
        logs = [f"/t/log/log-000000000{seq}" for seq in range(4)]
        first, second = (f"recovery/{INC}/delta-0000000001-{start:020d}" for start in (0, 1))
        self.assertEqual(self.audit(), (0, ""))
        # The log can be trimmed up to the position, and the deltas still have to lead to the same parts.
        with patch.dict(self.nodes), patch.dict(self.objects):
            self.nodes.pop(logs[1])
            self.assertEqual(self.audit(), (0, ""))
            self.nodes.pop(logs[2])
            self.objects.pop(BLOB)
            self.assertEqual(self.audit(), (0, ""))
            changed = texts[2].split(b"remove: ")[0] + b"void: p\t0\t1\n"
            self.put_delta(UID, {2: changed, 3: texts[3]})
            self.assertEqual(
                self.audit(), (1, f"{UID} of {INC} is missing in Keeper, compared with the chain of its recovery")
            )
            self.put_delta(
                UID, {2: texts[2].replace(UID.encode(), UID.replace("-i0", "-i5").encode()), 3: texts[3]}
            )
            self.assertIn("removes", self.audit()[1])

            # Entry 3 takes a part that entry 2 has attached as if it were detached.
            def attach(number):
                clone = f"{EPOCH}-c{number}"
                text = texts[1].replace(b"type: insert", b"type: attach").replace(b"token: p_7\n", b"")
                text = text.replace(UID.encode(), clone.encode()).replace(b"/i0/", f"/c{number}/".encode())
                return text.replace(b"p_1_1_1", f"p_{number + 5}_{number + 5}_1".encode())

            size = texts[2].split(b"\t1\t")[1].split(b"\n")[0].decode()
            taken = attach(1) + f"remove: p_5_5_1\t{EPOCH}-c0\t1\t{size}\n".encode()
            self.put_delta(UID, {2: attach(0), 3: taken})
            self.assertIn(
                f"entry 3 removes {EPOCH}-c0, which the chain of {INC} does not have there", self.audit()[1]
            )
            close = (
                texts[2].replace(b"type: drop", b"type: close epoch").split(b"remove: ")[0]
                + b"closed: "
                + b"d" * 32
                + b"\n"
            )
            self.put_delta(UID, {2: close, 3: texts[3]})
            self.assertIn(f"epochs ['{'d' * 32}'] of {INC} are closed only in the chain", self.audit()[1])
            other = texts[3].replace(b"rows: 1", b"rows: 2")
            self.put_delta(UID, {2: texts[2], 3: other})
            self.assertIn("is not the one in the log", self.audit()[1])
            self.assertIn("is different, compared", self.audit()[1])
        # A writer has stopped before it moved the position.
        behind = f"generation: 1\nstate: on\nposition: 1\nid: {UID}\n"
        with patch.dict(self.nodes, {"/t/recovery": behind}):
            self.assertEqual(self.audit(), (0, ""))
            self.nodes.pop(logs[2])
            self.assertIn(f"entries [2] of {INC} are in a delta, but not in the log", self.audit()[1])
        for text, message in (
            (
                f"generation: 1\nstate: on\nposition: 0\nid: {CREATOR}-f0\n",
                "is at 0, but its chain has the ends [1, 3]",
            ),
            (recovery.replace("position: 3", "position: 2"), "is at 2, but its chain has the ends [1, 3]"),
            (recovery.replace("-i1", "-i2"), f"is at {EPOCH}-i2, but its chain has {EPOCH}-i1 there"),
            (recovery.replace("state: on", "state: starting"), "before recovery is on"),
        ):
            with self.subTest(message=message), patch.dict(self.nodes, {"/t/recovery": text}):
                self.assertIn(message, self.audit()[1])
        with patch.dict(self.nodes, {"/t/closed_epochs": f"epoch: {'d' * 32}\n"}):
            self.assertIn(f"begins with {CREATOR}-f0, which has not created the table", self.audit()[1])

    def put_base(self, position, last_id, parts, ident="5" * 32, segments=None, change=lambda text: text):
        """Parts are pairs of a kind and a record. Without `segments` all of them are in one."""
        name = f"0000000001-{position:020d}-{ident}"
        rows, records = "", {}
        for (kind, text), segment in zip(parts, segments or [0] * len(parts), strict=True):
            fields = dict(
                line.split(": ", 1) for line in text.splitlines() if line.startswith(("uid: ", "name: "))
            )
            pair = (fields["name"], fields["uid"]) if kind == "part" else (fields["uid"], fields["name"])
            rows += f"{kind}: {pair[0]}\t{pair[1]}\t{segment}\n"
            records[segment] = records.get(segment, "") + f"part: {fields['uid']}\n{text}\n"
        for segment, text in records.items():
            self.objects[f"recovery/{INC}/segment-{name}-{segment}"] = sealed(encode(text + "end\n"))
        schema = SCHEMA.decode().replace("\n", "\\n")
        path = f"recovery/{INC}/base-{name}"
        text = change(
            f"incarnation: {INC}\nfeature: recovery\ngeneration: 1\nposition: {position}\nid: {last_id}\nmetadata version: 0\n"
            f"metadata: {schema}\ncolumns: a UInt64\nnext: 0\ntoken window: 10000\n"
            + (f"segments: {len(records)}\n" if records else "")
            + f"partition: p\t2\n{rows}epoch: {CREATOR}\tclosed\t0\nepoch: {EPOCH}\topen\t1\nend\n"
        )
        self.objects[path] = sealed(encode(text))
        return path

    def recover(self):
        """The Keeper of the table was lost, and the table was recovered as NEXT under another one, before anybody has written."""
        self.turn_recovery_on()
        self.put_delta(f"{CREATOR}-f0", {1: encode(self.nodes["/t/log/log-0000000001"])})
        size = len(self.objects[BLOB])
        clone = f"{WRITER}-c0"
        part = self.nodes["/t/parts/p_1_1_1"].replace(f"uid: {UID}", f"uid: {clone}").replace("own blobs: 1", "own blobs: 0")
        part = part.replace(f"own bytes: {size}", "own bytes: 0") + f"dep: {UID}\t{INC}\t1\t{size}\n"
        name = f"first-0000000001-{0:020d}-{'6' * 32}"
        schema = SCHEMA.decode().replace("\n", "\\n")
        common = f"metadata: {schema}\ncolumns: a UInt64\nmetadata version: 0\ncreated: 5\nreplica: r9\n"
        identity = IDENTITY.replace(INC, NEXT).replace(EPOCH, NEXT_ROOT)
        lost, own = f"recovery/{INC}/", f"recovery/{NEXT}/"
        self.objects |= {
            f"{lost}generation-0000000001": encode("decision: closed\n"),
            f"{lost}end": encode(f"decision: successor\nroot id: {NEXT_ROOT}\nsuccessor: {NEXT}\n"),
            f"{lost}attempt-{NEXT}": encode(f"root id: {NEXT_ROOT}\n"),
            f"recovery_cross/{EPOCH}/alive": b"",
            f"recovery_cross/{NEXT_ROOT}/alive": b"",
            f"recovery_index/{zlib.crc32(b'/t'):08x}/{NEXT}": encode("path: /t\nend\n"),
            f"{own}table": encode(identity + "root: /root\nT: /t\ncreated: 5\n"),
            f"{own}predecessors": encode(f"predecessor: {INC}\t{EPOCH}\t1\nend\n"),
            f"{own}start-0000000001": encode(f"first: {name}\n"),
            f"{own}segment-{name.removeprefix('first-')}-0": sealed(encode(f"part: {clone}\n{part}\nend\n")),
            f"{own}{name}": sealed(
                encode(
                    f"incarnation: {NEXT}\nfeature: recovery\ngeneration: 1\nposition: 0\nid: {AUTHOR}-f0\n{common}next: 0\n"
                    "token window: 10000\n"
                    f"segments: 1\npartition: p\t2\npart: p_1_1_1\t{clone}\t0\ntoken: p_7\tp_1_1_1\t{UID}\t1\n"
                    f"epoch: {AUTHOR}\tclosed\t0\nepoch: {WRITER}\tclosed\t0\nend\n"
                )
            ),
        }
        member = self.nodes[f"/t/epochs/{EPOCH}"]
        keep = "/t/format", "/t/columns", "/t/metadata", "/t/mutations", "/t/block_numbers/p", "/t/jobs/p", "/t/cleaning"
        registry = self.nodes[f"/root/tables/{INC}"].replace(INC, NEXT).replace(EPOCH, NEXT_ROOT)
        self.nodes = {path: self.nodes[path] for path in keep} | {
            "/root/id": f"root id: {NEXT_ROOT}\n",
            f"/root/tables/{NEXT}": registry,
            f"/root/refs/{UID}": "",
            f"/root/refs/{UID}/{clone}": f"T: /t\nincarnation: {NEXT}\nown blobs: 1\nown bytes: {size}\n",
            f"/t/table-{NEXT}": identity + "root: /root\n",
            "/t/recovery": f"generation: 1\nstate: on\nposition: 0\nid: {AUTHOR}-f0\n",
            "/t/closed_epochs": "",
            f"/t/closed_epochs/{AUTHOR}": "created: 5\n",
            f"/t/closed_epochs/{WRITER}": "created: 5\n",
            "/t/deduplication_hashes/p_7": f"name: p_1_1_1\nuid: {UID}\nblock: 1\n",
            "/t/parts/p_1_1_1": part,
            "/t/log/log-0000000000": (
                f"type: recovered\nepoch: {AUTHOR}\nid: {AUTHOR}-f0\nresolved: 0\t0\t0\t0\n{common}first: {name}\n"
            ),
            "/t/members/r9": f"epoch: {JOINED}\nserver: {INC}\ntable uuid: {'d' * 32}\n",
            f"/t/epochs/{JOINED}": member.replace("replica: r\n", "replica: r9\n"),
            f"/t/epochs/{JOINED}/alive": b"",
            f"/t/epochs/{JOINED}/position": "writes: 0\napplied: 0\nresolved: 0\t0\t0\t0\n",
        }
        return lost, own + name

    def audit_recovered(self, times=None):
        # The tokens are there before the table, and the objects of the lost one before the recovery.
        times = {f"recovery/{INC}/generation-0000000001": 10} | (times or {})
        return self.audit(creation_ids={"/t/deduplication_hashes/p_7": 0}, times=times)

    def check_mutations_taken_over(self, first):
        """The part of block 1 is gone. Only a mutation in the first state for this block can be the reason."""
        lost = "no part or void for token blocks [1] in /t/p"
        reason = "no part for token blocks [1] in /t/p, a mutation"
        head = "format version: 1\ncreate time: 2027-01-01 00:00:00\nsource replica: r\nblock numbers count: "
        for blocks, is_reason in (
            (["1\np\t2\n"], True),
            (["2\no\t1\np\t7\n"], True),
            (["1\np\t2\n", "1\np\t1\n"], True),
            (["1\np\t1\n"], False),
            (["1\no\t7\n"], False),
            (["0\n"], False),
        ):
            texts = [f"{head}{numbers}commands: (DELETE WHERE a = 1)\nalter version: -1" for numbers in blocks]
            escaped = [text.replace("\n", "\\n").replace("\t", "\\t") for text in texts]
            mutations = "".join(f"mutation: {number:010d}\t{text}\n" for number, text in enumerate(escaped))
            changed = altered(self.objects[first], (b"\npartition: p", f"\n{mutations}partition: p".encode()))
            with self.subTest(blocks=blocks), patch.dict(self.objects, {first: changed}):
                errors = self.audit_recovered()[1]
                (self.assertNotIn if is_reason else self.assertIn)(lost, errors)
                (self.assertIn if is_reason else self.assertNotIn)(reason, self.output.getvalue())
        # An unknown text must not switch the rule off.
        unknown = b"\nmutation: 0000000000\tcommands: DELETE\\n\npartition: p"
        changed = altered(self.objects[first], (b"\npartition: p", unknown))
        with patch.dict(self.objects, {first: changed}):
            self.assertRaisesRegex(Exception, "invalid 'commands: DELETE", self.audit_recovered)

    def test_blocks_of_mutations_taken_over(self):
        """A finished mutation stays in the state for a while. It does not excuse a part that has it already."""
        delete, mark = "DELETE WHERE a = 1", "UPDATE _row_exists = 0 WHERE a = 1"
        for name, rows, ends, block, expected, *other in (
            ("p_1_1_0_2", 10, [2], 1, "printed", mark),
            ("p_3_3_0_4", 10, [2], 3, "error", mark),
            ("p_1_1_0", 10, [2], 1, "printed"),
            ("p_1_1_0_2", 10, [2], 1, "error"),
            ("p_1_1_0_2", 10, [2, 5], 1, "printed"),
            ("p_1_1_0_2", 0, [2], 1, "printed"),
            ("p_1_1_0", 0, [], 1, "printed"),
            ("p_1_5_1_7", 10, [2, 4, 7], 3, "error"),
            ("p_1_5_1_7", 10, [2, 4, 8], 3, "printed"),
            ("p_3_3_0", 10, [2], 3, "error"),
            ("p_1_1_0", 10, [], 1, "error"),
            ("p_2_2_0", 10, [], 1, "nothing"),
        ):
            head = "format version: 1\ncreate time: 2027-01-01 00:00:00\nsource replica: r\nblock numbers count: "
            command = other[0] if other else delete
            mutations = [(str(end), f"{head}1\np\t{end}\ncommands: ({command})") for end in ends]
            audit = Audit.__new__(Audit)
            audit.errors = []
            part = SimpleNamespace(info=part_name(name), metadata={"rows": str(rows)})
            audit.first_states = {INC: ({"mutation": mutations}, {UID: ("parts", part)})}
            audit.older_tokens = {INC: [("/t", "p", {block})]}
            sub_test = self.subTest(name=name, rows=rows, ends=ends, command=command)
            with sub_test, redirect_stdout(StringIO()) as output:
                audit.check_older_tokens(INC)
                found = "error" if audit.errors else "printed" if output.getvalue() else "nothing"
                self.assertEqual(found, expected)

    def test_recovered_table(self):
        lost, first = self.recover()
        self.assertEqual(self.audit_recovered(), (0, ""))
        self.assertNotIn("not compared", self.output.getvalue())
        self.assertNotIn("sign of life", self.output.getvalue())
        segment = first.replace("first-", "segment-") + "-0"
        clone = f"{WRITER}-c0"

        # Each object of the lost table that something still needs.
        for key, message in (
            (BLOB, f"{INC}/{UID} of a lost table has 0 of 1 blobs"),
            (f"{lost}end", f"missing end of {INC}, which was recovered as {NEXT}"),
            (f"{lost}generation-0000000001", f"{INC} was recovered, but its generation is not closed"),
            (f"{lost}start-0000000001", f"missing start of the recovery of {INC}"),
            (f"recovery_index/{zlib.crc32(b'/t'):08x}/{INC}", f"missing entry of {INC} in the index by path"),
            (f"recovery_index/{zlib.crc32(b'/t'):08x}/{NEXT}", f"missing entry of {NEXT} in the index by path"),
        ):
            objects = {path: data for path, data in self.objects.items() if path != key}
            with self.subTest(missing=key), patch.dict(self.objects, objects, clear=True):
                self.assertIn(message, self.audit_recovered()[1])

        for key, before, after, message in (
            (f"{lost}end", f"successor: {NEXT}", f"successor: {EPOCH}", "says something else"),
            (f"{lost}end", f"root id: {NEXT_ROOT}", f"root id: {EPOCH}", "says something else"),
            (first, "created: 5", "created: 6", f"entry 0 of {NEXT} is not the one of"),
            (first, "next: 0", "next: 1", f"other next in the first state of {NEXT}"),
            (first, "feature: recovery\n", "", f"other features in the first state of {NEXT}"),
            (segment, "rows: 1", "rows: 2", f"p_1_1_1 was in parts of {INC}, but the first state of {NEXT} does not have it"),
        ):
            changed = altered(self.objects[key], (before.encode(), after.encode()))
            self.assertNotEqual(changed, self.objects[key])
            with self.subTest(key=key, after=after), patch.dict(self.objects, {key: changed}):
                self.assertIn(message, self.audit_recovered()[1])

        # The lost table had one more part, which the recovery has forgotten.
        with patch.dict(self.objects):
            uid = UID.replace("-i0", "-i1")
            text = encode(
                f"type: insert\nepoch: {EPOCH}\nid: {uid}\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 1\nadd: p_2_2_0\n"
                + PART.replace(UID, uid).replace("p_1_1_1", "p_2_2_0").replace("/i0/", "/i1/")
                + "\n"
            )
            self.put_delta(UID, {2: text})
            self.assertIn(f"p_2_2_0 was in parts of {INC}, but the first state of {NEXT} does not have it", self.audit_recovered()[1])

        # The token of an insert whose rows the lost table had deleted, and the one of a part that is in the first state.
        token = f"name: p_0_0_0\nuid: {EPOCH}-i7\nblock: 0\n"
        with patch.dict(self.nodes, {"/t/deduplication_hashes/p_8": token}):
            tokens = {"/t/deduplication_hashes/p_7": 0, "/t/deduplication_hashes/p_8": 0}
            known = altered(self.objects[first], (b"\nepoch: " + AUTHOR.encode(), f"\ntoken: p_8\tp_0_0_0\t{EPOCH}-i7\t0\nepoch: {AUTHOR}".encode()))
            with patch.dict(self.objects, {first: known}):
                self.assertEqual(self.audit(creation_ids=tokens), (0, ""))
        nodes = {path: data for path, data in self.nodes.items() if path != "/t/parts/p_1_1_1"}
        with patch.dict(self.nodes, nodes, clear=True):
            self.assertIn("no part or void for token blocks [1] in /t/p", self.audit_recovered()[1])
            self.check_mutations_taken_over(first)

        # Only the nodes of the table were lost, so its root still has a reference of it.
        with patch.dict(self.nodes, {f"/root/refs/{UID}/{EPOCH}-c9": f"T: /t\nincarnation: {INC}\nown blobs: 1\nown bytes: 4\n"}):
            self.assertEqual(self.audit_recovered(), (0, ""))
            self.assertIn("pending reference", self.output.getvalue())
        with patch.dict(self.nodes, {f"/root/refs/{UID}/{EPOCH}-c9": f"T: /t\nincarnation: {NEXT}\nown blobs: 1\nown bytes: 4\n"}):
            self.assertIn("reference mismatch", self.audit_recovered()[1])

        # Another recovery of the same table was slower. Nobody needs its objects.
        other = "0" * 31 + "1"
        with patch.dict(self.objects):
            for key in (f"recovery/{NEXT}/table", f"recovery/{NEXT}/predecessors", first):
                self.objects[key.replace(NEXT, other)] = self.objects[key].replace(NEXT.encode(), other.encode())
            copy = f"00/{other}/{WRITER}/c1/0"
            self.objects[copy] = self.objects[BLOB]
            self.assertEqual(self.audit_recovered(), (0, ""))
            self.assertIn(f"lost attempt {other}", self.output.getvalue())
            self.assertIn(f"pending copy of a lost attempt {copy}", self.output.getvalue())
            # A recovery writes nothing else.
            insert = copy.replace("/c1/", "/i1/")
            self.objects[insert] = self.objects[BLOB]
            self.assertIn(f"orphan {insert}", self.audit_recovered()[1])
        # Without the lost table as its predecessor, it is a table that nobody knows.
        with patch.dict(self.objects):
            for key in (f"recovery/{NEXT}/table", first):
                self.objects[key.replace(NEXT, other)] = self.objects[key].replace(NEXT.encode(), other.encode())
            self.assertIn(f"orphan {first.replace(NEXT, other)}", self.audit_recovered()[1])
        with patch.dict(self.nodes, {f"/root/refs/{UID}/{clone}": f"T: /t\nincarnation: {INC}\nown blobs: 1\nown bytes: 4\n"}):
            self.assertIn("reference mismatch", self.audit_recovered()[1])

    def test_inserts_that_are_not_offered(self):
        """A confirmed insert that is newer than the state would be gone, and nobody would notice it."""
        self.recover()
        uid = UID.replace("-i0", "-i1")
        blob = BLOB.replace("/i0/", "/i1/")
        archive = self.objects[BLOB]
        data = blob.removesuffix("0") + "1"

        def manifest(size=4, files=(("a.bin", 0),), owner=uid):
            blobs = "".join(f"blob: {blob.removesuffix('0')}{index}\t{size}\t{path}\n" for path, index in files)
            return {data: encode(f"uid: {owner}\n{blobs}file: insert_tokens.txt\t0\n\n")}

        message = f"{INC} had 1 finished inserts with {{}} objects and {{}} bytes of {WRITTEN} that are not in its chain, but the first state of {NEXT} offers only 0: {uid}"
        for name, objects, expected in (
            ("packed", {blob: archive}, message.format(1, len(archive))),
            ("full", {blob: b"data"} | manifest(), message.format(2, 4)),
            ("packed with a manifest", {blob: archive} | manifest(len(archive), (("data.packed", 0),)), message.format(2, len(archive))),
            # The client has no answer to these.
            ("cut archive", {blob: archive[:20]}, ""),
            ("archive without its end", {blob: pack({"insert_tokens.txt": b"", "data.bin": b"data"})[:-1]}, ""),
            ("archive with something behind its end", {blob: archive + b"x"}, ""),
            ("no manifest", {blob: b"data"}, ""),
            ("archive of a projection", {blob: pack({"data.bin": b"x"})}, ""),
            # The server names these as damaged.
            ("missing object", manifest(), ""),
            ("wrong size", {blob: b"data"} | manifest(size=5), ""),
            ("wrong owner", {blob: b"data"} | manifest(owner=UID), ""),
            ("object of another insert", {blob: b"data", data: manifest()[data].replace(blob.encode(), BLOB.encode())}, ""),
        ):
            with self.subTest(name=name), patch.dict(self.objects, objects):
                status, found = self.audit_recovered()
                self.assertEqual((status, found), (1, expected) if expected else (0, ""))
                self.assertEqual("which has not finished or is damaged" in self.output.getvalue(), not expected)
        # Of two inserts, one is offered.
        with patch.dict(self.objects, {blob: archive, blob.replace("/i1/", "/i2/"): archive}):
            self.assertIn(f"{INC} had 2 finished inserts", self.audit_recovered()[1])
            # The recovery had closed the table before.
            self.assertIn(f"{INC} had 1 finished inserts", self.audit_recovered(times={blob: 10})[1])
            self.assertIn("which has finished after the recovery began", self.output.getvalue())

    def test_unconfirmed_parts(self):
        """An insert was newer than the state of the lost table."""
        _, first = self.recover()
        uid, copy = f"{WRITER}-c1", f"00/{NEXT}/{WRITER}/c1/0"
        self.objects |= {copy: self.objects[BLOB], BLOB.replace("/i0/", "/i1/"): self.objects[BLOB]}
        size = len(self.objects[BLOB])
        part = self.nodes["/t/parts/p_1_1_1"].split("dep: ")[0].replace(f"{WRITER}-c0", uid).replace("p_1_1_1", "p_3_3_0")
        part = part.replace("own blobs: 0", "own blobs: 1").replace("own bytes: 0", f"own bytes: {size}").replace(BLOB, copy)
        part += f"unconfirmed: open\t{WRITTEN}\n"
        self.nodes[f"/t/detached/{uid}"] = part
        self.nodes["/t/block_numbers/p"] = self.nodes["/t/block_numbers/p"].replace("base: 3", "base: 4")
        segment = first.replace("first-", "segment-") + "-0"

        def add(text, name="p_3_3_0", kind="detached"):
            row = f"part: {name}\t{uid}\t0\n" if kind == "part" else f"detached: {uid}\t{name}\t0\n"
            return {
                segment: altered(self.objects[segment], extra=f"part: {uid}\n{text}\n".encode()),
                first: altered(
                    self.objects[first], (b"partition: p\t2", b"partition: p\t3"), (b"token: ", row.encode() + b"token: ")
                ),
            }

        # Written after an `ALTER` that was lost.
        newer = part.replace("metadata version: 0", "metadata version: 9").replace(f"open\t{WRITTEN}\n", f"open\t{WRITTEN}\t0\n")
        with patch.dict(self.objects, add(newer)), patch.dict(self.nodes, {f"/t/detached/{uid}": newer}):
            self.assertEqual(self.audit_recovered(), (0, ""))
        for wrong in (newer.replace(f"open\t{WRITTEN}\t0\n", f"open\t{WRITTEN}\n"), newer.replace(f"open\t{WRITTEN}\t0\n", f"open\t{WRITTEN}\t8\n")):
            with patch.dict(self.objects, add(wrong)), patch.dict(self.nodes, {f"/t/detached/{uid}": wrong}):
                self.assertIn(f"p_3_3_0 does not say that {INC} had the metadata version 0", self.audit_recovered()[1])
        with patch.dict(self.objects, add(part)):
            self.assertEqual(self.audit_recovered(), (0, ""))
            # The offered one is another insert of the same size.
            lost = f"{INC} had 1 finished inserts with 1 objects and {size} bytes of {WRITTEN - 1} that are not in its chain"
            self.assertIn(lost, self.audit_recovered(times={BLOB.replace("/i0/", "/i1/"): -1})[1])
            with patch.dict(self.objects):
                del self.objects[copy]
                self.assertIn(f"missing blob {NEXT}/{uid} index=0, found 0/1", self.audit_recovered()[1])
            with patch.dict(self.nodes):
                self.nodes["/t/parts/p_3_3_0"] = self.nodes.pop(f"/t/detached/{uid}")
                with self.assertRaisesRegex(ValueError, "unconfirmed part /t/parts/p_3_3_0"):
                    self.audit_recovered()

            # Another server has recovered the table too, and was slower.
            slower = "e" * 32
            for epoch, kind, order, is_expected in (
                (slower, "c", {"closed": 1, "published": 2}, True),
                # A server that had joined the table has died while it detached a part.
                (slower, "c", {"closed": 2, "published": 1}, False),
                # No recovery writes such an object.
                (slower, "i", {"closed": 1, "published": 2}, False),
                # The one whose state counts has copied something that is not in this state.
                (WRITER, "c", {"closed": 1, "published": 2}, False),
            ):
                left = f"00/{NEXT}/{epoch}/{kind}7/0"
                closed = f"/t/closed_epochs/{epoch}"
                ids = {"/t/deduplication_hashes/p_7": 0, closed: order["closed"], f"/t/table-{NEXT}": order["published"]}
                with self.subTest(epoch=epoch, kind=kind, order=order), patch.dict(self.nodes, {closed: "created: 5\n"}):
                    with patch.dict(self.objects, {left: self.objects[BLOB]}):
                        status, found = self.audit(creation_ids=ids)
                    self.assertEqual((status, f"orphan {left}" in found), (0, False) if is_expected else (1, True), found)
                    self.assertEqual(f"pending copy of a slower recovery {left}" in self.output.getvalue(), is_expected)
        old = part.replace("p_3_3_0", "p_1_1_0")
        with patch.dict(self.objects, add(old, "p_1_1_0")), patch.dict(self.nodes, {f"/t/detached/{uid}": old}):
            self.assertIn(f"unconfirmed p_1_1_0 is in detached of the first state of {NEXT}", self.audit_recovered()[1])
        # Without the key, it is a part that the lost table did not have.
        plain = part.replace(f"unconfirmed: open\t{WRITTEN}\n", "")
        with patch.dict(self.objects, add(plain)), patch.dict(self.nodes, {f"/t/detached/{uid}": plain}):
            self.assertIn(f"p_3_3_0 is in detached of the first state of {NEXT}, but {INC} did not have it", self.audit_recovered()[1])

        for status in ("closed", "duplicate"):
            read_part(lines(encode(part.replace("unconfirmed: open", f"unconfirmed: {status}"))))
        for before, after in (
            ("unconfirmed: open", "unconfirmed: perhaps"),
            (f"open\t{WRITTEN}\n", f"open\t{WRITTEN}\t0\n"),
            (f"open\t{WRITTEN}\n", "open\n"),
            ("p_3_3_0", "p_3_4_0"),
            ("p_3_3_0", "p_3_3_1"),
            ("-c1\n", "-m1\n"),
            ("unconfirmed: ", f"dep: {UID}\t{INC}\t1\t4\nunconfirmed: "),
        ):
            changed = part.replace(before, after)
            self.assertNotEqual(changed, part)
            with self.subTest(after=after), self.assertRaises(ValueError):
                read_part(lines(encode(changed)))

        # The next recovery makes a clone, and only marks an insert that was repeated since.
        clone = part.replace(uid, f"{AUTHOR}-c1").replace("own blobs: 1", "own blobs: 0").replace(f"own bytes: {size}", "own bytes: 0")
        clone = clone.replace("unconfirmed: ", f"dep: {uid}\t{NEXT}\t1\t{size}\nunconfirmed: ")
        schema = {"metadata": "", "columns": "", "metadata version": 0, "features": []}
        state = {"metadata": "", "columns": "", "metadata version": "0", "next": "0", "mutation": [], "feature": []}
        for before, after, is_expected in (
            ("open", "open", True),
            ("open", "duplicate", True),
            ("duplicate", "duplicate", True),
            ("open", "closed", False),
            ("duplicate", "open", False),
        ):
            old = read_part(lines(encode(part.replace("unconfirmed: open", f"unconfirmed: {before}"))))
            new = read_part(lines(encode(clone.replace("unconfirmed: open", f"unconfirmed: {after}"))))
            audit = SimpleNamespace(
                final_states={NEXT: ({uid: ("detached", old)}, schema, {})}, first_states={INC: (state, {f"{AUTHOR}-c1": ("detached", new)})}, errors=[]
            )
            with self.subTest(before=before, after=after):
                Audit.compare_with_successor(audit, NEXT, INC)
                wrong = f"unconfirmed p_3_3_0 was {before} in {NEXT}, but is {after} in the first state of {INC}"
                self.assertEqual(audit.errors, [] if is_expected else [wrong])

    def test_recovery_bases(self):
        texts = self.write_deltas()
        directory = f"recovery/{INC}/"
        first = next(path for path in self.objects if path.startswith(f"{directory}first-"))
        deltas = [f"{directory}delta-0000000001-{start:020d}" for start in (0, 1)]
        old = texts[1].decode().split("add: p_1_1_1\n")[1].split("\n\n")[0] + "\n"
        new = self.nodes["/t/parts/p_2_2_1"].removeprefix("format version: 1\n")
        last_id = UID.replace("-i0", "-i1")

        with patch.dict(self.objects):
            self.put_base(1, UID, [("part", old)])
            self.assertEqual(self.audit(), (0, ""))
            for path in (first, deltas[0]):
                self.objects.pop(path)
                self.assertEqual(self.audit(), (0, ""))
            # The rest of the chain is still needed.
            with patch.dict(self.objects):
                self.objects.pop(deltas[1])
                self.assertIn("is at 3, but its chain has the ends [1]", self.audit()[1])
            # The state before the next base is a second copy, with everything since then.
            older = f"{directory}base-0000000001-{1:020d}-{'5' * 32}"
            self.put_base(3, last_id, [("part", new)])
            self.assertEqual(self.audit(), (0, ""))
            segment = older.replace("base-", "segment-") + "-0"
            for path, message in ((deltas[1], "there is no delta after 1"), (segment, f"missing {segment.removeprefix(directory)}")):
                with self.subTest(message=message), patch.dict(self.objects):
                    self.objects.pop(path)
                    self.assertIn(message, self.audit()[1])
            with patch.dict(self.objects):
                self.put_delta(UID, {2: texts[2]})
                self.assertIn("there is no delta after 2", self.audit()[1])
            with patch.dict(self.objects):
                self.put_delta(UID + "1", {2: texts[2], 3: texts[3]})
                self.assertIn(f"follows {UID}1, but the second copy has {UID} there", self.audit()[1])
            with patch.dict(self.objects):
                self.put_base(3, last_id + "1", [("part", new)])
                self.assertIn(f"its deltas lead to 3 with the id {last_id}", self.audit()[1])
            # A base that arrives late counts as the second copy if it is newer. Of what is older, anything can be missing.
            with patch.dict(self.objects):
                middle = read_log(texts[2], 2).id
                self.put_base(2, middle, [("part", old)], "7" * 32)
                self.assertIn("there is no delta after 2", self.audit()[1])
                self.put_delta(middle, {3: texts[3]})
                self.objects.pop(segment)
                self.objects.pop(deltas[1])
                self.assertEqual(self.audit(), (0, ""))
            # Without a state before it, all of this is ignored. A slow server has written the delta again, with an earlier end.
            self.objects.pop(older)
            self.objects.pop(segment)
            self.objects[f"{directory}segment-0000000001-{2:020d}-{'8' * 32}-7"] = b"cut"
            self.put_delta(UID, {2: texts[2]})
            self.assertEqual(self.audit(), (0, ""))
            with patch.dict(self.nodes, {"/t/recovery": f"generation: 1\nstate: on\nposition: 1\nid: {UID}\n"}):
                self.assertIn("is at 1, but its chain has the ends [3]", self.audit()[1])
            # The log below the base can be gone.
            with patch.dict(self.nodes), patch.dict(self.objects):
                for seq in (1, 2):
                    self.nodes.pop(f"/t/log/log-000000000{seq}")
                self.objects.pop(BLOB)
                self.assertEqual(self.audit(), (0, ""))

        with patch.dict(self.objects):
            self.objects.pop(deltas[1])
            self.objects.pop(first)
            good = self.put_base(3, last_id, [("part", new)])
            segment = good.replace("base-", "segment-") + "-0"
            self.assertEqual(self.audit(), (0, ""))
            # A slow server has written its segments and not its base yet, or its base with another window for tokens.
            for ident in ("4" * 32, "6" * 32):
                with self.subTest(ident=ident), patch.dict(self.objects):
                    self.objects[segment.replace("5" * 32, ident)] = self.objects[segment]
                    self.assertEqual(self.audit(), (0, ""))
                    window = lambda text: text.replace("token window: 10000", "token window: 5")
                    self.put_base(3, last_id, [("part", new)], ident, change=window)
                    self.assertEqual(self.audit(), (0, ""))
                    self.put_base(3, last_id, [("part", new.replace("rows: 1", "rows: 2"))], ident)
                    answer = self.audit()[1]
                    self.assertIn("have different parts", answer)
                    # Only the one with the smaller id counts.
                    self.assertEqual("is different, compared with the chain" in answer, ident < "5")
                    self.put_base(3, last_id + "1", [("part", new)], ident)
                    self.assertIn("have a different id", self.audit()[1])
            with patch.dict(self.objects, {segment.replace(f"{3:020d}", f"{4:020d}"): b"cut"}):
                self.assertIn("is not at an end of the chain", self.audit()[1])
            for changes, message in (
                ({segment: None}, f"missing {segment.removeprefix(directory)}"),
                ({segment[:-1] + "1": self.objects[segment]}, "does not know"),
            ):
                with self.subTest(message=message), patch.dict(self.objects):
                    self.objects |= changes
                    if self.objects[segment] is None:
                        self.objects.pop(segment)
                    self.assertIn(message, self.audit()[1])

            clone = new.replace("p_2_2_1", "p_9_9_1").replace("-i1", "-c9").replace("/i1/", "/c9/")
            both = [("part", new), ("detached", clone)]
            row = f"part: p_2_2_1\t{last_id}\t0\n"
            for parts, segments, change, message in (
                ([], None, None, f"{last_id} of {INC} is only in Keeper"),
                (both, None, None, f"{EPOCH}-c9 of {INC} is missing in Keeper"),
                (both, [0, 1], lambda text: text.replace(row, row.replace("\t0", "\t1")), "is not in its segment"),
                (
                    both[:1],
                    None,
                    lambda text: text.replace(row, row.replace("p_2_2_1", "p_2_2_0")),
                    "is not in its segment",
                ),
                (both[:1], None, lambda text: text.replace(row, ""), "but not in the base"),
                (
                    both[:1],
                    None,
                    lambda text: text.replace("partition: p\t2", "partition: p\t1"),
                    "has no block number",
                ),
                (both[:1], None, lambda text: text.replace("partition: p\t2\n", ""), "has no block number"),
                (both[:1], None, lambda text: text.replace("position: 3", "position: 2"), "wrong position in"),
                (
                    both[:1],
                    None,
                    lambda text: text.replace("generation: 1", "generation: 2"),
                    "wrong generation in",
                ),
                (both[:1], None, lambda text: text.replace(INC, "9" * 32), "wrong incarnation in"),
                (both[:1], None, lambda text: text.replace("a UInt64", "a UInt32"), "other columns of"),
                (
                    both[:1],
                    None,
                    lambda text: text.replace(f"{EPOCH}\topen", f"{EPOCH}\tclosed"),
                    "are closed only in the chain",
                ),
            ):
                with self.subTest(message=message), patch.dict(self.objects):
                    self.put_base(3, last_id, parts, segments=segments, change=change or (lambda text: text))
                    self.assertIn(message, self.audit()[1])
            data, records = self.objects[good], self.objects[segment]
            for path, changed in (
                (good, data[:-4]),
                (good, data[:-1]),
                (segment, records[:-4]),
                (segment, sealed(encode("end\n"))),
                (segment, altered(records, (b"part: ", b"add: "))),
                (segment, altered(records, (b"part: " + last_id.encode(), b"part: " + UID.encode()))),
                (segment, altered(records, extra=b"part: " + records.split(b"part: ", 1)[1].split(b"checksum: ")[0])),
                (segment, records.replace(b"rows: 1", b"rows: 2")),
                (good, data.replace(b"a UInt64", b"b UInt64")),
            ):
                with self.subTest(size=len(changed)), patch.dict(self.objects, {path: changed}):
                    with self.assertRaises(ValueError):
                        self.audit()

    def test_recovery_of_mutations(self):
        """Entry 4 is a mutation, 5 an `ALTER` with another one, and 6 removes the first one."""
        self.write_deltas()
        log = "/t/log/log-000000000"
        last_id = UID.replace("-i0", "-i1")
        schema = SCHEMA.decode().replace("\n", "\\n")
        entries = {
            4: ("mutation", "mutation: 0000000000\tcommands: DELETE\\n\n"),
            5: (
                "alter",
                f"metadata: {schema}\ncolumns: a UInt32\nmetadata version: 1\nmutation: 0000000001\tcommands: ALTER\\n\n",
            ),
            6: ("forget mutation", "forget mutation: 0000000000\n"),
        }
        for seq, (kind, text) in entries.items():
            self.nodes[f"{log}{seq}"] = (
                f"type: {kind}\nepoch: {EPOCH}\nid: {EPOCH}-f{seq}\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 2\n{text}"
            )
        self.nodes |= {
            "/t/columns": b"a UInt32",
            "/t/mutations": "next: 2\naltered: 1\n",
            "/t/mutations/0000000001": b"commands: ALTER\n",
            f"/t/epochs/{EPOCH}/position": "writes: 1\napplied: 6\nresolved: 2\t0\t0\t0\n",
            "/t/recovery": f"generation: 1\nstate: on\nposition: 6\nid: {EPOCH}-f6\n",
        }
        self.metadata_version = 1
        self.put_delta(last_id, {seq: encode(self.nodes[f"{log}{seq}"]) for seq in entries})
        self.assertEqual(self.audit(), (0, ""))

        for nodes, message in (
            ({"/t/mutations": "next: 3\naltered: 1\n"}, "other next of"),
            ({"/t/mutations": "next: 2\n"}, "other altered of"),
            ({"/t/mutations/0000000001": b"commands: DELETE\n"}, "other mutations of"),
            ({"/t/mutations/0000000000": b"commands: DELETE\n"}, "other mutations of"),
            ({"/t/columns": b"a UInt64"}, "other columns of"),
        ):
            with self.subTest(nodes=nodes), patch.dict(self.nodes, nodes):
                self.assertIn(f"{message} {INC} in Keeper than in the chain", self.audit()[1])
        with patch.dict(self.nodes):
            self.nodes.pop("/t/mutations/0000000001")
            self.assertIn("other mutations of", self.audit()[1])
        with patch.object(self, "metadata_version", 2):
            self.assertIn("other metadata version of", self.audit()[1])

        # The same from a base instead of the entries.
        part = self.nodes["/t/parts/p_2_2_1"].removeprefix("format version: 1\n")
        before = "metadata version: 0", "columns: a UInt64", "next: 0\n"
        after = "metadata version: 1", "columns: a UInt32", "next: 2\naltered: 1\nmutation: 0000000001\tcommands: ALTER\\n\n"

        def change(text):
            for old, new in zip(before, after, strict=True):
                self.assertIn(old, text)
                text = text.replace(old, new)
            return text

        with patch.dict(self.objects):
            self.put_base(6, f"{EPOCH}-f6", [("part", part)], change=change)
            self.assertEqual(self.audit(), (0, ""))
        for old, new, message in (
            ("next: 2", "next: 3", "other next of"),
            ("altered: 1\n", "", "other altered of"),
            ("commands: ALTER", "commands: DELETE", "other mutations of"),
            ("metadata version: 1", "metadata version: 2", "other metadata version of"),
            ("feature: recovery\n", "", "other features of"),
        ):
            with self.subTest(message=message), patch.dict(self.objects):
                self.put_base(6, f"{EPOCH}-f6", [("part", part)], change=lambda text: change(text).replace(old, new))
                self.assertIn(message, self.audit()[1])
        # A base that does not know the mutation that a later entry removes.
        with patch.dict(self.objects):
            self.put_base(3, last_id, [("part", part)])
            self.assertEqual(self.audit(), (0, ""))
            path = next(path for path in self.objects if "/delta-" in path and path.endswith("3"))
            with patch.dict(self.nodes):
                self.nodes[f"{log}6"] = self.nodes[f"{log}6"].replace("0000000000", "0000000007")
                self.objects.pop(path)
                self.put_delta(last_id, {seq: encode(self.nodes[f"{log}{seq}"]) for seq in entries})
                self.assertIn("entry 6 removes the mutation 0000000007", self.audit()[1])

    def test_recovery_features(self):
        """The first lightweight update adds its feature to Keeper, and then its entry adds it to what a recovery restores."""
        self.write_deltas()
        with_updates = self.nodes["/t/format"] + "feature: lightweight updates\n"
        # An update that has failed after the first step.
        with patch.dict(self.nodes, {"/t/format": with_updates}):
            self.assertEqual(self.audit(), (0, ""))

        partition = f"patch-{'e' * 32}-p"
        name, uid, key = f"{partition}_0_0_0_3", EPOCH + "-u0", BLOB.replace("/i0/", "/u0/")
        part = PART.replace("p_1_1_1", name).replace(UID, uid).replace(BLOB, key)
        self.objects[key] = b"data"
        self.nodes |= {
            f"/t/jobs/{partition}": b"",
            f"/t/block_numbers/{partition}": "base: 0\n",
            f"/t/parts/{name}": part,
            "/t/log/log-0000000004": (
                f"type: update\nepoch: {EPOCH}\nid: {EPOCH}-f4\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
                f"add: {name}\n{part}\n"
            ),
        }
        with patch.dict(self.nodes, {"/t/format": with_updates}):
            self.assertEqual(self.audit(), (0, ""))
        message = self.audit()[1]
        self.assertIn("patch partitions without the feature", message)
        self.assertIn(f"other features of {INC}", message)

        # A recovery from a state without the feature would let older servers read the rows without their updates.
        self.nodes |= {
            "/t/format": with_updates,
            "/t/recovery": f"generation: 1\nstate: on\nposition: 4\nid: {EPOCH}-f4\n",
        }
        parts = [("part", text.removeprefix("format version: 1\n")) for text in (self.nodes["/t/parts/p_2_2_1"], part)]
        # The older state and the deltas have to lead to the base, too, with the same features.
        self.put_delta(UID.replace("-i0", "-i1"), {4: encode(self.nodes["/t/log/log-0000000004"])})
        feature = "feature: recovery\n"
        with patch.dict(self.objects):
            self.put_base(4, f"{EPOCH}-f4", parts, change=lambda text: text.replace(feature, feature + "feature: lightweight updates\n"))
            self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.objects):
            self.put_base(4, f"{EPOCH}-f4", parts)
            with self.assertRaisesRegex(ValueError, "without the feature"):
                self.audit()

    def test_recovery_of_dropped_tables(self):
        """What the chain says about a dropped table has to be the whole table, and its blobs have to be there."""
        texts = self.write_deltas()
        index, end = f"recovery_index/{zlib.crc32(b'/t'):08x}/{INC}", f"recovery/{INC}/end"
        last = BLOB.replace("/i0/", "/i1/")
        with patch.dict(self.objects):
            self.put_end()
            self.assertIn(f"{INC} is still there, but {end} says dropped", self.audit()[1])
        with patch.dict(self.objects):
            self.objects.pop(index)
            self.assertIn(f"missing entry of {INC} in the index by path", self.audit()[1])

        self.nodes[f"/root/dropped_tables/{INC}"] = self.nodes.pop(f"/root/tables/{INC}")
        self.remove_table()
        self.assertEqual(
            self.audit(expect_retained_drops=True), (1, f"missing end of the recovery of {INC}, which was dropped")
        )
        # Any other object of the recovery is enough to know that the table had it.
        others = [index] + [p for p in self.objects if p.startswith(f"recovery/{INC}/") and not p.endswith("/table")]
        self.assertGreater(len(others), 2)
        for kept in others:
            with self.subTest(kept=kept), patch.dict(self.objects):
                for path in others:
                    if path != kept:
                        self.objects.pop(path)
                self.assertIn("missing end of the recovery", self.audit()[1])
        self.put_end()
        self.assertEqual(self.audit(expect_retained_drops=True), (0, ""))
        self.assertNotIn("not in the chain", self.output.getvalue())
        for path in (index, end):
            self.assertIn(f"not deleted {INC} {path} ", self.output.getvalue())

        old = texts[1].decode().split("add: p_1_1_1\n")[1].split("\n\n")[0] + "\n"
        new = texts[3].decode().split("add: p_2_2_1\n")[1].split("\n\n")[0] + "\n"
        uid = UID.replace("-i0", "-i1")
        delta = f"recovery/{INC}/delta-0000000001-{1:020d}"
        start = f"recovery/{INC}/start-0000000001"
        at_drop = f"p_2_2_1 was in parts of {INC} at its drop, but {uid} has"
        other = "9" * 32
        for changes, message in (
            ({last: None}, f"{at_drop} 0 of 1 blobs"),
            ({last: self.objects[last] + b"x"}, f"{at_drop} wrong total bytes"),
            ({last[:-1] + "1": b"x"}, f"{at_drop} 2 of 1 blobs"),
            ({last: None, last[:-1] + "1": self.objects[last]}, f"{at_drop} 1 of 1 blobs"),
            ({start: None}, f"missing start of the recovery of {INC}"),
            ({index: None}, f"missing entry of {INC} in the index by path"),
            ({path: None for path in self.objects if re.match(f"recovery/{INC}/[^te]", path)}, "missing start"),
            ({index: encode("path: /u\nend\n")}, "is for /u, but the table is /t"),
            (
                {index: None, f"recovery_index/00000000/{INC}": self.objects[index]},
                "is for /t, but the table is /t",
            ),
            ({f"recovery_index/{zlib.crc32(b'/t'):08x}/{other}": self.objects[index]}, "orphan recovery_index/"),
            (
                {end: encode(f"decision: successor\nroot id: {EPOCH}\nsuccessor: {other}\n")},
                "was dropped, but",
            ),
            ({end: encode(f"decision: dropped\nroot id: {other}\n")}, "was written for another root"),
        ):
            with self.subTest(message=message), patch.dict(self.objects, changes):
                for path in [path for path, data in self.objects.items() if data is None]:
                    self.objects.pop(path)
                self.assertIn(message, self.audit(expect_retained_drops=True)[1])
        # The blobs of what was removed before are of no interest. Those that the chain does not know may be of a failed insert.
        for path, line in ((BLOB, ""), (delta, f"not in the chain of dropped {INC}: {uid}")):
            with self.subTest(path=path), patch.dict(self.objects):
                self.objects.pop(path)
                self.assertEqual(self.audit(expect_retained_drops=True), (0, ""))
                self.assertIn(line, self.output.getvalue())
        # The same with a base, and with a part that uses blobs of another one that is not there any more.
        clone = new.replace("p_2_2_1", "p_9_9_1").replace(uid, f"{EPOCH}-c9")
        clone = "".join(
            "own blobs: 0\n"
            if line.startswith("own blobs: ")
            else "own bytes: 0\n"
            if line.startswith("own bytes: ")
            else line
            for line in clone.splitlines(keepends=True)
        )
        size = len(self.objects[last])
        clone += f"dep: {uid}\t{INC}\t1\t{size}\ndep: {EPOCH}-i7\t{other}\t1\t4\n"
        with patch.dict(self.objects):
            self.put_base(3, uid, [("detached", clone)])
            self.assertEqual(self.audit(expect_retained_drops=True), (0, ""))
            self.objects.pop(last)
            self.assertIn(
                f"p_9_9_1 was in detached of {INC} at its drop, but {uid} has 0 of 1",
                self.audit(expect_retained_drops=True)[1],
            )
        with patch.dict(self.objects):
            self.put_base(1, UID, [("part", old)])
            self.objects.pop(BLOB)
            self.assertEqual(self.audit(expect_retained_drops=True), (0, ""))
            self.objects.pop(delta)
            self.assertIn(
                f"p_1_1_1 was in parts of {INC} at its drop, but {UID} has 0 of 1",
                self.audit(expect_retained_drops=True)[1],
            )

        # Without the option, the blobs may be deleted already. But if some are left, another table has to use them.
        gone = f"{at_drop} 0 of 1 blobs"
        with patch.dict(self.objects):
            self.objects.pop(last)
            self.assertIn(gone, self.audit(gc_seconds=10)[1])
            self.objects.pop(BLOB)
            self.assertEqual(self.audit(), (0, ""))
            self.assertIn(gone, self.audit(expect_retained_drops=True)[1])
        with patch.dict(self.objects):
            self.objects.pop(delta)
            self.put_base(3, uid, [("part", new), ("part", new.replace("p_2_2_1", "p_3_3_1").replace(uid, f"{EPOCH}-i2"))])
            self.assertIn(f"{EPOCH}-i2 has 0 of 1", self.audit(gc_seconds=10)[1])

        data = self.objects[index]
        for path, changed in (
            (index, data[:-4]),
            (index, data[:-1]),
            (index, encode("end\n")),
            (index, encode("path: /t\nxxx\n")),
            (end, encode(f"decision: closed\nroot id: {EPOCH}\n")),
            (end, encode(f"decision: dropped\nroot id: {EPOCH}\nsuccessor: {other}\n")),
            (end, encode(f"decision: successor\nroot id: {EPOCH}\n")),
            (end, encode("decision: dropped\nroot id: x\n")),
            (end, encode("decision: dropped\n")),
        ):
            with self.subTest(path=path, size=len(changed)), patch.dict(self.objects, {path: changed}):
                with self.assertRaises(ValueError):
                    self.audit(expect_retained_drops=True)

    def test_released_table(self):
        """The lost table is in `dropped_tables`, and its blobs go, except for those that the recovered table uses."""
        lost, first = self.recover()
        node = f"/root/dropped_tables/{INC}"
        text = self.nodes[f"/root/tables/{NEXT}"].replace(NEXT, INC).replace(NEXT_ROOT, EPOCH)
        self.nodes[node] = text + "foreign: 1\n"
        self.assertEqual(self.audit_recovered(), (0, ""))
        for changed, message in (
            (text, f"registry identity mismatch {INC}"),
            (text + "foreign: 2\n", f"unexpected foreign of {INC}"),
            (text + "foreign: 1\nreturnable: 1\n", "both foreign and returnable"),
            (text.replace("shards: 1", "shards: 2") + "foreign: 1\n", f"identity mismatch for the released {INC}"),
        ):
            with self.subTest(registry=changed), patch.dict(self.nodes, {node: changed}), self.assertRaisesRegex(ValueError, message):
                self.audit_recovered()
        with patch.dict(self.objects):
            self.objects.pop(BLOB)
            self.assertIn(f"{INC}/{UID} of a lost table has 0 of 1 blobs", self.audit_recovered()[1])

        # Whoever cleans the owner removes the references of tables that are gone.
        unknown = "0" * 31 + "2"
        for owner, holder, message in ((UID, unknown, ""), (UID, INC, ""), (f"{unknown}-i0", unknown, "reference mismatch"), (UID, NEXT, "reference mismatch")):
            path = f"/root/refs/{owner}/{EPOCH}-c9"
            reference = f"T: /t\nincarnation: {holder}\nown blobs: 1\nown bytes: 4\n"
            with self.subTest(owner=owner, holder=holder), patch.dict(self.nodes, {f"/root/refs/{owner}": "", path: reference}):
                self.assertIn(message, self.audit_recovered()[1])
                self.assertEqual("pending reference" in self.output.getvalue(), not message)

        # An attempt that has lost is registered, too.
        other = "0" * 31 + "1"
        attempt = {
            f"recovery/{other}/{name}": self.objects[f"recovery/{NEXT}/{name}"].replace(NEXT.encode(), other.encode())
            for name in ("table", "predecessors")
        }
        with patch.dict(self.objects, attempt), patch.dict(self.nodes, {f"/root/dropped_tables/{other}": text.replace(INC, other) + "foreign: 1\n"}):
            self.assertEqual(self.audit_recovered(), (0, ""))
            self.assertIn(f"released {other}", self.output.getvalue())
        attempt.pop(f"recovery/{other}/table")
        with patch.dict(self.objects, attempt):
            self.assertEqual(self.audit_recovered(), (0, ""))
            self.assertIn(f"permanent recovery/{other}/predecessors", self.output.getvalue())

        # Nothing uses its blobs any more, so everything goes that decides nothing.
        self.objects.pop(f"recovery_index/{zlib.crc32(b'/t'):08x}/{INC}")
        self.assertIn(f"missing entry of {INC} in the index by path", self.audit_recovered()[1])
        self.nodes = {path: data for path, data in self.nodes.items() if not path.startswith(("/t", "/root/tables/", "/root/refs/"))}
        self.nodes[f"/root/dropped_tables/{NEXT}"] = text.replace(INC, NEXT).replace(EPOCH, NEXT_ROOT) + "returnable: 1\n"
        permanent = r"recovery/[^/]+/(end|after-drop|predecessors|attempt-.*|(start|generation)-.*)|recovery_cross/.*"
        self.objects = {path: data for path, data in self.objects.items() if re.fullmatch(permanent, path)}
        end = self.put_end(NEXT, f"decision: dropped\nroot id: {NEXT_ROOT}\n")
        after = f"recovery/{NEXT}/after-drop"
        self.assertIn(f"the objects of {NEXT} were deleted before `after-drop` was written", self.audit()[1])
        self.objects[after] = encode(f"decision: deleted\nroot id: {NEXT_ROOT}\n")
        self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.objects, {after: encode(f"decision: deleted\nroot id: {EPOCH}\n")}), self.assertRaisesRegex(ValueError, "unsupported decision"):
            self.audit()
        self.nodes.pop(node)
        self.nodes.pop(f"/root/dropped_tables/{NEXT}")
        self.objects |= attempt
        self.assertEqual(self.audit(), (0, ""))
        for path in (f"{lost}end", f"{lost}attempt-{NEXT}", end, after, f"recovery/{NEXT}/predecessors", *attempt):
            self.assertIn(f"permanent {path}", self.output.getvalue())
        # The right went on to another root, or the attempt can still win.
        for path, changed in (
            (end, encode(f"decision: dropped\nroot id: {EPOCH}\n")),
            (f"{lost}end", encode(f"decision: successor\nroot id: {NEXT_ROOT}\nsuccessor: {other}\n")),
        ):
            with self.subTest(path=path), patch.dict(self.objects, {path: changed}):
                self.assertIn("orphan", self.audit()[1])

    def test_last_steps_of_dropped_tables(self):
        """When the blobs are gone: the index, the chain, `table`, the node. What was decided stays."""
        self.write_deltas()
        node = f"/root/dropped_tables/{INC}"
        self.nodes[node] = self.nodes.pop(f"/root/tables/{INC}")
        self.remove_table()
        end = self.put_end()
        index, start = f"recovery_index/{zlib.crc32(b'/t'):08x}/{INC}", f"recovery/{INC}/start-0000000001"
        blobs = {path: data for path, data in self.objects.items() if not path.startswith("recovery")}
        self.assertTrue(blobs)
        for path in blobs:
            self.objects.pop(path)
        chain = [path for path in self.objects if path not in (index, start, end, TABLE)]
        self.assertGreater(len(chain), 2)
        self.assertEqual(self.audit(), (0, ""))

        self.objects.pop(index)
        self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.objects, blobs):
            self.assertIn(f"missing entry of {INC} in the index by path", self.audit()[1])
        with patch.dict(self.objects):
            self.objects.pop(start)
            self.assertIn("missing start", self.audit()[1])
        with patch.dict(self.objects):
            self.objects.pop(end)
            self.assertIn("missing end", self.audit()[1])
        late = {path: self.objects.pop(path) for path in chain[1:]}
        self.assertEqual(self.audit(), (0, ""))
        self.assertIn(f"pending {chain[0]}", self.output.getvalue())
        self.objects.pop(chain[0])
        self.assertEqual(self.audit(), (0, ""))

        table = self.objects.pop(TABLE)
        self.assertEqual(self.audit(), (0, ""))
        with patch.dict(self.objects, late):
            self.assertEqual(self.audit(), (0, ""))
            self.assertIn(f"late {chain[1]}", self.output.getvalue())
        with patch.dict(self.objects, blobs):
            self.assertIn("early table marker removal", self.audit()[1])

        self.nodes.pop(node)
        self.assertEqual(self.audit(), (0, ""))
        for path in (start, end):
            self.assertIn(f"permanent {path}", self.output.getvalue())
        alive = f"recovery_cross/{EPOCH}/alive"
        with patch.dict(self.objects, {alive: b""}):
            self.assertEqual(self.audit(), (0, ""))
            self.assertIn(f"sign of life {alive}", self.output.getvalue())
        for changes in (
            {alive: b"x"},
            {f"recovery_cross/{'9' * 32}/alive": b""},
            {start: None},
            {end: None},
            {end: encode(f"decision: successor\nroot id: {EPOCH}\nsuccessor: {'9' * 32}\n")},
            {end: encode(f"decision: dropped\nroot id: {'9' * 32}\n")},
            {TABLE: table},
            blobs,
            late,
            {index: encode("path: /t\nend\n")},
        ):
            with self.subTest(changes=list(changes)), patch.dict(self.objects, changes):
                for path in [path for path, data in self.objects.items() if data is None]:
                    self.objects.pop(path)
                self.assertIn("orphan", self.audit()[1])

    def test_recovery_deltas(self):
        self.write_deltas()
        first, second = (f"recovery/{INC}/delta-0000000001-{start:020d}" for start in (0, 1))
        data = self.objects[second]
        for path, changed, message in (
            (
                second,
                altered(data, (b"from id: " + UID.encode(), b"from id: " + UID.encode() + b"1")),
                "but the chain has",
            ),
            (
                second,
                altered(data, (b"replica: r\ncreated: 2\nremove", b"replica: s\ncreated: 2\nremove")),
                f"entry 2 of {second} is not the one in the log",
            ),
            (second[:-1] + "5", data, "is not in the chain, which ends at 3"),
        ):
            with self.subTest(message=message), patch.dict(self.objects, {path: changed}):
                self.assertNotEqual((path, changed), (second, data))
                self.assertIn(message, self.audit()[1])
        for changed in (
            data[:-1],
            data + b"x",
            data.replace(b"replica: r", b"replica: s"),
            altered(data, (b"to: 3", b"to: 4")),
            altered(data, (b"entry: 3", b"entry: 4"), (b"to: 3", b"to: 4")),
            altered(data, (b"entry: 2", b"entry: 1")),
            sealed(encode(f"from id: {UID}\nto: 1\n") + b"\n", b""),
            self.objects[first],
        ):
            with self.subTest(size=len(changed)), patch.dict(self.objects, {second: changed}):
                self.assertNotEqual(changed, data)
                with self.assertRaises(ValueError):
                    self.audit()
        with patch.dict(self.objects):
            self.objects.pop(first)
            self.assertIn(f"{second} is not in the chain, which ends at 0", self.audit()[1])

    def test_recovery_replaced(self):
        """The generation was closed. The table stands still, and only a join can close the earlier epoch of its replica."""
        texts = self.write_deltas()
        node, log = "/t/replaced", "/t/log/log-0000000004"
        decision = f"recovery/{INC}/generation-0000000001"
        closed = "d" * 32
        self.nodes["/t/closed_epochs"] += f"epoch: {closed}\n"
        with patch.dict(self.objects, {decision: encode("decision: closed\n")}):
            # Nobody on this side has noticed it yet.
            self.assertEqual(self.audit(), (0, ""))
        self.nodes[node] = "generation: 1\n"
        self.assertIn("its generation is not closed", self.audit()[1])
        with patch.dict(self.objects, {decision: encode("decision: disabled\n")}), self.assertRaises(ValueError):
            self.audit()
        self.objects[decision] = encode("decision: closed\n")
        self.assertEqual(self.audit(), (0, ""))
        common = f"epoch: {EPOCH}\nid: {EPOCH}-f4\nresolved: 2\t0\t0\t0\nreplica: r\ncreated: 3\n"
        ids = {node: 3, log: 4}
        self.nodes[log] = f"type: close epoch\n{common}closed: {closed}\n"
        self.assertEqual(self.audit(creation_ids=ids), (0, ""))
        # It was committed before the table was replaced.
        with patch.dict(self.nodes, {log: f"type: empty\n{common}"}):
            self.assertEqual(self.audit(creation_ids={node: 5, log: 4}), (0, ""))
            self.assertIn("commit 4 after /t was replaced", self.audit(creation_ids=ids)[1])
        self.put_delta(UID, {2: texts[2], 3: texts[3], 4: encode(self.nodes[log])})
        self.nodes["/t/recovery"] = f"generation: 1\nstate: on\nposition: 4\nid: {EPOCH}-f4\n"
        self.assertEqual(self.audit(creation_ids={node: 5, log: 4}), (0, ""))
        self.assertIn(
            f"entries [4] of {INC} are in a delta, but were committed after", self.audit(creation_ids=ids)[1]
        )

    def test_recovery_of_inserts(self):
        self.turn_recovery_on()
        archive = self.objects[BLOB]
        tokens = encode("token: p_7\n")
        place = len(archive) - len(tokens), len(tokens)
        for before, after, message in (
            (b"token: p_7", b"token: p_8", "disagrees with its log entry"),
            (b"insert_tokens.txt", b"insert_tokens.bin", "without insert_tokens.txt"),
            (tokens, tokens.replace(b"version: 1", b"version: 2"), "cannot be read"),
            (tokens, tokens.replace(b"token:", b"other:"), "cannot be read"),
            (tokens, tokens[:-1] + b" ", "cannot be read"),
            # Behind the end of the archive, and in its index.
            (struct.pack("<QQ", *place), struct.pack("<QQ", place[0] + 1, place[1]), "outside of its packed archive"),
            (struct.pack("<QQ", *place), struct.pack("<QQ", 8, place[1]), "outside of its packed archive"),
        ):
            with self.subTest(after=after), patch.dict(self.objects, {BLOB: archive.replace(before, after)}):
                self.assertIn(message, self.audit()[1])

        # An insert with a projection: a second archive, and the manifest as the last object.
        projection, manifest = BLOB[:-1] + "1", BLOB[:-1] + "2"
        blobs = f"blob: {BLOB}\t{len(archive)}\tdata.packed\nblob: {projection}\t3\tp.proj/data.packed\n"
        contents = encode(f"uid: {UID}\n{blobs}") + b"\n"
        part = self.nodes["/t/parts/p_1_1_1"]
        several = (
            part.split("own blobs:")[0]
            + f"projection: p\t2\t{siphash128(b'12')}\n"
            + f"own blobs: 3\nown bytes: {len(archive) + 3 + len(contents)}\n{blobs}"
        )
        nodes = {
            "/t/parts/p_1_1_1": several,
            "/t/log/log-0000000001": self.nodes["/t/log/log-0000000001"].replace(part, several),
        }
        with patch.dict(self.nodes, nodes), patch.dict(self.objects, {projection: b"123", manifest: contents}):
            self.assertEqual(self.audit(), (0, ""))
            for changed, message in (
                (contents.replace(b"p.proj", b"q.proj"), "disagrees with the record"),
                (b"x" * len(contents), "is no manifest"),
            ):
                with self.subTest(message=message), patch.dict(self.objects, {manifest: changed}):
                    self.assertIn(message, self.audit()[1])
            self.objects.pop(manifest)
            self.assertIn("missing blob", self.audit()[1])

    def test_packed_file(self):
        files = {"a": b"1", "b" * 100: b"", "c": b"234"}
        for version in (0, 1):
            archive = pack(files, version)
            for name, content in files.items():
                self.assertEqual(packed_file(archive, name), content)
            self.assertIsNone(packed_file(archive, "d"))
            for size in range(len(archive) - 4):
                with self.subTest(version=version, size=size), self.assertRaisesRegex(ValueError, "was cut"):
                    packed_file(archive[:size], "d")
        long = "c" * 300
        self.assertEqual(packed_file(struct.pack("<BQH", 0, 1, 0x02AC) + long.encode() + struct.pack("<QQ", 327, 1) + b"x", long), b"x")
        with self.assertRaisesRegex(ValueError, "unknown version 2"):
            packed_file(pack(files, 2), "a")
        with self.assertRaisesRegex(ValueError, "duplicate file"):
            packed_file(pack(files).replace(b"\x01c", b"\x01a"), "a")

    def test_invalid_keeper_state(self):
        for path, data in (
            ("/t/format", "layout version: 1\nfeature: future\n"),
            ("/t/recovery", "generation: 1\nstate: on\nposition: 0\n"),
            ("/t/block_numbers/p", "base: 1\nvoid: 2\t1\n"),
            ("/root/id", "root id: invalid\n"),
            ("/t/closed_epochs", f"epoch: {EPOCH}\n"),
            ("/t/closed_epochs", f"epoch: {INC}\nepoch: {INC}\n"),
            ("/t/closed_epochs", "epoch: invalid\n"),
            ("/t/cleaning", "uid: invalid\n"),
        ):
            with (
                self.subTest(path=path, data=data),
                patch.dict(self.nodes, {path: data}),
                self.assertRaises(ValueError),
            ):
                self.audit()
        for path in (
            "/root/tables/bad",
            "/root/refs/bad",
            f"/root/refs/{UID}/bad",
            "/t/epochs/bad",
            "/t/closed_epochs/bad",
        ):
            additions = {path: ""}
            if path.startswith("/root/refs/"):
                additions["/root/refs/" + path.split("/")[3]] = ""
            with (
                self.subTest(path=path),
                patch.dict(self.nodes, additions),
                self.assertRaisesRegex(ValueError, "invalid .bad."),
            ):
                self.audit()
        with patch.dict(self.nodes, {"/t/parts/p_2_3_0": PART}), self.assertRaisesRegex(ValueError, "misnamed"):
            self.audit()
        with (
            patch.dict(self.nodes, {f"/t/detached/{UID}": PART}),
            self.assertRaisesRegex(ValueError, "duplicate uid"),
        ):
            self.audit()

    def test_log_bounds(self):
        pos = f"/t/epochs/{EPOCH}/position"
        self.nodes[pos] += "in use: 2\n"
        self.assertIn("missing in-use", self.audit()[1])
        self.nodes[pos] = self.nodes[pos].replace("applied: 0", "applied: 3")
        with self.assertRaisesRegex(ValueError, "position above head"):
            self.audit()
        self.nodes.pop("/t/log/log-0000000001")
        with self.assertRaisesRegex(ValueError, "missing log head"):
            self.audit()

    def test_log_gap_and_join(self):
        log = self.nodes.pop("/t/log/log-0000000001")
        self.nodes["/t/log/log-0000000007"] = log
        self.assertIn("log gap", self.audit()[1])
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 7\nresolved: 1\t0\t0\t0\n"
        self.nodes[f"/t/epochs/{INC}"] = (
            f"replica: s\nserver: {EPOCH}\nhost: host\nsupported layout: 1\ncreated: 1\nsession timeout: 30000\n"
        )
        self.nodes[f"/t/epochs/{INC}/alive"] = b""
        self.nodes["/t/members/s"] = f"epoch: {INC}\nserver: {EPOCH}\ntable uuid: {'e' * 32}\n"
        self.nodes[f"/t/epochs/{INC}/position"] = "writes: 0\napplied: -1\nresolved: 0\t0\t0\t0\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_complete_log(self):
        self.nodes["/t/log/log-0000000000"] = CREATE
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t/log/log-0000000001"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        self.assertIn("no addition", self.audit()[1])
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"remove: p_1_1_1\t{UID}\t1\t4\nvoid: p\t1\t1\n"
        )
        self.assertIn("no addition", self.audit()[1])

    def test_log_author(self):
        create = "/t/log/log-0000000000"
        self.nodes[create] = CREATE.replace(CREATOR, EPOCH)
        self.assertIn("open creation epoch", self.audit()[1])
        self.nodes[create] = CREATE
        self.assertIn("unknown log author", self.audit()[1])
        self.nodes["/t/closed_epochs"] = f"epoch: {CREATOR}\n"
        self.assertEqual(self.audit(), (0, ""))
        closer = "d" * 32
        self.nodes["/t/log/log-0000000002"] = (
            f"type: close epoch\nepoch: {closer}\nid: {closer}-f0\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"closed: {INC}\n"
        )
        self.assertIn("unknown log author", self.audit()[1])
        self.nodes[f"/t/closed_epochs/{closer}"] = "created: 2\n"
        self.assertIn("missing closure", self.audit()[1])
        self.nodes[f"/t/closed_epochs/{INC}"] = "created: 2\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_creation_epoch_never_joins(self):
        self.nodes["/t/log/log-0000000000"] = CREATE
        self.nodes[f"/t/closed_epochs/{CREATOR}"] = "created: 1\n"
        self.nodes["/t/members/s"] = self.nodes["/t/members/r"].replace(EPOCH, CREATOR)
        self.assertIn("registered creation epoch", self.audit()[1])
        self.nodes.pop("/t/members/s")
        self.nodes["/t/log/log-0000000002"] = (
            f"type: empty\nepoch: {CREATOR}\nid: {CREATOR}-f1\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 2\n"
        )
        self.assertIn("write after closure", self.audit()[1])

    def test_log_closure_order(self):
        # A retained closure still constrains later entries across a trimmed gap.
        old = "e" * 32
        self.nodes["/t/closed_epochs"] = f"epoch: {old}\n"
        first = "/t/log/log-9999999999"
        last = "/t/log/log-10000000001"
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 2\napplied: 10000000001\nresolved: 1\t0\t0\t0\n"
        close = (
            f"type: close epoch\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"closed: {old}\n"
        )
        empty = f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 3\n"
        for author in (old, EPOCH):
            self.nodes[first] = close.replace(EPOCH, author)
            self.nodes[last] = empty
            self.assertEqual(self.audit(), (0, ""))
            self.nodes[last] = empty.replace(EPOCH, old)
            self.assertIn("write after closure", self.audit()[1])
            self.nodes[last] = close.replace("-f1", "-f2")
            self.assertIn("repeated closure", self.audit()[1])
        self.nodes.pop(first)
        self.nodes[last] = empty.replace(EPOCH, old)
        self.assertEqual(self.audit(), (0, ""))

    def test_surplus_keys(self):
        for key in ("01" + BLOB[2:], BLOB[:-1] + "1"):
            with self.subTest(key=key), patch.dict(self.objects, {key: b"extra"}):
                self.assertIn(f"orphan {key}", self.audit()[1])

    def test_reused_name_or_uid(self):
        log = self.nodes["/t/log/log-0000000001"]
        later = "/t/log/log-0000000002"
        self.nodes[later] = log.replace("p_1_1_1", "p_2_2_1")
        with self.assertRaisesRegex(ValueError, "uid reused"):
            self.audit()
        self.nodes[later] = log.replace("-i0", "-i1")
        with self.assertRaisesRegex(ValueError, "name reused"):
            self.audit()
        self.nodes[later] = log
        self.nodes["/t/log/log-0000000001"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_1_1_1\t{UID}\t1\t4\nvoid: p\t1\t1\n"
        )
        with self.assertRaisesRegex(ValueError, "removal before addition"):
            self.audit()

    def test_trimmed_clone(self):
        self.nodes.pop("/t/parts/p_1_1_1")
        self.nodes.pop("/t/log/log-0000000001")
        self.nodes["/t/log/log-0000000002"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t1\nreplica: r\ncreated: 1\n"
        )
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 1\nresolved: 1\t0\t0\t1\n"
        key = BLOB.replace("i0", "c0")
        self.objects[key] = self.objects.pop(BLOB)
        part = PART.replace("-i0", "-c0").replace(BLOB, key)
        for name in ("p_1_2_1", "p_1_1_1_2"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "live clone"):
                self.nodes[f"/t/parts/{name}"] = part.replace("p_1_1_1", name)
                self.audit()
            self.nodes.pop(f"/t/parts/{name}")
        self.nodes["/t/parts/p_1_1_1"] = part
        self.assertEqual(self.audit(), (0, ""))

    def test_void_endpoints(self):
        key = BLOB.replace("i0", "m0")
        self.objects[key] = self.objects.pop(BLOB)
        self.nodes["/t/parts/p_1_2_1"] = (
            self.nodes.pop("/t/parts/p_1_1_1")
            .replace("p_1_1_1", "p_1_2_1")
            .replace("-i0", "-m0")
            .replace(BLOB, key)
        )
        self.nodes["/t/log/log-0000000001"] = (
            f"type: empty\nepoch: {EPOCH}\nid: {EPOCH}-f1\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
        )
        for block in (1, 2):
            self.nodes["/t/block_numbers/p"] = f"base: 0\nvoid: {block}\t{block}\n"
            self.assertIn("void ranges cover", self.audit()[1])

    def test_small_files(self):
        log = "/t/log/log-0000000001"
        self.nodes[log] = self.nodes[log][:-1] + "small files: Z\n\n"
        self.assertIn("packed small files mismatch", self.audit()[1])
        manifest = encode(f"uid: {UID}\nfile: data.packed\t4\n\n") + b"Zabc"
        self.objects[BLOB] = manifest
        part = PART.split("own bytes:")[0] + f"own bytes: {len(manifest)}\nmanifest: {BLOB}\t{len(manifest)}\n"
        self.nodes["/t/parts/p_1_1_1"] = part
        self.nodes[log] = self.nodes[log].replace(PART, part)
        with self.assertRaisesRegex(ValueError, "inline data.packed"):
            self.audit()
        self.objects.pop(BLOB)
        self.assertIn("missing manifest", self.audit()[1])

    def test_overlap(self):
        uid = EPOCH + "-m1"
        key = BLOB.replace("i0", "m1")
        self.nodes["/t/parts/p_0_1_1"] = PART.replace(UID, uid).replace(BLOB, key).replace("1_1_1", "0_1_1")
        self.objects[key] = b"data"
        self.assertIn("overlap", self.audit()[1])

    def test_blob_keys(self):
        for line, message in (
            (f"blob: {BLOB}\t4\tother", "duplicate blob"),
            (f"blob: {BLOB[:-1]}1\t4\tother", "invalid own key"),
            (f"blob: 01{BLOB[2:]}\t4\tother", "invalid location"),
            (f"blob: {BLOB.replace('i0', 'i5')}\t4\tother", "invalid dependency key"),
            (f"dep: {EPOCH}-i5\t{INC}\t1\t4", "dependency list disagrees"),
        ):
            with self.subTest(line=line), self.assertRaisesRegex(ValueError, message):
                self.nodes["/t/parts/p_1_1_1"] = PART + line + "\n"
                self.audit()
        self.nodes["/t/parts/p_1_1_1"] = PART.replace("data.packed", "other")
        with self.assertRaisesRegex(ValueError, "disagree with its record"):
            self.audit()
        self.nodes["/t/parts/p_1_1_1"] = PART
        self.objects.pop(BLOB)
        self.assertIn(f"missing blob {BLOB}", self.audit()[1])

    def test_borrowed_keys(self):
        clone = EPOCH + "-c1"
        path = f"/t/detached/{clone}"
        part = (
            PART.replace(UID, clone)
            .replace("own blobs: 1", "own blobs: 0")
            .replace("own bytes: 4", "own bytes: 0")
            + f"dep: {UID}\t{INC}\t1\t4\n"
        )
        self.nodes[path] = part
        self.assertIn("reference mismatch", self.audit()[1])
        self.nodes[f"/root/refs/{UID}"] = ""
        self.nodes[f"/root/refs/{UID}/{clone}"] = f"T: /t\nincarnation: {INC}\nown blobs: 1\nown bytes: 4\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes[path] = part.replace("p_1_1_1", "patch-a-p_1_1_0_2")
        with self.assertRaisesRegex(ValueError, "patch"):
            self.audit()
        self.nodes[path] = part.replace(BLOB, BLOB[:-1] + "1")
        with self.assertRaisesRegex(ValueError, "invalid dependency key"):
            self.audit()
        self.nodes[path] = part.replace("\t1\t4\n", "\t1\t5\n")
        self.assertIn("owner metadata mismatch", self.audit()[1])
        self.nodes[path] = part
        self.nodes.pop("/t/parts/p_1_1_1")
        self.assertIn("missing dependency", self.audit()[1])

    def test_foreign_keys(self):
        clone = EPOCH + "-c1"
        other = "c" * 32
        self.nodes[f"/root/dropped_tables/{other}"] = self.nodes[f"/root/tables/{INC}"].replace(INC, other)
        self.nodes[f"/t/detached/{clone}"] = (
            PART.replace(UID, clone)
            .replace(INC, other)
            .replace("own blobs: 1", "own blobs: 0")
            .replace("own bytes: 4", "own bytes: 0")
            + f"dep: {UID}\t{other}\t1\t4\n"
        )
        self.assertIn("cross-table dependency", self.audit()[1])
        self.nodes[f"/t/detached/{clone}"] += f"blob: {BLOB}\t4\tother\n"
        with self.assertRaisesRegex(ValueError, "multiple incarnations"):
            self.audit()

    def test_detached_kind(self):
        key = BLOB.replace("/i0/", "/m1/")
        self.nodes[f"/t/detached/{EPOCH}-m1"] = PART.replace(UID, EPOCH + "-m1").replace(BLOB, key)
        self.objects[key] = b"data"
        with self.assertRaisesRegex(ValueError, "invalid detached uid"):
            self.audit()

    def test_mutation_fraction(self):
        mutation = EPOCH + "-m1"
        path = "/t/parts/p_2_2_1_3"
        self.nodes[path] = (
            PART.replace(UID, mutation)
            .replace("p_1_1_1", "p_2_2_1_3")
            .replace("own blobs: 1", "own blobs: 0")
            .replace("own bytes: 4", "own bytes: 0")
            + f"dep: {UID}\t{INC}\t2\t9\n"
        )
        for name in ("/t/parts/p_1_1_1", "/t/log/log-0000000001"):
            self.nodes[name] = (
                self.nodes[name].replace("own blobs: 1", "own blobs: 2").replace("own bytes: 4", "own bytes: 9")
            )
        self.objects[BLOB[:-1] + "1"] = b"extra"
        self.assertIn("under half the bytes", self.audit()[1])
        self.nodes[f"/root/refs/{UID}"] = ""
        self.nodes[f"/root/refs/{UID}/{mutation}"] = f"T: /t\nincarnation: {INC}\nown blobs: 2\nown bytes: 8\n"
        for name in ("/t/parts/p_1_1_1", "/t/log/log-0000000001", path):
            self.nodes[name] = self.nodes[name].replace("own bytes: 9", "own bytes: 8").replace("\t2\t9", "\t2\t8")
        self.objects[BLOB[:-1] + "1"] = b"more"
        self.assertEqual(self.audit(), (0, ""))

    def test_manifest_location(self):
        source = PART.split("blob: ")[0]
        self.objects[BLOB] = encode(f"uid: {UID}\n\n")
        key = BLOB.replace("i0", "i5")
        self.objects[key] = encode(f"uid: {EPOCH}-i5\n\n")
        for extra, message in (
            (f"manifest: {key}\t4\n", "unknown manifest owner"),
            (f"manifest: {key}\t4\ndep: {EPOCH}-i5\t{INC}\t1\t4\n", "own blobs with borrowed manifest"),
        ):
            with self.assertRaisesRegex(ValueError, message):
                self.nodes["/t/parts/p_1_1_1"] = source + extra
                self.audit()
        self.nodes["/t/parts/p_1_1_1"] = source.replace("own blobs: 1", "own blobs: 2") + f"manifest: {BLOB}\t4\n"
        with self.assertRaisesRegex(ValueError, "manifest is not last"):
            self.audit()

    def test_unknown_field(self):
        self.nodes["/t/cleaning"] += "new: field\n"
        with self.assertRaisesRegex(ValueError, "unknown key"):
            self.audit()


if __name__ == "__main__":
    unittest.main()
