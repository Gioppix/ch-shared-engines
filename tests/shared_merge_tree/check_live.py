"""Exercise the audit on hand-written records in a disposable Keeper and S3 fixture."""

import argparse
import io
import os
import subprocess
import sys
import zlib
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from kazoo.client import KazooClient

from reconcile import Audit, Bucket, KeeperSnapshot
from reconcile import main as reconcile_main
from records import siphash128


def run(k, bucket, endpoint, proxy):
    root = "/clickhouse/shared_merge_tree"
    if k.exists(root) or k.exists("/audit") or bucket.inventory() != ({}, {}):
        raise RuntimeError("expected unused Keeper paths and an empty bucket")
    prefix = "smt/"
    rid = "9" * 32
    a, b, c = "a" * 32, "b" * 32, "c" * 32
    t, u = "/audit/t", "/audit/u"
    uid = "1" * 32 + "-i0"
    clone = "2" * 32 + "-c1"
    ret = "3" * 32 + "-m0"
    rem = "4" * 32 + "-i2"
    epoch = "5" * 32
    creator = "a1" * 16
    header = "format version: 1\n"

    def create(path, body=None):
        k.create(path, (header + body).encode() if body is not None else b"", makepath=True)

    def write(path, body):
        k.set(path, (header + body).encode())

    def put(key, data):
        bucket.client.put_object(Bucket=bucket.bucket, Key=prefix + key, Body=data)

    def delete(key):
        bucket.client.delete_object(Bucket=bucket.bucket, Key=prefix + key)

    def key(inc, uid, idx=0):
        return f"{zlib.crc32(uid.encode()) % 16:02x}/{inc}/{uid.replace('-', '/')}/{idx}"

    def marker(inc, table):
        ident = f"incarnation: {inc}\nroot id: {rid}\nroot: {root}\nshards: 16\n"
        create(table + "/table-" + inc, ident)
        put("recovery/" + inc + "/table", (header + ident + f"T: {table}\ncreated: 1\n").encode())
        create(
            root + "/tables/" + inc,
            f"T: {table}\nincarnation: {inc}\nroot id: {rid}\nobject storage: s3\nendpoint: {proxy}\nbucket: {bucket.bucket}\nprefix: smt/\nshards: 16\n",
        )
        for folder in (
            "parts",
            "log",
            "detached",
            "retired",
            "block_numbers",
            "deduplication_hashes",
            "epochs",
            "closed_epochs",
            "members",
            "jobs",
        ):
            create(table + "/" + folder, "" if folder == "closed_epochs" else None)
        create(table + "/cleaning", "")
        create(table + "/format", "layout version: 1\n")
        create(
            table + "/log/log-0000000000",
            f"type: create\nepoch: {creator}\nid: {creator}-f0\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 1\nmetadata: x\ncolumns: y\nmetadata version: 0\n",
        )
        create(table + "/recovery", "generation: 0\nstate: off\nposition: 0\n")
        create(table + "/mutations", "next: 0\n")
        k.create(table + "/metadata", b"metadata format version: 1\nmode: 0\n")

    def part(name, ident, count, extras):
        return (
            f"uid: {ident}\nname: {name}\nrows: 1\nbytes: 10\nuncompressed bytes: 11\nmetadata version: 1\npartition: 00\nchecksum: 0A0A0A0A0A0A0A0A0A0A0A0A0A0A0A0A\ncreated: 1\nstorage: full\nhead: 0\t0\nmetadata hash: {siphash128(manifest)}\nown blobs: {count}\nown bytes: {3 + len(manifest) if count else 0}\n"
            + extras
        )

    def pack(record):
        # The object is `abc`, and one byte of it is read to open the part.
        return record.replace("storage: full\nhead: 0\t0", "storage: packed\nhead: 1\t2").replace(
            siphash128(manifest), siphash128(b"a")
        )

    def check(label, code=0, contains="", gc=0, allow_waiting=False):
        stream = io.StringIO()
        with redirect_stdout(stream):
            try:
                status = Audit(KeeperSnapshot(k, root), bucket, {proxy, endpoint}, prefix, gc, allow_waiting).run()
            except ValueError as ex:
                print(ex)
                status = 2
        text = stream.getvalue()
        assert status == code and contains in text, (label, code, status, text)
        print(label, status, flush=True)

    def reconcile(*args):
        return subprocess.run(
            [sys.executable, Path(__file__).with_name("reconcile.py"), *args], capture_output=True, text=True
        )

    def cli(code, *args):
        result = reconcile(*args)
        assert result.returncode == code, (code, result.stdout, result.stderr)
        print("cli", code)
        return result.stdout

    def flip(path, contents, code, message):
        original = k.get(path)[0]
        write(path, contents)
        check(message, code, message)
        k.set(path, original)

    create(root + "/id", f"root id: {rid}\n")
    create(root + "/creating")
    create(root + "/dropped_tables")
    create(root + "/refs")
    marker(a, t)
    marker(b, u)
    k.delete(t + "/log/log-0000000000")
    data = key(a, uid)
    man = key(a, uid, 1)
    manifest = (header + f"uid: {uid}\nblob: {data}\t3\tcolumn\\tname\nfile: metadata\t3\n\nxyz").encode()
    put(data, b"abc")
    put(man, manifest)
    extras = f"manifest: {man}\t{len(manifest)}\n"
    source = part("p_1_1_0", uid, 2, extras)
    copy = part("p_2_2_0", clone, 0, extras + f"dep: {uid}\t{a}\t2\t{3 + len(manifest)}\n")
    create(t + "/detached/" + clone, copy)
    ref = root + "/refs/" + uid + "/" + clone
    create(ref, f"incarnation: {a}\nT: {t}\nown blobs: 2\nown bytes: {3 + len(manifest)}\n")
    create(t + "/retired/" + ret, f"uid: {ret}\nname: p_0_0_0\nown blobs: 1\nown bytes: 5\n")
    put(key(a, ret), b"12345")
    put(key(a, rem), b"xyz")
    server = "a" * 32
    registration = f"epoch: {epoch}\nserver: {server}\ntable uuid: {'d' * 32}\n"
    owner = f"replica: r\nserver: {server}\nhost: test\nsupported layout: 1\ncreated: 1\nsession timeout: 30000\n"

    def open_epoch(path, position):
        tx = k.transaction()
        tx.create(path, (header + owner).encode())
        tx.create(path + "/position", (header + position).encode())
        tx.create(path + "/alive")
        for result in tx.commit():
            if isinstance(result, Exception):
                raise result

    create(t + "/members/r", registration)
    open_epoch(t + "/epochs/" + epoch, "writes: 1\napplied: 0\nresolved: 1\t2\t3\t4\n")

    def log(i):
        kind = "insert" if i == 1 else "drop"
        identity = uid if i == 1 else epoch + "-f" + str(i)
        # The first insert is not finished before its entry is there.
        finished = int(i != 1)
        return (
            f"type: {kind}\nepoch: {identity[:32]}\nid: {identity}\nresolved: {finished}\t2\t3\t4\n"
            "replica: r\ncreated: 1\n"
        )

    log1 = t + "/log/log-0000000001"
    token = t + "/deduplication_hashes/p-1"
    other_token = t + "/deduplication_hashes/p-2"
    value = f"name: p_1_1_0\nuid: {uid}\nblock: 1\n"
    transaction = k.transaction()
    transaction.create(t + "/parts/p_1_1_0", (header + source).encode())
    transaction.create(log1, (header + log(1) + "token: p-1\ntoken: p-2\nadd: p_1_1_0\n" + source + "\n").encode())
    transaction.create(token, (header + value).encode())
    transaction.create(other_token, (header + value).encode())
    for result in transaction.commit():
        if isinstance(result, Exception):
            raise result
    log2 = t + "/log/log-0000000002"
    create(log2, log(2) + f"remove: p_3_3_0\t{rem}\t1\t3\nvoid: p\t3\t3\n")
    for i in "12347":
        create(t + "/closed_epochs/" + i * 32, "created: 1\n")
    for table in (t, u):
        transaction = k.transaction()
        transaction.create(table + "/block_numbers/p", (header + "base: 10\n").encode())
        transaction.create(table + "/jobs/p")
        for result in transaction.commit():
            if isinstance(result, Exception):
                raise result
    # A second table has a complete log. Its packed head must match the prefix of the object.
    packed_uid = epoch + "-i4"
    packed_key = key(b, packed_uid)
    packed = pack(part("p_3_3_0", packed_uid, 1, f"blob: {packed_key}\t3\tdata.packed\n")).replace(
        f"own bytes: {3 + len(manifest)}", "own bytes: 3"
    )
    packed_log = u + "/log/log-0000000001"
    check("missing creator", 1, "unknown log author")
    create(u + "/closed_epochs/" + creator, "created: 1\n")
    fence = k.create(root + "/creating/create-", ephemeral=True, sequence=True)
    check("creation fence")
    k.set(fence, b"extra")
    check("fence with data", 2, "nonempty creation fence")
    k.delete(fence)
    k.create(fence)
    check("persistent fence", 2, "wrong Keeper lifetime")
    k.delete(fence)
    for parent in (root, t):
        for name in ("replicas", "dropped"):
            path = f"{parent}/{name}"
            create(path)
            check(f"reserved node {path}", 1, f"reserved node {path}")
            k.delete(path)
    put(packed_key, b"abc")
    create(u + "/closed_epochs/" + epoch, "created: 1\n")
    create(u + "/parts/p_3_3_0", packed)
    insert = (
        log(1).replace(uid, packed_uid).replace(uid[:32], epoch) + "add: p_3_3_0\n" + packed + "small files: a\n\n"
    )
    create(packed_log, insert)
    check("packed prefix")
    k.delete(packed_log)
    write(u + "/parts/p_3_3_0", packed.replace(siphash128(b"a"), siphash128(b"b")))
    create(packed_log, insert.replace(siphash128(b"a"), siphash128(b"b")))
    check("metadata hash", 1, "wrong metadata hash of data.packed")
    k.delete(packed_log)
    write(u + "/parts/p_3_3_0", packed)
    create(packed_log, insert)
    flip(packed_log, insert.replace("small files: a", "small files: z"), 1, "packed small files mismatch")
    invalid_update = (
        insert.replace("type: insert", "type: update")
        .replace("-i4", "-u4")
        .replace("/i4/", "/u4/")
        .replace("p_3_3_0", "patch-a-p_3_3_0")
    )
    flip(packed_log, invalid_update, 2, "invalid patch part")
    flip(packed_log, log(2).replace("type: drop", "type: empty"), 1, "no addition")
    packed_drop = u + "/log/log-0000000002"
    create(packed_drop, log(2) + f"remove: p_3_3_0\t{packed_uid}\t1\t3\nvoid: p\t3\t3\n")
    k.delete(u + "/parts/p_3_3_0")
    write(u + "/cleaning", f"uid: {packed_uid}\n")
    delete(packed_key)
    joining = u + "/epochs/" + "6" * 32
    create(u + "/members/r", registration.replace(epoch, "6" * 32).replace("d" * 32, "8" * 32))
    open_epoch(joining, "writes: 0\napplied: -1\nresolved: 0\t0\t0\t0\n")
    check("join after cleaning")
    k.set(joining + "/alive", b"")
    check("sign of life")
    k.set(joining + "/alive", b"x")
    check("nonempty sign of life", 2, "invalid sign of life")
    k.delete(joining + "/alive")
    check("missing sign of life", 2, "invalid epoch children")
    k.create(joining + "/alive", ephemeral=True)
    check("ephemeral sign of life", 2, "wrong Keeper lifetime")
    k.delete(joining + "/alive")
    k.create(joining + "/alive")
    check("recreated sign of life", 2, "separate creation")
    k.delete(joining + "/alive")
    k.delete(joining + "/position")
    k.delete(joining)
    k.delete(u + "/members/r")
    k.delete(packed_log)
    k.delete(packed_drop)
    write(u + "/cleaning", "")
    check("healthy")
    k.delete(other_token)
    check("one token expired")
    k.delete(t + "/parts/p_1_1_0")
    create(t + "/parts/p_1_1_0", source)
    check("separate part", 2, "separate token and part")
    write(token, value)
    check("rewritten token", 2, "rewritten token")
    k.delete(token)
    create(token, value)
    check("separate token", 2, "separate token creation")
    k.delete(token)
    create(token, value.replace("block: 1", "block: 2"))
    check("bad block", 2, "wrong token block")
    k.delete(token)
    check("expired token")
    flip(t + "/detached/" + clone, copy.replace("p_2_2_0", "patch-a-p_2_2_0_2"), 2, "patch")
    extra = t + "/jobs/q"
    numbers = t + "/block_numbers/q"
    create(extra)
    check("missing block parent", 2, "unpaired partition parents")
    k.delete(extra)
    create(numbers, "base: 0\n")
    check("missing job parent", 2, "unpaired partition parents")
    create(extra)
    check("recreated parent", 2, "creation mismatch")
    k.delete(extra)
    k.delete(numbers)
    flip(t + "/jobs/p", "unexpected", 2, "nonempty jobs parent")
    job = t + "/jobs/p/" + epoch + "-f5"
    mutation = f"type: mutate\nuid: {epoch}-m1\ntarget: p_1_1_0_6\ninput: p_1_1_0\ncreated: 1\n"
    k.create(job, (header + mutation).encode(), ephemeral=True)
    check("mutation job")
    empty = mutation.replace("input: p_1_1_0\n", "")
    flip(job, empty, 2, "invalid job inputs")
    flip(job, empty.replace("mutate", "merge"), 2, "invalid job inputs")
    flip(job, mutation + "input: p_3_3_0\n", 2, "invalid job inputs")
    flip(job, mutation + "input: p_1_1_0\n", 2, "duplicate input")
    flip(job, mutation.replace("input: p_", "input: p.q_"), 2, "invalid 'p.q_1_1_0'")
    flip(job, mutation.replace("target: p_1_1_0_6", "target: p_1_1_0_0"), 2, "invalid mutation")
    flip(job, mutation.replace("input: p_", "input: q_"), 2, "wrong mutate partition")
    flip(job, mutation.replace("p_1_1_0_6", "p_1_1_1_6"), 2, "mutation changes level")
    merge = mutation.replace("mutate", "merge").replace("p_1_1_0_6", "p_1_3_1") + "input: p_3_3_0\n"
    write(job, merge)
    check("merge across gap")
    flip(job, merge.replace("input: p_3_3_0", "input: p_1_3_0"), 2, "unordered merge inputs")
    flip(job, merge.replace("p_1_3_1", "p_1_2_1"), 2, "wrong merge range")
    k.delete(job)
    flip(t + "/cleaning", f"uid: {uid}\n" * 2, 2, "duplicate uid")
    flip(t + "/format", "layout version: 1\nx-bad-: text\n", 2, "invalid 'x-bad-'")
    name = t + "/members/r"
    flip(name, registration.replace(server, rid), 1, "wrong replica")
    flip(name, registration.replace(epoch, "8" * 32), 1, "unknown epoch")
    flip(name, registration.split("table uuid:")[0], 2, "missing fields")
    flip(name, registration.replace("d" * 32, "0" * 32), 2, "zero table uuid")
    create(t + "/members/s", registration)
    check("duplicate replica", 1, "duplicate replica")
    k.delete(t + "/members/s")
    k.delete(name)
    check("unregistered open", 1, "wrong replica")
    k.create(name, (header + registration).encode(), ephemeral=True)
    check("ephemeral registration", 2, "wrong Keeper lifetime")
    k.delete(name)
    for reserved in ("replicas", "dropped"):
        path = t + "/members/" + reserved
        create(path, registration)
        write(t + "/epochs/" + epoch, owner.replace("replica: r", "replica: " + reserved))
        check("reserved " + reserved, 2, "reserved replica name")
        k.delete(path)
    write(t + "/epochs/" + epoch, owner)
    create(name, registration)
    create(t + "/members/s", registration.replace(epoch, "1" * 32).replace("d" * 32, "8" * 32))
    check("closed replica")
    k.delete(t + "/members/s")
    active = t + "/epochs/" + epoch + "/active"
    write(t + "/epochs/" + epoch, owner + "data directory: " + server + "\n")
    check("data directory")
    flip(t + "/epochs/" + epoch, owner + "data directory: " + "0" * 32 + "\n", 2, "zero data directory")
    flip(t + "/epochs/" + epoch, owner.replace("session timeout: 30000\n", ""), 2, "missing fields")
    create(active, f"server: {server}\n")
    check("persistent active", 2, "wrong Keeper lifetime")
    k.delete(active)
    k.create(active, (header + f"server: {server}\n").encode(), ephemeral=True)
    check("active owner")
    flip(active, f"server: {rid}\n", 1, "wrong active server")
    k.delete(active)
    cli(0)

    # Another session writes the position during two readings: directly after it was read, and directly before the last look. Both
    # readings have to begin again. Nobody writes during the third one. It does not matter how slow the machine is.
    position = t + "/epochs/" + epoch + "/position"
    unchanged = k.get(position)[0]
    readings = writes = 0
    read, compare = KeeperSnapshot.get, KeeperSnapshot.changes

    def read_and_write(self, path, **options):
        nonlocal readings, writes
        content = read(self, path, **options)
        if path == position:
            readings += 1
            if readings == 1:
                k.set(position, unchanged)
                writes += 1
        return content

    def write_and_compare(self):
        nonlocal writes
        if readings == 2 and writes == 1:
            k.set(position, unchanged)
            writes += 1
        yield from compare(self)

    output, errors = io.StringIO(), io.StringIO()
    with (
        patch.object(KeeperSnapshot, "get", read_and_write),
        patch.object(KeeperSnapshot, "changes", write_and_compare),
        patch.object(sys, "argv", ["reconcile.py"]),
        redirect_stdout(output),
        redirect_stderr(errors),
    ):
        status = reconcile_main()
    assert (status, readings, writes) == (0, 3, 2), (
        status,
        readings,
        writes,
        output.getvalue(),
        errors.getvalue(),
    )
    # Keeper also changes the parent when a node is written. The reading itself can notice the change, too.
    lines = errors.getvalue().splitlines()
    starts = {f"audit starts again: changed node {path}" for path in (f"{t}/epochs/{epoch}", position)}
    noticed = {line.replace("audit starts again", "not counted") for line in starts}
    assert sum(line in starts for line in lines) == 2 and lines[-1] in starts, lines
    assert starts | noticed >= set(lines), lines
    print("changing table", status)
    delete(data)
    check("missing", 1, "missing blob")
    cli(1)
    registry = root + "/tables/" + a
    registered = k.get(registry)[0]
    k.delete(registry)
    check("unregistered live table", 1, "missing registry entry", allow_waiting=True)
    k.create(root + "/dropped_tables/" + a, registered)
    check("misplaced registry entry", 1, "live marker")
    k.delete(root + "/dropped_tables/" + a)
    k.create(registry, registered)
    put(data, b"abcd")
    check("size", 1, "size mismatch")
    put(data, b"abc")
    put(man, manifest.replace(b"xyz", b"xy"))
    check("truncated", 2, "manifest payload length mismatch")
    put(man, manifest)
    delete(man)
    check("manifest missing", 1, "missing manifest")
    put(man, manifest)
    put("foreign", b"abc")
    check("orphan", 1, "orphan")
    check("grace", 0, "pending", 3600)
    delete("foreign")
    flip(t + "/block_numbers/p", "base: 0\nvoid: 1\t1\n", 1, "void ranges cover")
    flip(ref, f"incarnation: {b}\nT: {u}\nown blobs: 2\nown bytes: 5\n", 1, "reference mismatch")
    flip(t + "/cleaning", f"uid: {uid}\n", 1, "cleaning protected uid")
    flip(t + "/cleaning", "uid: invalid\n", 2, "invalid")
    flip(t + "/cleaning", "field: 1\n", 2, "unknown key")
    flip(t + "/parts/p_1_1_0", source + "rows: 3\n", 2, "duplicate rows")
    flip(t + "/parts/p_1_1_0", source.replace("name: p_1_1_0", "name: p_2_2_0"), 2, "misnamed")
    flip(log1, log(1) + "add: p_1_1_0\n" + source, 2, "missing empty line")
    flip(
        log1,
        log(1).replace("1" * 32, "6" * 32).replace("-i0", "-i77")
        + "add: p_7_7_0\n"
        + pack(part("p_7_7_0", "6" * 32 + "-i77", 1, f"blob: {data}\t3\tdata.packed\n"))
        + "\n",
        1,
        "unexplained",
    )
    flip(root + "/id", "root id: " + "8" * 32 + "\n", 2, "registry identity")
    k.delete(log1)
    check("log gap", 1, "log gap")
    create(log1, log(1) + "add: p_1_1_0\n" + source + "\n")
    delete(key(a, ret))
    check("missing retired", 1, "missing blob")
    write(t + "/cleaning", f"uid: {ret}\n")
    check("cleaning")
    delete(key(a, rem))
    check("unrelated removal", 1, "missing blob")
    put(key(a, rem), b"xyz")
    write(t + "/cleaning", "invalid: field\n")
    cli(2)
    write(t + "/cleaning", f"uid: {ret}\n")
    check("restored")
    flip(t + "/cleaning", f"uid: {ret}\nuid: {rem}\n", 1, "cleaning undrained")
    flip(
        t + "/epochs/" + epoch + "/position",
        "writes: 1\napplied: 2\nresolved: 1\t2\t3\t4\nin use: 3\n",
        1,
        "missing in-use",
    )
    original = k.get(t + "/table-" + a)[0]
    k.set(t + "/table-" + a, original.replace(rid.encode(), epoch.encode()))
    check("marker", 2, "identity mismatch")
    k.set(t + "/table-" + a, original)
    wrong = key(c, uid)
    put(wrong, b"123")
    check("wrong incarnation", 1, "orphan")
    delete(wrong)
    removed = "/audit/removed"
    create(removed)
    create(
        root + "/dropped_tables/" + c,
        f"T: /audit/removed\nincarnation: {c}\nroot id: {rid}\nobject storage: s3\nendpoint: {proxy}\nbucket: {bucket.bucket}\nprefix: smt/\nshards: 16\n",
    )
    put(
        "recovery/" + c + "/table",
        (
            header + f"incarnation: {c}\nT: /audit/removed\nroot id: {rid}\nroot: {root}\nshards: 16\ncreated: 1\n"
        ).encode(),
    )
    check("old empty path", 1, "survived drop")
    k.create(removed + "/cleaner", ephemeral=True)
    assert "survived drop" in cli(1, "--expect-retained-drops")
    k.delete(removed + "/cleaner")
    k.delete(removed)
    check("completed drop")
    k.create(removed, ephemeral=True)
    check("new ephemeral path")
    k.delete(removed)
    create(removed)
    check("new empty path")
    create(removed + "/format")
    check("stray format", 1, "format without table marker")
    foreign = removed + "/table-" + "7" * 32
    create(foreign)
    check("another root", 0, "another registration")
    k.delete(foreign)
    k.delete(removed + "/format")
    extra = t + "/table-" + "7" * 32
    create(extra)
    check("competing marker", 1, "unexpected marker")
    k.delete(extra)
    put(wrong, b"123")
    check("unreferenced dropped uid", 1, "orphan")
    assert f"orphan {prefix}{wrong}" in cli(1, "--expect-retained-drops")
    delete(wrong)
    retained = key(c, "6" * 32 + "-i9")
    put(retained, b"123")
    check("retained blob without opt-in", 1, "orphan")
    report = cli(0, "--expect-retained-drops")
    assert f"not deleted {c} {prefix}{retained} bytes=3\n" in report
    assert f"not deleted {c} {prefix}recovery/{c}/table bytes=" in report
    assert "retained incarnations=1 objects=2 bytes=" in report
    delete(retained)
    stale = KeeperSnapshot(k, root)
    stale.get(t + "/table-" + a)
    k.set(t + "/table-" + a, original)
    try:
        stale.verify()
    except ValueError as ex:
        assert "changed node" in str(ex)
        print("keeper changed 2")
    else:
        raise RuntimeError("missed concurrent change")
    check("restored again")
    old = "7" * 32 + "-i7"
    write(log2, log(2) + f"remove: p_3_3_0\t{rem}\t1\t3\t{old}\t{a}\t2\t8\nvoid: p\t3\t3\n")
    ref2 = root + "/refs/" + old + "/" + rem
    create(t + "/retired/" + old, f"uid: {old}\nname: p_4_4_0\nown blobs: 2\nown bytes: 8\n")
    create(ref2, f"incarnation: {a}\nT: {t}\nown blobs: 2\nown bytes: 8\n")
    put(key(a, old), b"data")
    check("partial retired owner", 1, "missing blob")
    put(key(a, old, 1), b"data")
    check("retired owner")
    flip(ref2, f"incarnation: {a}\nT: {t}\nown blobs: 3\nown bytes: 8\n", 1, "reference mismatch")
    flip(ref2, f"incarnation: {a}\nT: {t}\nown blobs: 2\nown bytes: 9\n", 1, "reference mismatch")
    put(key(a, old, 1), b"truncated")
    check("retired bytes", 1, "wrong total bytes")
    put(key(a, old, 1), b"data")
    k.delete(t + "/closed_epochs/" + "7" * 32)
    check("lost epoch", 1, "unknown epoch", 3600)
    create(t + "/closed_epochs/" + "7" * 32, "created: 1\n")
    orphan = "recovery/" + "f" * 32 + "/"
    put(orphan + "disabled-0000000001", b"")
    check("orphan metadata", 1, "orphan")
    delete(orphan + "disabled-0000000001")
    put(
        orphan + "table",
        (
            header
            + "incarnation: "
            + "f" * 32
            + "\nT: /waiting\nroot id: "
            + rid
            + "\nroot: "
            + root
            + "\nshards: 16\ncreated: 1\n"
        ).encode(),
    )
    check("unfinished creation", 0, "unfinished CREATE")
    create("/waiting/format")
    check("unfinished creation with stray format", 1, "format without table marker")
    k.delete("/waiting/format")
    waiting_key = key("f" * 32, "8" * 32 + "-i0")
    put(waiting_key, b"abc")
    check("unexpected waiting", 1, "unexpected waiting")
    check("pending release", 0, "waiting", allow_waiting=True)
    delete(waiting_key)
    delete(orphan + "table")
    flip(t + "/format", "layout version: 1\nfeature: future\n", 2, "unsupported table format")
    flip(t + "/recovery", "generation: 1\nstate: on\nposition: 0\n", 2, "unsupported recovery mode")
    write(t + "/epochs/" + epoch + "/position", "writes: 1\napplied: -1\nresolved: 0\t0\t0\t0\n")
    check("initial position")
    k.delete(t + "/closed_epochs/" + "7" * 32)
    write(t + "/closed_epochs", "epoch: " + "7" * 32 + "\n")
    check("compacted")

    empty = log(4).replace("type: drop", "type: empty")
    create(packed_log, empty.replace(epoch, creator))
    check("creator writes again", 1, "write after closure")
    k.delete(packed_log)
    create(u + "/members/r", registration.replace(epoch, creator))
    check("creator joins", 1, "registered creation epoch")
    k.delete(u + "/members/r")

    log3 = t + "/log/log-0000000003"
    log4 = t + "/log/log-0000000004"
    old = uid[:32]
    close = log(3).replace("type: drop", "type: close epoch") + f"closed: {old}\n"
    create(log3, close.replace(epoch, old))
    check("self close")
    create(log4, empty.replace(epoch, old))
    check("write after self close", 1, "write after closure")
    write(log4, close.replace("-f3", "-f4"))
    check("duplicate close", 1, "repeated closure")
    write(log3, close)
    write(log4, empty)
    check("another writer")
    write(log4, empty.replace(epoch, old))
    check("write after another closes", 1, "write after closure")
    write(log3, close.replace(old, "7" * 32))
    write(log4, empty.replace(epoch, "7" * 32))
    check("write after compacted close", 1, "write after closure")
    k.delete(log4)
    k.delete(log3)
    nested = removed + "/parts/x"
    marker("e" * 32, nested)
    create(nested + "/closed_epochs/" + creator, "created: 1\n")
    flip(nested + "/format", "layout version: 2\n", 2, "unsupported table format")
    check("final")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--disposable", action="store_true", required=True, help="populate an isolated test cluster"
    )
    parser.parse_args()
    if not __debug__:
        raise RuntimeError("assertions must be enabled")
    os.environ["SMT_DISK_PREFIX"] = "smt"
    endpoint = os.environ["SMT_BACKEND_ENDPOINT"]
    proxy = os.environ["SMT_S3_ENDPOINT"]
    bucket = Bucket(endpoint, os.environ["SMT_BUCKET"])
    hosts = os.environ["SMT_KEEPER_ENDPOINTS"] + os.environ["SMT_KEEPER_ROOT"].rstrip("/")
    client = KazooClient(hosts=hosts)
    try:
        client.start(timeout=10)
        run(client, bucket, endpoint, proxy)
    finally:
        client.stop()
        client.close()


if __name__ == "__main__":
    main()
