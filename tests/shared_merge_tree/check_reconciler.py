"""Small offline regression cases for the audit. No Keeper or S3 service is used."""

import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

from reconcile import Audit, KeeperSnapshot

ROOT = "/root"
INC = "a" * 32
EPOCH = "b" * 32
UID = f"{EPOCH}-i0"
BLOB = f"00/{INC}/{EPOCH}/i0/0"
TABLE = f"recovery/{INC}/table"
IDENTITY = f"incarnation: {INC}\nroot id: {EPOCH}\nshards: 1\n"
PART = (
    f"name: p_1_2_1\nuid: {UID}\nrows: 1\nbytes: 4\nuncompressed bytes: 4\nmetadata version: 0\n"
    f"partition: 00\nchecksum: FAFAFAFAFAFAFAFAFAFAFAFAFAFAFAFA\ncreated: 1\nstorage: packed\nhead: 1\t2\nown blobs: 1\nown bytes: 4\nblob: {BLOB}\t4\tdata.packed\n"
)


def encode(text):
    return ("format version: 1\n" + text).encode()


class AuditTest(unittest.TestCase):
    def setUp(self):
        self.nodes = {
            "/root/id": f"root id: {EPOCH}\n",
            f"/root/tables/{INC}": IDENTITY + "T: /t\nobject storage: s3\nendpoint: test\nbucket: b\nprefix: \n",
            f"/t/table-{INC}": IDENTITY + "root: /root\n",
            "/t/parts/p_1_2_1": PART,
            "/t/block_numbers/p": "base: 0\n",
            "/t/cleaning": "",
            "/t/closed_epochs": "",
            "/t/format": "layout version: 1\n",
            "/t/recovery": "generation: 0\nstate: off\nposition: 0\n",
            "/t/replicas/r": f"epoch: {EPOCH}\nserver: {INC}\ntable uuid: {'0' * 32}\n",
            f"/t/epochs/{EPOCH}": (f"replica: r\nserver: {INC}\nhost: host\nsupported layout: 1\ncreated: 1\n"),
            f"/t/epochs/{EPOCH}/position": "writes: 0\napplied: 0\nresolved: 1\t0\t0\t0\n",
            "/t/log/log-0000000001": (
                f"type: insert\nepoch: {EPOCH}\nid: {UID}\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
                f"add: p_1_2_1\n{PART}\n"
            ),
        }
        self.objects = {TABLE: encode(IDENTITY + "root: /root\nT: /t\ncreated: 1\n"), BLOB: b"data"}

    def audit(self):
        stat = SimpleNamespace(czxid=1, mzxid=1, pzxid=1)
        client = Mock()
        client.get.side_effect = lambda path: (encode(self.nodes[path]), stat)
        client.get_children.side_effect = lambda path, include_data: (
            [key.rsplit("/", 1)[1] for key in self.nodes if key.rsplit("/", 1)[0] == path],
            stat,
        )
        client.exists.side_effect = lambda path: None if "/dropping-" in path else stat
        bucket = Mock(bucket="b")
        bucket.read.side_effect = self.objects.__getitem__
        now = datetime.now(timezone.utc)
        bucket.inventory.return_value = ({k: (len(v), now, "etag") for k, v in self.objects.items()}, {})
        audit = Audit(KeeperSnapshot(client, ROOT), bucket, {"test"}, "", 0)
        with redirect_stdout(StringIO()):
            status = audit.run()
        return status, "\n".join(audit.errors)

    def test_match(self):
        self.assertEqual(self.audit(), (0, ""))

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
            self.nodes.pop("/t/parts/p_1_2_1")
            .replace("p_1_2_1", "p_1_3_1")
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
        self.nodes[log] = self.nodes[log][:-1] + "small files: a\n\n"
        self.assertEqual(self.audit(), (0, ""))
        for field, change in (
            ("rows: 1", "rows: 0"),
            ("partition: 00", "partition: 01"),
            ("FAFA", "0000"),
            ("head: 1\t2", "head: 1\t3"),
            ("metadata version: 0", "metadata version: 1"),
        ):
            with self.subTest(field=field):
                self.nodes["/t/parts/p_1_2_1"] = PART.replace(field, change)
                self.assertIn("unexplained", self.audit()[1])

    def test_head_out_of_bounds(self):
        for key in ("/t/parts/p_1_2_1", "/t/log/log-0000000001"):
            self.nodes[key] = self.nodes[key].replace("head: 1\t2", "head: 1\t5")
        self.assertIn("packed head outside", self.audit()[1])

    def test_removal_keeps_per_object_sizes(self):
        second = BLOB[:-1] + "1"
        self.nodes.pop("/t/parts/p_1_2_1")
        log = "/t/log/log-0000000001"
        self.nodes[log] = (
            self.nodes[log].replace("own blobs: 1", "own blobs: 2").replace("own bytes: 4", "own bytes: 10")[:-1]
            + f"blob: {second}\t6\tp.proj/data.packed\n\n"
        )
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"remove: p_1_2_1\t{UID}\t2\t10\nvoid: p\t1\t2\n"
        )
        self.objects[second] = b"123456"
        self.assertEqual(self.audit(), (0, ""))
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
        self.nodes.pop("/t/parts/p_1_2_1")
        self.assertIn("unexplained", self.audit()[1])
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 1\napplied: 1\nresolved: 1\t0\t0\t0\n"
        self.nodes["/t/cleaning"] = f"uid: {UID}\n"
        self.nodes[f"/t/retired/{UID}"] = f"uid: {UID}\nname: p_1_2_1\nown blobs: 1\nown bytes: 4\n"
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
        self.nodes.pop("/t/parts/p_1_2_1")
        log = "/t/log/log-0000000001"
        self.nodes[log] = (
            self.nodes[log].split("storage:")[0]
            + f"storage: full\nhead: 0\t0\nown blobs: 2\nown bytes: {total}\nmanifest: {manifest_key}\t{len(manifest)}\n\n"
        )
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f2\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 2\n"
            f"remove: p_1_2_1\t{UID}\t2\t{total}\n"
        )
        self.assertEqual(self.audit(), (0, ""))
        self.objects[manifest_key] = manifest.replace(b"\t4\t", b"\t3\t")
        self.assertIn("size mismatch", self.audit()[1])

    def test_partial_retired_owner(self):
        owner = EPOCH + "-i1"
        removal = EPOCH + "-m5"
        self.nodes[f"/t/retired/{owner}"] = f"uid: {owner}\nname: p_0_0_0\nown blobs: 2\nown bytes: 10\n"
        self.nodes[f"/root/refs/{owner}"] = ""
        self.nodes[f"/root/refs/{owner}/{removal}"] = f"incarnation: {INC}\nT: /t\nown blobs: 2\nown bytes: 10\n"
        self.nodes["/t/log/log-0000000002"] = (
            f"type: drop\nepoch: {EPOCH}\nid: {EPOCH}-f5\nresolved: 1\t0\t0\t0\nreplica: r\ncreated: 1\n"
            f"remove: p_0_0_0_1\t{removal}\t0\t0\t{owner}\t{INC}\t2\t10\n"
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
        self.assertIn("unknown epoch", self.audit()[1])
        self.nodes[f"/t/closed_epochs/{EPOCH}"] = "created: 2\n"
        self.assertEqual(self.audit(), (0, ""))

        self.nodes.pop(f"/t/closed_epochs/{EPOCH}")
        self.nodes["/t/closed_epochs"] = f"epoch: {EPOCH}\n"
        self.assertEqual(self.audit(), (0, ""))

    def test_replica_ownership(self):
        registration = self.nodes.pop("/t/replicas/r")
        self.assertIn("wrong replica", self.audit()[1])
        self.nodes["/t/replicas/r"] = registration.replace(INC, EPOCH)
        self.assertIn("wrong replica", self.audit()[1])
        self.nodes["/t/replicas/r"] = registration
        self.nodes["/t/replicas/other"] = registration
        self.assertIn("duplicate replica", self.audit()[1])
        self.nodes.pop("/t/replicas/other")
        self.nodes[f"/t/epochs/{EPOCH}"] = self.nodes[f"/t/epochs/{EPOCH}"].replace("replica: r", "replica: x")
        self.assertIn("wrong replica", self.audit()[1])

    def test_replica_last_epoch(self):
        self.nodes.pop(f"/t/epochs/{EPOCH}")
        self.nodes.pop(f"/t/epochs/{EPOCH}/position")
        self.nodes[f"/t/closed_epochs/{EPOCH}"] = "created: 2\n"
        self.assertEqual(self.audit(), (0, ""))
        self.nodes["/t/replicas/r"] = self.nodes["/t/replicas/r"].replace(EPOCH, "c" * 32)
        self.assertIn("unknown epoch", self.audit()[1])
        self.nodes.pop("/t/replicas/r")
        self.assertEqual(self.audit(), (0, ""))

    def test_replica_requires_table_uuid(self):
        self.nodes["/t/replicas/r"] = f"epoch: {EPOCH}\nserver: {INC}\n"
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
        for key in ("/t/parts/p_1_2_1", "/t/log/log-0000000001"):
            self.nodes[key] = (
                self.nodes[key].replace("own blobs: 1", "own blobs: 2").replace("own bytes: 4", "own bytes: 9")
            )
        self.assertIn("missing blob", self.audit()[1])
        self.objects[BLOB[:-1] + "1"] = b"extra"
        self.assertEqual(self.audit(), (0, ""))

    def test_initial_position(self):
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "writes: 0\napplied: -1\nresolved: 0\t0\t0\t0\n"
        self.assertIn("log gap", self.audit()[1])
        self.nodes["/t/log/log-0000000000"] = (
            f"type: create\nepoch: {EPOCH}\nid: {EPOCH}-f0\nresolved: 0\t0\t0\t0\nreplica: r\ncreated: 1\n"
            "metadata: schema\ncolumns: a UInt64\nmetadata version: 0\n"
        )
        self.assertEqual(self.audit(), (0, ""))

    def test_unknown_field(self):
        self.nodes["/t/cleaning"] += "new: field\n"
        with self.assertRaisesRegex(ValueError, "unknown key"):
            self.audit()


if __name__ == "__main__":
    unittest.main()
