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
    f"partition: 00\nchecksum: FAFAFAFAFAFAFAFAFAFAFAFAFAFAFAFA\ncreated: 1\nstorage: packed\nhead: 1\t2\nown blobs: 1\nblob: {BLOB}\t4\tdata\n"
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
            "/t/format": "layout version: 1\n",
            "/t/recovery": "generation: 0\nstate: off\nposition: 0\n",
            f"/t/epochs/{EPOCH}": "",
            f"/t/epochs/{EPOCH}/position": "applied: 0\nresolved: 1\t0\t0\t0\n",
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
        self.nodes["/t/block_numbers/p"] += "void: 2\t3\n"
        self.assertIn("overlap", self.audit()[1])

    def test_log(self):
        self.nodes.pop("/t/parts/p_1_2_1")
        self.assertIn("unexplained", self.audit()[1])

    def test_partial_dropped_owner(self):
        old = "c" * 32
        owner = "d" * 32 + "-i1"
        removal = EPOCH + "-m5"
        self.nodes[f"/root/dropped/{old}"] = (
            IDENTITY.replace(INC, old) + "T: /old\nobject storage: s3\nendpoint: test\nbucket: b\nprefix: \n"
        )
        self.objects[f"recovery/{old}/table"] = encode(
            IDENTITY.replace(INC, old) + "root: /root\nT: /old\ncreated: 1\n"
        )
        self.nodes[f"/root/refs/{owner}"] = ""
        self.nodes[f"/root/refs/{owner}/{removal}"] = f"incarnation: {INC}\nT: /t\nown blobs: 2\n"
        key = "/t/log/log-0000000001"
        self.nodes[key] = self.nodes[key].replace("type: insert", "type: merge")
        self.nodes[key] += f"remove: p_0_0_0\t{removal}\t0\t{owner}\t{old}\t2\n"
        prefix = f"00/{old}/" + "d" * 32 + "/i1/"
        self.objects[prefix + "0"] = b"data"
        self.assertIn("missing dropped owner", self.audit()[1])
        self.objects[prefix + "1"] = b"second"
        self.assertEqual(self.audit(), (0, ""))

    def test_initial_position(self):
        self.nodes[f"/t/epochs/{EPOCH}/position"] = "applied: -1\nresolved: 0\t0\t0\t0\n"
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
