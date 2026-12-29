"""Offline checks for sessions that would favour our side, and for the parts of the claim that do not suit us."""

import contextlib
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import report

LIST = (report.HERE / "workloads.json").read_bytes()
WORKLOADS = json.loads(LIST)
FACTS = {"ours": {"version": "1"}, "cloud": {"version": "1"}}
PINNED = {"1 clients": 0.95, "32 clients": 0.95}


def server(rig, **changes):
    rig = WORKLOADS["rigs"][rig]
    disk = rig["limits"]
    return {"started": 1, "accounts_kept": True, "cpu.max": f"{rig['cpus'] * 100000} 100000", "memory.max": str(rig["memory_gib"] * 2**30),
            "io.max": f"259:3 rbps={disk['disk_read_bytes_per_second']} wbps={disk['disk_write_bytes_per_second']} "
                      f"riops={disk['disk_reads_per_second']} wiops={disk['disk_writes_per_second']}", **changes}


class Claim(unittest.TestCase):
    def claim(self, limits=None, pinned=(PINNED,) * 5, invalid=None, drivers=("a",) * 5, control=1.0, client=0.95):
        """Five sessions in which each class is 10 % faster on our side. `pinned` has the ratios with our servers on fixed cores, `client` is the
        ratio of the times in the client."""
        with tempfile.TemporaryDirectory() as root:
            folders = [Path(root, str(number)) for number in range(5)]
            for number, folder in enumerate(folders):
                folder.mkdir()
                identity = {"workloads_sha256": hashlib.sha256(LIST).hexdigest(), "driver_sha256": drivers[number], "session": number, "rig": "small",
                            "rehearsal": False}
                kept = {"limits": [server("small"), limits or server("small")]}
                units = [(item["id"], name, 0.9, None) for item in WORKLOADS["classes"] for name in ("1 clients", "32 clients")]
                units += [("control", "C0", control, None), ("way to the server", "SELECT 1, 1 clients", 0.5, None)]
                units += [(report.PINNED, name, ratio, invalid if name == "32 clients" else None) for name, ratio in pinned[number].items()]
                lines = [{"facts": FACTS, **kept}]
                for name, item, ratio, why in units:
                    row = lambda value, in_client, replicas: {
                        "value": value, "p50": value, "p95": value, "p99": value, "client_p50": in_client, "client_p99": in_client, "per_second": 1 / value,
                        "invalid": why, "clients": 32, "replicas": replicas}
                    lines.append({"unit": [name, item, 0], "class": name, "item": item, "results": {
                        "ours": [row(ratio, client, {"1": 5, "2": 5})], "cloud": [row(1.0, 1.0, {"1": 9, "2": 1})]}})
                lines.append({"finished": [], **kept})
                (folder / "results.jsonl").write_text("".join(json.dumps(identity | line) + "\n" for line in lines))
            shown = io.StringIO()
            with patch("sys.argv", ["report.py", "--first", *map(str, folders)]), contextlib.redirect_stdout(shown):
                report.main()
            return shown.getvalue()

    def test_limits_of_the_rig(self):
        self.assertIn("| lookup_hot | 0.900 (0.900 to 0.900) | met |", self.claim())
        # By the rule of the control queries.
        self.claim(limits=server("small", **{"cpu.max": "360000 100000"}))

    def test_more_than_the_rig(self):
        for name, limits in {"another rig": server("full"), "no limit for the CPU": server("small", **{"cpu.max": "max 100000"}),
                             "a shorter period": server("small", **{"cpu.max": "40000 10000"}),
                             "no limit for the memory": server("small", **{"memory.max": "max"}), "no limit for the disk": server("small", **{"io.max": ""}),
                             "limits.py has ended": server("small", accounts_kept=False)}.items():
            with self.subTest(name), self.assertRaisesRegex(report.Refused, "did not have the limits of the rig"):
                self.claim(limits=limits)

    def test_fixed_cores(self):
        missing = "lookup_hot is not met with our servers on as many cores"
        self.assertNotIn(missing, self.claim())
        self.assertIn(missing, self.claim(pinned=({"1 clients": 1.0, "32 clients": 1.3},) * 5))
        # The mean is below 1, but the upper end of the interval is not.
        self.assertIn(missing, self.claim(pinned=tuple({"1 clients": ratio, "32 clients": ratio} for ratio in (0.8, 0.9, 1.0, 1.1, 1.2))))
        # The items with one client alone show nothing.
        self.assertIn(f"{missing}: 32 clients, p50 has no number", self.claim(invalid="8 of 9 queries are in the query log"))
        self.assertIn(f"{missing}: 1 clients, p50 has no number", self.claim(pinned=(PINNED,) * 4 + ({},)))

    def test_time_in_the_client(self):
        self.assertNotIn("is met only with the time in the server", self.claim())
        shown = self.claim(client=1.2)
        for name in ("lookup_hot", "small_insert"):
            self.assertIn(f"{name} is met only with the time in the server, not with the time in the client: 1.200", shown)

    def test_control_queries(self):
        self.claim(control=0.96)
        with self.assertRaisesRegex(report.Refused, "more than 5 % faster in the control queries"):
            self.claim(control=0.94)

    def test_balancer(self):
        shown = self.claim()
        self.assertIn("Way to the server, SELECT 1, 1 clients, p50 and p99 in ms: cloud 1.00 and 1.00, ours 0.50 and 0.50", shown)
        self.assertIn("Largest part of the queries on one replica, lookup_hot: cloud 0.90, ours 0.50", shown)

    def test_versions_of_the_driver(self):
        for drivers in (("a", "a", "a", "a", "b"), (None,) * 5):
            with self.subTest(drivers), self.assertRaisesRegex(report.Refused, "the same version of run.py"):
                self.claim(drivers=drivers)


if __name__ == "__main__":
    unittest.main()
