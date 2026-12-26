"""Synthetic histories for the checker of inserts and merges."""

from itertools import permutations, product
import unittest

from insert_history import Violation, check


A = [[1, 0], [1, 0], [1, 1]]
B = [[2, 1], [2, 2]]


def op(query, node, kind, start, end, rows, outcome="ok"):
    return dict(query_id=query, replica=node, kind=kind, start=start, end=end, rows=rows, outcome=outcome)


def history(*ops, final=A, second=None):
    return dict(
        replicas=["left", "right"],
        drained=20,
        operations=[
            *ops,
            op("f", "left", "final", 21, 22, final),
            op("g", "right", "final", 23, 24, final if second is None else second),
        ],
    )


class HistoryTest(unittest.TestCase):
    def setUp(self):
        self.insert = op("a", "left", "insert", 1, 2, A)
        self.other = op("b", "right", "insert", 3, 5, B)
        self.read = op("r", "right", "read", 6, 7, [])
        self.unknown = dict(self.insert, outcome="unknown")

    def test_exact_rows(self):
        check(**history(self.insert, final=A[::-1]))
        for rows in (A + A, A + B, A[:-1], A[1:], [[1, 1], [1, 1], [1, 0]], []):
            with self.subTest(rows=rows), self.assertRaises(Violation):
                check(**history(self.insert, final=rows))

    def test_local_and_sequential(self):
        # Equal snapshots have one position, in whatever order the driver lists them.
        later = op("later", "right", "read", 8, 9, A)
        check(**history(self.insert, later, dict(self.read, rows=A)))
        # A smaller snapshot can also come later in the list.
        check(**history(self.insert, op("near", "left", "read", 3, 4, A), self.read))
        # The stale read comes first, although the insert was invoked before it.
        self.assertEqual(check(**history(self.insert, self.read)), ["r", "a", "f", "g"])
        sync = op("s", "right", "sync", 3, 4, [])
        check(**history(self.insert, dict(sync, outcome="error"), self.read))
        for ops in (
            [dict(self.read, replica="left")],
            [dict(self.read, kind="sequential")],
            [sync, self.read],
            [op("early", "right", "read", 3, 4, A), self.read],
            # The older of two overlapping snapshots can finish last.
            [
                op("new", "right", "read", 4, 8, A),
                op("old", "right", "read", 3, 9, []),
                dict(self.read, start=10, end=11),
            ],
        ):
            with self.subTest(ops=ops), self.assertRaises(Violation):
                check(**history(self.insert, *ops))

    def test_unknown(self):
        check(**history(self.unknown, self.read, final=[]))
        check(**history(self.unknown, dict(self.read, kind="sequential")))
        check(**history(self.unknown, self.other, dict(self.read, rows=B), final=A + B))
        with self.assertRaises(Violation):
            check(**history(self.unknown, dict(self.read, rows=A), final=[]))
        with self.assertRaises(Violation):
            check(**history(self.unknown, second=[]))
        with self.assertRaises(Violation):
            check(**history(dict(self.insert, outcome="rejected")))
        with self.assertRaises(Violation):
            check(**history(self.unknown, op("seen", "left", "read", 3, 4, A), dict(self.read, kind="sequential")))

    def test_drain(self):
        # An unknown insert cannot commit between the two final reads.
        with self.assertRaises(Violation):
            check(**history(self.unknown, final=[], second=A))
        for change in (dict(start=19), dict(outcome="error")):
            data = history(self.unknown, final=[])
            data["operations"][-2].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(**data)

    def test_realtime_and_overlap(self):
        with self.assertRaises(Violation):
            check(**history(self.insert, self.other, dict(self.read, rows=B), final=A + B))
        a = dict(self.insert, end=4)
        check(**history(a, self.other, dict(self.read, rows=B), final=A + B))
        with self.assertRaises(Violation):
            check(**history(a, self.other, self.read, final=A + B))
        # Two overlapping reads cannot choose incomparable prefixes.
        with self.assertRaises(Violation):
            check(**history(a, self.other, dict(self.read, rows=B), op("q", "left", "read", 0, 8, A), final=A + B))
        with self.assertRaises(Violation):
            check(**history(dict(self.unknown, start=8, end=9), dict(self.read, rows=A)))

    def test_incomplete(self):
        for data in (
            history(final=[]),
            history(self.insert, self.read, dict(self.read, start=4, end=9, rows=A)),
            history(self.insert, dict(self.other, rows=A[:-1])),
            history(self.insert, dict(self.read, start=1)),
            history(self.insert, dict(self.read, start=8)),
            history(self.insert, dict(self.read, start=-1)),
            history(self.insert, dict(self.read, start=6.5)),
            history(self.insert, dict(self.read, end=7.5)),
            history(self.insert, dict(self.read, replica="missing")),
            history(self.insert, dict(self.read, query_id=1)),
            history(self.insert, dict(self.read, query_id="")),
            history(self.insert, dict(self.read, rows={})),
            history(self.insert, dict(self.read, outcome="unknown")),
            history(self.insert, dict(self.read, outcome="error", rows=A)),
            history(self.insert, dict(self.read, kind="unknown")),
            history(self.insert, op("s", "right", "sync", 3, 4, A)),
            history(dict(self.insert, outcome="error")),
            history(dict(self.insert, rows=[])),
            history(dict(self.insert, rows=A + B)),
            history(dict(self.insert, end=20)),
            history(dict(self.insert, rows=[[1, True]])),
            history(dict(self.insert, rows=[[1, -1]]), final=[[1, -1]]),
            history(dict(self.insert, rows=[[1, 1 << 64]]), final=[[1, 1 << 64]]),
            history(self.insert) | {"replicas": ["left", "right", "missing"]},
            history(self.insert) | {"replicas": {"left": 1, "right": 1}},
            history(self.insert) | {"drained": None},
            history(self.insert) | {"drained": 20.5},
            history(self.insert) | {"operations": {"a": 1}},
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                check(**data)

    def test_replica_labels(self):
        for label in (1, ""):
            data = history(self.insert)
            data["replicas"][1] = label
            data["operations"][-1]["replica"] = label
            with self.subTest(label=label), self.assertRaises(ValueError):
                check(**data)

        data = history(self.insert)
        data["operations"].append(op("extra", "left", "final", 25, 26, A))
        with self.assertRaises(ValueError):
            check(**data)

        # A duplicate label can pass the count of final reads if both are repeated.
        data["replicas"].append("left")
        with self.assertRaises(ValueError):
            check(**data)

    def test_merge(self):
        # A merge changes no rows. It returns after its replica has applied it.
        merge = op("m", "right", "merge", 3, 4, [])
        check(**history(self.insert, merge, dict(self.read, rows=A)))
        check(**history(self.insert, dict(merge, outcome="error"), self.read))
        check(**history(self.insert, dict(merge, replica="left"), self.read))
        check(**history(self.insert, dict(merge, end=8), self.read))
        for rows in ([], A[:-1], A + A):
            with self.subTest(rows=rows), self.assertRaises(Violation):
                check(**history(self.insert, merge, dict(self.read, rows=rows)))
        for change in (dict(rows=A), dict(outcome="unknown")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(**history(self.insert, dict(merge, **change)))

    def test_retry(self):
        # All attempts with one block are one insert, on whatever replica they run.
        retry = op("again", "right", "insert", 3, 5, A[::-1])
        stale = dict(self.read, replica="left")
        for ops in (
            [self.insert, retry, dict(self.read, rows=A)],
            [self.unknown, retry, dict(self.read, rows=A)],
            [self.insert, dict(retry, outcome="unknown"), self.read],
            [self.insert, dict(retry, outcome="rejected"), self.read],
            [dict(self.insert, outcome="rejected"), retry, dict(self.read, rows=A)],
            # The first attempt has told nobody that it committed.
            [self.unknown, retry, stale],
            [self.unknown, retry, op("q", "left", "sequential", 0, 4, [])],
            # The block was there before the retry, so the first attempt committed it.
            [dict(self.insert, start=0, end=8), op("q", "right", "read", 1, 2, A), retry],
        ):
            with self.subTest(ops=ops):
                check(**history(*ops))
        check(**history(self.unknown, dict(retry, outcome="unknown"), final=[]))
        for ops in (
            [self.insert, retry, dict(self.read, rows=A + A)],
            # The acknowledged retry binds the replica that has answered it, and every sequential read.
            [self.insert, retry, self.read],
            [self.unknown, retry, self.read],
            [self.unknown, retry, dict(stale, kind="sequential")],
            # The first attempt still runs, but the retry has proved the commit.
            [dict(self.insert, end=8), retry, dict(stale, kind="sequential")],
            # A rejected attempt has not committed, so the block is not older than the retry.
            [
                dict(self.insert, start=0, end=1, outcome="rejected"),
                op("q", "left", "read", 2, 4, A),
                dict(retry, start=5, end=6),
            ],
        ):
            with self.subTest(ops=ops), self.assertRaises(Violation):
                check(**history(*ops))
        with self.assertRaises(Violation):
            check(**history(self.unknown, retry, final=[]))
        with self.assertRaises(Violation):
            check(**history(dict(self.insert, outcome="rejected"), dict(retry, outcome="rejected")))
        # A repeated insert has read the log to its end, not only to its own block.
        both = [self.insert, self.other, op("again", "left", "insert", 6, 7, A)]
        check(**history(*both, op("r", "right", "read", 8, 9, A + B), final=A + B))
        with self.assertRaises(Violation):
            check(**history(*both, op("r", "left", "read", 8, 9, A), final=A + B))

    def test_long(self):
        blocks = [[[i, 0], [i, 0], [i, 1]] for i in range(300)]
        ops = []
        for i, rows in enumerate(blocks):
            start = 6 * i + 1
            node = ("left", "right")[i % 2]
            seen = [row for block in blocks[: i + 1] for row in block]
            ops.append(op(f"w{i}", node, "insert", start, start + 1, rows))
            ops.append(op(f"m{i}", node, "merge", start + 2, start + 3, []))
            ops.append(op(f"r{i}", node, "sequential", start + 4, start + 5, seen))
        final = [row for block in blocks for row in block]
        for i, node in enumerate(("left", "right")):
            ops.append(op(f"f{i}", node, "final", 1802 + 2 * i, 1803 + 2 * i, final))
        self.assertEqual(check(["left", "right"], 1801, ops), [item["query_id"] for item in ops])
        ops[-3]["rows"] = ops[-3]["rows"][:-3]
        with self.assertRaises(Violation):
            check(["left", "right"], 1801, ops)

    def test_against_enumeration(self):
        # Independent oracle for two writes and two sequential snapshots.
        # Enumerate orders, placing each operation as early as its interval allows.
        for start, end in ((1, 2), (1, 7), (6, 9)):
            for uncertain in (False, True):
                a = dict(self.unknown if uncertain else self.insert, start=start, end=end)
                b = dict(self.other, start=3, end=8)
                reads = [op("r", "left", "sequential", 0, 4, []), op("s", "right", "sequential", 5, 10, [])]
                legal = set()
                for order in permutations([a, b, *reads]):
                    earliest = 0
                    present = set()
                    views = {}
                    for event in order:
                        earliest = max(earliest, event["start"])
                        if event["outcome"] == "ok" and earliest >= event["end"]:
                            break
                        if event["kind"] == "insert":
                            present.add(event["query_id"])
                        else:
                            views[event["query_id"]] = "".join(sorted(present))
                    else:
                        legal.add((views["r"], views["s"]))
                rows = {"": [], "a": A, "b": B, "ab": A + B}
                for left, right in product(rows, repeat=2):
                    data = history(
                        a, b, dict(reads[0], rows=rows[left]), dict(reads[1], rows=rows[right]), final=A + B
                    )
                    with self.subTest(start=start, end=end, uncertain=uncertain, left=left, right=right):
                        if (left, right) in legal:
                            check(**data)
                        else:
                            with self.assertRaises(Violation):
                                check(**data)


if __name__ == "__main__":
    unittest.main()
