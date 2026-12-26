"""Synthetic histories for the one-block insert checker."""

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
        check(**history(self.insert, self.read))
        sync = op("s", "right", "sync", 3, 4, [])
        check(**history(self.insert, dict(sync, outcome="error"), self.read))
        for ops in (
            [dict(self.read, replica="left")],
            [dict(self.read, kind="sequential")],
            [sync, self.read],
            [op("early", "right", "read", 3, 4, A), self.read],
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
            history(self.insert, dict(self.other, rows=A)),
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

    def test_limit(self):
        reads = [op(str(i), "left", "read", 2 * i + 3, 2 * i + 4, A) for i in range(127)]
        final = op("f", "left", "final", 258, 259, A)
        check(["left"], 257, [self.insert, *reads[:-1], final])
        with self.assertRaises(ValueError):
            check(["left"], 257, [self.insert, *reads, final])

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
