"""Check one drained, insert-only history of an initially empty `SharedMergeTree`."""

import argparse
from collections import Counter
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
import json
import sys


class Violation(Exception):
    """The recorded successful reads cannot come from a single commit order."""


def require(condition, message):
    if not condition:
        raise ValueError(message)


@dataclass(frozen=True)
class Operation:
    query_id: str
    replica: str
    kind: str
    start: int
    end: int
    outcome: str
    rows: list

    def validate(self, replicas, drained):
        require(type(self.query_id) is str and self.query_id, "missing query id")
        require(self.replica in replicas, f"unknown replica for {self.query_id}")
        require(
            type(self.start) is int and type(self.end) is int and 0 <= self.start < self.end, "invalid interval"
        )
        require(self.kind in ("insert", "read", "sequential", "sync", "final"), "unknown operation")
        if self.kind == "final":
            require(self.start > drained and self.outcome == "ok", "missing successful read after drain")
        else:
            require(self.end < drained, "operation not finished before drain")
        require(type(self.rows) is list, "expected row list")
        for row in self.rows:
            require(
                type(row) is list and len(row) == 2 and all(type(n) is int and 0 <= n < 1 << 64 for n in row),
                f"expected two `UInt64` columns in {self.query_id}",
            )
        if self.kind == "insert":
            require(self.outcome in ("ok", "unknown", "rejected"), "invalid insert outcome")
            require(len({block for block, _ in self.rows}) == 1, "expected a single nonempty block")
        else:
            require(self.outcome in ("ok", "error"), "invalid read or sync outcome")
            if self.kind == "sync" or self.outcome == "error":
                require(not self.rows, "rows on a sync or a failed query")


def check(replicas, drained, operations):
    """Return one witness order, with reads placed at their snapshot positions."""
    require(type(replicas) is list and replicas and all(type(r) is str and r for r in replicas), "bad replicas")
    require(len(set(replicas)) == len(replicas), "duplicate replica")
    require(type(drained) is int and drained > 0, "missing drain barrier")
    require(type(operations) is list and 0 < len(operations) <= 128, "expected 1 to 128 operations")
    ops = [Operation(**data) for data in operations]
    for op in ops:
        op.validate(replicas, drained)
    require(len({op.query_id for op in ops}) == len(ops), "duplicate query id")
    require(len({t for op in ops for t in (op.start, op.end)}) == 2 * len(ops), "duplicate event index")
    finals = Counter(op.replica for op in ops if op.kind == "final")
    require(finals == Counter(replicas), "expected one final read per replica")

    writes = {}
    committed = set()
    for op in ops:
        if op.kind == "insert":
            block = op.rows[0][0]
            require(block not in writes, f"reused block id {block}")
            writes[block] = op
            if op.outcome == "ok":
                committed.add(block)
    require(writes, "no inserts")

    snapshots = {}
    for op in ops:
        if op.kind in ("insert", "sync") or op.outcome != "ok":
            continue
        seen = {}
        for block, value in op.rows:
            seen.setdefault(block, Counter())[value] += 1
        for block, values in seen.items():
            write = writes.get(block)
            if write is None or write.outcome == "rejected":
                raise Violation(f"{op.query_id} returned unexpected block {block}")
            if values != Counter(value for _, value in write.rows):
                raise Violation(f"{op.query_id} returned the wrong rows or multiplicities for {write.query_id}")
        snapshots[op.query_id] = set(seen)
        # An unknown insert must have committed if any read saw it.
        # An unobserved one can be omitted from the witness.
        committed.update(seen)

    order = TopologicalSorter()
    active = [op for op in ops if op.kind != "insert" and op.outcome == "ok"]
    active.extend(writes[block] for block in sorted(committed))
    for op in active:
        order.add(op.query_id)
        if op.query_id in snapshots:
            for block in committed:
                query = writes[block].query_id
                if block in snapshots[op.query_id]:
                    order.add(op.query_id, query)
                else:
                    order.add(query, op.query_id)

        for prior in active:
            # Unknown commits can land after the client has stopped waiting.
            deadline = drained if prior.outcome == "unknown" else prior.end
            if deadline >= op.start:
                continue
            # A local read may take a stale prefix, but cannot go behind
            # a local acknowledgement, a sync or a prior local snapshot.
            if op.kind != "read" or op.replica == prior.replica:
                order.add(op.query_id, prior.query_id)
    try:
        return list(order.static_order())
    except CycleError as exc:
        raise Violation(f"impossible order {' -> '.join(exc.args[1])}") from exc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history")
    args = parser.parse_args()
    try:
        with open(args.history, encoding="utf-8") as source:
            witness = check(**json.load(source))
    except Violation as exc:
        print(exc, file=sys.stderr)
        return 1
    except (OSError, ValueError, TypeError) as exc:
        print(f"incomplete history {exc}", file=sys.stderr)
        return 2
    print(json.dumps({"witness": witness}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
