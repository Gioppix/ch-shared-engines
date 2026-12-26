"""Check one drained history of inserts and merges in an initially empty `SharedMergeTree`."""

import argparse
from collections import Counter
from dataclasses import dataclass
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
        require(self.kind in ("insert", "read", "sequential", "sync", "merge", "final"), "unknown operation")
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
            require(self.outcome in ("ok", "error"), "invalid outcome")
            if self.kind in ("sync", "merge") or self.outcome == "error":
                require(not self.rows, "unexpected rows")


def check(replicas, drained, operations):
    """Return one witness order, with reads placed at their snapshot positions."""
    require(type(replicas) is list and replicas and all(type(r) is str and r for r in replicas), "bad replicas")
    require(len(set(replicas)) == len(replicas), "duplicate replica")
    require(type(drained) is int and drained > 0, "missing drain barrier")
    require(type(operations) is list and operations, "no operations")
    ops = [Operation(**data) for data in operations]
    for op in ops:
        op.validate(replicas, drained)
    require(len({op.query_id for op in ops}) == len(ops), "duplicate query id")
    require(len({t for op in ops for t in (op.start, op.end)}) == 2 * len(ops), "duplicate event index")
    finals = Counter(op.replica for op in ops if op.kind == "final")
    require(finals == Counter(replicas), "expected one final read per replica")

    attempts = {}
    for op in ops:
        if op.kind == "insert":
            attempts.setdefault(op.rows[0][0], []).append(op)
    require(attempts, "no inserts")
    submitted = {block: Counter(value for _, value in same[0].rows) for block, same in attempts.items()}
    writes = {}
    for block, same in attempts.items():
        for op in same:
            require(
                Counter(value for _, value in op.rows) == submitted[block], f"{op.query_id} repeats other rows"
            )
        # Whenever one of the attempts can have committed the block, the first
        # of them that was not rejected can have done it.
        if possible := [op for op in same if op.outcome != "rejected"]:
            writes[block] = min(possible, key=lambda op: op.start)

    snapshots = []
    for op in ops:
        if op.kind not in ("read", "sequential", "final") or op.outcome != "ok":
            continue
        seen = {}
        for block, value in op.rows:
            seen.setdefault(block, Counter())[value] += 1
        for block, values in seen.items():
            if block not in writes:
                raise Violation(f"{op.query_id} returned unexpected block {block}")
            if values != submitted[block]:
                raise Violation(
                    f"{op.query_id} returned the wrong rows or multiplicities for {writes[block].query_id}"
                )
        snapshots.append((set(seen), op))

    # All snapshots are prefixes of one order, so each contains the smaller
    # ones. An insert gets an even position, just before the first snapshot
    # that contains it. A read gets the odd position of its snapshot.
    position = {}
    known = set()
    previous = None
    level = 0
    for blocks, op in sorted(snapshots, key=lambda item: len(item[0])):
        if not known <= blocks:
            raise Violation(f"{previous} and {op.query_id} are not prefixes of one order")
        if previous is None or blocks != known:
            level += 1
        for block in blocks - known:
            position[writes[block].query_id] = 2 * level
        position[op.query_id] = 2 * level + 1
        known = blocks
        previous = op.query_id
    for block, op in writes.items():
        # An unknown insert that no read saw can be omitted from the witness.
        if block not in known and any(attempt.outcome == "ok" for attempt in attempts[block]):
            position[op.query_id] = 2 * level + 2

    events = []
    for op in ops:
        if op.query_id in position or (op.kind in ("insert", "sync", "merge") and op.outcome == "ok"):
            # Unknown commits can land after the client has stopped waiting.
            events.append((op.start, True, op))
            events.append((drained if op.outcome == "unknown" else op.end, False, op))

    # The latest position that has finished, anywhere and on each replica.
    everywhere = (0, None)
    local = dict.fromkeys(replicas, everywhere)
    active = []
    for _, starts, op in sorted(events, key=lambda event: event[0]):
        if starts:
            # A local read may take a stale prefix, but cannot go behind a local
            # acknowledgement, a sync, a merge or a prior local snapshot.
            bound, prior = local[op.replica] if op.kind == "read" else everywhere
            if op.query_id not in position and op.kind == "insert":
                # A repeated insert is a sync that has also seen the block.
                bound = max(bound, position[writes[op.rows[0][0]].query_id])
            if position.setdefault(op.query_id, bound) < bound:
                raise Violation(f"{op.query_id} is ordered before {prior}, which had finished")
            active.append(op)
        else:
            finished = position[op.query_id], op.query_id
            everywhere = max(everywhere, finished, key=lambda item: item[0])
            local[op.replica] = max(local[op.replica], finished, key=lambda item: item[0])
    # Operations with one position stay in the order of their invocation.
    return [op.query_id for op in sorted(active, key=lambda op: position[op.query_id])]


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
