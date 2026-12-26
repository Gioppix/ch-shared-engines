# Insert histories for `SharedMergeTree`

This checker covers one initially empty table, one incarnation, synchronous single-block inserts, their retries and merges. Each block must belong to one partition. Parts in different partitions commit separately and a read may see only some of them. Run `python3 tests/shared_merge_tree/check_insert_history.py` for the examples and an independent enumeration of 96 small histories. Use `python3 tests/shared_merge_tree/insert_history.py HISTORY.json` for a recorded run.

Use a separate `replica` label for each physical server. After a copy, two servers may have the same replica name but different local snapshots. A server that loses its name cannot supply a successful `final` read. Such a run is incomplete for this checker. Test the displaced server's refusals separately.

The controller numbers invocations, completions and the drain event under one lock. A successful ordinary read uses `read`. A read with `select_sequential_consistency = 1` uses `sequential`. Record `SYSTEM SYNC REPLICA` as its own `sync` operation, followed by a separate read. Record an `OPTIMIZE` as `merge`, with outcome `ok` only if it has committed a merge, for example with `optimize_throw_if_noop = 1`. Any other outcome is an `error` and proves nothing. Each replica must have a successful `final` sequential read after the drain. The controller must establish that outstanding attempts can no longer publish, for example by finishing all clients and checking the Keeper fences after a barrier. Recording just a timeout cannot establish a drain.

```json
{
  "replicas": ["a", "b"],
  "drained": 5,
  "operations": [
    {"query_id":"w", "replica":"a", "kind":"insert", "start":1, "end":2, "outcome":"ok", "rows":[[1,7],[1,7]]},
    {"query_id":"r", "replica":"b", "kind":"read", "start":3, "end":4, "outcome":"ok", "rows":[]},
    {"query_id":"fa", "replica":"a", "kind":"final", "start":6, "end":7, "outcome":"ok", "rows":[[1,7],[1,7]]},
    {"query_id":"fb", "replica":"b", "kind":"final", "start":8, "end":9, "outcome":"ok", "rows":[[1,7],[1,7]]}
  ]
}
```

Each row holds two `UInt64` values. The first is a block id chosen by the test. Every insert has its own, and only a retry repeats it, with the same rows and the same deduplication token. The second is a payload that may repeat within the block. Store the complete submitted rows for an insert, even if its outcome is `unknown` or `rejected`. A definite rejection says that this attempt has not committed the block. Any observation of an unknown insert requires it to commit exactly once, possibly after the response. A failed read, sync or merge has outcome `error` and an empty row list. Keep the raw failure and any partial result separately. The driver decides which errors a fault may produce.

## Why the order test works

Every successful snapshot is a prefix of one commit order. So the snapshots, sorted by size, each contain the one before. This gives every read a level and puts every insert just before the first level that contains it. Acknowledged inserts that no read saw come last. A block's entire multiset must agree with the submitted one. An unknown block that no read observed can be omitted.

Each operation also has an interval. An acknowledged write, sequential read or synchronization takes effect between invocation and response. An unknown insert has the drain as upper bound. An ordinary read may choose an older prefix up to its response. An operation that begins after another one has finished must not have a lower position. For an ordinary read this holds only for operations on the same replica. The check goes through all events by index and keeps the highest finished position, one for all replicas and one for each. A synchronization takes the highest position that had finished when it began. Placing it later could only forbid more. Operations with the same position are ordered by their invocation, which no pair of disjoint intervals contradicts. The resulting order witnesses a legal history.

All attempts with one block are one insert. It can have committed from the start of the first attempt that was not rejected, and it had committed when any attempt was acknowledged. The checker does not have to know which attempt it was: whenever one of them can have committed, the first can have done it. An acknowledged retry adds no rows. Before it answers, its replica reads the log up to a view that is newer than the start of the retry. So it counts as a synchronization of this replica that has also seen the block. A block that was committed twice shows up as a wrong multiset. This is valid only while Keeper keeps the token: keep `replicated_deduplication_window` and `replicated_deduplication_window_seconds` larger than the run, and do not drop or detach parts. The history does not show whether the retries met an insert that had committed. The driver has to prove this.

A merge replaces parts and must not change any row, so it needs no place among the inserts. A lost or doubled input shows up as a wrong multiset. A successful merge has one effect on the order: the statement returns only after its own replica has applied the entry of the merge, and this entry follows every insert that was acknowledged before the statement began. So it counts as a synchronization of this replica. The history does not show whether reads and merges really overlapped. The driver has to prove this, for example from the log entries.

Exit 0 prints one witness. Exit 1 reports a violated row or ordering constraint. Exit 2 means invalid or incomplete instrumentation. Preserve the full history on either failure. This scope excludes expired or void tokens, asynchronous inserts, mutations, TTL, engines that change rows in a merge, and table replacement. A valid history says nothing about bytes unreachable from the table. Run the independent Keeper and S3 audit as well.
