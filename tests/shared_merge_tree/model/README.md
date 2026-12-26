# Checking the fault environment

[Environment.tla](Environment.tla) separates a process failure, Keeper session expiry, service execution and delivery of the reply. [FailureWindows.tla](FailureWindows.tla) uses a single-use reservation and one reader to test those distinctions. It does not specify the engine's part layout, log or GC algorithm.

## Run

Use Java 21 and [TLC from TLA+ 1.8.0](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0). The tested jar reports revision `cc8aa01`. From the repository root, with the release's `tla2tools.jar` in `tmp/tlc/`, run

```sh
echo '9b36e67cd0e1200c7c9cb7cb33ee3b23ace9df55d15e90a9a939f04a5a771ea1  tmp/tlc/tla2tools.jar' | sha256sum --check
tests/shared_merge_tree/model/run.sh tmp/tlc/tla2tools.jar tmp/tlc/build
```

The runner uses one worker and a 768 MiB Java heap. It prints a unique directory with the exact modules, configs and a log per run. It requires a complete baseline search and the expected TLC exit code **and** named violation for each negative control. A parse error or resource limit fails the run.

## Scope of the checks

The callback probes require three reachable states. After a Keeper reconnect, the surviving upload worker receives the S3 reply and publishes on the new session. A separate probe requires the upload to land after the writer stops. After a process restart, the old reply can still be queued. `CallbackRouting` checks that only the surviving worker can receive it. The probes negate the target states so TLC prints a trace for each.

The [configuration](FailureWindows.cfg) has two nodes, one upload, one publication and at most two reconnects of the writer. There is one clock tick with up to one tick of skew in either direction per observation. Any node, packet or reply can stall indefinitely. The one fairness assumption is that a continuously enabled sweep eventually runs. This checks eventual collection after release, with no bound on elapsed time. The fixture has terminal states by design, so deadlock detection is off.

The correct fixture checks that active data and live pins have bytes, a resumed reader never consumes a missing object, an acknowledgement implies publication, and released data is eventually absent. The following broken variants check that the corresponding schedules are reachable. IDs refer to the [failure catalogue](../failure_scenarios.md).

| Variant | Counterexample | Expected violation |
| --- | --- | --- |
| `RevokeAck` | R2. The writer stops after acknowledging publication. Recovery revokes the active part. | `AckWasPublished` |
| `LostWorker` | K2. Reconnecting to Keeper blocks an upload callback in a surviving process. | `CallbackRouting` |
| `ExpiredCommit` | K2. The commit accepts an expired session's ownership proof. | `SessionWasLive` |
| `Rollback` | R2. Publication succeeds, its reply is lost and timeout triggers deletion. | `ActiveHasBlob` |
| `Unfenced` | K2. A new session revokes the reservation and GC runs before an old commit arrives. | `ActiveHasBlob` |
| `FastClock` | F11. The collector's clock advances past a deadline while a reader still owns a pin. | `PinHasBlob` |
| `StaleReader` | F11. A paused reader loses the session, then tries to use its cached snapshot after deletion. | `NoMissingRead` |
| `OneSweep` | S2. A delayed upload lands after the only sweep of a revoked reservation. | `EventuallyCollected` |

## Limits of this fixture

`Pin`, `Revoke` and `Drop` are atomic Keeper decisions. `Sweep` combines the eligibility check and object deletion. In a protocol model, separate those operations so other actors can intervene. The example reader handles a missing key by failing the read. It does not need to know if its session is still live.

The fixture uses current Keeper state. It cannot catch a missing `sync` on a stale follower. A model checking read barriers must supply the history and each session's observed position. Requests have at most one delivery per transmission. Lost responses, explicit retries and delays do not model regression of Keeper state. Expiry is independent of the clock. Each observation of a wall clock is within `Skew` of model time.

## Composing a protocol with the environment

- Supply an immutable request record with `session = Session(node)` and a distinct identity per transmission, even for retries of one logical operation. For S3, the session identifies when the worker captured the request. A later Keeper reconnect does not cancel its work. Channels are sets. For example, the fixture uses the operation name because each is sent at most once.
- Couple `Respond` to all effects of one service operation, including the decision to reject it. Check Keeper preconditions there. A client timeout does not remove a pending request. A reply is separately received or lost. The environment permits reordering, so a model that pipelines requests must impose any required per-session ordering.
- Keep acknowledgements and returned rows in a separate history that survives process failure.
- Couple `Crash` to loss of volatile state. A process can open a fresh session before its old one expires. Couple `Expire` to removal of ephemeral rights in the same step, including when the client has yet to notice.
- Keep cached views in the protocol. Schedule the reader independently from publication and cleanup. Use `ClockReadings` for a local wall clock and `now` for elapsed model time.
