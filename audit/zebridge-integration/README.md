# ZeBridge durability addendum and integration boundary

Updated 2026-12-28 after the user supplied the existing application mitigation and kernel-crash results. This updates the earlier client-only assessment: ZeBridge already retains an upstream replay window instead of treating a JetStream PublishAck as immediate permission to release PostgreSQL WAL.

## Decision

Keep the existing ZeBridge combination for the planned integration:

- NATS 2.15.4 with server-side `sync_interval: "5s"`.
- Bridge `CONFIRM_HOLD_MS=6000`, the compiled default when the variable is absent.
- Missing generation-object repair from `4bcf605e8c072bfbc932b4a88d729573d228add4`.
- Existing replay, duplicate handling and message-identity checks, together with the NATS client audit-branch fixes.

No ZeBridge code, server/environment configuration or submodule pointer was changed in this update. No integration run or VPS crash was started. The application currently still references NATS client 163f8ab; moving it to the audit fixes belongs to the later controlled integration.

## Source evidence reviewed

ZeBridge HEAD: `82ac3e98b7bd1af99e1596d62ae3a8790a536d33`. The inspected files have no worktree diff from that revision; unrelated existing ZeBridge worktree changes were left alone. Source hashes and evidence classifications are in source-review.json.

| Behavior | Verified source |
|---|---|
| Default hold is 6000 ms; environment parsing uses that default | [config.zig:195](/Users/nevendrean/code/zig/ZeBridge/src/config.zig:195), [args.zig:577](/Users/nevendrean/code/zig/ZeBridge/src/args.zig:577) |
| Offer a completed pipeline position with an observation time; coalescing/overflow uses the later time | [confirm_gate.zig:32](/Users/nevendrean/code/zig/ZeBridge/src/confirm_gate.zig:32) |
| Release only samples at least hold_ms old; released LSN does not decrease | [confirm_gate.zig:48](/Users/nevendrean/code/zig/ZeBridge/src/confirm_gate.zig:48) |
| Duration clock uses CLOCK_MONOTONIC | [utils.zig:163](/Users/nevendrean/code/zig/ZeBridge/src/utils.zig:163) |
| Periodic/byte-based PostgreSQL feedback goes through the gate | [bridge.zig:1931](/Users/nevendrean/code/zig/ZeBridge/src/bridge.zig:1931), [bridge.zig:2502](/Users/nevendrean/code/zig/ZeBridge/src/bridge.zig:2502) |
| Heartbeat/drained/reply-requested feedback also uses released positions | [bridge.zig:1972](/Users/nevendrean/code/zig/ZeBridge/src/bridge.zig:1972), [bridge.zig:2098](/Users/nevendrean/code/zig/ZeBridge/src/bridge.zig:2098), [bridge.zig:2132](/Users/nevendrean/code/zig/ZeBridge/src/bridge.zig:2132) |
| Final shutdown feedback confirms only a position already released by the gate | [bridge.zig:2661](/Users/nevendrean/code/zig/ZeBridge/src/bridge.zig:2661) |
| Generated server configuration specifies five-second sync | [nats-server.conf.template:628](/Users/nevendrean/code/zig/ZeBridge/nats-server.conf.template:628) |
| Missing recorded object forces a new full and excludes the lost chain | [generation_producer.zig:1572](/Users/nevendrean/code/zig/ZeBridge/src/generation_producer.zig:1572); commit 4bcf605 |
| Store checks examine each object kind's newest object, and all recorded candidates on the first pass | [generation_producer.zig:2261](/Users/nevendrean/code/zig/ZeBridge/src/generation_producer.zig:2261) |
| Existing missing-object scenario covers a restarted bridge and a bridge that stays up | [nats_power_loss.py:325](/Users/nevendrean/code/zig/ZeBridge/scripts/scenarios/nats_power_loss.py:325), [nats_power_loss.py:362](/Users/nevendrean/code/zig/ZeBridge/scripts/scenarios/nats_power_loss.py:362) |

The hub's actual line 36 and absence of an environment override are user-reported deployment facts; neither the hub nor its environment file was accessed here. The repository's default/configuration paths support that account.

## Corrected risk assessment

The unprotected failure would be: publication acknowledged, PostgreSQL told it may release the corresponding WAL, then NATS loses the unsynced publication. The missing upstream input cannot be recovered by consumer deduplication alone.

ZeBridge's hold changes the PostgreSQL step. An acknowledged position is retained until its gate age reaches six seconds, providing a replay window around the five-second server sync policy. Restart can therefore republish changes from WAL when NATS loses its recent end. This is an application-level recovery safeguard already implemented in ZeBridge; the earlier report should not characterize the configured bridge as simply advancing its slot immediately on PublishAck.

The code establishes a minimum-age gate. Relating that age to actual disk durability assumes the relevant NATS sync completes within the chosen margin and PostgreSQL/WAL remains recoverable. The gate does not observe an fsync completion or query a durable broker frontier. Record the crash evidence for the tested configuration rather than turning `6000 > 5000` alone into a universal guarantee for every storage stall, corruption or failure topology. This qualification is not a request to replace the user's chosen configuration with `sync: always`.

The missing-object repair addresses a separate cross-store recovery hole: PostgreSQL can retain generation bookkeeping for an object lost by NATS. Commit 4bcf605 checks the store and forces a new full when a recorded object is missing, including on a quiet table. That prevents clients being left permanently on a manifest whose object cannot be fetched. Checking the store can fail transiently; the implementation distinguishes a definite missing object from a failed check.

The documented sequence/message-ID checks also matter: a rolled-back stream may reuse sequence numbers. Duplicate suppression alone must not make a client skip a different message that now occupies an old sequence. [OPERATIONS.md:706](/Users/nevendrean/code/zig/ZeBridge/OPERATIONS.md:706) describes those fences. Their full consumer implementation was not re-audited here.

F-09 remains the separate consumer-ACK distinction: ordinary ACK loss can cause redelivery. A confirmed consumer ACK does not replace ZeBridge's WAL hold, producer repair or replay handling. No new ACK API is required by this clarification.

## Reported crash validation

These are the user's reported scratch-VPS experiments from 20 December, not tests executed or raw VPS logs independently reviewed in this client audit:

| Configuration / stage | Reported observation |
|---|---|
| Six-second hold, initial nine real sysrq kernel crashes | NATS lost acknowledged data, including up to 24 messages in one event; clients remained exact |
| Zero-hold negative control | Offline clients permanently missed 19 rows |
| After the missing-object repair | 14 of 14 crashes passed |

The stages are not added into a new aggregate crash count. The user reports unchanged bridge publication throughput, additional WAL retention, and replay of the recent window after restart. The hold itself does not delay publishing; normal confirmation latency and retained WAL increase. Performance and kernel-crash results have not been remeasured with the audited client branch.

The repository also contains gate unit cases for age/zero-hold/coalescing and deterministic store-rollback scenarios in nats_power_loss.py. Their presence/source was inspected; they were not run during this documentation update. The earlier NATS-client proxy/process tests remain their own evidence and do not become kernel-crash tests by attribution.

## Acceptance for the later integration

### I/O backend baseline

The user confirms that ZeBridge uses `init.io`, the stdlib threaded backend, rather than zio. A separate narrow source review at ZeBridge `6f6f666104b6850703dbee80561825683f02ed38` confirms `src/bridge.zig:840` takes `init.io`; `src/generation_producer.zig` passes its stored I/O interface to NATS connections. The libzb real-consumer transport also owns `std.Io.Threaded` through its platform helper. On Android that helper substitutes DNS lookup and manages process signal-handler lifetime; these consumer-specific paths are not certified by the macOS client tests. This review does not replace the earlier durability review's pinned revision. Exact file hashes and scope are in [io-backend-review.json](io-backend-review.json).

The audited fault worker uses `std.testing.io`; the pinned Zig 0.17.1 `std/testing.zig:23` declares that instance as `Io.Threaded`. The normal process startup likewise constructs `std.Io.Threaded` for `init.io`. Existing audit passes therefore concern the threaded backend. No zio integration or performance comparison was executed.

[zio's README](https://github.com/lalinsky/zio/blob/main/README.md) describes an alternative `std.Io` implementation that schedules coroutines across OS threads. Keep ZeBridge's existing threaded backend for the first combined integration. The README's small-connection guidance is not an observed resource limit or evidence that ZeBridge needs migration; count waiting tasks and consumer instances as well as sockets.

Measure thread count, RSS, CPU/context switches, throughput and p95/p99 latency under representative connection/subscription counts, bursts, backpressure and recovery. Include WAL retention/replay and shutdown time. If this exposes a runtime bottleneck, assess a compiler-compatible pinned zio revision separately against the same workload and cancellation, deadline, TLS, reconnect and drain oracles. Runtime construction, blocking work and consumer platform helpers need review in that phase. No migration, dependency change or promised performance gain is part of this audit.

### Durability and recovery acceptance

Run on an explicitly owned ZeBridge test stack, with the exact application/client/server revisions and effective settings recorded:

1. Retain the five-second sync, six-second hold and 4bcf605 repair. Check the effective settings on every relevant NATS server and the bridge instance.
2. Verify PostgreSQL confirmation uses the completed, contiguous pipeline frontier and never an unheld position. Include periodic/byte updates, idle keepalives, reconnect and final graceful shutdown.
3. Exercise the client's new deadline, cancellation, backpressure and drain behavior while publications are awaiting acknowledgement or hold maturity. A timeout/unknown publish outcome must not prematurely advance PostgreSQL confirmation; retry uses the existing stable IDs.
4. Repeat owned kernel-crash recovery, separately from process stops and proxy ACK loss. Compare online, offline, fresh and seeding consumers with PostgreSQL after recovery, including both libzb and the TypeScript consumer where applicable.
5. Include sequence reuse and lost chain objects on quiet tables, with the bridge both restarted and kept running. Require a replacement full to restore seeding rather than persistent ObjectNotFound.
6. Track WAL retention/replay, duplicate handling, throughput and recovery time. Keep a zero-hold negative control on disposable data if reproducing that contrast.

The pending result is the combined ZeBridge-plus-audited-client integration. This addendum preserves the existing design and reported evidence; it does not mark that integration complete or authorize changes to the hub.
