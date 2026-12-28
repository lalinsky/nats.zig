# R-02: pinned async-nats detaches drained interest before the PONG barrier

Status: reference reproduction/triage complete; **external behavior remains reproduced at the pinned revision**. Rust implementation/source is unchanged, and no upstream issue was submitted. This packet describes the tested subscription-drain schedule; it is not an exhaustive finding about every shutdown path or current upstream main.

Target: `nats-io/nats.rs` `cb32876970b63e55710cc3871e37e48df8eb1f06`, async-nats 0.53.0, default features, Rust 1.89.0 and the preserved Cargo.lock. Zig uses the current audit branch and pinned Zig 0.17.1.

## Contract and fixture

The reference's own Subscriber.drain documentation at [lib.rs:1518](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/lib.rs#L1518) promises delivery of in-flight messages before the stream closes. The [official drain lifecycle](https://docs.nats.io/learn/resilient-clients/drain-and-shutdown) likewise describes finishing in-flight work. Rust client.flush is a local socket flush and is not assumed to be a server round trip.

1. Complete CONNECT/PING/PONG and SUB for audit.data on an owned scripted TCP peer.
2. The worker starts subscription drain, requests a local flush and continues reading the subscriber.
3. After UNSUB, the peer releases a previously authorized MSG after 150 ms, then the PONG replies. No later publications are introduced.
4. Require the deferred message to reach the application before subscriber completion.

This represents an in-flight server-to-client message delayed relative to the client's unsubscribe. A client cannot infer an empty remote/in-flight pipeline from a nonblocking read that currently has no bytes.

Observed in three new paired repeats: Zig delivers **one** and completes after its correlated barrier; Rust delivers **zero** and its stream ends before the deferred arrival. Every worker exits normally, so the behavioral oracle—not process success—detects the discrepancy. Fault events/logs are in results/drain-{zig,rust}-{1,2,3}.

## Source and minimal proposed direction

At [lib.rs:690](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/lib.rs#L690), drain_pings subscriptions are removed on the next handler pass after currently readable operations are exhausted. The drain command enqueues UNSUB/PING at line 978; PONG handling at line 849 adjusts pending_pings but does not explicitly complete those subscription barriers. The local flush does not prove that the server processed UNSUB and all earlier deliveries arrived.

A maintainer correction should associate drain completion with the appropriate server acknowledgement/order and continue delivering until then, followed by local queue/handler completion. Account for pre-existing PINGs and connection changes; a later or old-connection PONG must not complete the wrong drain. This is a proposed direction, not a submitted implementation.

## Replay

```sh
python3 audit/shutdown-remediation/replay.py --clients zig rust --zig-worktree \
  --zig-work /private/tmp/nats-r02-replay \
  --output-dir /private/tmp/nats-r02-results --scenarios drain --repeat 3
```

The shared harness requires both pinned toolchains and the disposable Rust checkout. The fixture is Fake.late in audit/faults/campaign.py, and the public Rust API sequence is in audit/faults/worker.rs. These artifacts and raw results can accompany upstream triage. No shared broker or application deployment is used.

Zig F-02 already supplies the correlated barrier and passes this schedule. Further Zig connection/callback drain regressions remain in the full unit/integration suites. The Rust finding does not justify weakening Zig's drain guarantee, and its external repair status is not reported as fixed.
