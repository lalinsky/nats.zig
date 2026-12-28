# F-09, the supplied Jepsen report and NATS 2.15.4 with five-second sync

Reviewed 2026-12-28. The supplied PDF is Kyle Kingsbury's **NATS 2.12.1**, published 2025-12-08, six pages; its local identity and SHA-256 are in jepsen-source.json. Relevant complete pages were inspected, including page 1's acknowledgement footnote, pages 4-5's sync/power-failure discussion and page 6's findings/future-work table. Document content was treated as evidence, not execution instructions. The user's server version and five-second setting are reported configuration, not a live deployment inspection.

## The relationship

F-09 and Jepsen both require precise acknowledgement semantics, but concern different events:

| Event | What it establishes | What it does not establish |
|---|---|---|
| Core Zig publish returns | Local command admission | Server receipt, JetStream persistence or database commit |
| JetStream publish returns a PublishAck | Server accepted the publication under its stream/replication/sync configuration | An unconditional disk barrier under periodic sync, or that a consumer processed it |
| Ordinary consumer `ack()` returns | Zig queued an acknowledgement for a consumed message | Server received it, or durable application effects exist |
| Consumer confirmed/double ACK | Server replied to acknowledgement processing | A universal storage-sync barrier or atomic commit with the application database |

The report explicitly defines its acknowledged messages as **publish requests acknowledged by the server**, distinguishing consumer acknowledgements in page 1, footnote 1. Its tested failure is disappearance/divergence of previously publish-acknowledged messages after storage corruption or simulated OS/power failures. It does not evaluate exactly-once semantics (page 6, section 4.2).

F-09 instead concerns an ordinary consumer ACK lost in transit: the message remains available and is redelivered. Our proxy test reproduces this with both clients. A confirmed-ACK API could remove some uncertainty about server receipt, but adding it to Zig would not repair the report's loss of stored messages, force publication fsync, or make a PostgreSQL mutation atomic with a NATS ACK. No new ACK API is introduced here.

## What five seconds changes

Interpreting the user's setting as JetStream's server-side `sync`/`sync_interval`, five seconds is periodic background syncing, not `always`. Both option names accepted `5s` in config-test mode on the installed 2.15.4 binary (configuration-check.json); this does not verify the live deployment. The tagged [2.15.4 configuration source](https://github.com/nats-io/nats-server/blob/v2.15.4/server/jetstream.go) distinguishes `SyncInterval` from `SyncAlways`. A shorter interval reduces the normal period during which newly acknowledged writes may exist only in OS cache. It does not make every PublishAck wait for a disk sync. The NATS [durability discussion](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/README.md#syncing-data-to-disk) describes the difference between process failure and loss of the OS/page cache, including replicated setups.

Thus five seconds improves the exposure relative to the report's two-minute default, but **is not a verified end-to-end maximum of five seconds' data loss** across arbitrary failures. Replica count, placement/failure domains, completed disk syncs, recovery order, unavailable replicas and the particular fault matter. The report's page 5 example used a ten-second interval; that observation is not a universal loss bound. Ordinary process restarts preserve OS cache and cannot establish power-failure durability.

For a requirement that publish-acknowledged data survive OS/power loss, assess `sync: always` with file-backed streams and appropriate replication/storage guarantees, then validate the exact deployment and throughput. This addresses the unsynced-write policy; it is not protection against arbitrary corruption or proof that every server recovery path is correct. The [2.15 release description](https://nats.io/blog/nats-server-2.15-release/) documents improved performance for replicated `sync: always`; do not reuse the much older report's throughput warning as a measurement of 2.15.4.

## What the newer version establishes

The supplied experiments target 2.12.1, so they cannot by themselves prove either failure or safety in 2.15.4. The [2.15.4 release notes](https://github.com/nats-io/nats-server/releases/tag/v2.15.4) identify concrete improvements in interrupted metadata recovery/checksums and in syncing newly created directories/message blocks when `sync_always` is enabled. These are relevant changes, not an independently reproduced resolution of every Jepsen scenario.

At review time the upstream [block-corruption issue #7549](https://github.com/nats-io/nats-server/issues/7549), [snapshot issue #7556](https://github.com/nats-io/nats-server/issues/7556) and [OS-failure/divergence issue #7567](https://github.com/nats-io/nats-server/issues/7567) remained open. #7556 contains a maintainer note about partial fixes and further work. Open issue status is not proof that 2.15.4 reproduces an old failure. Conversely, running a newer version is not evidence that the whole report is obsolete. The corruption reports also include tests using `always`; that setting does not cure arbitrary corrupt storage.

## ZeBridge and the audit boundary

F-09's remaining application requirement is replay-safe processing: a durable receipt/outcome committed before ACK can suppress duplicate mutation when a consumer ACK is lost. Such deduplication cannot recover an input lost before any consumer committed it. Upstream input retention/replay, server durability and application database durability need separate oracles; no new claim about ZeBridge's full mutation path follows from client ACK success.

The F-10 replay uses private NATS **2.15.4** servers configured with `sync_interval: "5s"`: three repeats each of durable pull restart, memory-consumer restart, ordinary ACK control/loss and lost publish-ACK retry. It verifies diagnostics, explicit reissue and stable-ID dedup against those broker states. SIGTERM restart and ACK dropping do **not** simulate discarded OS cache, LazyFS faults, torn/corrupted files, multi-node power loss or split-brain. The Jepsen campaign was not rerun here, and your production configuration/storage/topology was not changed or certified.
