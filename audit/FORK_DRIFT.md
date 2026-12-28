# Fork lineage and a short drift review

Reviewed 2026-12-28 from the Git history, NATS_ZIG_NOTES.md and GitHub PR metadata. This describes the user's pre-audit work separately from the subsequent comparative audit corrections.

The user clarified that both PR #187 and fork PR #1 were created by mistake. Their diffs are comparison snapshots of the user's cumulative changes against the original repository. Review that cumulative delta once; the two PRs do not represent additional sets of changes to add together. Their recorded open/closed/merge metadata is incidental to this drift assessment.

## Comparison baseline and snapshots

- Upstream: `lalinsky/nats.zig`, main `b8ffdd9285a30b0251123122a4fa9e3a12a74fb9`. The GitHub API still reports that revision as main at review time.
- [Upstream PR #187, Zebridge](https://github.com/lalinsky/nats.zig/pull/187): author ndrean; closed **without merging**, 2026-11-11. Head `4fa1fb0985d6b593ec441715e2e3f2b157e87ce7`; 28 files, +3186/-164. It stops before the benchmark cleanup.
- [Fork PR #1, Zebridge](https://github.com/ndrean/nats.zig/pull/1): merged in the user's fork on 2026-11-11 as `135c0da6d69c5e8dfe041217718d455319d2fdae`. Base b8ffdd9, head `ce084ac1cd2da17e6c38cd358f03f0bd53362299`; **45 commits, 32 files, +3204/-180**, including a 1370-line change ledger. These are diff totals, not a count of behavior changes.
- ZeBridge's active client revision `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7` adds `ConsumerConfig.mem_storage` after that PR: four source lines plus eight ledger lines. This is the deployment baseline used for the audit.

PR metadata is preserved under reference-closure/fork-pr-1.json and upstream-pr-187.json. Local merge parents match the recorded base/head. The complete pre-audit comparison is original b8ffdd9 to active 163f8ab: 32 files, +3216/-180, including the ledger and the later mem_storage addition. The audit changes follow that baseline separately.

## Pre-audit changes against the original repository

| Area | Main drift from upstream b8ffdd9 |
|---|---|
| Pull-consumer operation | Shared inboxes, per-request reply correlation, partial/idle fetch control, parked/long pulls, one or two outstanding requests, byte caps and progress/grace accounting. Routine max-bytes ends and consumer deletion are distinguished. This is the largest functional concentration. |
| Ownership and recovery | Pull-subscription lifetime fixes, object-store metadata release fixes, push-handler deinit/auto-ACK lifetime protection, terminal auth-error reporting and ordered endpoint retries. |
| Tenant/permission-aware APIs | Subject-form direct get, named-consumer creation before info lookup, KV bind without STREAM.INFO, configurable inbox prefix and JetStream domain, selected stream/object-store configuration fields. |
| Authentication and transport | In-memory credential loading/replacement, NKey verification support, TLS cipher/version policy, TCP_NODELAY and Happy Eyeballs dialing. This inventory is not a cryptographic security assessment. |
| Platform and maintenance | Zig 0.17 migration/0.17.1 CI, xsync/TLS pins, ARM32-safe atomic/epoch handling, larger subject policy, quieter routine diagnostics and benchmarks using std.Io.Threaded instead of zio. |

The ledger [NATS_ZIG_NOTES.md](../NATS_ZIG_NOTES.md) explains the original symptoms and evidence. Its entry numbers differ from patch numbers; the missing patch 03 and ledger commit mean the 45-commit total is not “45 independent bugs.” Historical test claims there were not all rerun as part of this PR review.

The user also confirms that ZeBridge itself uses stdlib threaded I/O through `init.io`, beyond the benchmark change listed above. Its libzb consumer transport owns threaded instances too. A switch to zio is deferred to the application integration phase; its compatibility and workload benefit have not been established by this audit. Preserve the threaded backend as that phase's baseline. [Backend evidence and integration criteria](zebridge-integration/README.md#io-backend-baseline).

## What the audit adds afterward

The audit branch starts at 163f8ab and adds reply validation, protocol-correct framing/tokenization, correlated drain barriers, inbound resource limits, broader operation timeout scopes, credential-safe connection diagnostics and compatible pull-status diagnostics. F-09 completion documents/tests the existing ordinary-ACK contract without adding a confirmed-ACK API. R-01/R-02 record shortcomings of the pinned Rust reference instead of copying them.

The current objective is broader systematic Rust-test parity while retaining the ZeBridge-specific behavior above. Unsupported feature families and unexecuted tests remain explicit in [TEST_COVERAGE.md](../TEST_COVERAGE.md). The combined ZeBridge/real-consumer integration is still a separate pending phase.
