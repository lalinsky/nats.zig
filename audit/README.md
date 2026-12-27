# Audit evidence and runners

Primary target: `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7`, the clean NATS submodule of ZeBridge `66e288365ee44528dd12c48609a533676a8819e3`.
Reference: `cb32876970b63e55710cc3871e37e48df8eb1f06` in nats-io/nats.rs.

Start with the five reports in the repository root. This directory contains isolated-copy tests and execution evidence; it does not change library exports or the normal build graph.

- `run_parser_regressions.py`: archive the exact deployed revision; append test fragments inside a disposable copy. Expected baseline exit: **1** (six failed desired-contract assertions, three passing checks/observations).
- `run_core_differential.py`: private loopback servers, equivalent configuration, four core contracts per client. Expected recorded exit: **0** for both.
- `run_rust_parser_observations.py`: temporarily instrument disposable Rust reference; restore original file even on normal subprocess failure. Observations establish behavior, not correctness.
- `unit-163f8ab.log`, `rust-unit.log`, `rust-unit-default.log`, `regressions-163f8ab.log`, `*-core.log`, `*-server.log`, `rust-parser-observations.log`: logs from this assessment. Rust core uses no-default-features plus ring; restricted library tests have dev-feature unification; an additional default-feature library run passed 149 tests. JetStream fault parity is not tested by those runs.
- `zig-inventory.tsv`: public declarations and tests from 163f8ab, including mem_storage. `rust-inventory.tsv`: function inventory from pinned reference; not a claim every function was reviewed.
- `rust-Cargo.lock`: resolved dependency lockfile used by reference experiments. The reference checkout's generated lock is ignored by its Git configuration; preserve this file for repeatability.
- `protocol-source.sha256`: digest/URL of official legacy protocol grammar retrieved during review. Documentation is mutable; no immutable docs commit was recorded.

Prerequisites: Python 3.12+, pinned Zig 0.17.1, nats-server 2.15.4 for paired core fixtures, compatible Rust toolchain (recorded: isolated 1.89.0), access to dependency caches/network, and a disposable pinned Rust checkout. No shared server is shut down. Fresh copies can require downloads. The paired runner's Rust source is pinned; copy the preserved lockfile into the temporary reference root and use Cargo locked mode for strict dependency replay.

These runners intentionally do not invoke ZeBridge's broader orchestrator or the repository Docker suite, which would exercise different environments. Future restart/partition/ACK-loss tests must use an owned private stack. See TEST_COVERAGE.md for outstanding scenarios.

## Follow-up campaign and branch

The audit now lives on `codex/nats-differential-audit`, based on 163f8ab. [faults/RESULTS.md](faults/RESULTS.md) records 183 executions across 30 paired fault scenarios plus one reference-only scenario, each repeated three times. [faults/README.md](faults/README.md) explains the isolated workers, framing proxy, oracles and known coverage limits. The original campaign used unchanged production code at that revision. Approved F-01/F-02 corrections are now applied on this same branch; see the remediation section below.

## Critical fixes approved and applied

F-01/F-02 are now implemented on the audit branch. [remediation/README.md](remediation/README.md) records the source snapshot, compatibility changes, full unit/integration checks and 90 fault replays. Original fault outcomes remain historical 163f8ab evidence. The original evidence manifests identify audit commit 170ac12; post-remediation source/report/runner hashes are recorded separately under remediation.

## Subsequent parser fixes

F-03/F-04/F-05 are now implemented after 693f9dd. [parser-remediation/README.md](parser-remediation/README.md) records 157 passing unit tests, 194 passing integration tests and 90 fault replays with no contract failures. Earlier manifests/results identify their historical commit snapshots; parser-remediation/sha256.json identifies this stage.
