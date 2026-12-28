# F-09 and reference findings: completed audit actions

Reviewed 2026-12-28 on `codex/nats-differential-audit`, after 534a607. Runtime ACK behavior is unchanged: the source change consists of API documentation and four contract tests. No confirmed-ACK API, Rust implementation patch, public issue, deployment or ZeBridge submodule update was added.

| Finding | Disposition |
|---|---|
| F-09 | Closed as a documented/tested ordinary-ACK contract with an intentional confirmed-ACK capability gap. Existing ZeBridge recovery remains required. |
| R-01 | Audit reproduction/triage complete. Three parser discrepancies still reproduce at the pinned Rust revision; upstream-ready packet prepared. External defects are not labeled fixed. |
| R-02 | Audit reproduction/triage complete. The delayed in-flight delivery fixture still ends the pinned Rust subscriber early; packet prepared. External behavior is not labeled fixed. |

Packets: [R-01 parser](R-01-parser.md), [R-02 drain](R-02-drain.md). They target exactly `cb32876970b63e55710cc3871e37e48df8eb1f06` (async-nats 0.53.0), not an unreviewed newer upstream. The Rust checkout was restored and remains clean; Cargo.lock/toolchain pins are preserved.

## F-09 contract

`ack()` admits the consumer acknowledgement to the local publish path. It does not await server confirmation, fsync or application database commit. `isAcked()` reads the local final-operation guard shared by ACK, NAK and TERM; it may be true during admission, and immediate publish failure resets it. Progress is repeatable and non-final. Missing reply retains the existing no-op semantics. These guarantees are documented in src/jetstream_message.zig and the public README.

Four colocated tests cover local admission without a socket/broker, duplicate rejection without extra queued bytes, immediate-failure rollback/retry, repeatable progress and absent-reply behavior. They pass on both pre-existing source with only the test appended and the documented source. F-09 was not a newly fixed wire-protocol bug, so a historical failing baseline is not fabricated.

Three disposable negative controls independently disable rollback, permit duplicate final admission, or make progress final. Each causes the applicable regression to fail. The runtime prefix comparison ignores documentation lines and confirms unchanged implementation code. Focused Debug tests also pass with macOS leaks/MallocStackLogging, reporting zero leaks. See ack-contracts/result.json and logs.

The paired ACK cases retain matching ordinary-ACK loss/redelivery and lost-puback stable-ID dedup. Rust-only confirmation loss times out even though broker ack-pending is zero, demonstrating ambiguous confirmation rather than server receipt failure. A new confirmed-ACK API is not needed to close this finding or to replace ZeBridge's five-second sync / six-second WAL hold and missing-object repair. Their combined integration remains [pending](../zebridge-integration/README.md).

## Executed validation

| Check | Result |
|---|---|
| New F-09 contracts | 4 pass on old and current runtime; 3 broken-contract controls fail as expected |
| Clean full Debug | 174 unit pass, 2 skipped; all 194 integration pass |
| ReleaseSafe units / examples | 174 pass, 2 skipped; examples build |
| Focused Debug macOS leaks | Zero reported leaks |
| Rust parser assertions | Expected exit 101: 2 controls pass, 3 desired contracts fail; not a compile failure |
| New selected paired/reference-only executions | 57 complete: 45 contract met, 12 expected pinned-reference contract failures; zero harness errors |
| Patched Zig | All 27 applicable executions meet their contract |
| Pinned Rust | 18 met; 12 failures = malformed trailer, tabs, lowercase operation and delayed drain, each repeated three times |
| Cleanup | All owned workers/servers reaped; Compose test project removed; Rust source restored |

The paired matrix includes nine paired scenarios plus one Rust-only confirmed-ACK case, three repeats. Real NATS servers are 2.15.4 with sync_interval 5s, single-replica file streams; malformed/parser/drain cases use scripted TCP peers. Those runs do not establish OS/power-loss durability. Raw cases are in results/last-run.json and per-case directories; source identity and patches are distinct from earlier stages.

No synchronization/wire implementation changed, so prior ThreadSanitizer results are kept at their original source identity rather than attributed to a fresh sanitizer run here. The full official Rust integration suite, every parser/control form, all schedules/platforms, aggregate memory bounds and the real ZeBridge integration remain outside this closure.

## Replay

```sh
TEST_FILTER=F09 zig build test-unit -Doptimize=Debug
python3 audit/reference-closure/snapshot_tests.py
python3 audit/reference-closure/reference_tests.py
python3 audit/shutdown-remediation/replay.py --clients zig rust --zig-worktree \
  --zig-work /private/tmp/nats-reference-faults \
  --output-dir audit/reference-closure/results \
  --scenarios early_delivery malformed_trailer surplus tabs lowercase drain \
    ack_control ack_loss publish_ack_loss ack_confirmation_loss --repeat 3
python3 audit/reference-closure/validate.py
```

The parser assertion command intentionally has failing Rust assertions; its wrapper checks their expected result and restores the disposable source. Negative controls mutate only temporary copies. `run_checks.py` requires a fresh `/private/tmp/nats-reference-fullcheck` directory and an unused test Compose project, then runs the full check/ReleaseSafe/examples and cleanup.

The README now leads with the goal of matching all Rust test coverage/guarantees through equivalent Zig/Python tests. That goal does not turn unimplemented or unexecuted areas into passes. The user's earlier [fork drift](../FORK_DRIFT.md) compares their cumulative changes against the original repository using exact Git revisions, the change ledger and PR diff snapshots. The user clarified that PR #187 and fork PR #1 were created by mistake; their diffs describe the same evolving client delta and must not be added together. This documentation clarification leaves the recorded source identity and test evidence unchanged. SHA256SUMS covers this stage's code, fixtures, reports and evidence; earlier manifests remain tied to their recorded commits.
