# F-06 / F-07 / F-08 remediation and verification

Implemented on `codex/nats-differential-audit`, based on deployed `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7`, after parser correction `50fd917a4a2805db03e005d411654f26f3879190`. The user authorized these corrections and requested red/green, Debug, `leaks` and ThreadSanitizer verification. Initial runs were on 2026-12-27; the client ThreadSanitizer run and report completion continued on 2026-12-28. ZeBridge and its submodule pointer were not changed. Zig remains 0.17.1; dependency pins remain unchanged.

The audit did not write to ZeBridge. Its own HEAD advanced outside this work from original assessment `66e288365ee44528dd12c48609a533676a8819e3` to `82ac3e98b7bd1af99e1596d62ae3a8790a536d33` when final verification ran; the NATS submodule remains 163f8ab. The newer application revision was not audited end-to-end. See environment.json for the observed identities.

## Changes and compatibility

- **F-06:** Add `ConnectionOptions.read_limits` and public `ParserLimits`. Defaults: 64 KiB control bytes including the command terminator, 64 MiB total raw payload including headers, 64 KiB raw headers. Each zero explicitly disables that particular limit. Reject oversized lengths before message-pool acquisition, copying subjects/replies or allocating payload storage; bound fragmented control accumulation. Limit errors reset parser ownership and cause the normal reader failure/reconnect policy.
- The selected defaults leave headroom over inspected ZeBridge workloads: `src/config.zig:428` limits batches to 256 KiB; `libzb/src/transport.zig:368/424` uses 128 KiB object chunks; `src/config.zig:681/687` defaults event buffers to 1 MiB and allows configuration up to 16 MiB. This inspection is not a measurement of every deployed message. Larger legitimate frames now need an explicit raised/disabled cap. The existing pre-TLS first-INFO transport read remains capped at 64 KiB even if the parser control cap is raised.
- **F-07:** Normalize a timeout to one absolute deadline at API entry. Initial connect covers the configured server pool; reconnect DNS/dial and handshake share a per-attempt budget. Flush includes reconnect/connection wait and PONG; single/multi requests include mux setup, queue admission and response wait. Timed tasks are canceled and joined, and any late successful resource is freed/closed. `.none` remains unbounded; multi-request expiry retains already collected partial replies. No public method signature changed.
- Timers are cooperative, not hard real-time guarantees: custom allocators/callbacks must cooperate, and joining cleanup may extend elapsed time. A timeout does not establish that the server did not execute a request. Bounded calls now require additional task scheduling; no production throughput or every-backend guarantee is claimed.
- **F-08:** Use normalized host:port keys instead of credential-bearing URLs for successful connection, repeated-auth failure and discovered endpoint logs. Invalid discoveries log an error type. Replace raw received/decrypted frames, INFO JSON, error text and delivered message bodies with sizes/SID/error classification. Authentication and the error callback's original peer text are preserved. Application callbacks and arbitrary peer metadata/dependency logs require their own logging policy.

No new dependency, compiler change, consumer storage/fetch policy change, confirmed-ACK feature, deployment or downstream submodule update is included. F-10's coarse server-shutdown error mapping remains open.

## Executed checks

| Check | Result | Evidence |
|---|---|---|
| Focused budgets | 5 passed | unit-budgets.log |
| Focused deadlines/ownership/cancellation | 7 passed | unit-deadlines.log |
| Clean full Debug check | 169 unit passed, 2 skipped; all 194 integration passed | full-check.log, full-check-result.json |
| Explicit Debug unit rerun | 169 passed, 2 skipped | unit-debug-rerun.log |
| ReleaseSafe units | 169 passed, 2 skipped | unit-release-safe.log |
| Existing examples | Build succeeded | examples.log; run_checks.py asserts successful exit |
| Full Zig fault replay, three repeats | 90 completed: 87 contract met, 3 expected mem_storage effects; zero contract/harness failures | results/last-run.json |
| Small-cap private TCP checks | 5 passed: oversize payload/header declarations without a body, fragmented oversized control, exact payload/header boundaries | targeted-results |
| Captured dummy-credential logs | Password and token cases passed; all ten dummy strings absent, intended success/discovery/auth-error paths explicitly observed | targeted-results/logging-* |
| Independent negative controls | Payload/header/control enforcement, stalled dial/DNS, single/multi request admission, reconnect flush, and separate success/auth-error URL logging detect disabled fixes | negative-controls/summary.json and per-variant patches/logs |
| macOS `leaks`, MallocStackLogging enabled | Entire Debug unit executable plus all seven targeted workers: zero reported leaks in each process | leaks-unit-debug.log, leaks-targeted-results |
| ThreadSanitizer capability control | Pinned Zig LLVM runtime works; deliberate racy Zig control emits a data-race report and fails | tsan-probe.log, tsan-race-control.log |
| ThreadSanitizer client Debug run | 170 passed, 2 skipped, including one additional fault-worker test; seven concurrency/reconnect fault cases passed; zero reported client races | tsan-unit-debug.log, tsan-summary.json, tsan-results |

ThreadSanitizer instruments the client root module and xsync in a disposable LLVM build linked with libc; the TLS dependency is not explicitly instrumented. Its 170th test is the added audit worker against an owned stalled-INFO peer, not an extra production unit. Seven fault cases cover concurrent request/subscription churn, cancellation, delayed drain, backpressure, server restart, connection reset and slow consumption. The full 194-test integration suite was run in ordinary Debug, not under ThreadSanitizer.

`leaks` covers the process's malloc-visible reachability; Zig testing allocator accounting separately checks its own allocations, including arena/page-backed allocations. Neither zero leaks nor zero sanitizer reports proves bounded RSS, complete race freedom or correctness on unexecuted schedules/platforms. No multi-GB allocation or deliberate OOM experiment was performed.

## What red/green establishes

The negative controls retain the new API/tests and disable only the relevant enforcement in disposable snapshots. They are **not exact historical checkouts**: an older compiler-compatible tree without the new option would otherwise fail to compile the budget tests, which is not a useful behavioral regression result.

Payload, header and control caps are disabled independently. The allocation test uses a failing allocator, so its expected red result cannot consume hostile memory. Disabling connection deadline wrappers produces failed timeout/elapsed assertions with watchdog-bounded execution. A second variant runs the existing DNS/requestMany branches independently so a preceding dial/single-request failure cannot hide them. This exposed and corrected a test-double defect: the fake resolver now closes its result queue on every exit, as the Io backend contract requires. All final checks were refreshed after this test-only correction. Restoring each full-URL log call independently causes both password/token capture assertions to fail. Passing boundary and ownership controls are intentional positive tests; they are not described as expected failures.

The earlier implementation-stage full suite, paired 163f8ab baseline and parser-stage evidence remain in their original directories. The current 90-run campaign replays Zig only against the existing contracts; the unchanged Rust reference was not rebuilt/retested in this stage. No new Rust equivalence claim is inferred from these local corrections.

## Replay and provenance

```sh
TEST_FILTER=budget zig build test-unit -Doptimize=Debug
TEST_FILTER=deadline zig build test-unit -Doptimize=Debug
python3 audit/final-remediation/targeted.py
python3 audit/final-remediation/negative_controls.py
python3 audit/final-remediation/targeted.py --leaks \
  --zig-work /private/tmp/nats-final-leaks-targeted \
  --output audit/final-remediation/leaks-targeted-results
python3 audit/final-remediation/instrumentation.py
python3 audit/final-remediation/thread_sanitizer.py
python3 audit/faults/campaign.py --clients zig --zig-worktree \
  --zig-work /private/tmp/nats-final-faults \
  --output-dir audit/final-remediation/results --repeat 3
python3 audit/final-remediation/validate.py
```

`run_checks.py` runs `./check.sh --ci`, ReleaseSafe units and examples in a fresh source snapshot; it refuses an existing `/private/tmp/nats-final-fullcheck-v2` directory or active test Compose project. Choose a new owned path when replaying it. Only its owned Compose test project is removed afterward. All fault/targeted servers bind private loopback endpoints; workers and servers are reaped. Sanitizer/race-control binaries and mutated source copies stay outside the production checkout.

`source-identity.json` and `production.patch` identify the tested production source. Fault and sanitizer results include the matching base revision plus patch SHA-256; targeted runs preserve their own identical source patch. `tsan-build.patch` records the additional instrumentation-only build settings. Negative variants preserve their own disabled-fix patches. `SHA256SUMS` records this stage's reports/scripts/evidence. Source changes after this stage require new checks and new identities.

Remaining work includes aggregate/RSS budgets and fairness, every allocation/cancellation/backend/platform schedule, credential rotation/revocation, multi-node partitions, long soaks, interrupted KV/object operations and ZeBridge/PostgreSQL receipt oracles. These changes do not certify those areas.
