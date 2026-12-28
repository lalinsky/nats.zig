# Test coverage and differential evidence

Assessment date: 2026-12-27. Primary Zig target: `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7` (ZeBridge's active `nats.zig` submodule). Rust reference: `nats-io/nats.rs` `cb32876970b63e55710cc3871e37e48df8eb1f06`, `async-nats` manifest version 0.53.0. All Zig locations below refer to **163f8ab**, all Rust locations to that pinned reference, unless explicitly stated otherwise.

Updated after the native differential fault campaign: **183 client executions**, comprising 30 paired scenarios plus one Rust-only confirmed-ACK control, three repeats each. Results: 150 contract observations met, 27 did not meet the stated contract, 6 expected memory-consumer configuration effects; zero final harness errors. Repeated failures are not independent bugs. All private workers/servers were reaped. Those baseline runs used unchanged 163f8ab. **Approved critical remediation F-01/F-02 is now implemented on the audit branch**; see [post-remediation validation](audit/remediation/README.md). This is bounded evidence, not exhaustive certification; remaining gaps are explicitly listed. See [campaign results](audit/faults/RESULTS.md). **Latest, 2026-12-28:** F-06/F-07/F-08 are implemented on the same audit branch: per-frame resource budgets, total connect/flush/request deadline scope, and credential-safe routine diagnostics. Debug and ReleaseSafe units, all 194 integration tests, 90 fault executions, selected red/green negative controls and macOS `leaks` checks pass. See [final remediation evidence and limitations](audit/final-remediation/README.md); baseline and prior-stage evidence remain historical.

**F-10 update, 2026-12-28:** terminal 409 status/Description diagnostics are implemented while preserving `ConsumerSequenceMismatch`. The identical captured-log regression fails on pre-fix 57d36e9 and passes with the fix; all suites and selected 2.15.4 / five-second-sync fault cases pass. See [F-10 evidence](audit/shutdown-remediation/README.md) and [F-09 versus the supplied Jepsen report](audit/shutdown-remediation/JEPSEN_CONTEXT.md).

**ZeBridge application update, 2026-12-28:** source review confirms the existing six-second PostgreSQL confirmation gate and generation-object repair (4bcf605), paired with five-second NATS sync. The user reports real kernel-crash recovery, including a zero-hold negative control and 14/14 passes after repair. Preserve that application design alongside the client fixes; their combined integration remains pending. See [source evidence, reported results and integration acceptance](audit/zebridge-integration/README.md).

**F-09 / reference completion, 2026-12-28:** F-09 is closed as a documented/tested ordinary-ACK contract; confirmed ACK remains an intentional capability gap. R-01/R-02 audit triage is complete with fresh paired reproductions and upstream-ready packets; the pinned Rust discrepancies remain external and are not claimed fixed. See [completion evidence](audit/reference-closure/README.md). The README now states the all-Rust-test parity objective, and [the fork drift review](audit/FORK_DRIFT.md) distinguishes the cumulative pre-audit changes against the original repository from this audit.

## Fault campaign completed

The final campaign ran **183 client executions** with Zig 0.17.1 native Debug and pinned Rust default features, using NATS 2.15.4 and separate private stores. Thirty scenarios were paired; confirmed-ACK response loss was Rust-only because Zig has no such API. Each applicable worker was run three times. All 183 completed with exit 0 and no final harness errors, but the behavioral oracles record **150 contract met / 27 contract not met / 6 expected configuration effects**. An executable exiting successfully is not counted as client correctness.

See the [31-scenario table](audit/faults/RESULTS.md), [summary JSON](audit/faults/results/summary.json), [runner and fixture design](audit/faults/README.md), per-case `result.json`/`worker.log`, exact server configurations and proxy fault events. The final source/fixture build used the preserved Cargo.lock and default Rust feature set. Initial fixture qualification failures were corrected before all three final repeats; no client defect is inferred from those discarded runs.

Replay: `python3 audit/faults/campaign.py --repeat 3`, then `python3 audit/faults/summarize.py`. Dependencies/toolchain locations can be supplied explicitly. Known contract failures on the unmodified baseline are intentionally retained. The summary generator requires 183 unique executions, three repeats per applicable pair, consistent contract outcomes, no harness errors, and successful process cleanup.

## Executed evidence

**Backend scope:** the recorded Zig units, integrations and fault workers use the stdlib threaded backend. In pinned Zig 0.17.1, `std.testing.io` is backed by `std.Io.Threaded`; process `init.io` uses the stdlib startup's threaded instance. No zio run or threaded-versus-zio performance comparison is included. This matches ZeBridge's current backend choice but does not replace combined application integration. See [source identities and the integration baseline](audit/zebridge-integration/README.md#io-backend-baseline).

| Experiment | Exact target / configuration | Result | Evidence |
|---|---|---|---|
| Zig baseline | Archive of 163f8ab; Zig 0.17.1, native Debug, TLS enabled | 145 passed, 2 skipped | audit/unit-163f8ab.log |
| Rust baseline | cb328769; isolated Rust 1.89.0; `cargo test -p async-nats --lib --no-default-features --features ring` | 123 passed | audit/rust-unit.log; resolved audit/rust-Cargo.lock |
| Rust baseline with default features | Same reference and toolchain; `cargo test -p async-nats --lib --locked` | 149 passed, including available JetStream/KV/object-store unit modules | audit/rust-unit-default.log |
| Initial Rust misconfiguration | Same reference with no provider feature | 121 passed, 2 rustls provider panics | Configuration difference, not a confirmed reference defect; corrected by ring feature before baseline above |
| Focused Zig contract/observation tests | Archive 163f8ab; test fragments appended only in temporary copy | 6 contract assertions fail; 3 pass (single-split HMSG, lowercase PING, wildcard delegation observation) | audit/regressions-163f8ab.log |
| Rust parser observations | Same pinned source, temporary test module restored afterward | Five observations completed | audit/rust-parser-observations.log |
| Full bounded fault campaign | 30 paired + 1 reference-only scenario, each repeated three times | 183 completed; 150 met / 27 unmet / 6 configuration effects | audit/faults/RESULTS.md; results/summary.json |
| Core paired scenarios | Independent nats-server 2.15.4 processes; loopback, ephemeral ports, `max_payload:1024`; no auth/TLS/JetStream | Both pass ten-message pub/sub, headers, no-responders and oversized-payload rejection | audit/core-results.json; zig-core.log; rust-core.log; *-server.log |

Unit totals are not equivalent feature coverage. The restricted Rust baseline omits JetStream/KV/object-store modules; an additional default-feature unit run covers available unit tests in those modules. Neither library's entire pre-existing integration suite was executed; the new isolated campaign adapts the relevant selected contracts. Zig TLS unit tests use self-contained test servers; they are not proof that every configured production TLS server works. Logs from the initial 135c0da exploration are superseded by explicitly named 163f8ab results. An initial sandboxed Zig run could not bind loopback sockets; the reported baseline used the permitted local execution environment.

## Rust-to-Zig mapping

Rust locations below are under `async-nats/`. Source existence and test inspection establish a mapping, not that tests assert identical guarantees. Existing Zig integration tests listed here are **not run** unless included explicitly in the evidence table.

| Rust test / source | Existing Zig analogue | Assessment / missing adaptation |
|---|---|---|
| tests/client_tests.rs:82 basic_pub_sub | tests/subscribe_test.zig; tests/minimal_test.zig | Four-contract baseline plus fragmented TCP and restart/reset campaign; not the entire official suite. |
| client_tests.rs:108 queue_sub | tests/subscribe_test.zig | Queue member fairness/reconnect ordering needs paired test. |
| client_tests.rs:155 cloned_client | Connection shared-pointer usage | No clone API; adapt to concurrent calls on one stable Connection, not copied structs. |
| client_tests.rs:180 publish_with_headers | tests/headers_test.zig:7 | Narrow header roundtrip paired; CR/LF header safety remains separate coverage. |
| client_tests.rs:213 publish_request; :239 request | tests/core_request_reply_test.zig:33/162 | Campaign verifies 80 concurrent request/replies with subscription churn per run. |
| client_tests.rs:266 request_timeout; :281 request_no_responders | tests/core_request_reply_test.zig:105/118; response_manager.zig:474 | No-responders paired; blocked enqueue plus deadline missing (F-07). |
| client_tests.rs:320 unsubscribe; :347 unsubscribe_after | tests/autounsubscribe_test.zig:7/42/99 | Consumption versus arrival counters under queued backlog need adaptation. |
| client_tests.rs:388 unsubscribe_after_reconnect | tests/autounsubscribe_test.zig:170 | Existing counterpart, still unrun in this assessment. |
| client_tests.rs:538 dropped_subscriber_not_replayed_after_reconnect | tests/reconnection_test.zig; subscription deinit | Explicit teardown plus concurrent replay stress missing. |
| client_tests.rs:684 reconnect_fallback; :911 reconnect_failures; :1218 max_reconnects | tests/reconnection_test.zig; tests/reconnect_limits_test.zig | Budgets/per-server retries must match before comparison. |
| client_tests.rs:1070 retry_on_initial_connect | libzb transport's bounded fresh-Connection retry | Intentional API difference; no migration/addition needed merely for parity. |
| client_tests.rs:717 token_auth; :731 user_pass_auth; :757 wrong_pass | tests/auth_test.zig:7/94/109 | Good existing breadth, integration unrun. |
| tests/nkey_tests.rs; client_tests.rs:1181/1196 callbacks | tests/auth_test.zig:183/229/351 | Functional auth mapping only; no cryptanalytic evaluation. |
| client_tests.rs:770 connection_callbacks | tests/callbacks_test.zig:17; connection.zig callback teardown unit tests | Close reentrancy unit coverage exists; blocking callback liveness needs test. |
| client_tests.rs:846 slow_consumers | tests/pending_msgs_test.zig; queue.zig limit tests | Campaign matches eight-message count budgets: both receive 8/drop 56. Equal byte/RSS budgets and header-heavy floods still pending. |
| client_tests.rs:883 no_echo | No ConnectionOptions equivalent identified | Unsupported optional feature, not a Zig defect; not observed as requirement. |
| client_tests.rs:981 connect_timeout | src/net_util.zig tests; tests/keepalive_test.zig | Keepalive != dial timeout. Blackholed address/global deadline missing. |
| client_tests.rs:1025 inbox_prefix | src/inbox.zig; request tests | Tenant prefix exists; paired permission-denial test pending. |
| tests/tls_tests.rs:20/92/244/318 | src/tls_test.zig:335/393/343/420; tests/tls_test.zig | TLS unit counterparts run; campaign adds real private-server valid-CA, unknown-CA and name-mismatch cases. Rotation and real mTLS fault campaign pending. |
| connection.rs read_op module:901 onward | src/parser.zig:626 onward | Existing split MSG/HMSG/ERR/INFO coverage. Added every-single-split HMSG and malformed arity/trailer/tab tests. |
| tests/subject_validation_test.rs | src/validation.zig tests; requestMsg validation test | Subscribe, publish and reply need separate policy; F-01. Subject 1024-byte cap is local policy. |
| tests/abandoned_request_tests.rs:174/188/200/223/249/287 | response_manager.zig timeout tests; core_request_reply_test.zig:405 | Missing bounded-memory abandoned bursts, cancellation at every wait, reconnect pruning. |
| tests/jetstream_api_timeout_tests.rs:171/189/209/234/305/395 | JetStream request_timeout and pull tests | Need explicit per-API timeout matrix and blocked writer; not covered by one success test. |
| tests/jetstream_tests.rs:2878 ack; :3843 nak_with_delay | tests/jetstream_duplicate_ack_test.zig; tests/jetstream_nak_test.zig | Campaign drops consumer ACK and publish ACK, verifies redelivery/dedup via broker state; confirmed-ACK loss is reference-only. NAK delay/status cases still not run here. |
| jetstream_tests.rs:2006 push_stream_flow_control; :2093 heartbeat | tests/jetstream_push_test.zig; jetstream_sync_test.zig | Status callback handling surveyed; lost heartbeat/flow reply fault tests pending. |
| jetstream_tests.rs:2211 pull_stream_with_timeout; :2986 pull_consumer_with_reconnections | tests/jetstream_pull_test.zig; reconnect tests | Campaign interrupts a parked finite pull, then explicitly reissues it; mem_storage consumer absence verified. Full automatic recreation/streaming recovery remains untested. |
| jetstream_tests.rs:1435/1480 ordered consumers | No complete high-level ordered consumer equivalent | Unsupported, exclude from parity requirements unless ZeBridge needs it. |
| jetstream_tests.rs:5228/5264 async publish ack limits/backpressure | Synchronous JetStream publish + application windows | Adapt observable accepted/acked IDs and memory; do not require Rust's future pipeline. |
| tests/kv_tests.rs | tests/jetstream_kv_test.zig; history/simple variants | Revision/CAS/watch/history existing; permission-scoped direct get and reconnect watch gaps need paired test. |
| tests/object_store.rs | tests/jetstream_objstore_test.zig; streaming variant | Need truncation/digest/partial-reader cleanup and reconnect-mid-chunk tests. |
| tests/server_pool_parity_tests.rs; discovered_servers.rs | src/server_pool.zig; tests/reconnection_test.zig; TLS discovery unit | Sticky TLS unit run; discovery removal/auth inheritance and IPv6 restart unrun. |
| tests/service_tests.rs; websocket_test.rs; newer priority/batch APIs | No matching Zig framework | Unsupported/non-applicable; do not add dependencies for test parity. |

## New test artifacts and reproduction

`python3 audit/run_parser_regressions.py` archives **163f8ab** and appends the two `.zig.inc` files only in a temporary directory. It intentionally exits nonzero while confirmed problems remain. It does not patch the production checkout or the ZeBridge submodule. Python 3.12+ and Zig 0.17.1 are expected. Source declarations remain private where appropriate; fixtures are colocated only inside the disposable copy so no public API changes are needed.

`python3 audit/run_core_differential.py --rust-repo /private/tmp/nats-rs-audit --rustup-home /private/tmp/nats-audit-rustup` runs the narrow paired baseline. Each server and fixture is process-bounded and terminated in finally blocks. No existing NATS server or data store is stopped. The Rust checkout must match the pinned revision and not contain the temporary example name. Use `--rust-toolchain` for an explicitly selected compatible installed toolchain.

`python3 audit/run_rust_parser_observations.py --rust-repo /private/tmp/nats-rs-audit --rustup-home /private/tmp/nats-audit-rustup` appends an observation module to the disposable Rust checkout and restores the original file in a finally block. The observations report behavior; they do not declare Rust correct. Source write access to that disposable checkout and compiler cache access are needed.

## Differential classifications observed

| Scenario | Zig | Rust | Classification |
|---|---|---|---|
| Core 10-message roundtrip, header roundtrip, absent responder, oversized payload | Pass | Pass | Equal observed narrow guarantees, not a general equivalence proof |
| No payload trailer yet | Already delivered | Waits for more bytes | Confirmed Zig framing discrepancy, F-03 |
| Invalid two-byte payload trailer | Accepted and delivered | Accepted and delivered | Shared validation weakness; Zig correction must exceed reference, F-03/R-01 |
| Surplus MSG argument | Accepted | Rejected | Confirmed Zig parser defect, F-04 |
| Tab-separated MSG arguments | Rejected | Rejected | Shared protocol compatibility defect, F-05/R-01 |
| Lowercase PING | Accepted | Rejected | Zig follows case-insensitive op rule; potential reference defect, R-01 |
| publishMsg with CR/LF in stored reply | Enqueued in isolated Zig test | Rust reply boundary validates whitespace, source-reviewed | Confirmed Zig validation defect, F-01; Rust network reproduction not claimed |
| Drain receives data before unsubscribe confirmation | Dropped in isolated unit and delayed-TCP fixture, 3/3 | Rust also loses deferred delivery in TCP fixture, 3/3 (R-02) | Confirmed shared lifecycle defect, F-02/R-02 |
| Wildcard publication handed to transport | Accepted | Rust also delegates wildcard rejection, lib.rs:1994 | Client validation policy; do not infer valid wildcard PUB or a reference advantage |
| Ordinary ACK vs double ACK | Local enqueue only | Ordinary ACK also enqueue; separate double ACK available | Intentional guarantee / unsupported capability, F-09 |
| Initial provider panics in Rust baseline | N/A | Missing ring/other provider in selected features | Configuration difference, corrected before final baseline |

## Remaining coverage and stronger oracles

The bounded campaign now executes the principal fault classes below using a framed proxy and per-case private JetStream store. The table retains stronger acceptance specifications beyond the completed sample; consult RESULTS.md to distinguish executed cases from additional work. The ZeBridge Python orchestrator already has owned-stack scenarios (`scripts/scenarios/run.py`, `nats_outage.py`, `nats_power_loss.py`, `test_client_lifecycle.py`, `test_gen_follow.py`); adapt assertions into those owned stacks, never point restart tests at a developer's shared server. They were inspected but not executed or modified here.

| Required area | Fault / schedule | Observable oracle and adaptation |
|---|---|---|
| Malformed input | Bad numeric lengths, header > total, extra args, invalid CRLF, LF-only controls, nonterminating line | No application delivery before complete valid frame; bounded allocation; controlled connection error. Extend parser fragments; never allocate hostile multi-GB payloads in the test. |
| Fragmented TCP | Every byte boundary plus seeded random splits/coalescing of MSG/HMSG/INFO/-ERR/PING | Exactly one payload/header per valid frame; same order and no leaked message pool entries. Existing unit fragmentation is not real TCP fragmentation. |
| Interruptions | Half-close, reset after header, reset midway through outbound payload, blackhole while socket remains open | Bounded close/reconnect; no replay of a partial frame; report uncertain core delivery rather than invent exactly-once. |
| Concurrent operations | Publish/subscribe/unsubscribe/request/drain/close; full outbound buffer; cancel at each wait | No deadlock/UAF; pending requests/maps reclaimed; control loop remains live. Run Debug/ReleaseSafe and 32-bit target where available. |
| Restart | Kill/restart a private server with same durable store while pulls wait; separate restart with ephemeral/mem_storage consumer removed | Restore interest before pending publish; surface absent consumer or application recreation; never promise memory consumer survives. Compare per consumer storage config. |
| Slow consumers | Match effective count/byte budgets; callback blocked and sync reader paused; header-heavy traffic | Explicit drop/error counts, bounded RSS high-water, unaffected other subscriptions/keepalive. Fairness and memory bounds separately measured. |
| ACK loss | Drop consumer ACK before server, then drop server confirmation after receipt; drop publish ack after persistence | Redelivery or known dedup outcome; ordinary ack success never treated as proof; committed ZeBridge receipt prevents duplicate mutation. Stable IDs and duplicate window identical. |
| Drain | Server writes messages already authorized before it reads UNSUB, delay PONG, concurrent handler replies | Every pre-barrier message processed once locally; no early completion; failure/timeout distinguishable from success. Extend F-02 unit test into proxy test. |
| Auth/TLS | Credential rotation/revocation on reconnect; discovered TLS IP; mismatch/unknown CA; no downgrade | Fail closed where configured, no token/seed/password in logs; restoration uses correct tenant inbox grant. |
| KV/object | CAS conflicts, tombstone reseed, watch reconnect, interrupted chunk stream, corrupted digest | Revision outcomes match server state; tenant cannot enumerate another tenant; incomplete object is detected, no dangling readers. |

The selected interruption, concurrency, restart, slow-consumer and ACK-loss observations are now established for these fixtures. Full equivalence remains **unestablished** for total memory bounds, all allocation/cancellation schedules, long partitions, multi-node failover, power loss, high-level continuous consumer recreation, KV/object-store faults and ZeBridge/PostgreSQL business effects. The existing orchestrator was inspected but not executed or modified; notes about its past results are not fresh evidence.

## Newly resolved versus still open

- Resolved as **confirmed defects**: early payload dispatch, surplus arguments, tab-delimited MSG compatibility, invalid trailer acceptance, Zig drain loss and reference drain loss. These are repeatable over scripted TCP in addition to the earlier unit observations.
- Resolved as **matching tested behavior**: 80 concurrent request/replies and subscription churn, 20 request cancellations plus follow-up success, no-PONG liveness loss, bounded stalled handshake, blocked-writer shutdown, count-limited slow consumers, core reconnect after process restart/reset, finite pull reissue, ACK-loss redelivery and lost-puback stable-ID dedup.
- Resolved as **configuration/intentional differences**: mem_storage consumer deletion versus durable consumer survival; finite fetch interruption followed by explicit retry; Rust-only confirmed ACK; error type differences. Zig's 409 Server Shutdown label is separately recorded as F-10.
- Later resolved for the audited branch: F-06 per-frame allocation/control caps, F-07 connect/flush/request deadline stages and F-08 captured credential logging; the complete existing Zig integration suite also ran. Still open: aggregate byte/RSS budgets, all backend/platform schedules, credential rotation/revocation, multi-node partitions, KV/object-store interruption and ZeBridge database receipt oracles. The full official Rust integration suite has not been run.

## Approved critical remediation verification

A separate saved worktree snapshot fixes F-01/F-02 while preserving the original 163f8ab campaign evidence. Seven new colocated regressions test all invalid reply delimiters/PUB/HPUB overrides, earlier-PONG rejection, one-message pending capacity during drain, callback/publication barrier ordering, stale-socket invalidation, failed writes, already-completed drain enrollment and explicit teardown failure. `./check.sh --ci` in a clean snapshot passed 152 unit tests (2 skipped) and all 194 integration tests, including the updated drain suite and concurrent subscribe/drain test. ReleaseSafe unit tests and example builds also pass.

The same 30 applicable Zig fault scenarios were repeated three times against the patched source: **90 executions, 75 contract met / 12 outstanding parser contract failures / 3 expected memory-consumer effects**, no harness errors, all processes cleaned up. Delayed drain delivery is now correct in 3/3 runs. The 12 failures are exactly the unchanged F-03/F-04/F-05 scenarios. See [validation and replay instructions](audit/remediation/README.md) and [machine-readable results](audit/remediation/summary.json). The whole pre-existing integration suite is now executed for this patched snapshot; historical statements about unrun baseline suites above apply to the original assessment only.

## Subsequent parser correction verification

F-03/F-04/F-05 are now fixed on top of 693f9dd. Five new parser regressions cover every pair of split positions for valid MSG/HMSG variants, malformed header/body terminators and surplus fields at each split, reset of partial frames, callback error ownership, and normal-path allocation failure/recovery with byte-for-byte cleanup accounting. The generic allocator helper was replaced because valid arena/cache recovery is not a correctness failure.

The clean full check passes **157 unit tests (2 skipped) and all 194 integration tests**; ReleaseSafe and existing example builds pass too. A separate three-repeat patched-Zig fault matrix completes **90 executions: 87 contract met, 3 expected mem_storage effects, zero contract/harness failures**. Earlier 12 parser failures now meet their oracles. See [parser evidence](audit/parser-remediation/README.md) and [summary](audit/parser-remediation/summary.json). The original 163f8ab and intermediate critical-fix logs remain unchanged. No memory-budget, full control-grammar, platform or business-effects correctness claim follows from these results.

## F-06/F-07/F-08 verification and instrumentation

The final stage adds five budget and seven deadline tests. Failing-allocator checks prove oversized payload/header declarations, including max-usize, are rejected before any allocation; fragmented controls cover each control operation and several fragment sizes. Exact boundaries and explicit unlimited opt-out remain accepted. Fake cancelable Io holds DNS/dialing past an 80 ms budget; full queues hold request/requestMany admission; reconnecting status holds flush before its PING. Tests require bounded completion and request-map cleanup. Ownership tests cover late successful allocations, external cancellation, expired entry and `.none`.

Five private TCP cases verify small payload/header/control caps and exact boundaries. Two Debug-log capture cases exercise success, credential-bearing discovery, invalid discovery and repeated auth failure, including peer nonce/error echoes. All ten dummy strings are absent. Independent negative controls disable each cap or restore individual URL log calls; timeout controls separately execute dial/single-request and DNS/multi-request variants. These behavioral regressions fail with enforcement disabled and pass with it enabled. Positive boundary/ownership tests are not incorrectly counted as expected-red tests. The negative snapshots retain the new API and are not represented as exact historical checkouts.

| Final check | Observed result |
|---|---|
| Full clean Debug unit/integration suites | 169 unit passed, 2 skipped; all 194 integration passed |
| Explicit `-Doptimize=Debug` unit rerun | 169 passed, 2 skipped |
| ReleaseSafe units / example builds | 169 passed, 2 skipped; examples build |
| Full fault replay, Zig only | 90 completed; 87 met, 3 expected mem_storage effects; zero contract/harness failures |
| Targeted wire/log scenarios | Seven passed |
| `leaks --atExit`, MallocStackLogging enabled | Zero reported leaks for Debug units and each of seven targeted workers |
| LLVM ThreadSanitizer detection control | Deliberate Zig data race reported; control fails as expected |
| Instrumented client run | 170 passed (includes added audit worker), 2 skipped; seven concurrency/reconnect cases pass with no sanitizer race report |

See [stage evidence and replay](audit/final-remediation/README.md). ThreadSanitizer instruments the client root/xsync; TLS dependency instrumentation is not complete. The 194-test integration run is ordinary Debug, not sanitizer-instrumented. `leaks` checks malloc-visible reachability; Zig test allocator accounting separately covers its allocations. No zero-RSS-growth, every-schedule race-freedom, Linux/Android/32-bit or business-effects proof is claimed. Rust remains the pinned unchanged reference; no additional paired Rust run was made in this stage.

## F-10 red/green and five-second-sync replay

One new table-driven queue-to-fetch fixture covers eleven status/Description cases. An external captured-log assertion checks seven warnings, including shutdown versus sequence mismatch, missing text, escaped newline/ESC bytes and truncation. Pre-fix exact 57d36e9 with only the identical fixture still passes the legacy error assertions but fails the log regression (exit 1). Fixed code passes both (exit 0). This is a behavioral red result, not a compilation failure or an expected error identity change.

The new source passes 170 unit tests (2 skipped) in Debug and ReleaseSafe, all 194 existing integrations, examples and the focused fixture under macOS leaks with zero reported leaks. Fifteen Zig executions use private NATS 2.15.4 / sync_interval 5s: three repeats of durable pull restart, mem_storage restart, ACK control/loss and lost publish-ACK retry. Twelve meet their contract; three are expected memory-consumer disappearance. All six restart captures retain Server Shutdown before reporting ConsumerSequenceMismatch. Workers/servers are reaped. [Evidence](audit/shutdown-remediation/README.md).

The unchanged Rust reference was not rerun in this stage. No synchronization behavior was added, so the earlier ThreadSanitizer results remain historical rather than being attributed to this patch. These single-broker process/proxy tests do not discard OS cache or exercise Jepsen's replicated storage-corruption/power-failure schedule. Neither the attached report's 2.12.1 failures nor these passes certify 2.15.4 under that schedule; see [explicit remaining durability scope](audit/shutdown-remediation/JEPSEN_CONTEXT.md).

## F-09 and R-01/R-02 completion

Four new ACK contracts pass on the prior runtime with only tests appended and on current documented source. Three deliberately broken variants independently disable rollback, permit duplicate final admission or make progress final; each fails its relevant contract. Runtime-prefix comparison confirms no ACK implementation change. Focused Debug tests also pass with macOS leaks reporting zero leaks.

The new clean check passes **174 Debug/ReleaseSafe unit tests (2 skipped) and all 194 integration tests**; examples build. Fresh parser assertions against pinned Rust produce **2 passing controls and 3 expected failed protocol contracts**, exit 101 rather than compile failure. The temporary source is restored.

The selected paired campaign completes **57 executions: 45 contract met, 12 expected pinned-reference contract failures, no harness errors**. Zig meets all 27 applicable oracles. Rust's failures are exactly malformed trailer, tabs, lowercase operation and delayed drain, three repeats each; its other 18 executions meet their oracles, including ordinary/lost ACK, puback dedup and ambiguous confirmed-ACK loss. The real brokers use 2.15.4 / sync_interval 5s; parser/drain cases use scripted peers. All workers/servers are reaped. [Raw evidence and packets](audit/reference-closure/README.md).

Closing these audit actions does not imply full Rust integration-suite parity, current-upstream fixes or real ZeBridge/OS-crash integration. The README now makes all-Rust-test coverage the development objective, with the remaining mapping/gaps above preserved. The user's cumulative pre-audit changes against the original repository have a separate [drift review](audit/FORK_DRIFT.md).
