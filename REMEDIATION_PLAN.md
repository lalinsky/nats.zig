# Remediation plan

Assessment date: 2026-12-27. Primary Zig target: `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7` (ZeBridge's active `nats.zig` submodule). Rust reference: `nats-io/nats.rs` `cb32876970b63e55710cc3871e37e48df8eb1f06`, `async-nats` manifest version 0.53.0. All Zig locations below refer to **163f8ab**, all Rust locations to that pinned reference, unless explicitly stated otherwise.

Updated after the native differential fault campaign: **183 client executions**, comprising 30 paired scenarios plus one Rust-only confirmed-ACK control, three repeats each. Results: 150 contract observations met, 27 did not meet the stated contract, 6 expected memory-consumer configuration effects; zero final harness errors. Repeated failures are not independent bugs. All private workers/servers were reaped. Those baseline runs used unchanged 163f8ab. **Approved critical remediation F-01/F-02 is now implemented on the audit branch**; see [post-remediation validation](audit/remediation/README.md). This is bounded evidence, not exhaustive certification; remaining gaps are explicitly listed. See [campaign results](audit/faults/RESULTS.md). **Latest:** F-03/F-04/F-05 parser remediation also passes the full suites and 90 fault runs with no contract failures; see [parser validation](audit/parser-remediation/README.md).

## Approval boundary and target

All remediation must target **ZeBridge's active 163f8ab branch/revision**, not assume the reporting workspace HEAD is deployed. Keep ConsumerConfig.mem_storage and its existing users. Do not change Zig 0.17.1, dependency pins, public method signatures, ownership conventions or fetch defaults simply for Rust parity.

The user approved proceeding with critical findings. F-01/F-02 and the subsequent F-03/F-04/F-05 parser corrections are now implemented and tested on the audit branch. Remaining work packages are still proposals; no deployment or ZeBridge submodule update has been performed. The original baseline evidence remains intact.

## Branch and campaign status

The requested branch is **codex/nats-differential-audit**, based on the exact deployed 163f8ab. It contains the reports, test-only fixtures and evidence; it is the intended branch for subsequently approved proposed production corrections. Approved F-01/F-02 implementation changes are now present, with their tests and separate validation evidence.

The full bounded fault campaign is executed, not merely planned: 30 paired scenarios plus one reference-only control, three repeats, 183 executions. See [RESULTS.md](audit/faults/RESULTS.md). Zero final harness errors or unreaped private workers/servers were recorded. Known contract failures are preserved as baseline evidence.

## Ordered work packages

| Order | Work | Concrete minimal scope | Acceptance evidence | Compatibility / risk |
|---|---|---|---|---|
| 1 | F-01 reply boundary | Centralize validation of effective reply in publishMsgAttempt (or immediately before it), so every PUB/HPUB path covers stored msg.reply and override. Use existing InvalidSubject. | New reply regression passes; negative CR/LF/space/tab cases write zero bytes; ordinary request/header baselines still pass. | No signature/dependency changes. Previously accepted invalid replies now fail synchronously. |
| 2 | F-03/F-04/F-05 parser | Exact argument count; shared space/tab tokenizer; explicit payload CR/LF completion states; dispatch only after terminator validated. Preserve case-insensitive op parsing. | All six contract failures become green once drain/reply patches are also applied; enumerate MSG/HMSG empty body and every split. Rust quirks are not expected results. | Internal state change; greatest risk is empty payload/split-trailer ownership. Use one-message ownership throughout reset/error. |
| 3 | F-02 drain barrier | Add internal state distinguishing accepting pre-barrier arrivals from detached interest. Register UNSUB plus correlated PING barrier; only then end inbound acceptance and wait for queued/handler work. | Unit reproduction plus private-server delayed-delivery/PONG scenario, concurrent handler replies, unsubscribe/close/reconnect/cancel. | Existing API preserved. Extra barrier needs careful reader nonblocking design and lock order; do not call synchronous flush from reader or with incompatible locks. |
| 4 | F-08 logging | Redacted endpoint formatter used by all connection/error paths; dummy credentials only in tests. | Success and repeated-auth-error logs contain host/port, omit token/password; inspect all raw full_url logs. | No auth behavior changes. Review Rust URL logging separately without assuming it safe. |
| 5 | F-06 resource budget | First demonstrate with failing allocator. Specify bounded control/payload/header budgets and overflow handling; choose values from ZeBridge large-object/chunk workloads. | Small-cap tests reject before excessive allocation; fragmented attack/cleanup; header-heavy memory measurement. | A configurable additive option may be needed. No arbitrary cap equal to outbound INFO max_payload and no new dependency. Budget decision remains open. |
| 6 | F-07 deadline contract | Add deterministic stage tests; document current timeout scopes; propagate one absolute deadline only where total operation budget is intended. | Held dial, stalled writer, reconnect wait, cancellation; assert elapsed bounds with fake clock/backend, not Internet timing. | Public signatures retained; narrower total time can change behavior. Verify pinned Io cancellation on macOS/Linux before adopting. |
| 7 | F-09 ack documentation | Define acked as accepted locally; require replay-safe application processing. Decide whether confirmed acknowledgement is needed. | ACK-loss/redelivery and stable publish-ID experiments on isolated JetStream; ZeBridge receipt oracle. | No required feature addition. If justified, a separate ackSync method is additive; ordinary ack must keep its current nonblocking guarantee. |
| 8 | F-10 shutdown error identity | Preserve actual 409 status/description in diagnostics; retain legacy typed identity unless downstream catches are deliberately updated. | Existing restart_pull fixture plus table-driven status descriptions; preserve explicit retry and mem_storage recreation behavior. | No error identity change needed for minimal diagnostic correction; any later change requires ZeBridge catch review. |
| 9 | Extend beyond completed campaign | Keep the 183-execution baseline; add failing allocators, byte/RSS budgets, long/multi-node partitions, credential rotation and KV/object-store faults, then ZeBridge owned-stack receipt oracles. | Versioned logs/config/seed, distinct client/harness outcomes; no leftover servers. | Test-only work; no shared production/dev brokers stopped. |

## Test design details before implementation

The failing fragments are intentionally separate from production sources. Once a patch is approved, migrate tests beside the relevant private implementation rather than export internals for tests. Keep the runner available to reproduce the unpatched baseline: its archive is pinned to 163f8ab, so it will remain red even after a later branch is fixed unless the target revision is explicitly changed. Do not silently reinterpret its old result as a fixed-branch result.

For parser completion, hold the Message in parser ownership through header parsing and trailer validation, then transfer exactly once to processMsg. A callback error must have an explicit owner; reset/deinit must release only messages that were never transferred. Add allocation-failure cases around control buffering, MessagePool acquisition, subject/reply duplication, payload allocation and header decoding.

For drain, a per-subscription completion cannot mean “local pending count reached zero” before the server barrier. Correlate the barrier with a socket epoch so a PONG from an old socket cannot complete a new drain. Stop taking new subscriptions consistently during connection drain; keep replies from finishing callbacks permitted until the publication phase. On cancellation, timeout, failed PING enqueue, reconnect or close, return distinguishable failure rather than claim a successful flush. The current sendDrainPing allocation-failure fallback requires a specific fault test before it is accepted as safe.

For backpressure, match effective budgets, not only option names. Rust's count-based command/subscription capacities and Zig's byte limits are different mechanisms. Measure RSS, queue count, payload+header bytes, drop/error counts, latency and control-loop progress separately. Large headers and arena allocation overhead should not disappear from the memory oracle.

For acknowledgements, preserve publish IDs across retry and configure the same dedup window and storage/replica/sync settings on both servers. Three separate facts must be measured: publish accepted into local queue, JetStream publish acknowledged, and consumer ack received/confirmed. ZeBridge's PostgreSQL receipt/outcome is a fourth fact. Neither a client test nor double ACK alone establishes exactly-once business effects or protection against lost server storage.

## ZeBridge-specific priorities

- Prioritize core Message publish, long-lived sync subscriptions, pull consumers, tenant-scoped inbox/domain routing, reconnect and bounded memory: these are observed production dependencies.
- Include libzb's `mem_storage=true` consumers (`libzb/src/client.zig:9026`) in restart tests. Memory consumer state disappearing is an expected configuration effect; client/application recreation must be tested separately from durable/file consumer restoration.
- Preserve the object reader's `idle_after_first` override (`libzb/src/transport.zig:162`). Returning a partial fetch early is not necessarily a lost chunk; the subsequent fetch/request tracking must be compared.
- Treat graceful-drain severity as conditional for today's app: no direct NATS library drain use was found. It still needs correction before advertising that API as production-safe.
- Inspect durable mutation receipt handling during ACK loss before suggesting a stronger ACK API. Current ack() calls often intentionally ignore immediate errors; application observability and replay safety need their own evidence.
- Do not prioritize unsupported WebSockets, Rust service framework, ordered-consumer abstraction or newest server APIs without an actual Zig requirement.

## Completion criteria for the comprehensive audit

The full audit is complete only after: all relevant feature families have reviewed guarantees, applicable Rust tests are mapped at assertion level, required fault scenarios run for both clients with equivalent configurations, every finding has an executed regression or explicitly accepted exclusion, and open source-only concerns are resolved or retained with evidence. macOS native results do not prove Linux/Android/32-bit lifetime and cancellation correctness. Before release, run the approved branch's pinned compiler unit/integration suites, examples and representative ZeBridge bridge/libzb owned-stack scenarios.

Current status: discovery/architecture and selected test mapping delivered; core baseline, parser observations and the complete 183-execution bounded fault matrix delivered; F-01/F-02 remediation implemented and validated (152 unit / 194 integration passes; 90 post-patch fault executions). Further exhaustive/stress/platform/KV/object-store and ZeBridge business-effects tests remain outstanding, as listed above. The reports do not certify unreviewed features. Further production changes must follow the agreed scope; this report does not authorize deployment.

## Completed critical work

F-01 and F-02 are implemented, including explicit failure on interrupted drain and failed final PING append, pending-count preservation, no subscription replay after drain and compatibility tests. See [post-remediation evidence](audit/remediation/README.md). F-03/F-04/F-05 are now corrected in a separate parser change, with 157 unit and 194 integration passes and a 90-execution fault replay producing no contract failures. See [parser evidence](audit/parser-remediation/README.md). F-06 budgets, F-07 timeout scopes and F-08 logging remain open; no correctness claim is extended to them.

## Completed parser work

F-03/F-04/F-05 are implemented after 693f9dd: exact message-line/trailer CRLF, transfer only after complete validation, precise MSG/HMSG argument counts, and space/tab delimiters. New tests include all pairs of fragmentation boundaries, zero payload/header-only frames, malformed delimiters, reset/callback error ownership and allocation-failure cleanup/recovery. The next open implementation work is F-06 resource budgets, F-07 timeout scopes and F-08 logging; none is silently marked resolved by parser cleanup.
