# Feature matrix

Assessment date: 2026-12-27. Primary Zig target: `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7` (ZeBridge's active `nats.zig` submodule). Rust reference: `nats-io/nats.rs` `cb32876970b63e55710cc3871e37e48df8eb1f06`, `async-nats` manifest version 0.53.0. All Zig locations below refer to **163f8ab**, all Rust locations to that pinned reference, unless explicitly stated otherwise.

Updated after the native differential fault campaign: **183 client executions**, comprising 30 paired scenarios plus one Rust-only confirmed-ACK control, three repeats each. Results: 150 contract observations met, 27 did not meet the stated contract, 6 expected memory-consumer configuration effects; zero final harness errors. Repeated failures are not independent bugs. All private workers/servers were reaped. Those baseline runs used unchanged 163f8ab. **Approved critical remediation F-01/F-02 is now implemented on the audit branch**; see [post-remediation validation](audit/remediation/README.md). This is bounded evidence, not exhaustive certification; remaining gaps are explicitly listed. See [campaign results](audit/faults/RESULTS.md). **Latest, 2026-12-28:** F-06/F-07/F-08 are implemented on the same audit branch: per-frame resource budgets, total connect/flush/request deadline scope, and credential-safe routine diagnostics. Debug and ReleaseSafe units, all 194 integration tests, 90 fault executions, selected red/green negative controls and macOS `leaks` checks pass. See [final remediation evidence and limitations](audit/final-remediation/README.md); baseline and prior-stage evidence remain historical.

**F-10 update, 2026-12-28:** terminal 409 status/Description diagnostics are implemented while preserving `ConsumerSequenceMismatch`. The identical captured-log regression fails on pre-fix 57d36e9 and passes with the fix; all suites and selected 2.15.4 / five-second-sync fault cases pass. See [F-10 evidence](audit/shutdown-remediation/README.md) and [F-09 versus the supplied Jepsen report](audit/shutdown-remediation/JEPSEN_CONTEXT.md).

**ZeBridge application update, 2026-12-28:** source review confirms the existing six-second PostgreSQL confirmation gate and generation-object repair (4bcf605), paired with five-second NATS sync. The user reports real kernel-crash recovery, including a zero-hold negative control and 14/14 passes after repair. Preserve that application design alongside the client fixes; their combined integration remains pending. See [source evidence, reported results and integration acceptance](audit/zebridge-integration/README.md).

**F-09 / reference completion, 2026-12-28:** F-09 is closed as a documented/tested ordinary-ACK contract; confirmed ACK remains an intentional capability gap. R-01/R-02 audit triage is complete with fresh paired reproductions and upstream-ready packets; the pinned Rust discrepancies remain external and are not claimed fixed. See [completion evidence](audit/reference-closure/README.md). The README now states the all-Rust-test parity objective, and [the fork drift review](audit/FORK_DRIFT.md) distinguishes the cumulative pre-audit changes against the original repository from this audit.

## Revisions and environment

| Item | Exact identity / evidence |
|---|---|
| Deployment target | `ndrean/nats.zig` `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7`, commit “zebridge 46: ConsumerConfig.mem_storage”, 2026-12-17 |
| Audit branch | `codex/nats-differential-audit`, created directly from 163f8ab; contains approved F-01 through F-08 corrections and their separate evidence. ZeBridge itself still pins 163f8ab. |
| Original workspace distinction | The initial main checkout was `135c0da6d69c5e8dfe041217718d455319d2fdae`, lacking mem_storage and its notes. The audit branch now starts at the correct deployed revision and retains that field. |
| ZeBridge usage baseline | `/Users/nevendrean/code/zig/ZeBridge`, original assessment HEAD `66e288365ee44528dd12c48609a533676a8819e3`; NATS submodule at 163f8ab. Final verification on 2026-12-28 observed HEAD `82ac3e98b7bd1af99e1596d62ae3a8790a536d33`, with the NATS submodule still at 163f8ab. The audit did not modify ZeBridge; the newer application revision was not reviewed end-to-end. |
| ZeBridge worktree caveat | Existing changes in package/lock/dev files and `.env.bridge`; no credentials read, no downstream files modified. Usage evidence is source inspection, not proof of every deployed runtime setting. |
| Rust | `https://github.com/nats-io/nats.rs`, `cb32876970b63e55710cc3871e37e48df8eb1f06`, 2026-12-11; shallow checkout in `/private/tmp/nats-rs-audit` |
| Zig toolchain | CI pins **0.17.1**, locally 0.17.1; manifest minimum 0.17.0. No compiler pin changed. |
| Zig dependencies | xsync v1.0.1 `f552fb09958bb27e0c3dee47de9635624ab18020`; tls.zig `60d0ced283fc710f25ce43ab400ce91d1f75c05a` |
| Rust test toolchain | Isolated Rust/Cargo 1.89.0; installed Cargo 1.80.1 could not build the reference. Temporary RUSTUP_HOME used; default user's toolchain not changed. |
| Rust dependency resolution | Reference did not provide a tracked root lockfile; generated lockfile preserved as `audit/rust-Cargo.lock`. Restricted baseline used `--no-default-features --features ring` (dev features also enable service/server_2_10); an additional `--lib --locked` run uses default features. |
| Server/platform | Homebrew `nats-server` 2.15.4, macOS arm64; differential servers each bind loopback on a separate ephemeral port with `max_payload: 1024`. |

## Feature families

**Backend in use:** ZeBridge uses stdlib threaded I/O (`init.io`), and the audited Zig tests/fault workers use that backend through `std.testing.io`. zio is an optional alternative, with compatibility, integration behavior and benefit untested here. Preserve the current backend for the first integration; see [the deferred backend assessment](audit/zebridge-integration/README.md#io-backend-baseline).

“Present” means source/API support, not end-to-end equivalence. “Observed” means a source call site; absence is reported as “not observed”, not proof of non-use. Full public declarations and tests are indexed in `audit/zig-inventory.tsv` and `audit/rust-inventory.tsv`.

| Zig surface / location | async-nats equivalent | Zig support and limits | ZeBridge usage evidence |
|---|---|---|---|
| Connection.init/connect, connection.zig:574/682 | ConnectOptions/connect, client.rs; connector.rs | TCP, explicit server list; caller owns stable Connection address | transport.zig:279/292; generation_producer.zig:352 |
| addServer, server_pool.zig | ServerAddr, connector server pool | Discovery through asynchronous INFO; sticky TLS | Cluster/leaf reconnect configuration supported; exact live pool not inspected |
| publish/publishMsg, connection.zig:973/986 | Client.publish/publish_with_headers | Core pub/sub; acceptance means queued, not persisted | transport.zig; mutation_admission.zig:198 |
| publishRequest/publishRequestMsg, connection.zig:992/1007 | publish_with_reply(_and_headers) | Reply subject and headers; publishMsg reply validation gap F-01 | transport.zig:587, query reply path |
| subscribe/subscribeSync, connection.zig:1163/1185 | Subscriber stream | Callback or synchronous queue; wildcard subscriptions | transport.zig:514/624; no core callback subscriptions observed in principal production paths |
| queueSubscribe/queueSubscribeSync, connection.zig:1198/1221 | queue_subscribe | Queue groups; local validation restricts queue characters | mutation_admission.zig:275; transport.zig:613 |
| autoUnsubscribe, subscription.zig:341 | unsubscribe_after | Total local consumed limit; restored on reconnect | Not observed in inspected production call sites |
| nextMsg/nextMsgBatch/tryNextMsg, subscription.zig:371/422/412 | StreamExt.next / stream batching | Explicit message ownership; timeout and nonblocking variants | Synchronous receiver paths in transport and bridge |
| setPendingLimits/dropped, subscription.zig:260/267 | subscription_capacity, Event::SlowConsumer | Count/byte limits; in-band loss error for sync subscribers | Relevant to libzb load; no blanket application override assumed |
| request/requestMsg, connection.zig:1363/1381 | Client.request/send_request | Shared wildcard reply mux; no-responders status | JetStream APIs; transport has additional custom query reply subscription |
| requestMany, connection.zig:1414 | Subscription plus custom collection | Max count, sentinel, stall timeout; no assumed one-to-one high-level Rust API | Used internally for multi-message/direct operations; direct app usage not established |
| flush, connection.zig:1325 | Client.flush, client.rs:859 | Zig PING/PONG server barrier; Rust flush semantics require separate comparison (see architecture) | Transport and JetStream interest setup |
| reconnect, connection.zig:934 | force_reconnect, client.rs:935 | Backoff, retry budget, replay subscriptions, separate pending publishes | transport.zig:298 overrides retry budget; first connect retried by application |
| drain/close/deinit, connection.zig:2830/858/598 | Client.drain, Subscriber.drain, Drop | Explicit teardown; drain drops arrivals too early (F-02) | No Connection.drain/Subscription.drain call found in inspected ZeBridge src/libzb src; application batch drains are different operations |
| ConnectionCallbacks, connection.zig:217 | Event callback/state watcher | Disconnect/reconnect/closed/error/slow consumer | Capability used by library, specific application wiring varies |
| Credentials options, connection.zig:386; creds.zig | ConnectOptions auth callbacks, credentials, JWT/NKey | Token, user/password, file/in-memory creds, nonce signer, credential replacement | transport.zig:292; nats_endpoint.zig:9; enrollment paths |
| TLS options, connection.zig:353 | TLS configuration in options.rs/connector.rs/tls.rs | TLS 1.2/1.3, CA, hostname override, mTLS, handshake-first, build-time disable | nats_endpoint.zig:9; transport.zig:304. Production trust settings not audited live |
| Inbox prefix, connection.zig:438 | custom_inbox_prefix | Principal-scoped inboxes and internal consumers | transport.zig:297; tenant permission design |
| JetStream context/domain, jetstream.zig:1145/1155 | jetstream::Context/with_domain | API domain routing, request timeout | transport.zig:314/315 (main and seed domains) |
| Stream CRUD/list/purge, jetstream.zig:1505 onward | jetstream context/stream | Pagination; limits, retention, storage, replicas, selected optional fields | generation_producer and mutation_admission stream provisioning |
| Consumer CRUD/config, jetstream.zig:1663 onward | context/stream consumer APIs | Durable/ephemeral config, policies, heartbeat/flow fields, inactivity and **mem_storage** | mutation_listener.zig:978; libzb/client.zig:9026 sets mem_storage=true |
| JetStream publish/PublishOptions, jetstream.zig:2407/2424 | Context.publish, publish::PublishAckFuture | Synchronous publish-ack Result; message IDs/expectations; not Rust's asynchronous ack pipeline | nats_publisher.zig:316/326/341 uses stable msg_id on retry |
| Push/queue push, jetstream.zig:2089 onward | consumer::push, Stream | Callback/sync, manual or automatic ack; status handling | Not observed in inspected bridge/libzb transport; notes corroborate pull-only usage |
| PullSubscription/fetch/nextDelivered, jetstream.zig:538/694/562 | consumer::pull fetch/batch/messages | Outstanding request tracking, reconnect epoch, partial batch return, idle_after_first | mutation_listener.zig:978/1034; transport.zig:156/162/204 |
| PullInbox/MultiBatch, jetstream.zig:938/949 | Multiple pull consumer streams coordinated by app | Shared inbox scheduling; no direct single Rust object equivalence | libzb follower paths; exact scheduling invariants remain to stress-test |
| ACK/NAK/delay/TERM/WPI, jetstream_message.zig:80 onward | Message.ack/ack_with, jetstream/message.rs:286/327 | Atomic local final-ack guard; no server-confirmed ACK API | mutation_listener.zig:2490 acks after durable outcomes |
| Confirmed/double acknowledgement | Message.double_ack, message.rs:372/428 | Unsupported high-level capability; regular ack enqueue is not confirmation | ZeBridge uses ordinary ack; correctness relies on durable receipt/dedup replay, not ack() delivery proof |
| getMsg/direct get/delete/erase, jetstream.zig:1822 onward | stream raw/direct message APIs | Sequence/subject lookup; tenant-scoped subject-form direct get | transport.zig:390/461/469 |
| getMsgs, jetstream.zig:1850 | direct batch APIs | Stub, NotImplemented; not a completed feature | tests/jetstream_get_msg_test.zig:294 explicitly tests stub |
| KV manager/bind/put/CAS/delete/purge/status, jetstream_kv.zig:298 onward | jetstream::kv::Store/Context APIs | Lazy bind; revision operations and manager | transport.zig:391; generation_producer.zig:2054 |
| KV watch/history/keys/filtering, jetstream_kv.zig:491 onward | kv watch/history/keys | Push consumer-backed watch and enumeration | Capability present; specific production watch usages not exhaustively traced |
| Object store manager/put/get/list/delete, jetstream_objstore.zig:306 onward | jetstream::object_store | Chunked streaming, metadata, digest verification function | generation_producer.zig:1027/1872; transport.zig:363/422/442 |
| NUID/inbox, Result, validation, timestamps, NKeys helpers | id generator, Subject, errors, nkeys crate | Supporting API; algorithm internals not reviewed here | Enrollment/minting call sites and transport; no cryptanalytic evaluation |
| WebSocket, service framework, ordered-consumer recovery, newest server extensions | websocket/service/ordered consumers, feature-gated APIs | No corresponding complete high-level Zig surface identified; passing config fields is not equivalent to implementing a lifecycle | Not required by inspected Zig consumers; do not add for parity alone |

## Authoritative references

Protocol: [NATS client protocol](https://docs.nats.io/reference/protocols/client), [official protocol source](https://github.com/nats-io/nats.docs/blob/master/reference/nats-protocol/nats-protocol/README.md), [subject rules](https://docs.nats.io/concepts/subjects), [header ADR-4](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-4.md). Documentation is mutable; the retrieved legacy protocol text's digest is recorded in `audit/protocol-source.sha256`. Source revisions above, rather than a moving “main”, govern the implementation comparison.

## Fault-campaign evidence overlay

The complete per-scenario table and raw evidence are in [audit/faults/RESULTS.md](audit/faults/RESULTS.md). The feature matrix denotes source support, not blanket correctness. The following specific guarantees now have paired native experiments:

| Feature family | Tested guarantee / observed limitation |
|---|---|
| Framing/parser | Seeded fragmented/coalesced MSG and HMSG preserve 20 ordered payloads/headers per run; empty payload accepted; truncated body, length overflow and header > total produce no delivery. Invalid trailer acceptance and tab rejection are shared defects; early delivery and surplus-argument acceptance are additional Zig defects. |
| Drain | Delayed authorized delivery is lost by both clients before confirmation: F-02 and R-02 confirmed over scripted TCP. |
| Liveness/deadlines | Both detect withheld keepalive PONG, bound stalled INFO/PONG handshakes, and complete shutdown/cancellation under a blocked writer. Global DNS/TCP/queue-admission deadline proof is still absent. |
| Concurrency/subscriptions | Each client completes 80 simultaneous request/replies with subscription churn per run; 20 canceled requests followed by a working request. Zig pending request map returns to zero. |
| Slow consumers | Equal eight-message capacity, 64 one-byte messages: each receives 8/drops 56. This does not equate total byte/RSS budgets. |
| Reconnection | Core subscriptions restore after private server restart and proxy reset; delivery before/after interruption succeeds. A disrupted finite JetStream pull can be explicitly reissued after reconnect. |
| Memory consumer | With the same file stream and mem_storage=true consumer, consumer INFO returns 404 after restart for both; neither fixture silently recreates it. This is expected configuration behavior. |
| Acknowledgements | Dropping one consumer ACK causes same-sequence redelivery (delivery count 2), with ack-pending zero after retry. Dropping one publish ACK and retrying a stable ID stores one message, sequence 1, duplicate=true. |
| Confirmed ACK | Rust-only control times out after confirmation is dropped although broker ack-pending is zero. Zig remains unsupported; no replacement feature was added. |
| Authentication/TLS | Both reject a wrong token, unknown CA and wrong DNS identity; both accept a private-CA-signed valid server certificate. No credential-rotation/mTLS failure campaign was added. |

KV/object-store fault parity, long soaks, allocation-failure injection, all callback schedules and PostgreSQL receipt effects remain outside these experiments.

## Approved critical correction overlay

The support rows above retain their baseline identities. On `codex/nats-differential-audit`, F-01 stored-reply validation and F-02 graceful drain are now corrected and verified by the full unit/integration suites and a 90-execution post-patch fault replay. Empty drain completion now requires its server PONG and a completed receiver ends with ConnectionClosed; public signatures, Zig 0.17.1 and mem_storage remain intact. See [details and compatibility notes](audit/remediation/README.md). Other findings and unsupported features remain as recorded.

## Subsequent parser correction overlay

F-03/F-04/F-05 are now corrected on top of the critical-fix commit. Valid MSG/HMSG supports space/tab separators and arbitrary tested splits, including empty/header-only payloads. Complete CRLF validation precedes dispatch; surplus fields and malformed trailers are rejected. The patched 90-execution Zig campaign has no contract failures (three memory-consumer effects remain expected). See [parser validation](audit/parser-remediation/README.md). That stage did not establish resource bounds or full non-message control grammar.

## Resource, deadline and diagnostic correction overlay

F-06/F-07/F-08 are implemented in a subsequent change. The additive `ConnectionOptions.read_limits` / `ParserLimits` API defaults to 64 KiB controls, 64 MiB combined raw headers/body and 64 KiB headers; zero explicitly disables each cap. This leaves headroom over inspected ZeBridge batches/chunks/event buffers while rejecting hostile advertised sizes before allocation. It does not bound aggregate RSS or change subscription pending accounting.

Initial connect, flush and single/multi request timeouts now cover their waiting/admission stages; reconnect DNS/dial and handshake share an attempt deadline. `.none`, partial multi-response return and public signatures are preserved. Routine endpoint logs omit userinfo/path; raw wire/error/payload logging is replaced with metadata. Error callbacks retain original peer text.

The final stage passes 169 Debug/ReleaseSafe units, all 194 integrations, seven targeted wire/log cases and the 90-run fault replay. Independent disabled-fix controls fail as expected; `leaks` reports zero leaks in the Debug units/seven targeted workers. ThreadSanitizer reports no races in its 170-test run and seven concurrency faults after a deliberate-race control verified detection. See [scope and evidence](audit/final-remediation/README.md). No deployment, new dependency or Rust feature expansion is included.

## Compatible pull-status diagnostics

F-10 now retains the existing fetch error identity while exposing the actual terminal 409 status and bounded/escaped Description in warning logs. Consumer-deleted/503, 404/408 and routine max-bytes handling remain unchanged. No server-confirmed ACK capability was added. The new stage passes 170 Debug/ReleaseSafe units (2 skipped), all 194 integration tests, the failing/passing captured-log regression and 15 selected faults on private 2.15.4 servers with five-second sync. These are client/recovery observations, not the attached report's replicated power-failure workload. See [F-10 validation](audit/shutdown-remediation/README.md).

## Completed ACK/reference classification

Ordinary consumer ACK remains local admission, with no confirmed-ACK API added. The public README and API comments now document the shared ACK/NAK/TERM guard, rollback, repeatable progress and no-reply behavior. Four new contracts cover those semantics; all 27 selected Zig fault executions meet their oracles. The pinned Rust reference retains 12 expected failures across its parser and drain cases. See [closure evidence](audit/reference-closure/README.md). This closes the required client action without claiming full Rust-test parity or external fixes.

The user's cumulative pre-audit delta against the original repository is summarized in [FORK_DRIFT.md](audit/FORK_DRIFT.md). PR #187 and fork PR #1 were created by mistake and contain comparison snapshots of that same evolving delta; count each change once. The active 163f8ab also includes the later mem_storage addition. The current README states the broader all-Rust-test objective while the matrix retains unsupported/unexecuted areas explicitly.
