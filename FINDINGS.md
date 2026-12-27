# Findings

Assessment date: 2026-12-27. Primary Zig target: `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7` (ZeBridge's active `nats.zig` submodule). Rust reference: `nats-io/nats.rs` `cb32876970b63e55710cc3871e37e48df8eb1f06`, `async-nats` manifest version 0.53.0. All Zig locations below refer to **163f8ab**, all Rust locations to that pinned reference, unless explicitly stated otherwise.

Updated after the native differential fault campaign: **183 client executions**, comprising 30 paired scenarios plus one Rust-only confirmed-ACK control, three repeats each. Results: 150 contract observations met, 27 did not meet the stated contract, 6 expected memory-consumer configuration effects; zero final harness errors. Repeated failures are not independent bugs. All private workers/servers were reaped. Those baseline runs used unchanged 163f8ab. **Approved critical remediation F-01/F-02 is now implemented on the audit branch**; see [post-remediation validation](audit/remediation/README.md). This is bounded evidence, not exhaustive certification; remaining gaps are explicitly listed. See [campaign results](audit/faults/RESULTS.md). **Latest:** F-03/F-04/F-05 parser remediation also passes the full suites and 90 fault runs with no contract failures; see [parser validation](audit/parser-remediation/README.md).

## Reading the evidence

High severity indicates a potentially serious effect under the stated preconditions, not proof that ZeBridge has already suffered it. “Confirmed” can mean an isolated deterministic API/parser reproduction; it does not mean a successful remote exploit or a completed real-network fault test. Source-only concerns are distinguished below. Descriptions/source links below describe the pinned baseline. F-01 and F-02 are now fixed on the audit branch under user approval, with the separate post-remediation evidence linked above. F-03/F-04/F-05 are also fixed and separately validated; other corrections remain proposals.

| ID | Priority | Status |
|---|---|---|
| F-01 | High | Fixed on audit branch; zero-byte rejection regression passes |
| F-02 | High | Fixed on audit branch; delayed-delivery TCP fixture passes 3/3 |
| F-03 | Medium | Fixed on audit branch; complete CRLF before dispatch |
| F-04 | Low/medium | Fixed on audit branch; exact argument count |
| F-05 | Low | Fixed on audit branch; space/tab compatibility |
| F-06 | High conditional | Source-supported resource-bound concern; bounded allocator experiment pending |
| F-07 | Medium | Source-supported timeout-scope concern; adversarial timing tests pending |
| F-08 | Medium | Credential URL logging path visible; log-capture test pending |
| F-09 | Informational | Ordinary ACK guarantee / absent confirmed-ACK capability |
| R-01 | Reference caveat | Executed reference parser discrepancies |
| R-02 | Reference caveat | Confirmed deferred-delivery drain loss in Rust, 3/3 TCP runs |
| F-10 | Low | Confirmed coarse 409 error mapping; diagnostic limitation, recovery succeeds |

## F-01 — publishMsg omits validation of Message.reply

**Remediated:** effective reply validation now occurs centrally before any queued frame bytes. See src/connection.zig, the new critical reply regression, and [validation](audit/remediation/README.md). The following describes the unpatched baseline.

- **Severity / confidence:** High (conditional untrusted input); High; isolated API reproduction.
- **Classification:** Confirmed Zig defect.
- **Zig:** [src/connection.zig:986](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L986); formatting at [src/connection.zig:1072](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L1072).
- **Rust:** [async-nats/src/client.rs:509](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/client.rs#L509); reply validation at line 518.
- **Requirement:** [PUB/HPUB syntax and subject rules](https://docs.nats.io/reference/protocols/client) require the reply to remain one protocol field.
- **Discrepancy:** publishMsg validates msg.subject but forwards msg.reply unchanged. A stored reply containing CR/LF reaches the serialized control line. publishRequestMsg validates its override, so otherwise similar entry points provide different safety.
- **ZeBridge impact:** An application constructing Message from an untrusted reply can corrupt its authenticated connection or introduce extra protocol text. This does not bypass server account permissions; no remote ZeBridge exploit was established. ZeBridge uses Message publishing, so this boundary matters even if current call sites only use safe generated replies.
- **Reproduction:** Run the isolated regressions. `audit publishMsg rejects a reply containing a protocol delimiter` gets success for reply `reply\r\nPING` rather than InvalidSubject; no production broker is involved.
- **Minimal proposed Zig correction:** Validate the effective reply, including msg.reply, centrally before building any PUB/HPUB frame. Preserve the existing public API/error style. Validate all publish entry points through that one boundary.
- **Regression:** Existing new failing connection fragment. Add space/tab/CR/LF cases for publishMsg, publishRequest, publishRequestMsg, requestMsg and header-bearing messages; assert rejected calls append zero bytes.
## F-02 — Drain drops in-flight deliveries before a server barrier

**Remediated:** per-subscription UNSUB/PING confirmation, queue/callback completion, reconnect invalidation and truthful failure paths are implemented. The delayed-delivery fixture now receives one message in all three repeats. See [validation](audit/remediation/README.md). The following describes the unpatched baseline.

- **Severity / confidence:** High reliability risk; High; unit reproduction and paired scripted TCP reproduction, 3/3 per client.
- **Classification:** Confirmed Zig defect relative to graceful-drain contract.
- **Zig:** [src/subscription.zig:282](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/subscription.zig#L282); [src/connection.zig:2249](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L2249).
- **Rust:** [async-nats/src/lib.rs:978](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/lib.rs#L978); table removal at lib.rs:690; this path does not explicitly await the corresponding PONG (R-02).
- **Requirement:** [Graceful drain](https://docs.nats.io/learn/resilient-clients/drain-and-shutdown) must finish in-flight deliveries; UNSUB ordering needs a subsequent server round trip to know inbound work is finished. This is a lifecycle contract, not a claim that core NATS guarantees durable delivery.
- **Discrepancy:** drain marks the subscription immediately. processMsg drops every subsequent arrival while that flag is set, even if the server sent it before processing UNSUB. Pending local queue count can become zero before TCP-buffered messages arrive. Rust queues UNSUB/PING but removes subscriptions after its next read pass without explicitly awaiting that PONG (R-02). It must not be copied as a proven safe drain algorithm.
- **ZeBridge impact:** Core requests/events already in flight can disappear during shutdown. JetStream may redeliver unacked data, with delay and duplicate-work costs. No direct library drain call was observed in inspected ZeBridge production paths; current exposure is therefore lower than a service that uses this API on every shutdown.
- **Reproduction:** New `audit drain retains inbound messages before server barrier`: hold one pending item, start drain, inject one valid delivery; pending stays one rather than two. The additional `drain` campaign scripts an authorized delivery arriving 150 ms after UNSUB, with PONG deferred until afterward. Both clients deliver zero and finish/close early in all three repeats. See [Zig evidence](audit/faults/results/drain-zig-1/result.json) and [Rust evidence](audit/faults/results/drain-rust-1/result.json).
- **Minimal proposed Zig correction:** Separate draining from detached state. Send UNSUB, retain/register incoming delivery until its matching PONG barrier, then complete after queued/handler work is done. Do not solve this by blocking the reader on a flush it must itself receive.
- **Regression:** New failing connection fragment plus executed scripted-TCP `drain` fixture. The correction must turn zero-delivery outcomes into delivery of the deferred message; extend to multiple messages, callback replies, reconnect epoch and failed enqueue before release.
## F-03 — Payload delivery precedes trailer validation; malformed trailers are ignored

**Remediated:** implemented on the audit branch and verified by focused ownership/fragmentation tests, complete unit/integration suites and a 90-execution fault replay with no contract failures. See [parser validation](audit/parser-remediation/README.md). The following describes the unpatched baseline.

- **Severity / confidence:** Medium; higher at untrusted server boundary; High; exact parser reproduction.
- **Classification:** Confirmed Zig framing defect; malformed-trailer weakness shared by reference.
- **Zig:** [src/parser.zig:205](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L205); MSG_END at [src/parser.zig:234](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L234).
- **Rust:** [async-nats/src/connection.rs:218](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs#L218) (wait for full frame, then advance two bytes).
- **Requirement:** [MSG/HMSG wire framing](https://docs.nats.io/reference/protocols/client) includes the payload terminator; the [official grammar](https://github.com/nats-io/nats.docs/blob/master/reference/nats-protocol/nats-protocol/README.md) specifies CRLF.
- **Discrepancy:** Zig dispatches after payload bytes, before the trailing CRLF. MSG_END skips arbitrary bytes until LF. Rust waits for enough bytes but does not check the two trailer bytes either. A malformed frame can therefore already cause application effects.
- **ZeBridge impact:** All network consumers share this parser. An honest current NATS server normally emits correct framing, so no ordinary-traffic data corruption was observed. A faulty/compromised peer or proxy can produce early application action and parser resynchronization loss.
- **Reproduction:** Two fixtures: `MSG foo 1 1\r\nx` already increments delivery; `MSG foo 1 1\r\nxZZ\r\n` returns success. Rust observations wait on the first and accept the second. The `early_delivery` and `malformed_trailer` TCP campaign repeats these outcomes three times, with subsequent heartbeat bytes suppressed so they cannot accidentally complete a frame. [Zig early-delivery evidence](audit/faults/results/early_delivery-zig-1/result.json); [shared invalid-trailer evidence](audit/faults/results/malformed_trailer-rust-1/result.json).
- **Minimal proposed Zig correction:** Hold message ownership in parser state until exactly CR then LF arrive; reject malformed trailer immediately; release the pending message on reset/error. Correct zero-length payload and split trailer transitions explicitly.
- **Regression:** Two new failing parser regressions, passing single-split HMSG test as a preservation check. Extend to zero payload, EOF after payload/CR, every trailer split, random coalescing and malformed HMSG.
## F-04 — MSG/HMSG parsing ignores surplus arguments

**Remediated:** implemented on the audit branch and verified by focused ownership/fragmentation tests, complete unit/integration suites and a 90-execution fault replay with no contract failures. See [parser validation](audit/parser-remediation/README.md). The following describes the unpatched baseline.

- **Severity / confidence:** Low to medium protocol robustness; High; MSG reproduction.
- **Classification:** Confirmed Zig defect.
- **Zig:** [src/parser.zig:498](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L498).
- **Rust:** [async-nats/src/connection.rs:189](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs#L189) (exact MSG arity match).
- **Requirement:** [MSG/HMSG syntax](https://docs.nats.io/reference/protocols/client) defines fixed arity with only an optional reply field.
- **Discrepancy:** processMsgArgs consumes required tokens and does not check that the tokenizer is exhausted. An additional token is silently discarded; Rust MSG checks the extra token and rejects it.
- **ZeBridge impact:** Malformed server/control traffic can be accepted rather than surfaced. Malformed frames are deliberately injected by the scripted peer; the real NATS server is not claimed to emit them.
- **Reproduction:** `MSG foo 1 reply 1 surplus\r\nx\r\n` succeeds in Zig and errors in the Rust observation. Paired `surplus` TCP workers repeat Zig delivery/Rust rejection 3/3: [evidence](audit/faults/results/surplus-zig-1/result.json).
- **Minimal proposed Zig correction:** After interpreting optional reply/header lengths, require no remaining token. Keep a distinct invalid-protocol result rather than guessing which token is size.
- **Regression:** New surplus-argument regression. Extend MSG and HMSG with/without reply across extra/missing/nonnumeric/overflow tokens and fragments.
## F-05 — Valid tab-delimited MSG fields are rejected

**Remediated:** implemented on the audit branch and verified by focused ownership/fragmentation tests, complete unit/integration suites and a 90-execution fault replay with no contract failures. See [parser validation](audit/parser-remediation/README.md). The following describes the unpatched baseline.

- **Severity / confidence:** Low interoperability risk; High; protocol text and parser reproduction.
- **Classification:** Confirmed Zig compatibility defect; shared reference defect.
- **Zig:** [src/parser.zig:499](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L499).
- **Rust:** [async-nats/src/connection.rs:185](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs#L185); HMSG differs at line 258.
- **Requirement:** [Official protocol grammar](https://github.com/nats-io/nats.docs/blob/master/reference/nats-protocol/nats-protocol/README.md), Field Delimiters, permits spaces and tabs.
- **Discrepancy:** Zig accepts tabs after opcode but tokenizes argument body only on spaces. Rust MSG also splits only spaces (its HMSG uses split_whitespace). Neither MSG parser conforms to the delimiter grammar for this input.
- **ZeBridge impact:** A conforming intermediary/server using tab separators would disconnect requests/subscriptions. Current server baseline emits spaces; observed production impact is conditional.
- **Reproduction:** `MSG foo\t1\t1\r\nx\r\n` returns InvalidProtocol in Zig and invalid arity in Rust. Paired `tabs` TCP fixtures confirm no delivered message in either client in all three repeats: [evidence](audit/faults/results/tabs-zig-1/result.json).
- **Minimal proposed Zig correction:** Tokenize on space and tab consistently, without accepting CR/LF inside an argument. Combine with exact arity checks.
- **Regression:** New tab-separated regression; add mixed/multiple spaces and tabs, optional reply and HMSG, split at each separator.
## F-06 — Parser allocation is driven directly by advertised lengths and unterminated lines

- **Severity / confidence:** High availability risk at hostile peer boundary; High source evidence; resource-exhaustion reproduction intentionally pending.
- **Classification:** Suspected defect / missing resource bound.
- **Zig:** [src/parser.zig:475](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L475); [src/parser.zig:545](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L545) and [src/parser.zig:564](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L564).
- **Rust:** [async-nats/src/connection.rs:133](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs#L133) and [async-nats/src/connection.rs:215](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs#L215).
- **Requirement:** The protocol specifies lengths and server max_payload, but does not by itself establish a safe universal inbound allocation cap. A client must apply its own explicit resource budget. This is a defensive implementation requirement, not an invented fixed protocol maximum.
- **Discrepancy:** Zig immediately allocates total_len when parsing the control line and accumulates split control arguments without an enforced control-line budget. The 4096 constant is not applied here. Subscription pending limits are checked after allocation. Rust accumulates read data before splitting a payload and is not assumed to be fully bounded either.
- **ZeBridge impact:** A faulty server or endpoint can cause large allocation pressure/OOM before pending limits help. TLS authenticates the peer but does not make its length fields safe. Header/arena memory also lies outside payload-only subscription accounting.
- **Reproduction:** Inspect these allocation sites; no multi-GB/OOM experiment was run. The bounded `unterminated` TCP fixture sends an 8 KiB partial INFO then EOF and causes no application delivery or process crash; it does not establish an allocation limit. Safe stronger reproduction should use an allocation-counting/failing allocator, small configured caps and a synthetic oversized length.
- **Minimal proposed Zig correction:** Introduce a documented bounded parser budget and overflow-safe length arithmetic before allocation; cap accumulated controls as well as payload+headers. Choose default/configuration from supported workloads, not a blind copy of INFO max_payload (which principally governs client publishes).
- **Regression:** Pending: low-cap allocator tests, integer boundaries, slow fragmented oversized controls, declared length without body, header-heavy frames; assert controlled error and cleanup without allocating hostile sizes.
## F-07 — Timeout scopes omit dialing or queue admission

- **Severity / confidence:** Medium availability risk; High source evidence; adversarial wall-clock tests pending.
- **Classification:** Suspected timeout-contract defect; partly intentional scope difference.
- **Zig:** [src/connection.zig:1668](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L1668); [src/net_util.zig:43](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/net_util.zig#L43); [src/connection.zig:1325](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L1325); [src/connection.zig:1381](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L1381).
- **Rust:** [async-nats/src/connector.rs:1010](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connector.rs#L1010); [async-nats/src/client.rs:643](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/client.rs#L643).
- **Requirement:** NATS does not mandate a client deadline API. A documented operation timeout must match its actual scope; distinguish receive timeout, per-attempt timeout and total wall-clock budget.
- **Discrepancy:** The connect caller waits on status without a deadline while raw DNS/TCP connect has no operation budget. Handshake timeout begins later. flush waits for connected before computing its PONG deadline. request publishes through potentially blocked write-buffer admission before response timeout starts. Rust bounds connect/handshake per address, but DNS precedes that timeout, so Rust is not proven globally bounded either.
- **ZeBridge impact:** libzb first-connect retry cannot advance while an attempt is stuck dialing. A stalled live flusher can make a nominally short request wait longer than expected, harming shutdown/recovery. Caller task cancellation may bound this but was not proven at every backend wait.
- **Reproduction:** The campaign confirms 400 ms stalled INFO/PONG handshakes return errors, and a blocked publisher remains cancellable/destructible. Those results do not resolve DNS/TCP dialing or request enqueue deadline scope. Planned fake Io/proxy must hold DNS/dial or admission past a short requested deadline and measure the entire API call, not just waitForResponse.
- **Minimal proposed Zig correction:** First document precise existing scopes; where the intended contract is total operation time, compute one absolute deadline at entry and propagate remaining budget through queue admission/connect/handshake/wait. Preserve API signatures and pinned compiler.
- **Regression:** Pending deterministic fake backend/loopback tests for each stage, cancellation and repeated wakeups. Avoid brittle external unroutable-address timing tests.
## F-08 — Connection logs include credential-bearing normalized URLs

- **Severity / confidence:** Medium; sensitive log exposure; High source evidence; no real secret logs read.
- **Classification:** Confirmed unsafe logging path; runtime exposure conditional.
- **Zig:** [src/url.zig:143](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/url.zig#L143); [src/connection.zig:1796](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L1796) and [src/connection.zig:1836](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L1836).
- **Rust:** [async-nats/src/lib.rs:1747](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/lib.rs#L1747) (ConnectInfo redaction); [async-nats/src/lib.rs:1806](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/lib.rs#L1806) (ServerAddr derives Debug).
- **Requirement:** No specific NATS wire requirement; credentials should not be written to routine diagnostic logs.
- **Discrepancy:** Url.full_url includes user/password or token userinfo. Zig logs it on successful connection at debug and repeated auth failure at error. Rust explicitly redacts ConnectInfo, but ServerAddr wraps Url with derived Debug; reference URL logging is not certified safe here.
- **ZeBridge impact:** Credentials may enter ZeBridge logs when URL userinfo authentication is used. Current bridge endpoint code supports this form. File/in-memory JWT users do not automatically expose JWT via this URL path; no claim that seeds are logged at these sites.
- **Reproduction:** Use dummy user/password and token URLs; capture success debug and repeated-auth-error logs; inspect for the dummy secret. This exact log-capture test has not yet been run; the full_url dataflow is visible in source.
- **Minimal proposed Zig correction:** Format scheme/host/port or a dedicated redacted URL for every diagnostic; avoid logging raw credential JSON. Keep full_url only for private parsing/reconnect use.
- **Regression:** Pending captured-log assertions with unmistakably fake password/token/JWT strings, both success/error levels and discovered servers. Never use live credentials in the reproduction.
## F-09 — Ordinary consumer ACK is not server-confirmed

- **Severity / confidence:** Informational capability gap; High source evidence.
- **Classification:** Unsupported confirmed-ack feature / intentional ordinary-ack semantics.
- **Zig:** [src/jetstream_message.zig:111](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/jetstream_message.zig#L111).
- **Rust:** [async-nats/src/jetstream/message.rs:286](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/jetstream/message.rs#L286); confirmed path [async-nats/src/jetstream/message.rs:372](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/jetstream/message.rs#L372).
- **Requirement:** [JetStream acknowledgement model](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment) distinguishes sending acknowledgement from receiving confirmation. Ordinary ACK loss may cause redelivery.
- **Discrepancy:** Zig marks final acked before enqueue, rolls back only on immediate publish error, and has no separate double-ack API. Rust ordinary ack also only publishes; its double_ack requests server confirmation. Repeated local ack rejection is a chosen API policy, not proof of durable server state.
- **ZeBridge impact:** MutationListener commits receipts/outcomes before ACK (e.g. mutation_listener.zig:2490), so durable dedup is central. Redelivery after lost ACK is expected; exactly-once database effects or receipt correctness were not established by this client audit.
- **Reproduction:** Executed `ack_loss`: the proxy drops exactly one ACK, both ack calls return, and stream sequence 1 is redelivered with delivery count 2; after the second ACK broker num_ack_pending is zero. In `ack_control`, no redelivery is observed in the 800 ms fetch window. Rust-only `ack_confirmation_loss` drops the confirmation after receipt: double_ack times out even though broker num_ack_pending is zero. Three repeats each; [ordinary ACK evidence](audit/faults/results/ack_loss-zig-1/result.json), [confirmation evidence](audit/faults/results/ack_confirmation_loss-rust-1/result.json).
- **Minimal proposed Zig correction:** No required change to ordinary ack. Clarify isAcked semantics. Add a separate timeout-bounded ackSync/double-ack method only if a concrete ZeBridge use needs confirmation; do not silently make existing ack block.
- **Regression:** Executed ACK-loss fixtures preserve the redelivery/ambiguous-confirmation observations. `publish_ack_loss` also drops a publish acknowledgement: retrying the same message ID yields seq=1/duplicate=true and one stored message, in both clients. Durable database receipt replay remains untested. Do not equate any client result with exactly-once business effects.
## R-01 — Reference parser is not a protocol oracle

- **Severity / confidence:** Low reference interoperability; medium shared malformed-input robustness; High; executed observations.
- **Classification:** Potential reference defects; Zig is correct for lowercase operation.
- **Zig:** [src/parser.zig:112](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/parser.zig#L112) (case-aware state machine).
- **Rust:** [async-nats/src/connection.rs:133](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs#L133); op dispatch line 147; MSG line 185.
- **Requirement:** [Wire protocol](https://docs.nats.io/reference/protocols/client) specifies case-insensitive operation names; official grammar also permits tab delimiters and requires CRLF framing.
- **Discrepancy:** Pinned Rust rejects lowercase ping and tab-delimited MSG; it accepts an invalid payload trailer. Zig accepts lowercase ping, shares the tab/trailer gaps, and additionally dispatches without a complete trailer.
- **ZeBridge impact:** Do not change Zig to reject lowercase commands to match Rust. Server-generated operations are normally uppercase, so ordinary production incompatibility was not demonstrated. Zig-specific corrections F-03/F-05 are now implemented and validated; the unchanged reference observations remain historical evidence.
- **Reproduction:** Run run_rust_parser_observations.py; exact five results in rust-parser-observations.log. Zig lowercase preservation test passes.
- **Minimal proposed Zig correction:** Retain Zig case-insensitive dispatch; fix F-03 and F-05 against grammar. No Rust code or upstream issue was submitted.
- **Regression:** Passing lowercase Zig regression plus tab/trailer desired-behavior tests. Any upstream report should attach the pinned observations and grammar rather than claim a production exploit.

## R-02 — Rust drain does not explicitly correlate completion with PONG

- **Severity / confidence:** Medium reliability risk under deferred inbound delivery; high confidence, source plus 3/3 paired TCP observations.
- **Classification:** Confirmed reference drain behavior violating the deferred-delivery fixture contract; no claim that Zig is vindicated by it.
- **Zig:** [src/subscription.zig:282](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/subscription.zig#L282) and [src/connection.zig:2248](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/connection.zig#L2248), confirmed early drop F-02.
- **Rust:** [async-nats/src/lib.rs:690](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/lib.rs#L690), drain_pings removal; drain command enqueues PING at line 998; PONG handling at line 849 only decrements the keepalive counter.
- **Requirement:** [Drain lifecycle](https://docs.nats.io/learn/resilient-clients/drain-and-shutdown) requires completing in-flight delivery. Local socket flush and an empty nonblocking read pass do not establish that a remote server processed UNSUB.
- **Discrepancy:** The handler drains currently readable operations, then removes all drain_pings subscriptions on the next poll. The code comment assumes this proves drain complete; there is no explicit linkage to receipt of the matching PONG. The deferred-delivery TCP fixture confirms early detachment when drain is followed by local flush before the delayed delivery arrives.
- **ZeBridge impact:** Rust is only the audit reference; this does not affect the deployed Zig runtime directly. It changes the correction strategy: build a protocol-ordered barrier rather than translating this Rust state machine.
- **Reproduction:** Executed `drain`: after SUB, start drain plus flush, defer authorized MSG 150 ms after UNSUB and only then return PONG. Rust ends its subscriber before the deferred delivery and delivers zero, 3/3 repeats. [First repeat evidence](audit/faults/results/drain-rust-1/result.json) includes the scheduled delivery and connection closing before its arrival. Zig also drops it, F-02.
- **Minimal proposed Zig correction:** Use the F-02 explicit correlated barrier, not Rust's next-read-pass assumption. No Rust modification/upstream report has been made.
- **Regression:** Executed paired delayed-arrival/PONG fixture remains red for both. Future fixes must deliver the authorized message and preserve cancellation/reconnect ordering; further multi-message and callback-drain tests remain necessary.

## F-10 — Server shutdown is reported as ConsumerSequenceMismatch

- **Severity / confidence:** Low diagnostic risk; high confidence in observed mapping, three real-server restart repeats in both durable and memory-consumer configurations.
- **Classification:** Intentional coarse implementation mapping with a confirmed diagnostic limitation; not evidence of sequence corruption or failed recovery. Finite fetch interruption is permitted; explicit retry after reconnection succeeds for the durable consumer in both clients.
- **Zig:** [src/jetstream.zig:788](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/jetstream.zig#L788), catch-all non-routine 409 path at [line 821](https://github.com/ndrean/nats.zig/blob/163f8ab28d63da9767444f39f3b7cdcd98d4a2a7/src/jetstream.zig#L821).
- **Rust:** [async-nats/src/jetstream/consumer/pull.rs:398](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/jetstream/consumer/pull.rs#L398), fallback preserves status/description. The worker reports 409 with Server Shutdown.
- **Requirement:** JetStream status 409 is overloaded and its description distinguishes the reason. A server shutdown is not evidence that stream/consumer sequences diverged. This classification follows actual captured broker status plus source, not a requirement that every finite fetch transparently survives restart.
- **Discrepancy:** During an outstanding fetch, terminating the private NATS server emits 409 Server Shutdown. Zig's non-routine 409 fallback returns ConsumerSequenceMismatch, losing the reason. Rust returns the actual 409/description. In `restart_pull`, an explicit second fetch after a new connected event receives the subsequently published sequence 1 in both clients.
- **ZeBridge impact:** libzb `transport.zig:204-218` and `client.zig:4536` currently group ConsumerSequenceMismatch with NoResponders for recreation, so a sequence-corruption conclusion is not established. The misleading result can cause unnecessary consumer recreation and diagnostics; changing its error identity must preserve those downstream recovery paths. The actual ZeBridge application was not run in this campaign.
- **Reproduction:** `python3 audit/faults/campaign.py --scenarios restart_pull mem_restart --repeat 3`. Wait for broker num_waiting>0, SIGTERM and restart the owned server using the same store. [Zig durable evidence](audit/faults/results/restart_pull-zig-1/result.json), [Rust durable evidence](audit/faults/results/restart_pull-rust-1/result.json). The mem_storage case also returns the initial shutdown error, then broker INFO confirms consumer absence (404) after restart.
- **Minimal proposed Zig correction:** Preserve the broker status/description in existing diagnostics before deinitializing the message, while retaining the legacy error identity for compatibility. Only change the typed mapping after reviewing downstream exhaustive catch sets. Do not globally treat 409 as timeout/success or silently recreate consumers inside every finite fetch.
- **Regression:** Keep the real-server pending-fetch/reissue fixture and add a table-driven status classifier test for shutdown, consumer deletion, exceeded MaxWaiting, routine max-bytes and actual sequence mismatch. Each must preserve an appropriate distinct outcome.

## Differences that are not established bugs

- Zig's 1024-byte outbound subject policy and stricter ASCII/name/queue rules are local restrictions. NATS subjects do not acquire a 255-byte name limit from ADR-6. Broader UTF-8/length support may improve compatibility but should follow a demonstrated requirement, not enlarge this patch set automatically.
- Both clients can enqueue wildcard publish subjects and leave semantic rejection to the server. The observation test records delegation; it does not assert wildcard PUB is valid. Rust's publish validator at lib.rs:1994 is protocol-framing validation, not full publish-subject grammar.
- Core publish queue acceptance, transport flush, server PONG and JetStream publish acknowledgement are different guarantees. Reconnection cannot retroactively determine the fate of an unacknowledged operation.
- Different retry counts, pending-buffer budgets, fetch idle windows, TLS/provider features and consumer storage must be equalized before calling a difference a bug. In particular libzb sets mem_storage=true and an extended reconnect budget; the original main checkout lacking that field was not the deployment target. The audit branch is now based on 163f8ab and includes it.
- No finding establishes safety of unreviewed cryptographic primitives, entire TLS dependency, KV/object store edge cases or every target architecture.
