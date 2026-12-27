# Differential fault campaign

The runner archives Zig `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7`, appends `worker.zig.inc` inside that disposable copy, and builds one filtered test executable. The Rust worker is a temporary example against `cb32876970b63e55710cc3871e37e48df8eb1f06`; the original library sources are unchanged. The example and runtime input are removed afterward. Rust's default feature set and preserved Cargo.lock are used.

Run from the audit branch:

```sh
python3 audit/faults/campaign.py --repeat 3 \
  --zig-work /private/tmp/nats-fault-zig \
  --rust-repo /private/tmp/nats-rs-audit \
  --rustup-home /private/tmp/nats-audit-rustup
python3 audit/faults/summarize.py
```

Prerequisites: Python 3.12+, Zig 0.17.1, Rust 1.89.0 in the chosen RUSTUP_HOME, nats-server 2.15.4, OpenSSL, and cached/downloadable dependencies. All servers bind loopback to individually allocated ports. A port reservation is released before binding; an external race can fail a fixture, which is recorded as a harness error. No existing NATS server is stopped. Each real-server case gets a separate file-backed JetStream store. Stores and generated private test keys are removed after recording state. Configurations, public certificates, worker logs, fault events and final broker API state remain in `results/`. Do not reuse the output directory for unrelated files: rerunning a named case regenerates its owned case directory.

`--scenarios` selects a subset. The default has 31 named scenarios, each repeated per client, except `ack_confirmation_loss`: Zig has no confirmed-ACK API, so this is a reference-only control. Three repeats therefore run **183 client executions**, covering 30 paired scenarios plus one reference-only scenario.

The scripted peers use valid initial INFO and answer the handshake before injecting faults. Fragmented frame injection suppresses PONG writes until frame bytes have finished, preventing the fixture from corrupting its own TCP stream. Incomplete-trailer/body cases suppress subsequent heartbeat replies before closing. Drain deliberately defers an already-authorized delivery until after receiving UNSUB; it withholds the subsequent PONG until after that deferred delivery. The worker starts drain then flush; it does not treat transport flush as proof of server-side unsubscribe completion. This is a scripted valid ordering for delayed in-flight delivery, not a claim that a real NATS server emits malformed protocol.

The real-server proxy parses complete PUB/HPUB/MSG/HMSG frames and can drop exactly one consumer ACK, one publish ACK, or one confirmed-ACK response; it also resets active connections while retaining the listener for reconnection. Every dropped ACK must be present in recorded fault events before its result qualifies. Consumer ACK loss is verified by stream sequence/delivery count and final broker ack-pending state. Publish ACK loss is verified by sequence, duplicate flag and stored message count.

Workers deliberately report observations instead of asserting all expected outcomes. `verdict()` in campaign.py defines each oracle. Exit 0 means the worker completed, **not** that the client met the contract. Contract failures are expected on the unpatched baseline and must remain visible. A harness/build/timeout failure is reported separately and must not be interpreted as a client defect. `summarize.py` requires all 183 executions and all cleanup checks before producing the final table.

Process-restart fixtures use SIGTERM and wait for private process exit before restarting; proxy reset supplies the abrupt TCP-interruption case. SIGKILL/power-loss and multi-node partitions are not simulated.

The finite pull restart case records the first fetch interruption, waits for a new connection event, explicitly reissues the fetch, and then publishes a new message. It does not claim that a single finite fetch transparently survives restart. A separate `mem_restart` fixture verifies the configured consumer disappears and surfaces an absent-consumer outcome; it does not silently recreate it.

Limits: this is a bounded native Debug/default-feature campaign, not exhaustive fuzzing, a long soak, OOM allocation-failure coverage, total-RSS measurement, blackholed DNS/TCP timing proof, multi-node failover, mobile/32-bit coverage, KV/object-store fault parity, or a PostgreSQL/ZeBridge business-effects proof. See the updated root reports for those remaining gaps.

## Patched worktree mode

The default still tests unmodified 163f8ab. `--zig-worktree --clients zig --zig-work /private/tmp/nats-critical-faults --output-dir audit/remediation/results` instead tests a saved archive plus tracked source/test/build changes and records its patch hash. Use a separate output directory to keep the baseline intact. `--clients` may select either client independently. The 183-execution summarize.py is for the original complete paired campaign; the 90-execution patched replay uses audit/remediation/validate.py.
