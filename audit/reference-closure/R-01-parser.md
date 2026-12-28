# R-01: pinned async-nats parser contract discrepancies

Status: reference reproduction/triage complete; **external findings remain reproducible at the pinned revision**. No issue was filed and no Rust implementation fix is claimed. Latest upstream was not retested; recheck it and existing reports before any public submission.

Target: `nats-io/nats.rs` `cb32876970b63e55710cc3871e37e48df8eb1f06`, async-nats 0.53.0, Rust 1.89.0, preserved Cargo.lock. Direct parser contracts use the ring configuration; paired native workers use the reference's default features.

| Input | Expected contract | Pinned Rust | Patched Zig |
|---|---|---|---|
| `ping\r\n` | Recognize case-insensitive PING | Invalid server operation | Accepted |
| `MSG foo\t1\t1\r\nx\r\n` | Deliver payload x with tab field separators | Invalid MSG arity | Delivered |
| `MSG foo 1 1\r\nxZZ\r\n` | Reject invalid payload terminator before delivery | Delivered | Rejected |
| `MSG foo 1 1\r\nx` | Wait for complete trailer | Waits, positive control | No delivery |
| `MSG foo 1 reply 1 surplus\r\nx\r\n` | Reject surplus fields | Rejected, positive control | Rejected |

The official [client protocol](https://docs.nats.io/reference/protocols/client) defines operation case/framing. The official archived [protocol source](https://github.com/nats-io/nats.docs/blob/master/reference/nats-protocol/nats-protocol/README.md) defines space/tab field separation. Its exact blob and SHA-256 are verified in protocol-source.json; they match the earlier audit's protocol-source.sha256. Subject names themselves remain case-sensitive.

## Reproduce

`rust_parser_contracts.rs.inc` is a five-test module using only an in-memory Tokio duplex stream and Connection.try_read_op. Append it to async-nats/src/connection.rs in a disposable checkout of the exact target. Run:

```sh
cargo +1.89.0 test -p async-nats --locked --lib \
  --no-default-features --features ring audit_reference_contracts -- --nocapture
```

The observed result is **2 passing controls / 3 failed assertions**, exit 101, not a compilation failure. `reference_tests.py` performs this in the existing isolated checkout and restores the original file in finally; rust-parser-result.json records its hash. To replay in this audit environment: `python3 audit/reference-closure/reference_tests.py`.

The paired TCP cases `lowercase`, `tabs` and `malformed_trailer` repeat the three discrepancies three times each. Zig meets all three oracles; Rust does not. `early_delivery` and `surplus` pass in both as controls. See results/last-run.json and per-case worker logs.

## Source and proposed reference scope

[connection.rs](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/connection.rs): opcode dispatch from line 147; MSG argument splitting at 185; unchecked trailer advance at 239. HMSG also needs its own trailer review rather than assuming a MSG-only repair is sufficient.

Potential fixes are case-insensitive opcode comparison, space/tab argument tokenization with precise arity, and CRLF validation before advancing/transferring the payload. Apply the same framing principle to HMSG and preserve incomplete-frame buffering/size-overflow checks. These are proposals for maintainers, not code transplanted into Zig.

The fixture uses scripted malformed traffic; no assertion is made that an ordinary 2.15.4 NATS server emits these frames. The finding establishes parser compatibility/validation behavior, not a demonstrated production exploit. Zig's corresponding corrections F-03/F-04/F-05 are already implemented and retained.
