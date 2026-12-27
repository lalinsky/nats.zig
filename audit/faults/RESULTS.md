# Differential fault campaign results

Pinned Zig `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7`; Rust `cb32876970b63e55710cc3871e37e48df8eb1f06`; NATS 2.15.4; Zig 0.17.1 native Debug; Rust 1.89.0 default features. Three repeats per applicable client.

**183 executions: 150 contract met, 27 contract not met, 6 expected configuration effects; zero harness errors.** Contract failures are repeated observations, not 27 independent bugs. All worker and private server processes were reaped.

| Scenario | Zig (3 repeats) | Rust (3 repeats) | Observation |
|---|---|---|---|
| fragmented | [contract_met](results/fragmented-zig-1/result.json) | [contract_met](results/fragmented-rust-1/result.json) | 20 ordered MSG/HMSG payloads; seed 163; odd frames retain header |
| empty | [contract_met](results/empty-zig-1/result.json) | [contract_met](results/empty-rust-1/result.json) | one zero-length payload |
| early_delivery | [contract_not_met](results/early_delivery-zig-1/result.json) | [contract_met](results/early_delivery-rust-1/result.json) | Zig delivers before trailer; Rust does not |
| truncated | [contract_met](results/truncated-zig-1/result.json) | [contract_met](results/truncated-rust-1/result.json) | neither delivers incomplete body |
| malformed_trailer | [contract_not_met](results/malformed_trailer-zig-1/result.json) | [contract_not_met](results/malformed_trailer-rust-1/result.json) | both deliver invalid trailer frame |
| surplus | [contract_not_met](results/surplus-zig-1/result.json) | [contract_met](results/surplus-rust-1/result.json) | Zig delivers; Rust rejects |
| tabs | [contract_not_met](results/tabs-zig-1/result.json) | [contract_not_met](results/tabs-rust-1/result.json) | both reject valid tab-delimited MSG |
| lowercase | [contract_met](results/lowercase-zig-1/result.json) | [contract_not_met](results/lowercase-rust-1/result.json) | Zig accepts; Rust rejects case-insensitive operation |
| header_length | [contract_met](results/header_length-zig-1/result.json) | [contract_met](results/header_length-rust-1/result.json) | header length exceeding total rejected |
| overflow | [contract_met](results/overflow-zig-1/result.json) | [contract_met](results/overflow-rust-1/result.json) | overflowing decimal length rejected |
| unterminated | [contract_met](results/unterminated-zig-1/result.json) | [contract_met](results/unterminated-rust-1/result.json) | 8 KiB partial control then EOF: no application delivery; no memory-cap proof |
| drain | [contract_not_met](results/drain-zig-1/result.json) | [contract_not_met](results/drain-rust-1/result.json) | both end/drop before delayed authorized delivery/PONG |
| blackhole | [contract_met](results/blackhole-zig-1/result.json) | [contract_met](results/blackhole-rust-1/result.json) | both detect no-PONG connection loss |
| backpressure | [contract_met](results/backpressure-zig-1/result.json) | [contract_met](results/backpressure-rust-1/result.json) | publisher blocked before 1,000 MiB; bounded cancellation/close, no RSS assertion |
| stalled_info | [contract_met](results/stalled_info-zig-1/result.json) | [contract_met](results/stalled_info-rust-1/result.json) | both connect calls time out |
| stalled_pong | [contract_met](results/stalled_pong-zig-1/result.json) | [contract_met](results/stalled_pong-rust-1/result.json) | both connect calls time out |
| concurrent | [contract_met](results/concurrent-zig-1/result.json) | [contract_met](results/concurrent-rust-1/result.json) | 80 verified request replies + 80 subscription create/teardown operations per worker |
| cancel | [contract_met](results/cancel-zig-1/result.json) | [contract_met](results/cancel-rust-1/result.json) | 20 interrupted requests then successful request; Zig pending map zero |
| slow | [contract_met](results/slow-zig-1/result.json) | [contract_met](results/slow-rust-1/result.json) | count cap 8: 8 received, 56 dropped; Zig one in-band loss episode |
| restart_core | [contract_met](results/restart_core-zig-1/result.json) | [contract_met](results/restart_core-rust-1/result.json) | private process restart: before/after delivery with restored subscription |
| restart_proxy | [contract_met](results/restart_proxy-zig-1/result.json) | [contract_met](results/restart_proxy-rust-1/result.json) | proxy reset: before/after delivery with restored subscription |
| restart_pull | [contract_met](results/restart_pull-zig-1/result.json) | [contract_met](results/restart_pull-rust-1/result.json) | finite fetch interrupted; explicit reissue after reconnect succeeds |
| mem_restart | [configuration_effect](results/mem_restart-zig-1/result.json) | [configuration_effect](results/mem_restart-rust-1/result.json) | consumer 404 after restart; both expose absence, no auto-recreation claimed |
| ack_control | [contract_met](results/ack_control-zig-1/result.json) | [contract_met](results/ack_control-rust-1/result.json) | ordinary ACK received: no redelivery in observation window, pending 0 |
| ack_loss | [contract_met](results/ack_loss-zig-1/result.json) | [contract_met](results/ack_loss-rust-1/result.json) | exactly one ACK dropped: sequence 1 redelivered, delivery count 2; pending 0 after retry |
| publish_ack_loss | [contract_met](results/publish_ack_loss-zig-1/result.json) | [contract_met](results/publish_ack_loss-rust-1/result.json) | exactly one puback dropped: retry ID -> sequence 1/duplicate true; stored count 1 |
| ack_confirmation_loss | unsupported (no confirmed-ACK API) | [contract_met](results/ack_confirmation_loss-rust-1/result.json) | Rust confirmation timeout despite broker pending 0; Zig unsupported |
| auth_wrong | [contract_met](results/auth_wrong-zig-1/result.json) | [contract_met](results/auth_wrong-rust-1/result.json) | wrong dummy token rejected |
| tls_valid | [contract_met](results/tls_valid-zig-1/result.json) | [contract_met](results/tls_valid-rust-1/result.json) | private CA + valid DNS name accepted |
| tls_unknown | [contract_met](results/tls_unknown-zig-1/result.json) | [contract_met](results/tls_unknown-rust-1/result.json) | untrusted issuer rejected |
| tls_mismatch | [contract_met](results/tls_mismatch-zig-1/result.json) | [contract_met](results/tls_mismatch-rust-1/result.json) | trusted chain but wrong server name rejected |

“Contract met” applies only to the fixture oracle and its bounded time window. It does not certify complete feature correctness. In particular, reconnect retry is explicit for finite pull, slow-consumer limits are matched by message count (not RSS), and drain uses a scripted delayed-delivery peer. The replay oracle validates broker sequence/storage state, not ZeBridge database effects. See README.md for fixture design and untested boundaries.

Build/fixture qualification failures in preliminary *.log files were corrected before this final run; they are not classified as client defects. The final per-case JSON and worker logs are authoritative.
