# F-10: preserve shutdown diagnostics without changing error identity

Implemented on `codex/nats-differential-audit`, after `57d36e97c4bfaf199a9ae56d0afcec22ff383822`. The deployment baseline remains 163f8ab. Zig 0.17.1, dependencies, public method signatures and ZeBridge's submodule pointer remain unchanged.

## Correction

The non-routine/exhausted 409 path in `PullSubscription.fetch` still returns `error.ConsumerSequenceMismatch`. It now emits a warning containing the actual numeric status and Description before releasing the message. `Server Shutdown` can therefore be distinguished operationally from sequence mismatch without changing existing catch/recovery code.

Description borrows the message arena; a scoped defer keeps it alive until logging and releases it on break, retry or error. Diagnostics escape control/invalid bytes, limit input to 256 bytes and mark truncation. Missing Description is explicit. No body, credential options or new public error type are logged/added. Description is intentionally peer-provided diagnostic metadata, not a field guaranteed to contain no sensitive text.

Consumer-deleted/503 still map to NoResponders, 404/408 to Timeout. Normal max-bytes completion/retry behavior remains; only its already-existing retry-exhaustion error receives a warning. A partial batch's existing return behavior is unchanged. This corrects observability, not the coarse legacy error name itself.

## Regression and executed validation

The colocated `F10 pull terminal statuses preserve legacy results` fixture injects statuses through a real Connection subscription queue into `fetch`, without a network timing dependency. Eleven cases cover shutdown, MaxWaiting, sequence mismatch, missing Description, consumer deletion, routine max-bytes retry exhaustion, 503/408/404, control-character escaping and truncation. Seven terminal fallback warnings are expected; other status mappings remain as before.

`regression.py --mode baseline` archives exact pre-fix 57d36e9 and appends only the identical new test. Its error-identity assertions pass, but its captured-log regression exits **1** because the diagnostics are absent. `--mode fixed` runs the same test and log assertions with the patch and exits **0**. Fixture hashes match; neither result is a compile failure. See baseline/result.json and fixed/result.json.

| Check | Result | Evidence |
|---|---|---|
| Focused Debug fixture + captured logs | Pass; eleven status cases / seven expected warnings | fixed/worker.log, unit-focused.log |
| Exact pre-fix captured-log regression | Expected failure, exit 1; old error identities still pass | baseline/result.json |
| Clean full Debug check | 170 unit passed, 2 skipped; all 194 integration passed | full-check.log, full-check-result.json |
| ReleaseSafe units / examples | 170 unit passed, 2 skipped; examples build | unit-release-safe.log, examples.log |
| Debug fixture under macOS leaks / MallocStackLogging | Pass; zero reported leaks | leaks-result.json, leaks-focused.log |
| Selected faults, sync interval 5s, three repeats | 15 complete: 12 contract met, 3 expected mem_storage effects; no harness errors | results/last-run.json |
| Real shutdown diagnostics | All six restart cases log 409 / Server Shutdown before the unchanged ConsumerSequenceMismatch | restart_pull and mem_restart worker logs |

This patch introduces no threading/synchronization change; ThreadSanitizer was not rerun for it. The prior stage's sanitizer evidence remains tied to its own saved source. Debug allocator checks and focused leaks cover the changed message lifetime. None of these tests establishes all schedules/platforms or power-loss durability.

## Replay and provenance

```sh
# Expected diagnostic regression failure:
python3 audit/shutdown-remediation/regression.py --mode baseline
# Expected success:
python3 audit/shutdown-remediation/regression.py --mode fixed
python3 audit/shutdown-remediation/replay.py --clients zig --zig-worktree \
  --zig-work /private/tmp/nats-shutdown-faults \
  --output-dir audit/shutdown-remediation/results \
  --scenarios restart_pull mem_restart ack_control ack_loss publish_ack_loss --repeat 3
python3 audit/shutdown-remediation/validate.py
```

`run_checks.py` runs the repository check in a fresh `/private/tmp/nats-shutdown-fullcheck` snapshot, then ReleaseSafe units/examples, and cleans up its owned Compose test project. It refuses to overwrite an existing snapshot or use an active Compose project. Source identity/patch and per-case configurations are saved separately from all previous stages; private workers/servers are reaped. These are single-broker Zig replays; the unchanged Rust reference was not rerun. Prior-stage manifests apply to their recorded commit, not later revisions of the root reports. SHA256SUMS covers this stage's source and evidence.

For the attached report and your NATS 2.15.4 / five-second sync setting, see [JEPSEN_CONTEXT.md](JEPSEN_CONTEXT.md). F-09 is ordinary consumer-ACK uncertainty, whereas the report's acknowledged writes are publish-acknowledged inputs. Confirmed consumer ACKs are not a fix for unsynced publication loss. No ACK API, deployment or server sync setting was changed.
