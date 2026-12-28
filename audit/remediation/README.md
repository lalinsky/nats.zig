# Critical remediation: F-01 and F-02

Approved by the user's instruction “Proceed with the critical findings”, on branch `codex/nats-differential-audit`, based on deployed `163f8ab`. The pre-remediation audit commit is `170ac12`. This change fixes the two highest-priority **confirmed** defects; it does not mark the remaining parser, allocation-budget, timeout or credential-logging findings resolved. The ZeBridge submodule pointer and its production checkout were not changed.

## Changes

- **F-01:** `Connection.publishMsgInternal` validates the effective stored/override reply before encoding headers or waiting for buffer space. Invalid empty/space/tab/CR/LF replies return existing InvalidSubject and append zero bytes. PUB/HPUB and explicit overrides use the same boundary. A valid override still takes precedence over an unused invalid stored reply.
- **F-02:** Subscription drain queues UNSUB and PING together under the connection mutex, stores that PING's counter, and keeps accepting in-flight deliveries until its corresponding PONG. A separate barrier flag avoids consuming pending-message capacity. Completion requires both that barrier and zero queued/in-handler messages; either may finish first.
- PONG processing retains a bounded batch of subscriptions under the established connection-then-subscription lock order, then finishes barriers outside those locks. Completing a subscription can start publication drain, so doing so inside the connection lock would deadlock.
- Connection drain rejects new subscriptions, still allows finishing callbacks to publish replies during subscription drain, and rejects publications during/after the final publication barrier. Already-completed standalone subscription drains are counted once. Explicit teardown of an enrolled subscription reports drain failure rather than hanging or claiming success.
- Socket loss invalidates pending subscription drains before PING counters can reset. Drained subscriptions are not replayed on reconnect. An interrupted connection drain fails terminally instead of replaying an old confirmation on a new socket. A failed final PING append wakes waiters with failure and cannot set drain_complete.

Public method signatures, Zig 0.17.1, dependency pins, ConsumerConfig.mem_storage and fetch defaults are preserved. Observable corrections: an empty subscription drain is asynchronous until PONG; a successfully drained message queue ends with ConnectionClosed; explicit subscription teardown during connection drain can report ConnectionClosed. Existing integration tests now assert those semantics instead of immediate success or a receive timeout after completion.

## Verification

| Check | Result | Evidence |
|---|---|---|
| New focused regressions | 7 passed | unit-focused.log; colocated `critical ...` tests in src/connection.zig |
| Full clean `./check.sh --ci` | 152 unit passed, 2 skipped; 194 integration passed | full-check-clean.log, full-check-clean-result.json |
| ReleaseSafe unit suite | 152 passed, 2 skipped | unit-release-safe.log |
| Existing examples | Build succeeded | examples.log |
| Patched Zig fault campaign | 90 completed; 75 contract met, 12 unchanged parser failures, 3 expected mem_storage effects | results/last-run.json, summary.json, per-case worker/result logs |
| Delayed-drain TCP oracle | 3/3 now deliver the deferred message before queue completion; previously 0/3 | results/drain-zig-{1,2,3}/result.json; baseline ../faults/results/drain-zig-{1,2,3}/result.json |
| Harness/process cleanup | No final harness errors; all owned workers/servers reaped; Compose project removed | result cleanup fields and compose-cleanup.log |

The 12 remaining contract failures are three repeats each of early payload delivery, malformed payload trailer acceptance, surplus argument acceptance and tab-delimited MSG rejection. They are baseline parser findings F-03/F-04/F-05, not hidden passes or newly introduced failures. The Rust reference did not change and was not rerun in this patch validation.

The first in-place check stopped because `zig fmt --check .` scanned ignored dependency copies in zig-pkg. The successful full check ran from a fresh archive with the saved patch overlaid; formatting ran before dependencies materialized. No dependency source or compiler pin was changed to obtain a pass.

## Reproduction and evidence identity

```sh
python3 audit/faults/campaign.py --clients zig --zig-worktree \
  --zig-work /private/tmp/nats-critical-faults \
  --output-dir audit/remediation/results --repeat 3
python3 audit/remediation/validate.py
```

The default campaign still archives unpatched 163f8ab and preserves its original semantics. The optional worktree mode archives the current commit plus tracked source/test/build changes, recording the parent commit and SHA-256 of that exact patch as each execution's revision. `production.patch` records the snapshot actually tested, so validation remains attributable even after the fixes are committed. `validate.py` verifies all 90 executions, expected outstanding parser failures, corrected drain outcomes, full-check counts and patch identity.

`sha256.json` identifies this post-remediation snapshot. The older `audit/evidence-sha256.json` and `audit/faults/sha256.json` identify the historical `170ac12` audit snapshot, whose report/runner files have since been updated; validate those against that commit, not the current worktree.

The evidence does not establish all allocation failures, all callback/cancellation interleavings, OOM resilience, performance with very large subscription tables, mobile/32-bit behavior or ZeBridge database exactly-once effects. Root findings retain those limits.
