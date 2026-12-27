# Parser remediation: F-03, F-04 and F-05

Continued under the user's “ok. Let's continue” instruction, on `codex/nats-differential-audit`, after critical fixes commit `693f9dd`. The deployed baseline remains 163f8ab, and ZeBridge's submodule pointer was not moved.

## Corrected behavior

- **F-03:** MSG/HMSG control lines and payload trailers require their exact CRLF. Separate states handle the header's LF and payload CR/LF across arbitrary read boundaries, including empty payloads and header-only HMSG. No message is dispatched or its headers decoded until the complete payload terminator is validated.
- The parser owns a pending message until it transfers it to processMsg. A parse/header-allocation error resets and releases that pending frame. Before callback transfer, parser state/ownership is cleared, so a callback that consumes the message and returns an error cannot cause a second release.
- **F-04:** The argument tokenizer must be exhausted after the required fields and optional reply. Unambiguously surplus fields are rejected before message allocation/delivery.
- **F-05:** Arguments accept both space and tab separators, including mixed/repeated separators. Case-insensitive operations and existing payload bytes are preserved.

No existing public method signature, compiler/dependency pin, fetch policy or ConsumerConfig.mem_storage changed. Malformed message framing previously accepted by this implementation now fails. The former multiline unit fixture used bare LF; it now contains protocol-compliant CRLF. This patch does not comprehensively tighten every non-message control operation or impose new parser memory budgets.

## Validation

| Check | Result | Evidence |
|---|---|---|
| New parser regressions | 5 passed | unit-focused.log, tests colocated in src/parser.zig |
| Fragmentation | Every pair of split points for MSG/HMSG, empty and header-only payloads, optional replies, tabs and lowercase operation variants | `parser regression valid MSG and HMSG ...` |
| Malformed frames | Bad header/payload delimiters and extra fields rejected with zero deliveries across each split; parser reusable afterward | malformed-delimiter regression |
| Ownership | Reset before payload/trailer completion; callback consumes then fails; allocation failure/recovery across normal header-decode allocation indices | reset, callback and allocation regressions |
| Full clean `./check.sh --ci` | 157 unit passed, 2 skipped; all 194 integration passed | full-check.log, full-check-result.json |
| ReleaseSafe unit suite | 157 passed, 2 skipped | unit-release-safe.log |
| Existing examples | Build succeeded | examples.log |
| Three-repeat Zig campaign | 90 completed: 87 contract met, 3 expected memory-consumer effects, **zero contract or harness failures** | summary.json, results/last-run.json |
| Cleanup | All owned workers and private servers reaped; Compose test project removed | per-case cleanup fields, compose-cleanup.log |

Allocation injection accepts either a correct successful recovery or propagated OutOfMemory, and requires every allocated byte to be freed in both cases. Generic checkAllAllocationFailures initially flagged a recovered arena/cache allocation as swallowed OOM; the final test checks correctness and byte cleanup directly rather than forbidding valid recovery. This is not a proof of bounded parser memory under hostile length declarations or every possible allocation/cancellation schedule.

The Rust reference remains unchanged. Its recorded tab/trailer/lowercase/drain shortcomings are not copied into Zig. Original 163f8ab results and the intermediate F-01/F-02 campaign remain preserved in their original directories.

## Replay and source identity

```sh
python3 audit/faults/campaign.py --clients zig --zig-worktree \
  --zig-work /private/tmp/nats-parser-faults \
  --output-dir audit/parser-remediation/results --repeat 3
python3 audit/parser-remediation/validate.py
```

The recorded campaign ran on `693f9dd` plus `production.patch`; every result includes that patch's SHA-256 in its revision identity. The saved source also matches the successful clean-check snapshot. Worktree-mode reruns now automatically write results/source.patch, so committed and uncommitted reruns can preserve their own exact identity. The validator uses that file when present and falls back to the original production.patch for this recorded run. A separate single fragmentation control verified the metadata addition; it is not included in the 90-case total. If changing production code further, rerun checks and refresh validation evidence rather than reusing old pass claims.

Remaining work: explicit control/payload allocation budgets (F-06), global DNS/TCP/write-admission timeout scopes (F-07), credential-bearing URL logging (F-08), and the broader platform/soak/business-effects gaps in the root reports. No assertion of complete production correctness is made.
