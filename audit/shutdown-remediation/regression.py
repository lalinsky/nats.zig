#!/usr/bin/env python3
"""Run the same F-10 error-identity/log regression against pre-fix and fixed source."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
BASE = '57d36e97c4bfaf199a9ae56d0afcec22ff383822'
spec = importlib.util.spec_from_file_location('campaign', ROOT / 'audit/faults/campaign.py')
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)
PREFIX = '(nats/warn): JetStream pull request ended: status=409, description='
EXPECTED = [PREFIX + '"' + reason + '"' for reason in (
    'Server Shutdown', 'Exceeded MaxWaiting', 'Consumer Sequence Mismatch', '<missing>',
    'Message Size Exceeds MaxBytes', r'Server Shutdown\nFORGED\x1b[31m')]
EXPECTED.append(PREFIX + '"' + 'A' * 256 + '" (truncated)')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['baseline', 'fixed'], required=True)
    args = parser.parse_args()
    baseline = args.mode == 'baseline'
    output = D / args.mode
    output.mkdir(exist_ok=True)
    c.OUT = output
    c.ZREV = subprocess.check_output(['git', 'rev-parse', BASE], cwd=ROOT, text=True).strip()
    args.clients = ['zig']
    args.zig_work = Path('/private/tmp/nats-f10-regression-' + args.mode)
    args.zig_worktree = not baseline
    source = (ROOT / 'src/jetstream.zig').read_bytes()
    marker = b'test "F10 pull terminal statuses preserve legacy results"'
    assert source.count(marker) == 1
    fixture = marker + source.split(marker, 1)[1]
    def append_fixture(work):
        path = work / 'src/jetstream.zig'
        original = path.read_bytes()
        assert marker not in original
        path.write_bytes(original + b'\n' + fixture)
    c.build(args, append_fixture if baseline else None)
    env = dict(os.environ, TEST_FILTER='F10', TEST_VERBOSE='true', TEST_LOG_CAPTURE='false')
    with (output / 'worker.log').open('w') as stream:
        proc = subprocess.run([str(args.zig_binary)], cwd=args.zig_work, env=env,
                              stdout=stream, stderr=subprocess.STDOUT, timeout=15)
    log = (output / 'worker.log').read_text(errors='replace')
    assert proc.returncode == 0 and '1 of 1 test passed' in log, log
    actual = [line for line in log.splitlines() if line.startswith(PREFIX)]
    passed = actual == EXPECTED
    patch = subprocess.check_output(['git', 'diff', 'HEAD', '--', 'src', 'tests', 'build.zig', 'build.zig.zon'], cwd=ROOT)
    source_base = c.ZREV if baseline else subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    result = dict(mode=args.mode, base_revision=source_base, legacy_error_assertions_passed=True,
                  fixture_sha256=hashlib.sha256(fixture).hexdigest(),
                  production_patch_sha256=None if baseline else hashlib.sha256(patch).hexdigest(),
                  expected_diagnostics=EXPECTED, observed_diagnostics=actual,
                  regression_passed=passed, regression_exit_code=0 if passed else 1,
                  worker_exit_code=proc.returncode, worker_reaped=True)
    (output / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
