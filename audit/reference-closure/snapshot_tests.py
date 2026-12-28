#!/usr/bin/env python3
"""Check pre-existing ACK semantics, useful negative controls and Debug leaks in isolated copies."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
spec = importlib.util.spec_from_file_location('campaign', ROOT / 'audit/faults/campaign.py')
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)


def main():
    base = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    original = subprocess.check_output(['git', 'show', base + ':src/jetstream_message.zig'], cwd=ROOT)
    current = (ROOT / 'src/jetstream_message.zig').read_bytes()
    marker = b'test "F09 final ACK state is local and duplicate admission is rejected"'
    prefix, fixture = current.split(marker, 1)
    fixture = marker + fixture
    normalize = lambda data: b'\n'.join(line for line in data.splitlines() if not line.lstrip().startswith(b'///')).strip()
    assert normalize(prefix) == normalize(original), 'ACK runtime code changed'
    c.ZREV = base
    records = []
    for mode in ('baseline', 'fixed', 'rollback-disabled', 'duplicate-guard-disabled', 'progress-made-final'):
        out = D / 'ack-contracts' / mode
        out.mkdir(exist_ok=True, parents=True)
        c.OUT = out
        args = argparse.Namespace(zig_work=Path('/private/tmp/nats-ack-contract-' + mode),
                                  zig_worktree=mode != 'baseline', clients=['zig'])
        def transform(work):
            path = work / 'src/jetstream_message.zig'
            text = path.read_text()
            if mode == 'baseline':
                path.write_bytes(path.read_bytes() + b'\n' + fixture)
                return
            replacements = {
                'rollback-disabled': ('errdefer if (ack_type.isFinal()) self.acked.store(false, .release);',
                                      '// Negative control: disable immediate-failure rollback.'),
                'duplicate-guard-disabled': ('if (was_acked != null) {', 'if (was_acked != null and false) {'),
                'progress-made-final': ('return self != .progress;', 'return self != .progress or self == .progress;'),
            }
            if mode in replacements:
                old, new = replacements[mode]
                assert text.count(old) == 1
                path.write_text(text.replace(old, new))
                (out / 'disabled-contract.json').write_text(json.dumps(dict(old=old, replacement=new), indent=2) + '\n')
        c.build(args, transform)
        env = dict(os.environ, TEST_FILTER='F09', TEST_VERBOSE='true', TEST_LOG_CAPTURE='true')
        with (out / 'worker.log').open('w') as stream:
            proc = subprocess.run([str(args.zig_binary)], cwd=args.zig_work, env=env,
                                  stdout=stream, stderr=subprocess.STDOUT, timeout=15)
        log = (out / 'worker.log').read_text()
        negative = mode not in ('baseline', 'fixed')
        assert proc.returncode == (1 if negative else 0), log
        if negative:
            expected = {'rollback-disabled': 'failed final ACK admission restores retry eligibility',
                        'duplicate-guard-disabled': 'final ACK state is local and duplicate admission is rejected',
                        'progress-made-final': 'progress remains repeatable without reserving the final ACK'}[mode]
            assert expected in log.split('Failed tests:', 1)[1], log
        else:
            assert '4 of 4 tests passed' in log, log
        record = dict(mode=mode, exit_code=proc.returncode, expected_failure=negative, worker_reaped=True)
        if mode == 'fixed':
            env['MallocStackLogging'] = '1'
            with (D / 'leaks-focused.log').open('w') as stream:
                leak = subprocess.run(['leaks', '--noContent', '--atExit', '--', str(args.zig_binary)],
                                      cwd=args.zig_work, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=45)
            content = (D / 'leaks-focused.log').read_text()
            assert leak.returncode == 0 and '0 leaks for 0 total leaked bytes' in content
            assert '4 of 4 tests passed' in content
            record.update(leaks_exit_code=0, leaks_reported=0)
        records.append(record)
    summary = dict(base_revision=base, ack_runtime_unchanged=True, baseline_contracts_passed=4,
                   fixed_contracts_passed=4, fixture_sha256=hashlib.sha256(fixture).hexdigest(),
                   runtime_prefix_sha256=hashlib.sha256(normalize(original)).hexdigest(), records=records)
    (D / 'ack-contracts/result.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
