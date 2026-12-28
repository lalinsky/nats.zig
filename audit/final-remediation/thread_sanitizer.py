#!/usr/bin/env python3
"""Instrument a disposable client build, then run units and selected concurrency faults."""
import argparse
import difflib
import hashlib
import json
import os
from pathlib import Path
import subprocess
import targeted as t

D = Path(__file__).resolve().parent
c = t.c


def instrument(work):
    path = work / 'build.zig'
    original = path.read_text()
    text = original.replace('    const options_mod = options.createModule();',
        '    lib_mod.sanitize_thread = true;\n    lib_mod.link_libc = true;\n'
        '    xsync.module("xsync").sanitize_thread = true;\n'
        '    const options_mod = options.createModule();')
    text = text.replace('const lib_unit_tests = b.addTest(.{',
                        'const lib_unit_tests = b.addTest(.{\n        .use_llvm = true,')
    assert text != original
    path.write_text(text)
    (D / 'tsan-build.patch').write_text(''.join(difflib.unified_diff(
        original.splitlines(True), text.splitlines(True), fromfile='build.zig', tofile='build.zig')))


def main():
    assert 'WARNING: ThreadSanitizer: data race' in (D / 'tsan-race-control.log').read_text()
    os.environ['TSAN_OPTIONS'] = 'halt_on_error=1:abort_on_error=0:exitcode=66'
    output = D / 'tsan-results'
    output.mkdir(exist_ok=True)
    args = argparse.Namespace(zig_work=Path('/private/tmp/nats-final-tsan'), zig_worktree=True,
                              clients=['zig'])
    c.OUT = output
    patch = subprocess.check_output(['git', 'diff', 'HEAD', '--', 'src', 'tests', 'build.zig', 'build.zig.zon'], cwd=c.ROOT)
    base = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=c.ROOT, text=True).strip()
    c.ZREV = base + '+patch-sha256:' + hashlib.sha256(patch).hexdigest()
    (output / 'source.patch').write_bytes(patch)
    c.build(args, instrument)
    peer = c.Fake('stalled_info')
    try:
        (args.zig_work / 'audit-runtime.json').write_text(json.dumps(dict(
            url=f'nats://127.0.0.1:{peer.port}', scenario='stalled_info')))
        env = dict(os.environ, TEST_FILTER='', TEST_VERBOSE='true', TEST_LOG_CAPTURE='true')
        with (D / 'tsan-unit-debug.log').open('w') as stream:
            unit = subprocess.run([str(args.zig_binary)], cwd=args.zig_work, env=env,
                                  stdout=stream, stderr=subprocess.STDOUT, timeout=120)
    finally:
        peer.close()
    rows = []
    for scenario in ('concurrent', 'cancel', 'drain', 'backpressure', 'restart_core', 'restart_proxy', 'slow'):
        row = c.run_one(args, 'zig', scenario, 1)
        row['verdict'] = c.verdict(row)
        (output / f'{scenario}-zig-1/result.json').write_text(json.dumps(row, indent=2) + '\n')
        rows.append(row)
    summary = dict(unit_exit_code=unit.returncode, faults=rows,
                   revision=c.ZREV,
                   scope='Debug LLVM ThreadSanitizer on the client root module and xsync; TLS dependency not explicitly instrumented')
    (D / 'tsan-summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(dict(unit_exit_code=unit.returncode,
                         faults=[dict(scenario=r['scenario'], verdict=r['verdict'], exit_code=r.get('exit_code')) for r in rows]), indent=2))


if __name__ == '__main__':
    main()
