#!/usr/bin/env python3
"""Explicit Debug rerun, macOS leaks and pinned-compiler ThreadSanitizer capability check."""
import json
import os
from pathlib import Path
import subprocess

D = Path(__file__).resolve().parent
WORK = Path('/private/tmp/nats-final-fullcheck-v2')
CACHE = Path('/private/tmp/nats-final-debug-cache')


def run(cmd, log, cwd, env=None, timeout=300):
    with (D / log).open('w') as stream:
        result = subprocess.run(cmd, cwd=cwd, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
    return result.returncode


def main():
    assert run(['zig', 'build', 'test-unit', '-Doptimize=Debug', '--cache-dir', str(CACHE)],
               'unit-debug-rerun.log', WORK) == 0
    binary = max((CACHE / 'o').glob('*/test'), key=lambda p: p.stat().st_mtime)
    env = dict(os.environ, MallocStackLogging='1', TEST_LOG_CAPTURE='true', TEST_VERBOSE='true')
    leaks = run(['leaks', '--noContent', '--atExit', '--', str(binary)], 'leaks-unit-debug.log', WORK, env)
    log = (D / 'leaks-unit-debug.log').read_text(errors='replace')
    tsan = run(['zig', 'test', str(D / 'tsan-probe.zig'), '-fllvm', '-fsanitize-thread', '-lc',
                '-femit-bin=/private/tmp/nats-final-tsan-probe'], 'tsan-probe.log', D)
    summary = dict(debug_exit_code=0, leaks_exit_code=leaks,
                   leaks_zero_report='0 leaks for 0 total leaked bytes' in log,
                   tsan_probe_exit_code=tsan)
    (D / 'instrumentation-summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
