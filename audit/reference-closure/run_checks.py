#!/usr/bin/env python3
"""Run repository checks in a clean source snapshot and clean up owned Compose servers."""
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tarfile

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
WORK = Path('/private/tmp/nats-reference-fullcheck')
COMPOSE = ['docker', 'compose', '-f', 'docker-compose.test.yml', '-p', 'nats-zig-test']


def run(cmd, name, timeout=600):
    with (D / name).open('w') as log:
        proc = subprocess.Popen(cmd, cwd=WORK, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
            raise


def main():
    # Refuse to interfere with an existing user/test Compose project.
    preflight = subprocess.check_output(COMPOSE + ['ps', '--format', 'json'], cwd=ROOT, text=True)
    assert not preflight.strip() or preflight.strip() == '[]', preflight
    assert not WORK.exists(), 'Choose a fresh snapshot directory before rerunning'
    WORK.mkdir()
    archive = subprocess.check_output(['git', 'archive', 'HEAD'], cwd=ROOT)
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        tar.extractall(WORK, filter='data')
    paths = subprocess.check_output(['git', 'diff', 'HEAD', '--name-only', '--diff-filter=ACMRT', '--',
                                     'src', 'tests', 'build.zig', 'build.zig.zon'], cwd=ROOT, text=True)
    for path in paths.splitlines():
        shutil.copyfile(ROOT / path, WORK / path)
    patch = subprocess.check_output(['git', 'diff', 'HEAD', '--', 'src', 'tests', 'build.zig', 'build.zig.zon'], cwd=ROOT)
    (D / 'production.patch').write_bytes(patch)
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    (D / 'source-identity.json').write_text(json.dumps(dict(base_revision=revision,
        production_patch_sha256=hashlib.sha256(patch).hexdigest(), zig='0.17.1'), indent=2) + '\n')
    result = {}
    try:
        result['exit_code'] = run(['./check.sh', '--ci'], 'full-check.log')
    finally:
        result['compose_cleanup_exit_code'] = run(COMPOSE + ['down'], 'compose-cleanup.log', 45)
        (D / 'full-check-result.json').write_text(json.dumps(result, indent=2) + '\n')
    assert result == dict(exit_code=0, compose_cleanup_exit_code=0), result
    assert run(['zig', 'build', 'test-unit', '-Doptimize=ReleaseSafe'], 'unit-release-safe.log') == 0
    assert run(['zig', 'build', 'examples'], 'examples.log') == 0
    print(json.dumps(result))


if __name__ == '__main__':
    main()
