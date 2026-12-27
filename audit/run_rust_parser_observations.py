#!/usr/bin/env python3
"""Instrument only the disposable reference checkout, restoring its file afterward."""
import argparse
import os
from pathlib import Path
import subprocess
p = argparse.ArgumentParser()
p.add_argument('--rust-repo', type=Path, required=True)
p.add_argument('--rustup-home', type=Path)
p.add_argument('--rust-toolchain', default='1.89.0')
a = p.parse_args()
root = Path(__file__).resolve().parents[1]
assert subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=a.rust_repo, text=True).strip() == 'cb32876970b63e55710cc3871e37e48df8eb1f06'
f = a.rust_repo / 'async-nats/src/connection.rs'
original = f.read_bytes()
assert subprocess.run(['git', 'diff', '--quiet', '--', 'async-nats/src/connection.rs'], cwd=a.rust_repo).returncode == 0
try:
    f.write_bytes(original + b'\n' + (root / 'audit/rust_parser_observations.rs.inc').read_bytes())
    env = os.environ.copy()
    if a.rustup_home: env['RUSTUP_HOME'] = str(a.rustup_home)
    with (root / 'audit/rust-parser-observations.log').open('w') as log:
        result = subprocess.run(['cargo', f'+{a.rust_toolchain}', 'test', '-p', 'async-nats', '--locked', '--lib', '--no-default-features', '--features', 'ring', 'audit_parser_observations', '--', '--nocapture'], cwd=a.rust_repo, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=180)
finally:
    f.write_bytes(original)
raise SystemExit(result.returncode)
