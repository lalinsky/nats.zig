#!/usr/bin/env python3
"""Run assertion-based parser contracts in the pinned disposable reference; always restore it."""
import hashlib
import json
import os
from pathlib import Path
import subprocess

D = Path(__file__).resolve().parent
R = Path('/private/tmp/nats-rs-audit')
REV = 'cb32876970b63e55710cc3871e37e48df8eb1f06'


def main():
    assert subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=R, text=True).strip() == REV
    assert subprocess.run(['git', 'diff', '--quiet'], cwd=R).returncode == 0
    assert (R / 'Cargo.lock').read_bytes() == (D.parent / 'rust-Cargo.lock').read_bytes()
    path = R / 'async-nats/src/connection.rs'
    original = path.read_bytes()
    fixture = (D / 'rust_parser_contracts.rs.inc').read_bytes()
    try:
        path.write_bytes(original + b'\n' + fixture)
        env = dict(os.environ, RUSTUP_HOME='/private/tmp/nats-audit-rustup')
        with (D / 'rust-parser-contracts.log').open('w') as stream:
            proc = subprocess.run(['cargo', '+1.89.0', 'test', '-p', 'async-nats', '--locked', '--lib',
                                   '--no-default-features', '--features', 'ring', 'audit_reference_contracts',
                                   '--', '--nocapture'], cwd=R, env=env, stdout=stream, stderr=subprocess.STDOUT,
                                  timeout=180)
    finally:
        path.write_bytes(original)
    log = (D / 'rust-parser-contracts.log').read_text()
    assert proc.returncode == 101 and '2 passed; 3 failed;' in log, log
    assert 'could not compile' not in log and 'error[E' not in log, log
    assert subprocess.run(['git', 'diff', '--quiet'], cwd=R).returncode == 0
    summary = dict(revision=REV, rust='1.89.0', expected_contract_exit_code=101,
                   actual_contract_exit_code=proc.returncode, passing_controls=2, failing_contracts=3,
                   fixture_sha256=hashlib.sha256(fixture).hexdigest(),
                   reference_source_sha256=hashlib.sha256(original).hexdigest(), source_restored=True,
                   scope='pinned reference only; not a claim about latest upstream')
    (D / 'rust-parser-result.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
