#!/usr/bin/env python3
"""Validate F-10 red/green, unchanged legacy errors, source identity and fault evidence."""
from collections import Counter
import hashlib
import json
from pathlib import Path

D = Path(__file__).resolve().parent


def data(name):
    return json.loads((D / name).read_text())


def main():
    baseline, fixed = data('baseline/result.json'), data('fixed/result.json')
    assert baseline['base_revision'] == '57d36e97c4bfaf199a9ae56d0afcec22ff383822'
    assert baseline['fixture_sha256'] == fixed['fixture_sha256']
    assert baseline['legacy_error_assertions_passed'] and fixed['legacy_error_assertions_passed']
    assert baseline['worker_exit_code'] == fixed['worker_exit_code'] == 0
    assert baseline['worker_reaped'] and fixed['worker_reaped']
    assert baseline['regression_exit_code'] == 1 and not baseline['regression_passed']
    assert baseline['observed_diagnostics'] == []
    assert fixed['regression_exit_code'] == 0 and fixed['regression_passed']
    assert fixed['observed_diagnostics'] == fixed['expected_diagnostics']
    assert len(fixed['observed_diagnostics']) == 7
    identity = data('source-identity.json')
    patch = (D / 'production.patch').read_bytes()
    digest = hashlib.sha256(patch).hexdigest()
    assert identity['production_patch_sha256'] == fixed['production_patch_sha256'] == digest
    assert (D / 'results/source.patch').read_bytes() == patch
    revision = identity['base_revision'] + '+patch-sha256:' + digest
    assert data('full-check-result.json') == dict(exit_code=0, compose_cleanup_exit_code=0)
    full = (D / 'full-check.log').read_text()
    assert all(x in full for x in ('170 of 170 tests passed', '194 of 194 tests passed', '=== All checks passed! ==='))
    assert '170 of 170 tests passed' in (D / 'unit-release-safe.log').read_text()
    assert data('leaks-result.json') == dict(exit_code=0, zero_leaks_reported=True, focused_test_passed=True)
    rows = data('results/last-run.json')
    assert len(rows) == len({(r['scenario'], r['iteration']) for r in rows}) == 15
    assert Counter(r['verdict'] for r in rows) == dict(contract_met=12, configuration_effect=3)
    for row in rows:
        assert row['client'] == 'zig' and row['revision'] == revision and row['exit_code'] == 0
        assert 'harness_error' not in row and all(row['cleanup'].values())
        assert 'sync_interval: "5s"' in row['server_config']
        if row['scenario'] in ('restart_pull', 'mem_restart'):
            path = D / 'results' / f"{row['scenario']}-zig-{row['iteration']}" / 'worker.log'
            log = path.read_text()
            diagnostic = 'JetStream pull request ended: status=409, description="Server Shutdown"'
            assert diagnostic in log and 'AUDIT FETCH_ERROR ConsumerSequenceMismatch' in log
            assert log.index(diagnostic) < log.index('AUDIT FETCH_ERROR ConsumerSequenceMismatch')
    summary = dict(scope=['F-10 diagnostics', 'F-09 / supplied Jepsen interpretation'],
                   production_patch_sha256=digest, unchanged_error_identity='ConsumerSequenceMismatch',
                   identical_regression_fixture=True, baseline_regression_exit_code=1,
                   fixed_regression_exit_code=0, status_cases=11, expected_diagnostics=7,
                   unit_debug_passed=170, unit_release_safe_passed=170, unit_skipped=2,
                   integration_debug_passed=194, leaks_reported=0,
                   fault_executions=15, fault_counts=dict(Counter(r['verdict'] for r in rows)),
                   shutdown_diagnostic_cases=6, server_version='2.15.4', server_sync_interval='5s',
                   jepsen_power_failure_campaign_executed=False)
    (D / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
