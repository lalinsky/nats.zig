#!/usr/bin/env python3
"""Validate this stage's source identities, behavioral oracles and instrumentation logs."""
from collections import Counter
import hashlib
import json
from pathlib import Path

D = Path(__file__).resolve().parent


def read(name):
    return (D / name).read_text(errors='replace')


def data(name):
    return json.loads(read(name))


def main():
    identity = data('source-identity.json')
    patch = (D / 'production.patch').read_bytes()
    digest = hashlib.sha256(patch).hexdigest()
    assert digest == identity['production_patch_sha256']
    revision = identity['base_revision'] + '+patch-sha256:' + digest
    for path in ('results/source.patch', 'targeted-results/source.patch',
                 'leaks-targeted-results/source.patch', 'tsan-results/source.patch'):
        assert (D / path).read_bytes() == patch, path
    assert data('full-check-result.json') == dict(exit_code=0, compose_cleanup_exit_code=0)
    assert '=== All checks passed! ===' in read('full-check.log')
    assert '169 of 169 tests passed' in read('full-check.log')
    assert '194 of 194 tests passed' in read('full-check.log')
    for path in ('unit-debug-rerun.log', 'unit-release-safe.log', 'leaks-unit-debug.log'):
        assert '169 of 169 tests passed' in read(path), path
    assert '5 of 5 tests passed' in read('unit-budgets.log')
    assert '7 of 7 tests passed' in read('unit-deadlines.log')
    rows = data('results/last-run.json')
    assert len(rows) == len({(r['scenario'], r['iteration']) for r in rows}) == 90
    assert Counter(r['verdict'] for r in rows) == dict(contract_met=87, configuration_effect=3)
    assert all(r['revision'] == revision and r['exit_code'] == 0 and 'harness_error' not in r
               and all(r['cleanup'].values()) for r in rows)
    for directory in ('targeted-results', 'leaks-targeted-results'):
        cases = data(directory + '/summary.json')
        assert len(cases) == 7 and all(r['passed'] and r['worker_reaped'] for r in cases)
        for case in cases:
            log = read(directory + '/' + case['case'] + '/worker.log')
            if directory == 'leaks-targeted-results':
                assert '0 leaks for 0 total leaked bytes' in log
            if case['case'].startswith('logging-'):
                for secret in ('AUDIT_USER', 'AUDIT_PASSWORD', 'AUDIT_TOKEN', 'AUDIT_PATH_SECRET',
                               'AUDIT_DISC_USER', 'AUDIT_DISC_PASSWORD', 'AUDIT_DISC_PATH',
                               'AUDIT_INVALID_SECRET', 'AUDIT_NONCE_SECRET', 'AUDIT_ECHO_SECRET'):
                    assert secret not in log
    negative = data('negative-controls/summary.json')
    assert negative['production_patch_sha256'] == digest
    assert {r['control'] for r in negative['results']} == {
        'payload-budget', 'header-budget', 'control-budget', 'deadlines', 'deadlines-dns-many',
        'logging-success-password', 'logging-success-token', 'logging-auth-password', 'logging-auth-token'}
    assert all(r['expected_failure'] and r['worker_reaped'] for r in negative['results'])
    instrument = data('instrumentation-summary.json')
    assert instrument == dict(debug_exit_code=0, leaks_exit_code=0, leaks_zero_report=True,
                              tsan_probe_exit_code=0)
    assert '0 leaks for 0 total leaked bytes' in read('leaks-unit-debug.log')
    assert 'WARNING: ThreadSanitizer: data race' in read('tsan-race-control.log')
    tsan = data('tsan-summary.json')
    assert tsan['unit_exit_code'] == 0 and tsan['revision'] == revision
    assert '170 of 170 tests passed' in read('tsan-unit-debug.log')
    assert 'WARNING: ThreadSanitizer' not in read('tsan-unit-debug.log')
    assert len(tsan['faults']) == 7
    for row in tsan['faults']:
        assert row['revision'] == revision and row['exit_code'] == 0 and row['verdict'] == 'contract_met'
        assert 'harness_error' not in row and all(row['cleanup'].values())
        assert 'WARNING: ThreadSanitizer' not in read('tsan-results/' + row['scenario'] + '-zig-1/worker.log')
    baseline = data('baseline-compat/last-run.json')
    assert len(baseline) == 1 and baseline[0]['revision'] == '163f8ab28d63da9767444f39f3b7cdcd98d4a2a7'
    assert baseline[0]['verdict'] == 'contract_met' and all(baseline[0]['cleanup'].values())
    summary = dict(scope=['F-06', 'F-07', 'F-08'], production_patch_sha256=digest,
                   unit_debug_passed=169, unit_release_safe_passed=169, unit_skipped=2,
                   integration_debug_passed=194, fault_executions=90,
                   fault_counts=dict(Counter(r['verdict'] for r in rows)), targeted_passed=7,
                   independent_negative_controls=len(negative['results']), leaks_reported=0,
                   tsan_unit_passed=170, tsan_unit_skipped=2, tsan_faults_passed=7,
                   tsan_client_races_reported=0, deliberate_race_control_detected=True,
                   baseline_worker_compatibility_passed=True)
    (D / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
