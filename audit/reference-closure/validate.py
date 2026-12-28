#!/usr/bin/env python3
"""Validate ACK-contract completion and retained external-reference findings."""
from collections import Counter
import hashlib
import json
from pathlib import Path

D = Path(__file__).resolve().parent


def data(name):
    return json.loads((D / name).read_text())


def main():
    identity = data('source-identity.json')
    patch = (D / 'production.patch').read_bytes()
    digest = hashlib.sha256(patch).hexdigest()
    assert digest == identity['production_patch_sha256']
    assert (D / 'results/source.patch').read_bytes() == patch
    revision = identity['base_revision'] + '+patch-sha256:' + digest
    assert data('full-check-result.json') == dict(exit_code=0, compose_cleanup_exit_code=0)
    full = (D / 'full-check.log').read_text()
    assert all(x in full for x in ('174 of 174 tests passed', '194 of 194 tests passed', '=== All checks passed! ==='))
    assert '174 of 174 tests passed' in (D / 'unit-release-safe.log').read_text()
    ack = data('ack-contracts/result.json')
    assert ack['ack_runtime_unchanged'] and ack['baseline_contracts_passed'] == ack['fixed_contracts_passed'] == 4
    assert len(ack['records']) == 5
    assert all(r['worker_reaped'] and r['exit_code'] == (1 if r['expected_failure'] else 0) for r in ack['records'])
    assert '4 of 4 tests passed' in (D / 'leaks-focused.log').read_text()
    assert '0 leaks for 0 total leaked bytes' in (D / 'leaks-focused.log').read_text()
    ref = data('rust-parser-result.json')
    assert ref['actual_contract_exit_code'] == 101 and ref['passing_controls'] == 2 and ref['failing_contracts'] == 3
    assert ref['source_restored']
    rows = data('results/last-run.json')
    assert len(rows) == len({(r['client'], r['scenario'], r['iteration']) for r in rows}) == 57
    assert Counter(r['verdict'] for r in rows) == dict(contract_met=45, contract_not_met=12)
    assert all(r['exit_code'] == 0 and 'harness_error' not in r and all(r['cleanup'].values()) for r in rows)
    assert all(r['revision'] == (revision if r['client'] == 'zig' else ref['revision']) for r in rows)
    zig = [r for r in rows if r['client'] == 'zig']
    assert len(zig) == 27 and all(r['verdict'] == 'contract_met' for r in zig)
    failed = [r for r in rows if r['verdict'] == 'contract_not_met']
    assert all(r['client'] == 'rust' for r in failed)
    assert Counter(r['scenario'] for r in failed) == dict(malformed_trailer=3, tabs=3, lowercase=3, drain=3)
    for r in rows:
        if 'server_config' in r:
            assert 'sync_interval: "5s"' in r['server_config']
    protocol = data('protocol-source.json')
    assert protocol['sha256'] == (D.parent / 'protocol-source.sha256').read_text().split()[0]
    fork, upstream = data('fork-pr-1.json'), data('upstream-pr-187.json')
    assert fork['state'] == 'MERGED' and upstream['state'] == 'CLOSED' and upstream['mergedAt'] is None
    assert len(fork['commits']) == 45 and fork['changedFiles'] == 32
    assert fork['baseRefOid'] == data('upstream-main.json')['sha']
    summary = dict(f09='documented/tested existing contract; no confirmed-ACK API added',
                   r01='triage complete; pinned-reference parser findings remain reproduced',
                   r02='triage complete; pinned-reference drain finding remains reproduced',
                   production_patch_sha256=digest, ack_runtime_unchanged=True,
                   ack_contracts_passed=4, negative_controls_detected=3, leaks_reported=0,
                   unit_debug_passed=174, unit_release_safe_passed=174, unit_skipped=2,
                   integration_debug_passed=194, fault_executions=57,
                   fault_counts=dict(Counter(r['verdict'] for r in rows)),
                   zig_faults_met=27, reference_expected_contract_failures=12,
                   rust_parser_controls_passed=2, rust_parser_contract_failures=3,
                   external_issue_submissions=0, real_zebridge_integration_executed=False)
    (D / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
