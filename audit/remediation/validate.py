#!/usr/bin/env python3
"""Check the recorded post-remediation run, preserving the unpatched baseline."""
from pathlib import Path
import collections, hashlib, json, subprocess
ROOT=Path(__file__).resolve().parents[2]
D=ROOT/'audit/remediation'
rows=json.loads((D/'results/last-run.json').read_text())
assert len(rows)==90
assert len({(r['scenario'],r['iteration']) for r in rows})==90
assert all(r['client']=='zig' and r.get('exit_code')==0 and 'harness_error' not in r and all(r['cleanup'].values()) for r in rows)
assert {r['scenario'] for r in rows if r['verdict']=='contract_not_met'}=={'early_delivery','malformed_trailer','surplus','tabs'}
assert all(r['verdict']=='contract_met' and 'AUDIT RECEIVED 1 DROPPED 0 LOSS_ERRORS 0' in r['observations'] for r in rows if r['scenario']=='drain')
counts=dict(collections.Counter(r['verdict'] for r in rows));assert counts=={'contract_met':75,'contract_not_met':12,'configuration_effect':3}
assert json.loads((D/'full-check-clean-result.json').read_text())=={'exit_code':0,'compose_cleanup_exit_code':0}
check=(D/'full-check-clean.log').read_text()
assert '152 of 152 tests passed' in check and '194 of 194 tests passed' in check and '=== All checks passed! ===' in check
assert '152 of 152 tests passed' in (D/'unit-release-safe.log').read_text()
assert '7 of 7 tests passed' in (D/'unit-focused.log').read_text()
patch=(D/'production.patch').read_bytes()
assert all(r['revision'].endswith(hashlib.sha256(patch).hexdigest()) for r in rows)
summary={'scope':['F-01','F-02'],'unit_debug_passed':152,'unit_release_safe_passed':152,'unit_skipped':2,'integration_passed':194,'critical_regressions_passed':7,'examples_built':True,'fault_executions':90,'fault_counts':counts,'drain_repeats_passed':3,'harness_errors':0,'production_patch_sha256':hashlib.sha256(patch).hexdigest()}
(D/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary,indent=2))
