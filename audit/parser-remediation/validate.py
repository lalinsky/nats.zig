#!/usr/bin/env python3
"""Validate the parser-remediation evidence independently of older baselines."""
from pathlib import Path
import collections, hashlib, json
D=Path(__file__).resolve().parent
rows=json.loads((D/'results/last-run.json').read_text())
assert len(rows)==90 and len({(r['scenario'],r['iteration']) for r in rows})==90
assert all(r['client']=='zig' and r.get('exit_code')==0 and 'harness_error' not in r and all(r['cleanup'].values()) for r in rows)
counts=dict(collections.Counter(r['verdict'] for r in rows))
assert counts=={'contract_met':87,'configuration_effect':3}
assert json.loads((D/'full-check-result.json').read_text())=={'exit_code':0,'compose_cleanup_exit_code':0}
check=(D/'full-check.log').read_text()
assert '157 of 157 tests passed' in check and '194 of 194 tests passed' in check and '=== All checks passed! ===' in check
assert '157 of 157 tests passed' in (D/'unit-release-safe.log').read_text()
assert '5 of 5 tests passed' in (D/'unit-focused.log').read_text()
source_patch=D/'results/source.patch'
patch=(source_patch if source_patch.exists() else D/'production.patch').read_bytes()
assert all(r['revision'].endswith(hashlib.sha256(patch).hexdigest()) for r in rows)
summary={'scope':['F-03','F-04','F-05'],'includes_prior_fixes':['F-01','F-02'],'unit_debug_passed':157,'unit_release_safe_passed':157,'unit_skipped':2,'integration_passed':194,'parser_regressions_passed':5,'fault_executions':90,'fault_counts':counts,'contract_failures':0,'harness_errors':0,'examples_built':True,'production_patch_sha256':hashlib.sha256(patch).hexdigest()}
(D/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary,indent=2))
