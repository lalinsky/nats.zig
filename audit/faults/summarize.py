#!/usr/bin/env python3
"""Validate complete campaign evidence and summarize without converting failures into passes."""
import collections, hashlib, json
from pathlib import Path
D=Path(__file__).resolve().parent
R=D/'results'
rows=json.loads((R/'last-run.json').read_text())
assert len(rows)==183, f'incomplete: {len(rows)}/183'
keys={(r['scenario'],r['client'],r['iteration']) for r in rows}
assert len(keys)==183
assert all(r.get('exit_code')==0 and 'harness_error' not in r and all(r['cleanup'].values()) for r in rows), 'execution/cleanup errors must be resolved'
groups=collections.defaultdict(list)
for r in rows:groups[(r['scenario'],r['client'])].append(r)
assert all(len(rs)==3 for rs in groups.values())
assert all(len({r['verdict'] for r in rs})==1 for rs in groups.values()), 'nondeterministic contract outcome'
counts=collections.Counter(r['verdict'] for r in rows)
summary={'executions':len(rows),'paired_scenarios':30,'reference_only_scenarios':1,'repeats':3,'counts':dict(counts),'harness_errors':0,'workers_and_servers_reaped':True,'groups':{f'{s}/{c}':{'verdict':rs[0]['verdict'],'repeats':3,'elapsed_seconds':[r['elapsed_seconds'] for r in rs]} for (s,c),rs in groups.items()}}
(R/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
observations={
 'fragmented':'20 ordered MSG/HMSG payloads; seed 163; odd frames retain header',
 'empty':'one zero-length payload',
 'early_delivery':'Zig delivers before trailer; Rust does not',
 'truncated':'neither delivers incomplete body',
 'malformed_trailer':'both deliver invalid trailer frame',
 'surplus':'Zig delivers; Rust rejects',
 'tabs':'both reject valid tab-delimited MSG',
 'lowercase':'Zig accepts; Rust rejects case-insensitive operation',
 'header_length':'header length exceeding total rejected',
 'overflow':'overflowing decimal length rejected',
 'unterminated':'8 KiB partial control then EOF: no application delivery; no memory-cap proof',
 'drain':'both end/drop before delayed authorized delivery/PONG',
 'blackhole':'both detect no-PONG connection loss',
 'backpressure':'publisher blocked before 1,000 MiB; bounded cancellation/close, no RSS assertion',
 'stalled_info':'both connect calls time out',
 'stalled_pong':'both connect calls time out',
 'concurrent':'80 verified request replies + 80 subscription create/teardown operations per worker',
 'cancel':'20 interrupted requests then successful request; Zig pending map zero',
 'slow':'count cap 8: 8 received, 56 dropped; Zig one in-band loss episode',
 'restart_core':'private process restart: before/after delivery with restored subscription',
 'restart_proxy':'proxy reset: before/after delivery with restored subscription',
 'restart_pull':'finite fetch interrupted; explicit reissue after reconnect succeeds',
 'mem_restart':'consumer 404 after restart; both expose absence, no auto-recreation claimed',
 'ack_control':'ordinary ACK received: no redelivery in observation window, pending 0',
 'ack_loss':'exactly one ACK dropped: sequence 1 redelivered, delivery count 2; pending 0 after retry',
 'publish_ack_loss':'exactly one puback dropped: retry ID -> sequence 1/duplicate true; stored count 1',
 'ack_confirmation_loss':'Rust confirmation timeout despite broker pending 0; Zig unsupported',
 'auth_wrong':'wrong dummy token rejected',
 'tls_valid':'private CA + valid DNS name accepted',
 'tls_unknown':'untrusted issuer rejected',
 'tls_mismatch':'trusted chain but wrong server name rejected',
}
lines=['# Differential fault campaign results','', 'Pinned Zig `163f8ab28d63da9767444f39f3b7cdcd98d4a2a7`; Rust `cb32876970b63e55710cc3871e37e48df8eb1f06`; NATS 2.15.4; Zig 0.17.1 native Debug; Rust 1.89.0 default features. Three repeats per applicable client.','',f'**183 executions: {counts["contract_met"]} contract met, {counts["contract_not_met"]} contract not met, {counts["configuration_effect"]} expected configuration effects; zero harness errors.** Contract failures are repeated observations, not 27 independent bugs. All worker and private server processes were reaped.','', '| Scenario | Zig (3 repeats) | Rust (3 repeats) | Observation |','|---|---|---|---|']
for s in dict.fromkeys(r['scenario'] for r in rows):
 def cell(c):
  rs=groups.get((s,c))
  return f'[{rs[0]["verdict"]}](results/{s}-{c}-1/result.json)' if rs else 'unsupported (no confirmed-ACK API)'
 lines.append(f'| {s} | {cell("zig")} | {cell("rust")} | {observations[s]} |')
lines+=['','“Contract met” applies only to the fixture oracle and its bounded time window. It does not certify complete feature correctness. In particular, reconnect retry is explicit for finite pull, slow-consumer limits are matched by message count (not RSS), and drain uses a scripted delayed-delivery peer. The replay oracle validates broker sequence/storage state, not ZeBridge database effects. See README.md for fixture design and untested boundaries.','', 'Build/fixture qualification failures in preliminary *.log files were corrected before this final run; they are not classified as client defects. The final per-case JSON and worker logs are authoritative.']
(D/'RESULTS.md').write_text('\n'.join(lines)+'\n')
manifest={str(p.relative_to(D)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(D.rglob('*')) if p.is_file() and '__pycache__' not in str(p) and p.name!='sha256.json'}
(D/'sha256.json').write_text(json.dumps(manifest,indent=2)+'\n')
print(json.dumps({k:v for k,v in summary.items() if k!='groups'},indent=2))
