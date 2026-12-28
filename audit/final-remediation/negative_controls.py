#!/usr/bin/env python3
"""Prove selected regressions fail with enforcement disabled in disposable snapshots."""
import argparse
import difflib
import hashlib
import json
import os
from pathlib import Path
import subprocess
import targeted as t

D = Path(__file__).resolve().parent
c = t.c


def replace_once(text, old, new):
    assert text.count(old) == 1, old
    return text.replace(old, new)


def mutate(work, kind, output):
    path = work / ('src/parser.zig' if kind.endswith('-budget') else 'src/connection.zig')
    original = path.read_text()
    text = original
    if kind.endswith('-budget'):
        check = {
            'control-budget': 'self.limits.max_control_line != 0 and self.control_line_bytes >= self.limits.max_control_line',
            'payload-budget': 'self.limits.max_payload != 0 and total_len > self.limits.max_payload',
            'header-budget': 'self.limits.max_headers != 0 and hdr_len > self.limits.max_headers',
        }[kind]
        text = replace_once(text, check, 'false')
    elif kind.startswith('deadlines'):
        for old, new in (
            ('io_util.runWithDeadline(self.io, deadline, connectInternal, .{ self, url, &manager_started }, io_util.discardVoid, false)', 'connectInternal(self, url, &manager_started)'),
            ('io_util.runWithDeadline(self.io, deadline, flushInternal, .{ self, deadline }, io_util.discardVoid, false)', 'flushInternal(self, deadline)'),
            ('io_util.runWithDeadline(self.io, deadline, requestMsgInternal, .{ self, msg, deadline }, discardReply, false)', 'requestMsgInternal(self, msg, deadline)'),
            ('io_util.runWithDeadline(self.io, deadline, requestManyMsgInternal, .{ self, msg, deadline, options }, discardReplies, true)', 'requestManyMsgInternal(self, msg, deadline, options)'),
            ('io_util.runWithDeadline(self.io, deadline, establishConnection, .{ self, server }, discardStream, false)', 'establishConnection(self, server)'),
        ):
            text = replace_once(text, old, new)
        if kind == 'deadlines-dns-many':
            # Run the second existing variant independently, so the first
            # assertion's intentional failure cannot mask DNS/requestMany.
            for name in ('dns', 'many'):
                text = replace_once(text, 'for ([_]bool{ false, true }) |' + name + '|',
                                    'for ([_]bool{true}) |' + name + '|')
    else:
        if kind == 'logging-success':
            text = replace_once(text, 'log.debug("Connected successfully to {s}", .{server.key});',
                                'log.debug("Connected successfully to {s}", .{server.parsed_url.full_url});')
        else:
            assert kind == 'logging-auth'
            text = replace_once(text, '.{ server.key, err });', '.{ server.parsed_url.full_url, err });')
    path.write_text(text)
    (output / 'disabled-fix.patch').write_text(''.join(difflib.unified_diff(
        original.splitlines(True), text.splitlines(True), fromfile=str(path.relative_to(work)),
        tofile=str(path.relative_to(work)))))


def main():
    results = []
    for kind in ('payload-budget', 'header-budget', 'control-budget', 'deadlines',
                 'deadlines-dns-many', 'logging-success', 'logging-auth'):
        output = D / 'negative-controls' / kind
        output.mkdir(parents=True, exist_ok=True)
        args = argparse.Namespace(zig_work=Path('/private/tmp/nats-final-negative-' + kind),
                                  clients=['zig'], zig_worktree=True, output=output, leaks=False)
        c.OUT = output
        c.build(args, lambda work: mutate(work, kind, output))
        if kind.startswith('logging-'):
            for mode in ('password', 'token'):
                try:
                    t.credential_case(args, mode)
                except AssertionError as exc:
                    assert str(exc).startswith('dummy secret appeared in diagnostic output:'), str(exc)
                    results.append(dict(control=kind + '-' + mode, expected_failure=True,
                                        reason=str(exc), worker_reaped=True))
                else:
                    raise AssertionError('unsafe logging was not detected')
        else:
            env = dict(os.environ, TEST_FILTER='budget' if kind.endswith('-budget') else 'connection.test.deadline',
                       TEST_VERBOSE='true', TEST_LOG_CAPTURE='true')
            log = output / 'regressions.log'
            with log.open('w') as stream:
                proc = subprocess.run([str(args.zig_binary)], cwd=args.zig_work, env=env,
                                      stdout=stream, stderr=subprocess.STDOUT, timeout=30)
            text = log.read_text()
            expected = (['budget fragmented control limits'] if kind == 'control-budget' else
                        ['budget rejects advertised payload'] if kind.endswith('-budget') else
                        ['deadline initial connect', 'deadline request and requestMany', 'deadline flush'])
            assert proc.returncode == 1 and 'Failed tests:' in text, text
            failed = text.split('Failed tests:', 1)[1].split('Slowest', 1)[0]
            assert all(name in failed for name in expected), text
            results.append(dict(control=kind, expected_failure=True, exit_code=proc.returncode,
                                failed_regressions=expected, worker_reaped=True))
    patch = subprocess.check_output(['git', 'diff', 'HEAD', '--', 'src', 'tests', 'build.zig', 'build.zig.zon'], cwd=c.ROOT)
    summary = dict(scope='current source with only the named enforcement disabled; not an exact historical checkout',
                   production_patch_sha256=hashlib.sha256(patch).hexdigest(), results=results)
    (D / 'negative-controls/summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
