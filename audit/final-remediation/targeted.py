#!/usr/bin/env python3
"""Small-cap wire checks and fake-credential log assertions; owns all peers/workers."""
import argparse
import contextlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('campaign', HERE.parent / 'faults/campaign.py')
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)


class Worker:
    def __init__(self, args, name, cfg):
        self.leaks = getattr(args, 'leaks', False)
        self.path = args.output / name
        self.path.mkdir(parents=True, exist_ok=True)
        (self.path / 'runtime.json').write_text(json.dumps(cfg, indent=2) + '\n')
        (args.zig_work / 'audit-runtime.json').write_text(json.dumps(cfg))
        self.log = (self.path / 'worker.log').open('w')
        env = dict(os.environ, TEST_FILTER='audit fault worker', TEST_VERBOSE='true', TEST_LOG_CAPTURE='false')
        if getattr(args, 'leaks', False):
            env['MallocStackLogging'] = '1'
        prefix = ['leaks', '--noContent', '--atExit', '--'] if getattr(args, 'leaks', False) else []
        self.proc = subprocess.Popen(prefix + [str(args.zig_binary)], cwd=args.zig_work, env=env,
                                     stdout=self.log, stderr=subprocess.STDOUT)

    def text(self):
        return (self.path / 'worker.log').read_text(errors='replace')

    def ready(self):
        def check():
            if 'AUDIT READY' in self.text():
                return True
            if self.proc.poll() is not None:
                raise RuntimeError('worker exited before READY')
        c.until(check, 5)

    def finish(self):
        self.proc.wait(timeout=30 if self.leaks else 8)
        assert self.proc.returncode == 0, self.text()
        if getattr(self, 'leaks', False):
            assert '0 leaks for 0 total leaked bytes' in self.text(), self.text()
        return self.text()

    def close(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=2)
        self.log.close()


def budget_case(args, name, packet, received, expected_error=None):
    peer = c.Fake('empty')
    worker = None
    try:
        worker = Worker(args, name, dict(url=f'nats://127.0.0.1:{peer.port}', scenario='empty',
                        read_limits=dict(max_control_line=256, max_payload=32, max_headers=16)))
        worker.ready()
        c.until(peer.subscribed.is_set)
        for part in packet(peer):
            peer.send(part)
            time.sleep(.002)
        log = worker.finish()
        assert f'AUDIT RECEIVED {received} ' in log, log
        if expected_error:
            assert expected_error in log, log
        return dict(case=name, passed=True, received=received, expected_error=expected_error,
                    worker_reaped=worker.proc.poll() is not None)
    finally:
        if worker:
            worker.close()
        peer.close()


class CredentialPeer:
    """Two loopback endpoints: initial success/discovery, then two auth failures."""
    def __init__(self):
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.connections = []
        self.threads = []
        self.listeners = []
        self.attempts = [0, 0]
        self.errors = []
        for _ in range(2):
            listener = socket.socket()
            listener.bind(('127.0.0.1', 0))
            listener.listen()
            listener.settimeout(.1)
            self.listeners.append(listener)
        self.ports = [s.getsockname()[1] for s in self.listeners]
        for i in range(2):
            t = threading.Thread(target=self.serve, args=(i,), daemon=True)
            self.threads.append(t)
            t.start()

    def serve(self, i):
        try:
            while not self.stop.is_set():
                try:
                    conn, _ = self.listeners[i].accept()
                except socket.timeout:
                    continue
                except OSError:
                    return
                with self.lock:
                    self.connections.append(conn)
                    self.attempts[i] += 1
                    initial = i == 0 and self.attempts[i] == 1
                conn.settimeout(.1)
                info = dict(server_id='audit', version='2.15.4', go='go1', host='127.0.0.1',
                            port=self.ports[i], headers=True, max_payload=2097152, proto=1,
                            nonce='AUDIT_NONCE_SECRET', connect_urls=[
                                f'nats://AUDIT_DISC_USER:AUDIT_DISC_PASSWORD@127.0.0.1:{self.ports[1]}/AUDIT_DISC_PATH',
                                'invalid://AUDIT_INVALID_SECRET@127.0.0.1:1/'])
                conn.sendall(b'INFO ' + json.dumps(info).encode() + b'\r\n')
                buf = bytearray()
                sid = None
                try:
                    while not self.stop.is_set():
                        try:
                            data = conn.recv(65536)
                        except socket.timeout:
                            continue
                        if not data:
                            break
                        buf.extend(data)
                        while True:
                            frame = c.frame(buf)
                            if frame is None:
                                break
                            _, parts, _ = frame
                            if parts[0] == b'SUB' and parts[1] == b'audit.data':
                                sid = parts[-1]
                            if parts[0] == b'PING':
                                if not initial:
                                    conn.sendall(b"-ERR 'Authorization Violation AUDIT_ECHO_SECRET'\r\n")
                                    break
                                conn.sendall(b'PONG\r\n')
                                if sid:
                                    conn.sendall(b'MSG audit.data ' + sid + b' 6\r\nbefore\r\n')
                                    # Let the subscription receive before forcing reconnect.
                                    time.sleep(.05)
                                    conn.shutdown(socket.SHUT_RDWR)
                                    break
                        else:
                            continue
                except OSError:
                    pass
                finally:
                    conn.close()
        except Exception as exc:
            self.errors.append(repr(exc))

    def close(self):
        self.stop.set()
        for listener in self.listeners:
            listener.close()
        for conn in self.connections:
            with contextlib.suppress(OSError):
                conn.shutdown(socket.SHUT_RDWR)
            conn.close()
        for t in self.threads:
            t.join(timeout=2)
        assert not any(t.is_alive() for t in self.threads)


def credential_case(args, mode):
    peer = CredentialPeer()
    worker = None
    secrets = ['AUDIT_USER', 'AUDIT_PASSWORD', 'AUDIT_TOKEN', 'AUDIT_PATH_SECRET',
               'AUDIT_DISC_USER', 'AUDIT_DISC_PASSWORD', 'AUDIT_DISC_PATH',
               'AUDIT_INVALID_SECRET', 'AUDIT_NONCE_SECRET', 'AUDIT_ECHO_SECRET']
    try:
        auth = 'AUDIT_USER:AUDIT_PASSWORD' if mode == 'password' else 'AUDIT_TOKEN'
        worker = Worker(args, 'logging-' + mode, dict(scenario='restart_core',
                        url=f'nats://{auth}@127.0.0.1:{peer.ports[0]}/AUDIT_PATH_SECRET'))
        log = worker.finish()
        for secret in secrets:
            assert secret not in log, 'dummy secret appeared in diagnostic output: ' + secret
        for marker in ('Connected successfully to 127.0.0.1:', 'Discovered new server: 127.0.0.1:',
                       'Failed to add discovered server:', 'Same authentication error twice from 127.0.0.1:',
                       'Server protocol error:', 'AUDIT FIRST before'):
            assert marker in log, 'untested log path: ' + marker
        assert not peer.errors, peer.errors
        return dict(case='logging-' + mode, passed=True, dummy_secrets_absent=len(secrets),
                    connection_attempts=peer.attempts, worker_reaped=True)
    finally:
        if worker:
            worker.close()
        peer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--zig-work', type=Path, default=Path('/private/tmp/nats-final-targeted'))
    parser.add_argument('--output', type=Path, default=HERE / 'targeted-results')
    parser.add_argument('--leaks', action='store_true')
    args = parser.parse_args()
    args.clients = ['zig']
    args.zig_worktree = True
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    c.OUT = args.output
    patch = subprocess.check_output(['git', 'diff', 'HEAD', '--', 'src', 'tests', 'build.zig', 'build.zig.zon'], cwd=c.ROOT)
    (args.output / 'source.patch').write_bytes(patch)
    c.build(args)
    results = []
    cases = [
        ('payload-declaration', lambda p: [f'MSG audit.data {p.sid} 33\r\n'.encode()], 0, 'InboundPayloadTooLarge'),
        ('headers-declaration', lambda p: [f'HMSG audit.data {p.sid} 17 17\r\n'.encode()], 0, 'InboundHeadersTooLarge'),
        ('fragmented-control', lambda p: [b'INFO {'] + [b' ' * 17] * 14 + [b' ' * 13], 0, 'ControlLineTooLong'),
        ('payload-at-limit', lambda p: [p.message(b'x' * 32)], 1, None),
        ('headers-at-limit', lambda p: [p.message(b'x' * 16, b'NATS/1.0\r\nX:\r\n\r\n')], 1, None),
    ]
    for name, packet, received, error in cases:
        results.append(budget_case(args, name, packet, received, error))
    for mode in ('password', 'token'):
        results.append(credential_case(args, mode))
    (args.output / 'summary.json').write_text(json.dumps(results, indent=2) + '\n')
    print(json.dumps(results, indent=2))


if __name__ == '__main__':
    main()
