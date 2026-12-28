#!/usr/bin/env python3
"""Four equivalent core contracts, each client on its own disposable NATS server."""
import argparse
import io
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
ZIG_REV = "163f8ab28d63da9767444f39f3b7cdcd98d4a2a7"
RUST_REV = "cb32876970b63e55710cc3871e37e48df8eb1f06"
p = argparse.ArgumentParser()
p.add_argument("--rust-repo", type=Path, required=True)
p.add_argument("--rustup-home", type=Path)
p.add_argument("--rust-toolchain", default="1.89.0")
args = p.parse_args()
assert subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.rust_repo, text=True).strip() == RUST_REV
results = []
with tempfile.TemporaryDirectory(prefix="nats-core-audit-") as temporary:
    temp = Path(temporary)
    zig = temp / "zig"
    zig.mkdir()
    archive = subprocess.check_output(["git", "archive", ZIG_REV], cwd=ROOT)
    with tarfile.open(fileobj=io.BytesIO(archive)) as source:
        source.extractall(zig, filter="data")
    rust_example = args.rust_repo / "async-nats/examples/audit_core.rs"
    if rust_example.exists():
        raise RuntimeError("Refusing to overwrite an existing reference example")
    shutil.copyfile(ROOT / "audit/core_scenarios.rs", rust_example)
    try:
        for client in ("zig", "rust"):
            with socket.socket() as reservation:
                reservation.bind(("127.0.0.1", 0))
                port = reservation.getsockname()[1]
            config = temp / f"{client}.conf"
            config.write_text(f"listen: 127.0.0.1:{port}\nmax_payload: 1024\n")
            with (ROOT / f"audit/{client}-server.log").open("w") as serverlog:
                server = subprocess.Popen(["nats-server", "-c", str(config)], stdout=serverlog, stderr=subprocess.STDOUT)
                try:
                    for attempt in range(100):
                        if server.poll() is not None:
                            raise RuntimeError("isolated server exited")
                        try:
                            with socket.create_connection(("127.0.0.1", port), timeout=.1):
                                break
                        except OSError:
                            time.sleep(.05)
                    else:
                        raise TimeoutError("isolated server did not start")
                    url = f"nats://127.0.0.1:{port}"
                    env = os.environ.copy()
                    if client == "zig":
                        with (zig / "src/connection.zig").open("a") as out:
                            out.write("\n" + (ROOT / "audit/core_scenarios.zig.inc").read_text().replace("AUDIT_URL", url))
                        env["TEST_FILTER"] = "audit differential"
                        command = ["zig", "build", "test-unit"]
                        cwd = zig
                    else:
                        if args.rustup_home:
                            env["RUSTUP_HOME"] = str(args.rustup_home)
                        command = ["cargo", f"+{args.rust_toolchain}", "run", "-p", "async-nats", "--locked", "--example", "audit_core", "--no-default-features", "--features", "ring", "--", url]
                        cwd = args.rust_repo
                    with (ROOT / f"audit/{client}-core.log").open("w") as log:
                        outcome = subprocess.run(command, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=300)
                    results.append({"client": client, "revision": ZIG_REV if client == "zig" else RUST_REV, "exit_code": outcome.returncode, "server": "2.15.4", "max_payload": 1024, "contracts": ["pub/sub ten messages", "headers", "no responders", "max payload"]})
                finally:
                    server.terminate()
                    try:
                        server.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait()
    finally:
        rust_example.unlink()
(ROOT / "audit/core-results.json").write_text(json.dumps(results, indent=2) + "\n")
print(json.dumps(results, indent=2))
raise SystemExit(any(r["exit_code"] for r in results))
