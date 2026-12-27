#!/usr/bin/env python3
"""Run audit regressions in a disposable copy; never edit production sources."""
import os
from pathlib import Path
import io
import tarfile
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory(prefix="nats-parser-audit-") as temp:
    work = Path(temp) / "repo"
    work.mkdir()
    archive = subprocess.check_output(["git", "archive", "163f8ab28d63da9767444f39f3b7cdcd98d4a2a7"], cwd=root)
    with tarfile.open(fileobj=io.BytesIO(archive)) as source:
        source.extractall(work, filter="data")
    for name in ("parser", "connection"):
        with (work / f"src/{name}.zig").open("a") as out:
            out.write("\n" + (root / f"audit/{name}_regressions.zig.inc").read_text())
    env = dict(os.environ, TEST_FILTER="audit ", TEST_VERBOSE="true")
    result = subprocess.run(["zig", "build", "test-unit"], cwd=work, env=env, timeout=180)
    raise SystemExit(result.returncode)
