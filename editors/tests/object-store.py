"""Run with TL_BIN and TL_WORKER_PYTHON, using the CLI fixture's locked environment.

uv run --python 3.13 --no-project --with-requirements \
  <(uv export --locked --script crates/tl/tests/host/r2/run.py --no-hashes) \
  python editors/tests/object-store.py
"""

import os
from pathlib import Path
import subprocess
import sys

# Reuse the standalone CLI's isolated bucket, worker fixture and wire observer.
here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parents[1] / "crates/tl/tests/host/r2"))
from run import BINARY, WORKER, TARGET, project
from wire import check, count, serve


def editor(p, phase, revision, gets=0):
    env = dict(PATH=os.environ["PATH"], HOME=str(p.home), TL_WORKER_PYTHON=str(WORKER),
               GIT_CONFIG_NOSYSTEM="1", UV_OFFLINE="true", NO_PROXY="*", **p.params)
    result = subprocess.run(
        ["node", here / "object-store.mjs", BINARY, p.store, phase, revision],
        cwd=p.checkout, env=env, capture_output=True, timeout=60,
    )
    p.wire.verify_safe(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(result.stderr.decode())
    events = p.wire.cut(phase)
    count(events, get=gets)
    check(events, p.bucket, p.objects)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("test assertions must be enabled")
    with serve() as wire, project(wire, retain=True) as fixture:
        fixture.seed()
        fixture.stop()
        events, run = fixture.cli("retain", *TARGET)
        fixture.succeeded(run)
        count(events, get=1, put=2)
        check(events, fixture.bucket, fixture.objects)
        fixture.stop()
        for phase in ["cached", "history", "compare", "grid"]:
            editor(fixture, phase, run["commit"], gets=int(phase == "grid"))
            fixture.stop()
    print("Editor object request checks passed using the local S3 emulator")
