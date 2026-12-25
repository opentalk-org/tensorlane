"""The persistent Python baseline process (warm interpreter, imports and connections).

Protocol: one JSON request per stdin line, one JSON reply per stdout line.
- `{"cmd": "client", "variant": "...", "concurrency": N, "part": BYTES, "endpoint": "...", "bucket": "..."}`
- `{"cmd": "job", "module": "p", "name": "fixture", "params": {...}}` runs
  `jobs.<module>.<name>(client, **params)`; only that call is timed. Its return value is
  `(table, columns)` for a fingerprint, or a dict that already is one.
A job never reads results the harness prepared for Tensorlane; inputs come from setup jobs."""

import importlib
import json
import sys
import time
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]

import clients  # noqa: E402
import fingerprint  # noqa: E402


def main() -> None:
    client = None
    out = sys.stdout
    sys.stdout = sys.stderr  # jobs must not corrupt the protocol channel
    for line in sys.stdin:
        request = json.loads(line)
        try:
            if request["cmd"] == "client":
                client = clients.make(request["variant"], request["endpoint"], request["bucket"],
                                      request["concurrency"], request["part"])
                reply = {"ok": True}
            elif request["cmd"] == "job":
                job = getattr(importlib.import_module("jobs." + request["module"]), request["name"])
                start = time.perf_counter()
                result = job(client, **request.get("params", {}))
                elapsed = time.perf_counter() - start
                if isinstance(result, tuple):
                    result = fingerprint.of_table(*result)
                reply = {"elapsed": elapsed, "fingerprint": result}
            else:
                reply = {"error": f"unknown cmd {request['cmd']}"}
        except Exception:
            reply = {"error": traceback.format_exc()[-3000:]}
        out.write(json.dumps(reply) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
