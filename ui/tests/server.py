# /// script
# requires-python = ">=3.13"
# dependencies = [
#     "boto3==1.45.4",
#     "moto[s3]==5.2.7",
#     "flask==3.1.3",
#     "flask-cors==6.0.5",
#     "werkzeug==3.1.9",
# ]
# ///
"""Exercise a real joined node with loopback object storage."""
import os
import json
from pathlib import Path
import subprocess
import sys
import tempfile

host = Path(__file__).resolve().parents[2] / "crates/tl/tests/host"
sys.path[:0] = [str(host), str(host / "r2")]
from hosted import joined
from run import BINARY, project, serve


def browser(client, branch, url, bootstrap):
    page = json.loads(client(*branch, "ui", "--json"))["url"]
    assert page.startswith(url.replace("http://", "https://") + "/?")
    record = dict(json.loads(bootstrap.read_bytes()), url=page)
    completed = subprocess.run(
        ["node", Path(__file__).with_name("hosted.js")],
        input=json.dumps(record), text=True, stdout=subprocess.PIPE, timeout=60, check=True,
    )
    result = json.loads(client(*branch, "wait", completed.stdout.strip(), "--json", "--timeout", "15s"))
    assert result["status"] == "succeeded" and result["leases"] == 0
    print("Hosted Workbench TLS, denial, rows, trace, SQL, history, range playback and Keep passed")


acceptance = "--acceptance" in sys.argv
name = "orchard" if acceptance else "demo"
with serve() as wire, project(wire, retain=True) as fixture, tempfile.TemporaryDirectory() as root:
    with joined(Path(root), str(BINARY), fixture, name) as (client, state, url, node, homes):
        if acceptance:
            bootstrap = state / "bootstrap.token"
            client("auth", "--name", "origin", "login", url, "--token-file", bootstrap)
            env = dict(os.environ, HOME=homes["client"]["env"]["HOME"], TL_BIN=str(BINARY))
            try:
                subprocess.run(
                    ["node", Path(__file__).with_name("browser.js"), "--fixture"], env=env,
                    input=bootstrap.read_bytes(), timeout=120, check=True,
                )
            finally:
                wire.cut("browser acceptance")
        else:
            branch = "--store", "default:demo", "--branch", "exp/hosted"
            subprocess.run(
                [os.environ["TL_WORKER_PYTHON"], "-B", Path(__file__).resolve().with_name("remote.py")],
                env=dict(homes["client"]["env"], TL_BIN=str(BINARY)), cwd=fixture.checkout,
                timeout=60, check=True,
            )
            staged = [r for r in wire.cut("hosted SDK") if "/edits/" in r["path"]]
            # Fourteen pages of records, seven of tape and three incremental edits.
            assert sum(r["method"] == "PUT" for r in staged) == 24
            assert sum(r["method"] == "GET" for r in staged) == 24
            assert all(r["query"] for r in staged if r["method"] != "HEAD")
            for repeated in (False, True):
                result = json.loads(client(*branch, "run", "flow.tlane:input", "--json"))
                fixture.succeeded(result, hit=repeated)
                writes = wire.cut("browser seed")
                assert bool(writes) != repeated
            browser(client, branch, url, state / "bootstrap.token")
            requests = wire.cut("joined Workbench")
            assert requests and all(r["method"] == "GET" and r["status"] == 206 and r["query"] for r in requests)
