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
"""API calls that write payloads, on a hosted server with a real bucket.

uv run --python 3.13 --script crates/tl/tests/api/storage.py
"""
import http.client
import json
import os
import ssl
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "host"), str(HERE.parent / "host/r2"), str(HERE.parents[3] / "py")]
import actors
import parity
import repeats
import run
import sdk
import source
import tokens
import watch
from hosted import joined
from suite import ask
from tensorlane import sdk as client_sdk
from wire import serve


def lines(answer):
    status, _, body = answer
    return status, [json.loads(line) for line in body.splitlines()]


class Edit:
    """What an SDK does: offer a page, put it into storage, report the receipt."""

    def __init__(self, connect, token, wire):
        self.connect, self.token, self.wire = connect, token, wire

    def send(self, operation, *steps, key=None):
        # A new connection each time: a paused edit belongs to no connection.
        connection = self.connect()
        body = "".join(json.dumps(step) + "\n" for step in steps)
        headers = {"Authorization": f"Bearer {self.token}"} | ({"Idempotency-Key": key} if key else {})
        connection.request("POST", f"/v1/demo/{operation}", body, headers)
        answer = connection.getresponse()
        return lines((answer.status, None, answer.read()))

    def put(self, grants, data):
        receipts = []
        for grant in grants:
            part, data = data[: grant["len"]], data[grant["len"] :]
            request = urllib.request.Request(grant["url"], part, method="PUT")
            request.add_header("Content-Type", "application/octet-stream")
            for name, value in grant.get("headers", {}).items():
                request.add_header(name, value)
            with urllib.request.urlopen(request) as answer:
                receipts.append([answer.headers["ETag"], None])
        assert not data
        return receipts

    def append(self, request, rows, key=None):
        data = "".join(json.dumps(row) + "\n" for row in rows).encode()
        status, (grants, then) = self.send("Edit", request, {"Rows": len(data)}, key=key)
        assert status == 200, grants
        receipts = self.put(grants["Grants"], data)
        return self.send("Continue", then["Continue"], receipts, {"End": len(rows)})


def remove(connect, token, client):
    """The project goes only by its name and an unchanged preview; the listing then says so."""
    def call(path, body, bearer=token):
        connection = connect()
        connection.request("POST", path, json.dumps(body), {"Authorization": f"Bearer {bearer}"})
        answer = connection.getresponse()
        return lines((answer.status, None, answer.read()))

    writer = json.loads(client("auth", "--name", "default", "token", "create", "writer", "--preset", "editor"))["token"]
    status, refused = call("/v1/demo/Remove", {}, writer)
    assert (status, refused[-1]["Failed"]["code"]) == (403, "PermissionDenied"), refused
    preview = call("/v1/demo/Remove", {})[1][0]["Removal"]
    for wrong in ({"confirm": "Demo", "token": preview["token"]}, {"confirm": "demo", "token": "older"}, {"confirm": "demo"}):
        assert "Failed" in call("/v1/demo/Remove", wrong)[1][-1], wrong
    assert call("/v1/projects", {})[1][0]["projects"][0]["state"] == "open"
    status, done = call("/v1/demo/Remove", {"confirm": "demo", "token": preview["token"], "force": True})
    assert status == 200 and done[0]["Removal"]["project"] == "demo", done
    deadline = time.monotonic() + 20
    while not (listed := call("/v1/projects", {})[1][0]["projects"][0]).get("removal", {}).get("objects"):
        assert listed["state"] == "removing" and time.monotonic() < deadline, listed
        time.sleep(0.05)
    assert call("/v1/demo/Resources", None)[0] in (403, 404), "a removed project answers nothing"


def exercise(wire):
    with run.project(wire, retain=True) as fixture, tempfile.TemporaryDirectory() as root:
        path = fixture.checkout / "edits.tlane"
        path.write_text("external samples: { key id: int, text: str }\nlet seed = [1]\nlet live = sql`SELECT id, text FROM ${samples}`\n")
        fixture.bare("declare the table", "check", "--update-lock", "--codegen")
        with joined(Path(root), str(run.BINARY), fixture, removes=True) as (client, state, url, _node, _homes):
            branch = "--store", "default:demo", "--branch", "exp/api"
            fixture.succeeded(json.loads(client(*branch, "run", "edits.tlane:seed", "--json")))
            wire.cut("first commit")
            bootstrap = json.loads((state / "bootstrap.token").read_text())
            context = ssl.create_default_context(cadata=bytes(bootstrap["ca"]))
            context.set_alpn_protocols(["http/1.1"])
            address = url.removeprefix("http://")
            connect = lambda: http.client.HTTPSConnection(address, context=context, timeout=30)
            publish = source.publisher(fixture.checkout, lambda *args: client("--store", "default:demo", *args))
            named = source.exercise(connect(), "demo", publish, bootstrap["token"])
            tokens.tables(connect, "demo", "exp/sent", "calc.tlane:result", "calc.tlane:seed", bootstrap["token"])
            repeats.runs(connect, "demo", named, bootstrap["token"])
            watch.exercise(connect, "demo", publish, bootstrap["token"])
            actors.exercise(connect, "demo", publish, bootstrap["token"])
            wire.cut("other clients")
            # What a bucket needs before a page may upload the rows of an edit to it.
            allowed = {"AllowedOrigins": [f"https://{address}"], "AllowedMethods": ["PUT"], "AllowedHeaders": ["*"], "ExposeHeaders": ["ETag"]}
            wire.client.put_bucket_cors(Bucket=fixture.bucket, CORSConfiguration={"CORSRules": [allowed]})
            wire.cut("allow the page")
            sdk.every(fixture.checkout, lambda *args: fixture.bare("lock", *args), publish, address=f"https://{address}/demo", token=bootstrap["token"], ca=bootstrap["ca"])
            wire.cut("runs and tokens")
            db = client_sdk.connect(f"https://{address}/demo", token=bootstrap["token"], ca=bytes(bootstrap["ca"]), branch="exp/py")
            db.run("sdk.tlane:result").wait()
            wire.cut("a run")
            assert db.run("sdk.tlane:result").wait()["state"] == "succeeded"
            assert not wire.cut("cached run"), "a cached run asks storage nothing"
            # Code that was never committed runs again by its version.
            path.write_text(path.read_text().replace("seed = [1]", "seed = [1, 2]"))
            client("--store", "default:demo", "--branch", "exp/open", "run", "edits.tlane:seed", "--json")
            client("--store", "default:demo", "--branch", "exp/other", "run", "edits.tlane:seed", "--json")
            db = client_sdk.connect(f"https://{address}/demo", token=bootstrap["token"], ca=bytes(bootstrap["ca"]), branch="exp/open")
            version = db.log()[0]["commit"]
            assert db.run("edits.tlane:seed", commit=version, branch="exp/open-copy").wait()["state"] == "succeeded"
            copied = db.sql('SELECT count(*) AS n FROM "edits.tlane:seed"', at="exp/open-copy").first()
            assert copied["n"] == 2, copied
            wire.cut("uncommitted code")
            # Branches share the counter of row IDs. Each still follows its own edits.
            count = 'SELECT count(*) AS n FROM "edits.tlane:live"'
            on = lambda branch: client_sdk.connect(f"https://{address}/demo", token=bootstrap["token"], ca=bytes(bootstrap["ca"]), branch=branch)
            for turn, branch in enumerate(("exp/open", "exp/other", "exp/open", "exp/other", "exp/open")):
                on(branch).table("edits.tlane:samples").append({"id": 100 + turn, "text": branch})
                on(branch).run("edits.tlane:live").wait()
                assert on(branch).sql(count).first()["n"] == turn // 2 + 1
            wire.cut("edits on two branches")
            start = lambda branch, target: client("--store", "default:demo", "--branch", branch, "run", target, "--json")
            parity.compare(fixture.checkout, Path(root), run.BINARY, lambda *args: fixture.bare("lock", *args), start, on)
            wire.cut("both kinds of node")
            edit = Edit(connect, bootstrap["token"], wire)
            request = {
                "source": {"Tree": "1" * 40}, "path": "edits.tlane", "name": "samples", "action": "Append",
                "branch": "exp/api", "local_branch": None, "user_branch": None, "locked": False, "data_only": True,
            }
            large = 2**53 + 1
            status, done = edit.append(request, [{"id": 1, "text": "é"}, {"id": str(large), "text": "b"}], key="first-hosted-edit")
            assert status == 200 and done[0]["Edited"]["rows"] == 2 and done[-1] == "Done", done
            puts = [event for event in wire.cut("hosted edit") if event["method"] == "PUT"]
            assert len(puts) == 2, puts
            # Its repeat uploads nothing and has the same answer.
            repeated = edit.send("Edit", request, {"Rows": 1}, key="first-hosted-edit")
            assert repeated == (200, done), repeated
            assert not [event for event in wire.cut("repeated edit") if event["method"] == "PUT"]

            statement = 'SELECT id, text FROM "edits.tlane:samples" ORDER BY id'
            query = {"statement": statement, "parameters": {"positional": [], "named": {}}}
            sql = {"operation": "Sql", "body": {"branch": "exp/api", "query": query, "pin": None}}
            read = lambda: lines(ask(connect(), "demo", sql, bootstrap["token"]))[1]
            rows = [{"id": 1, "text": "é"}, {"id": str(large), "text": "b"}]
            assert read()[1]["Rows"] == rows

            # A paused edit answers only its own caller, once, and commits nothing alone.
            data = b'{"id": 3, "text": "c"}\n'
            _, (grants, then) = edit.send("Edit", request, {"Rows": len(data)})
            receipts = edit.put(grants["Grants"], data)
            other = json.loads(client("auth", "--name", "default", "token", "create", "owner", "--preset", "admin"))["token"]
            stranger = Edit(connect, other, wire)
            status, refused = stranger.send("Continue", then["Continue"], receipts, {"End": 1})
            assert status == 404, refused
            assert read()[1]["Rows"] == rows
            status, wrong = edit.send("Continue", then["Continue"], receipts, {"End": 2})
            assert wrong[-1]["Failed"], wrong
            status, again = edit.send("Continue", then["Continue"], receipts, {"End": 1})
            assert status == 404, again
            assert read()[1]["Rows"] == rows
            wire.cut("refused edits")
            remove(connect, bootstrap["token"], client)
            assert "Contents" not in wire.client.list_objects_v2(Bucket=fixture.bucket), "payloads are deleted"
            wire.cut("removal")
    print("hosted edits, runs and actors: passed")


if __name__ == "__main__":
    os.environ["TL_WORKER_PYTHON"] = str(run.WORKER)
    with serve() as wire:
        exercise(wire)
