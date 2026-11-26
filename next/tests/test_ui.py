"""`fg ui`: the page's data endpoints, served by the `fg` binary for the project of `p`."""

import fcntl
import http.client
import json
import os
import pathlib
import select
import subprocess
import time
import urllib.parse

import pytest

import fieldgraph as fg
from conftest import FG


def double(x: int) -> int:
    return 2 * x


def gated(x: int, gate: str) -> int:
    """Returns once the test releases its lock on `gate`."""
    with open(gate) as f:
        fcntl.flock(f, fcntl.LOCK_SH)
    return x


def halves(x: int):
    yield {"id": f"{x}a", "v": x}
    yield {"id": f"{x}b", "v": x}


def kilobyte(x: int) -> pathlib.Path:
    """A blob of 1000 bytes of its own."""
    p = pathlib.Path(os.environ.get("TMPDIR", "/tmp")) / f"fg-ui-{os.getpid()}-{x}.bin"
    p.write_bytes(f"{x:08d}".encode() * 125)
    return p


class Ui:
    """A running `fg ui` for the project of `p`, on a free port."""

    def __init__(self, p, *args):
        where = ["--cluster", p._cluster] if p._cluster else ["--store", p._runtime.store_uri]
        self.proc = subprocess.Popen(
            [str(FG), "ui", *where, "--project", p.name, "--port", "0", *args],
            env=os.environ,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        # poll, not select: this process may hold more than 1024 descriptors.
        poll = select.poll()
        poll.register(self.proc.stdout, select.POLLIN)
        assert poll.poll(60_000), "fg ui printed no URL within 60 s"
        self.url = urllib.parse.urlsplit(self.proc.stdout.readline().strip())
        self.port = self.url.port
        self.token = urllib.parse.parse_qs(self.url.query)["t"][0]

    def request(self, method, path, body=None, token=True, host=None):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        headers = {"Host": host or f"127.0.0.1:{self.port}"}
        if token:
            headers["X-Fg-Token"] = self.token
        c.request(method, path, body=json.dumps(body) if body else None, headers=headers)
        r = c.getresponse()
        data = r.read()
        c.close()
        return r.status, data

    def get(self, path):
        status, data = self.request("GET", path)
        assert status == 200, data
        return json.loads(data)

    def sql(self, query):
        status, data = self.request("POST", "/sql", {"query": query, "params": None})
        assert status == 200, data
        return json.loads(data)["rows"]

    def close(self):
        self.proc.kill()
        self.proc.wait()


@pytest.fixture
def ui(p):
    started = []

    def start(*args):
        u = Ui(p, *args)
        started.append(u)
        return u

    yield start
    for u in started:
        u.close()


def wait_for(check, what, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        v = check()
        if v:
            return v
        time.sleep(0.05)
    raise AssertionError(f"no {what} within {seconds} s")


def test_ui_serves_the_graph_a_job_ran_and_its_counters(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    t["y"] = fg.op(double)(t.x)
    first = p.run(t.y).wait()
    assert first.status == "succeeded", first._error
    u = ui()
    g = u.get("/graph?job=" + first.id)
    [table] = [b for b in g["boxes"] if b["key"] == "t"]
    [op] = [b for b in g["boxes"] if b["counters"] == "double"]
    assert (table["kind"], op["kind"]) == ("table", "op")
    assert table["rows"]
    assert {(e["from"], e["to"]) for e in g["edges"]} >= {("t", op["key"])}
    done = u.get("/progress?job=" + first.id)
    assert done["status"] == "succeeded"
    assert {k: done["ops"]["double"][k] for k in ("done", "cached")} == {"done": 5, "cached": 0}
    rerun = p.run(t.y).wait()
    again = u.get("/progress?job=" + rerun.id)
    assert {k: again["ops"]["double"][k] for k in ("done", "cached")} == {"done": 0, "cached": 5}
    t.update("0", x=100)
    edited = p.run(t.y).wait()
    after = u.get("/progress?job=" + edited.id)
    assert {k: after["ops"]["double"][k] for k in ("done", "cached")} == {"done": 1, "cached": 4}
    jobs = [j["id"] for j in u.sql("SELECT id FROM fg.jobs ORDER BY submitted")]
    assert jobs == [first.id, rerun.id, edited.id]
    assert u.get("/graph")["boxes"], "the definitions without a job"


def test_ui_graph_shows_the_op_writing_a_table_and_unstored_outputs(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    parts = fg.op(halves)(t.x)
    parts["y"] = fg.op(double)(parts.v)
    job = p.run(parts, parts.y).wait()
    assert job.status == "succeeded", job._error
    g = ui().get("/graph?job=" + job.id)
    kind = {b["key"]: b["kind"] for b in g["boxes"]}
    [split] = [b for b in g["boxes"] if b["counters"] == "halves"]
    [out] = [e["to"] for e in g["edges"] if e["from"] == split["key"]]
    assert kind[out] == "table"
    [y] = [b for b in g["boxes"] if b["counters"] == "double"]
    assert "not stored" in y["notes"]


def triple(x: int) -> int:
    return 3 * x


def test_ui_graph_without_a_job_keeps_every_job_and_marks_replaced_ops(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    t["y"] = fg.op(triple)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    boxes = {b["counters"]: b for b in ui().get("/graph")["boxes"] if b["kind"] == "op"}
    assert "replaced" in boxes["double"]["notes"]
    assert "replaced" not in boxes["triple"]["notes"]


def plus_one(x: int) -> int:
    return double(x) + 1


def test_ui_serves_the_source_of_an_op_and_what_it_reaches_from_its_jobs_code_bundle(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(plus_one)(t.x)
    job = p.run(t.y).wait()
    assert job.status == "succeeded", job._error
    u = ui()
    [o] = u.sql("SELECT reaches, defined_in_job FROM fg.ops WHERE name = 'plus_one'")
    names = ",".join(r.split("=")[0] for r in o["reaches"]) + ",numpy"
    v = u.get(f"/source?job={o['defined_in_job']}&names={urllib.parse.quote(names)}")
    assert [d["qualname"] for d in v["defs"]] == ["plus_one", "double"]
    [file] = v["files"]
    assert file.endswith("test_ui.py")
    assert "def plus_one(x: int) -> int:" in v["files"][file]


def test_ui_serves_the_bytes_on_disk_of_each_table_column_and_blob(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(300)])
    t["y"] = fg.op(double)(t.x)
    t["blob"] = fg.op(kilobyte)(t.x)
    assert p.run(t.y, t.blob).wait().status == "succeeded"
    u = ui()
    sizes = u.get("/sizes?tables=t,never_written")
    [d] = sizes["tables"].values()
    assert set(sizes["tables"]) == {"t"} and d["rows"] == 300
    assert {"id", "x", "y", "blob"} <= set(d["columns"])
    assert not [c for c in d["columns"] if c.startswith("__fg_")]
    assert d["columns"]["x"] > 0 and d["columns"]["y"] > 0
    assert d["bytes"] >= sum(d["columns"].values())
    assert d["blobs"] == {"rows": 300, "sampled": 256, "columns": {"blob": 300 * 1000}}


def test_ui_serves_every_table_and_op_cache_the_store_holds(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(20)])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    t.update("0", x=100)
    assert p.run(t.y).wait().status == "succeeded"
    u = ui()
    st = u.get("/storage")
    datasets = st["tables"]
    assert "t" in datasets and "cache:double" in datasets, list(datasets)
    table = datasets["t"]
    assert table["rows"] == 20
    assert table["on_disk"] > table["bytes"] > 0, "old versions are on disk too"
    assert datasets["cache:double"]["rows"] >= 20
    assert st["blobs"] >= 0 and st["system"] > 0


def test_ui_storage_lists_each_system_table_with_its_versions(p, ui):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    calls = ui().get("/storage")["system_tables"]["fg.calls"]
    assert calls["rows"] >= 1
    assert calls["on_disk"] >= calls["bytes"] > 0


def test_ui_samples_rows_by_position_evenly_spaced_with_the_last_row_last(p, ui):
    t = p.table("t", [{"id": f"r{i:04d}", "x": i} for i in range(1000)])
    t["y"] = fg.op(double)(t.x)
    big = p.table("big")
    for lo in range(0, 20_000, 10_000):
        big.append([{"id": f"b{i:05d}", "x": i} for i in range(lo, lo + 10_000)])
    head = p.view("head", "SELECT _id, x FROM big WHERE x >= 5000 AND x < 15000")
    assert p.run(t.y, head).wait().status == "succeeded"
    u = ui()
    got = u.get("/sample?table=t&columns=_id,y")
    assert (got["rows"], got["spaced"], len(got["sample"])) == (1000, True, 200)
    ids = [r["_id"] for r in got["sample"]]
    assert ids[0] == "r0000" and ids[-1] == "r0999" and ids == sorted(set(ids))
    assert all(r["y"] == 2 * int(r["_id"][1:]) for r in got["sample"])
    assert set(got["sample"][0]) == {"_id", "y"}
    view = u.get("/sample?table=head")
    assert (view["rows"], view["spaced"]) == (None, False), "a view kept as references"
    assert len(view["sample"]) == 200 and all(5000 <= r["x"] < 15000 for r in view["sample"])
    assert u.get("/sample?table=never_written") is None


def test_ui_counters_are_live_while_a_job_runs(p, ui, tmp_path):
    gate = tmp_path / "gate"
    gate.write_text("")
    t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
    t["y"] = fg.op(double)(t.x)
    # Another table's op holds the job open after `double` has committed its rows; a worker
    # of its own leaves `double` the default one.
    held = p.table("held", [{"id": "a", "x": 1}])
    hold = fg.op(gated)
    p.worker("held", ops=[hold])
    held["y"] = hold(held.x, gate=str(gate))
    u = ui()
    with open(gate) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        j = p.run(t.y, held.y)

        def live():
            v = u.get("/progress?job=" + j.id)
            return v if v["ops"].get("double", {}).get("done") == 5 else None

        v = wait_for(live, "counters of the running job")
        assert v["status"] == "running"
        fcntl.flock(lock, fcntl.LOCK_UN)
    assert j.wait(60).status == "succeeded", j._error
    assert u.get("/progress?job=" + j.id)["ops"]["gated"]["done"] == 1


def test_ui_answers_only_requests_with_its_token_and_host(p, ui):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    u = ui()
    assert u.url.hostname == "127.0.0.1"
    assert u.request("GET", "/graph", token=False)[0] == 403
    assert u.request("GET", "/graph", host="evil.example:80")[0] == 403
    assert u.request("GET", "/", token=False)[0] == 403
    status, page = u.request("GET", "/?t=" + u.token, token=False)
    assert status == 200 and b"<title>Fieldgraph</title>" in page
    status, script = u.request("GET", "/elk.js", token=False)
    assert status == 200 and b"ELK" in script
    assert u.request("GET", "/elk.js", token=False, host="evil.example:80")[0] == 403
    assert u.request("GET", "/nothing")[0] == 404


def test_ui_listening_beyond_loopback_answers_any_host_with_the_token(p, ui):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    p.run(t.y).wait()
    u = ui("--listen", "0.0.0.0")
    assert u.url.hostname not in ("127.0.0.1", "0.0.0.0"), u.url
    assert u.request("GET", "/graph", host=f"{u.url.hostname}:{u.port}")[0] == 200
    assert u.request("GET", "/graph", host="10.1.2.3:80")[0] == 200
    assert u.request("GET", "/graph", token=False, host="10.1.2.3:80")[0] == 403


def test_graph_groups_preserve_invocation_ids_and_parentage(p, ui):
    twice = fg.op(double)

    @fg.graph
    def stage(column):
        return twice(column)

    @fg.graph
    def pipeline(table):
        return stage(table.x), stage(table.y)

    docs = p.table("group_inputs", [{"id": "a", "x": 2, "y": 3}])
    docs["a"], docs["b"] = pipeline(docs)
    job = p.run(docs.a, docs.b).wait()
    assert job.status == "succeeded"
    graph = ui().get(f"/graph?job={job.id}")
    groups = graph["groups"]
    outer = next(group for group in groups if group["name"].endswith("pipeline"))
    stages = [group for group in groups if group["name"].endswith("stage")]
    assert len(stages) == 2
    assert stages[0]["id"] != stages[1]["id"]
    assert all(group["parent"] == outer["id"] for group in stages)
    assert set(stages[0]["members"]).isdisjoint(stages[1]["members"])
    assert set(outer["members"]) == set(stages[0]["members"]) | set(stages[1]["members"])
