"""Object-store round trips: workloads A-H in test mode against moto S3 behind a latency
proxy (`latency_proxy.py`) that adds RTT to every request and counts them.

    FG_BENCH_MOTO_PYTHON=<python with moto[server], waitress, boto3> \
    uv run --project python python benches/store_latency.py RTT_MS WORKLOADS REPS OUT.csv [K=N ...]

e.g. `... store_latency.py 50 ABFGCDEH 3 /tmp/latency.csv H=50 GS=20` (`K=N` sets a size of
`SIZES`). Workloads:
- A: a 1->1 op over 20k rows, first run; B: its all-hit rerun.
- C: a 1->N op (4 children) over 5k parents.
- D: a streaming call yielding 20k small records into a table.
- E: a 1->1 op writing a 64 KB file blob per row, 2k rows.
- F: `count(*)` and a 10k-row range query; G: one `IN` query of 1000 `_id`s and 100 point
  queries.
- H: a 1->1 op opening 200 of E's blobs in shuffled order with a cold disk cache (the
  training-loader pattern); H_alt: every other one of E's blobs, in order; H_seq: E's first
  200 blobs, in order; H_alt64 and H_seq64: the same with `batch=fg.Batch(max_items=64)`, so
  one fetch takes 64 blobs.
Each run prints one line and appends a CSV row: wall time, items/s, requests, the requests
issued back to back (`requests * RTT / wall`: about 1 means one request in flight).
`FG_BENCH_LOG_DIR` keeps each run's request log (`[conn, time, method, path]`) there.
"""

import csv
import json
import os
import pathlib
import random
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Iterable, Iterator

HERE = pathlib.Path(__file__).resolve().parent
TMP = tempfile.TemporaryDirectory(prefix="fg-latency-")
os.environ["XDG_CACHE_HOME"] = os.path.join(TMP.name, "xdg")

MOTO = """
import sys, threading, logging, time
import boto3
from moto.s3 import models
from moto.server import DomainDispatcherApplication, create_backend_app
from waitress import serve
port = int(sys.argv[1])
# moto copies an object's whole value for each ranged GET (64 ms for 128 MB); keep the
# bytes, so a ranged read costs what it does on S3.
value = models.FakeKey.value
def get(key):
    if "_fg_value" not in key.__dict__:
        key.__dict__["_fg_value"] = value.fget(key)
    return key.__dict__["_fg_value"]
def put(key, new):
    key.__dict__.pop("_fg_value", None)
    value.fset(key, new)
models.FakeKey.value = property(get, put)
logging.getLogger("waitress").setLevel(logging.ERROR)
app = DomainDispatcherApplication(create_backend_app)
# waitress keeps HTTP/1.1 connections alive; werkzeug closes each one. Past waitress's default
# of 100 open connections, a request waits for the client's 30 s timeout.
threading.Thread(target=serve, args=(app,), daemon=True,
                 kwargs=dict(host="127.0.0.1", port=port, threads=16, channel_timeout=600,
                 connection_limit=1000)).start()
for _ in range(200):
    try:
        boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", aws_access_key_id="fg",
                     aws_secret_access_key="fg", region_name="us-east-1").create_bucket(Bucket="bench")
        break
    except Exception:
        time.sleep(0.05)
print("moto up", flush=True)
threading.Event().wait()
"""

SIZES = dict(A=20000, C=5000, D=20000, E=2000, H=200, GS=100)


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def started(argv: list[str], ready: str) -> subprocess.Popen:
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, text=True)
    line = proc.stdout.readline()
    assert ready in line, line
    return proc


class Proxy:
    def __init__(self) -> None:
        moto_python = os.environ.get("FG_BENCH_MOTO_PYTHON")
        assert moto_python, "set FG_BENCH_MOTO_PYTHON to a Python with moto[server], waitress and boto3"
        moto, port, ctl = free_port(), free_port(), free_port()
        self.procs = [started([moto_python, "-c", MOTO, str(moto)], "moto up")]
        self.procs.append(
            started(
                [sys.executable, str(HERE / "latency_proxy.py"), str(port), str(moto), str(ctl)], "proxy up"
            )
        )
        self.ctl = socket.create_connection(("127.0.0.1", ctl)).makefile("rw")
        self.url = f"http://127.0.0.1:{port}"

    def cmd(self, c: str) -> str:
        self.ctl.write(c + "\n")
        self.ctl.flush()
        return self.ctl.readline().strip()

    def close(self) -> None:
        for p in self.procs:
            p.kill()


PROXY = Proxy()
os.environ.update(
    AWS_ACCESS_KEY_ID="fg",
    AWS_SECRET_ACCESS_KEY="fg",
    AWS_REGION="us-east-1",
    AWS_ALLOW_HTTP="true",
    AWS_ENDPOINT_URL=PROXY.url,
)

import fieldgraph as fg  # noqa: E402


def inc(x: int) -> int:
    return x + 1


def kids(x: int) -> Iterator[dict]:
    for k in range(4):
        yield {"id": f"{x}-{k}", "v": x * 4 + k}


def train(rows: Iterable[dict], n: int) -> Iterator[dict]:
    for _ in rows:
        pass
    t0 = time.time()
    for i in range(n):
        yield {"id": f"s{i}", "step": i, "time": t0 + i * 1e-3, "value": float(i % 97)}


def blob(x: int, folder: str) -> pathlib.Path:
    path = pathlib.Path(folder) / f"b{x}.bin"
    path.write_bytes(x.to_bytes(8, "little") * 8192)
    return path


def size(b: pathlib.Path, tag: str) -> int:
    with open(b, "rb") as f:
        return len(f.read())


def sizes(bs: list[pathlib.Path], tag: str) -> list[int]:
    return [size(b, tag) for b in bs]


def timed(fn) -> tuple[float, dict]:
    PROXY.cmd("reset")
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t, json.loads(PROXY.cmd("stats"))


def ok(job) -> None:
    assert job.status == "succeeded", (job, getattr(job, "_error", None))


def run(p, target) -> None:
    ok(p.run(target).wait(timeout=600))


def rep(group: str, n_rep: int, rtt: float, out: csv.DictWriter) -> None:
    def row(work: str, items: int, wall: float, s: dict, extra: str = "") -> None:
        r = dict(
            rtt_ms=rtt,
            workload=work,
            rep=n_rep,
            items=items,
            wall_s=round(wall, 4),
            items_per_s=round(items / wall, 1) if items else "",
            requests=s["requests"],
            back_to_back=round(s["requests"] * rtt / 1000 / wall, 2),
            methods=json.dumps(s["methods"]),
            up_mb=round(s["up_bytes"] / 1e6, 2),
            down_mb=round(s["down_bytes"] / 1e6, 2),
            extra=extra,
        )
        out.writerow(r)
        if logs := os.environ.get("FG_BENCH_LOG_DIR"):
            pathlib.Path(logs, f"{work}_{rtt:g}_{n_rep}.json").write_text(PROXY.cmd("log"))
        print(
            f"{work:<9} rtt {rtt:>5g} ms  {wall:>8.3f} s  {r['items_per_s']:>10} items/s  "
            f"{s['requests']:>6} requests  back to back {r['back_to_back']:>5}  {extra}",
            flush=True,
        )

    PROXY.cmd("rtt 0")
    name = f"lat{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://bench/{name}")
    if group == "ABFG":
        n = SIZES["A"]
        t = p.table("nums", [{"id": str(i), "x": i} for i in range(n)])
        t["y"] = fg.op(inc, batch=None)(t.x)
        PROXY.cmd(f"rtt {rtt}")
        wall, s = timed(lambda: run(p, t.y))
        row("A", n, wall, s)
        wall, s = timed(lambda: run(p, t.y))
        row("B", n, wall, s)
        res: dict = {}
        wall, s = timed(lambda: res.update(c=p.sql("SELECT count(*) AS n FROM nums").to_pylist()))
        assert res["c"] == [{"n": n}], res
        row("F_count", 0, wall, s, f"{wall * 1000:.1f} ms")
        lo = n // 4
        q = f"SELECT x, y FROM nums WHERE x >= {lo} AND x < {lo + 10000}"
        wall, s = timed(lambda: res.update(r=p.sql(q).to_arrow().num_rows))
        row("F_range", res["r"], wall, s, f"{wall * 1000:.1f} ms")
        ids = random.Random(n_rep).sample(range(n), 1000)
        q = "SELECT _id, y FROM nums WHERE _id IN (" + ",".join(f"'{i}'" for i in ids) + ")"
        wall, s = timed(lambda: res.update(r=p.sql(q).to_arrow().num_rows))
        assert res["r"] == 1000, res
        row("G_in1000", 1000, wall, s, f"{wall * 1000:.1f} ms")
        one = ids[: SIZES["GS"]]

        def singles() -> None:
            for i in one:
                assert p.sql("SELECT y FROM nums WHERE _id = ?", [str(i)]).to_pylist() == [{"y": i + 1}]

        wall, s = timed(singles)
        row("G_single", len(one), wall, s, f"{wall * 1000 / len(one):.1f} ms/query")
    elif group == "C":
        n = SIZES["C"]
        t = p.table("parents", [{"id": str(i), "x": i} for i in range(n)])
        ch = fg.op(kids)(t.x)
        PROXY.cmd(f"rtt {rtt}")
        wall, s = timed(lambda: run(p, ch))
        row("C", 4 * n, wall, s, f"{n} parents")
    elif group == "D":
        n = SIZES["D"]
        seed = p.table("seed", [{"id": "0", "x": 0}])
        m = p.table("metrics", fg.op(train)(seed, n=n))
        PROXY.cmd(f"rtt {rtt}")
        wall, s = timed(lambda: run(p, m))
        row("D", n, wall, s)
    elif group == "EH":
        n = SIZES["E"]
        folder = pathlib.Path(TMP.name) / "src" / uuid.uuid4().hex[:8]
        folder.mkdir(parents=True)
        t = p.table("rows", [{"id": str(i), "x": i} for i in range(n)])
        t["b"] = fg.op(blob)(t.x, folder=str(folder))
        PROXY.cmd(f"rtt {rtt}")
        wall, s = timed(lambda: run(p, t.b))
        row("E", n, wall, s, f"{n * 65536 / 1e6 / wall:.2f} MB/s")
        # Blob hashes sort in no relation to the rows: the first H rows by hash are a shuffle.
        # `x` order is about the order of the blobs in the packs.
        by_row = fg.op(size)
        by_64 = fg.op(sizes, batch=fg.Batch(max_items=64))
        for work, where, order, op in (
            ("H", "true", "b", by_row),
            ("H_alt", "x % 2 = 0", "x", by_row),
            ("H_seq", "true", "x", by_row),
            ("H_alt64", "x % 2 = 0", "x", by_64),
            ("H_seq64", "true", "x", by_64),
        ):
            plan = p.view(
                f"plan_{work}", f"SELECT _id, b FROM rows WHERE {where} ORDER BY {order} LIMIT {SIZES['H']}"
            )
            PROXY.cmd("rtt 0")
            run(p, plan)
            # A tag of its own per workload: no cell is a hit of an earlier workload's.
            plan["size"] = op(plan.b, tag=work)
            for f in (pathlib.Path(os.environ["XDG_CACHE_HOME"]) / "fieldgraph").rglob("blobs/*"):
                if f.is_file():
                    f.unlink()
            PROXY.cmd(f"rtt {rtt}")
            wall, s = timed(lambda plan=plan: run(p, plan.size))
            got = p.get(plan.size)
            assert len(got) == SIZES["H"] and set(got) == {65536}, got[:5]
            row(work, SIZES["H"], wall, s, f"{SIZES['H'] * 65536 / 1e6 / wall:.2f} MB/s")
        for f in folder.iterdir():
            f.unlink()
    else:
        raise SystemExit(f"unknown workload group {group!r}")


def main() -> None:
    rtt = float(sys.argv[1])
    works = sys.argv[2]
    reps = int(sys.argv[3])
    path = pathlib.Path(sys.argv[4])
    for kv in sys.argv[5:]:
        k, v = kv.split("=")
        SIZES[k] = int(v)
    groups = [g for g in ("ABFG", "C", "D", "EH") if set(g) & set(works)]
    new = not path.exists()
    with open(path, "a", newline="") as f:
        out = csv.DictWriter(
            f,
            [
                "rtt_ms",
                "workload",
                "rep",
                "items",
                "wall_s",
                "items_per_s",
                "requests",
                "back_to_back",
                "methods",
                "up_mb",
                "down_mb",
                "extra",
            ],
        )
        if new:
            out.writeheader()
        try:
            for n_rep in range(reps):
                for g in groups:
                    rep(g, n_rep, rtt, out)
                    f.flush()
        finally:
            PROXY.close()


if __name__ == "__main__":
    main()
