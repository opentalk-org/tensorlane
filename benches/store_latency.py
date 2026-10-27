"""Object-store round trips: workloads A-H in test mode against moto S3 behind a latency
proxy (`latency_proxy.py`) that adds RTT to every request and counts them.

    FG_BENCH_MOTO_PYTHON=<python with moto[server], waitress, boto3> \
    uv run --project python python benches/store_latency.py RTT_MS WORKLOADS REPS OUT.csv [K=N ...]

e.g. `... store_latency.py 50 ABFGCDEH 3 /tmp/latency.csv H=50 GS=20` (`K=N` sets a size of
`SIZES`: `HB` and `HBMAX` bound the bytes of each of E's blobs, drawn uniformly between them;
`HV` is a bit mask of the H workloads to run, in the order listed: 1 = H, 32 = H_10ms).
Workloads:
- A: a 1->1 op over 20k rows, first run; B: its all-hit rerun.
- C: a 1->N op (4 children) over 5k parents.
- D: a streaming call yielding 20k small records into a table.
- E: a 1->1 op writing a file blob per row (64 KB by default), 2k rows.
- F: `count(*)` and a 10k-row range query; G: one `IN` query of 1000 `_id`s and 100 point
  queries.
- H: a 1->1 op opening `H` (200) of E's blobs in shuffled order with a cold disk cache (the
  training-loader pattern); H_alt: every other one of E's blobs, in order; H_seq: E's first `H`
  blobs, in order; H_alt64 and H_seq64: the same with `batch=fg.Batch(max_items=64)`, so
  one fetch takes 64 blobs; H_10ms: H with 10 ms more per row (`time.sleep`, as a GPU op
  waits), so chunks hold about 10 rows.
- R: the harness's own ceiling: E's blob sizes as ranged GETs over E's pack files, shuffled,
  from `RP` processes of `RT` threads (plain HTTP, one connection per thread), through the
  proxy; R_moto: the same straight to moto.
- S: a streaming call over the first `S` (else `H`) rows of H's shuffled plan (`Iterable[dict]`), opening each
  row's blob in turn with a cold disk cache (a training loader reading its stream).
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

SIZES = dict(A=20000, C=5000, D=20000, E=2000, H=200, GS=100, HB=65536, HBMAX=0, HV=63, RP=4, RT=32, S=0)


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
        self.moto_url = f"http://127.0.0.1:{moto}"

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


def blob_bytes(x: int) -> int:
    lo = SIZES["HB"]
    hi = max(lo, SIZES["HBMAX"])
    return random.Random(x).randrange(lo, hi + 1) // 8 * 8


def blob(x: int, folder: str, n: int) -> pathlib.Path:
    path = pathlib.Path(folder) / f"b{x}.bin"
    path.write_bytes(x.to_bytes(8, "little") * (n // 8))
    return path


def size(b: pathlib.Path, tag: str) -> int:
    with open(b, "rb") as f:
        return len(f.read())


def size_10ms(b: pathlib.Path, tag: str) -> int:
    time.sleep(0.01)
    return size(b, tag)


def sizes(bs: list[pathlib.Path], tag: str) -> list[int]:
    return [size(b, tag) for b in bs]


READER = """
import http.client, json, sys, threading
host, port, threads = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
todo = iter(json.loads(sys.stdin.readline()))
lock = threading.Lock()
failed = []
def reader():
    conn = http.client.HTTPConnection(host, port)
    while True:
        with lock:
            r = next(todo, None)
        if r is None:
            return
        conn.request("GET", r[0], headers={"Range": f"bytes={r[1]}-{r[2] - 1}"})
        resp = conn.getresponse()
        got = resp.read()
        if len(got) != r[2] - r[1]:
            failed.append((resp.status, got[:300], r))
            return
print("ready", flush=True)
sys.stdin.readline()
ts = [threading.Thread(target=reader) for _ in range(threads)]
for t in ts:
    t.start()
for t in ts:
    t.join()
print("failed", failed[:1] if failed else "done", flush=True)
"""

SIGN = """
import boto3, sys
direct, prefix, *urls = sys.argv[1:]
c = boto3.client("s3", endpoint_url=direct, region_name="us-east-1", aws_access_key_id="fg",
                 aws_secret_access_key="fg")
keys = [(o["Key"], o["Size"]) for page in c.get_paginator("list_objects_v2").paginate(Bucket="bench", Prefix=prefix)
        for o in page.get("Contents", []) if o["Key"].endswith(".blob")]
for k, size in keys:
    signed = [boto3.client("s3", endpoint_url=u, region_name="us-east-1", aws_access_key_id="fg",
              aws_secret_access_key="fg").generate_presigned_url("get_object", Params=dict(Bucket="bench", Key=k),
              ExpiresIn=3600).removeprefix(u) for u in urls]
    print(size, *signed)
"""


def ceiling(name: str, n: int, rtt: float, row) -> None:
    """The harness's own ceiling: `n` ranged GETs of E's blob sizes over the project's pack files,
    shuffled, from `RP` processes of `RT` threads each, through the proxy and straight to moto."""
    lines = subprocess.run(
        [
            os.environ["FG_BENCH_MOTO_PYTHON"],
            "-c",
            SIGN,
            PROXY.moto_url,
            f"{name}/",
            PROXY.url,
            PROXY.moto_url,
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    packs = [(int(size), via_proxy, direct) for size, via_proxy, direct in (ln.split() for ln in lines)]
    ranges, i = [], 0
    for size, via_proxy, direct in packs:
        at = 0
        while i < n and at + blob_bytes(i) <= size:
            ranges.append((via_proxy, direct, at, at + blob_bytes(i)))
            at += blob_bytes(i)
            i += 1
    random.Random(0).shuffle(ranges)
    total = sum(r[3] - r[2] for r in ranges)
    procs, threads = SIZES["RP"], SIZES["RT"]
    for work, url, pick in (("R", PROXY.url, 0), ("R_moto", PROXY.moto_url, 1)):
        host, port = url.removeprefix("http://").split(":")
        readers = [
            subprocess.Popen(
                [sys.executable, "-c", READER, host, port, str(threads)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            for _ in range(procs)
        ]
        for k, r in enumerate(readers):
            r.stdin.write(json.dumps([(x[pick], x[2], x[3]) for x in ranges[k::procs]]) + "\n")
            r.stdin.flush()
            assert r.stdout.readline().strip() == "ready"
        PROXY.cmd(f"rtt {rtt}")

        def all_reads(readers=readers) -> None:
            for r in readers:
                r.stdin.write("\n")
                r.stdin.flush()
            for r in readers:
                line = r.stdout.readline().strip()
                assert line == "failed done", line
                r.wait()

        wall, s = timed(all_reads)
        row(
            work,
            len(ranges),
            wall,
            s,
            f"{total / 1e6 / wall:.2f} MB/s, {len(ranges) / wall:.0f} GETs/s, {procs}x{threads} connections",
        )


def load(rows: Iterable[dict], tag: str) -> Iterator[dict]:
    n = total = 0
    for r in rows:
        with open(r["b"], "rb") as f:
            total += len(f.read())
        n += 1
    yield {"id": "0", "n": n, "bytes": total}


def fetching(want: int) -> str:
    """Blob bytes per second from the run's first `.blob` GET to its last."""
    at = [t for _, t, m, path in json.loads(PROXY.cmd("log")) if m == "GET" and path.endswith(".blob")]
    span = max(at) - min(at) if len(at) > 1 else 0
    return f", {want / 1e6 / span:.2f} MB/s from the first .blob GET to the last" if span else ""


def timed(fn) -> tuple[float, dict]:
    PROXY.cmd("reset")
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t, json.loads(PROXY.cmd("stats"))


def ok(job) -> None:
    assert job.status == "succeeded", (job, getattr(job, "_error", None))


def run(p, target) -> None:
    ok(p.run(target).wait(timeout=600))


def rep(group: str, n_rep: int, rtt: float, out: csv.DictWriter, works: str) -> None:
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
    elif group == "EHRS":
        n = SIZES["E"]
        folder = pathlib.Path(TMP.name) / "src" / uuid.uuid4().hex[:8]
        folder.mkdir(parents=True)
        t = p.table("rows", [{"id": str(i), "x": i, "n": blob_bytes(i)} for i in range(n)])
        t["b"] = fg.op(blob)(t.x, folder=str(folder), n=t.n)
        PROXY.cmd(f"rtt {rtt if 'E' in works else 0}")
        wall, s = timed(lambda: run(p, t.b))
        written = sum(f.stat().st_size for f in folder.iterdir())
        row("E", n, wall, s, f"{written / 1e6 / wall:.2f} MB/s")
        if "R" in works:
            ceiling(name, n, rtt, row)
        # Blob hashes sort in no relation to the rows: the first H rows by hash are a shuffle.
        # `x` order is about the order of the blobs in the packs.
        by_row = fg.op(size)
        by_64 = fg.op(sizes, batch=fg.Batch(max_items=64))
        slow = fg.op(size_10ms)
        variants = (
            ("H", "true", "b", by_row),
            ("H_alt", "x % 2 = 0", "x", by_row),
            ("H_seq", "true", "x", by_row),
            ("H_alt64", "x % 2 = 0", "x", by_64),
            ("H_seq64", "true", "x", by_64),
            ("H_10ms", "true", "b", slow),
        )
        chosen = [v for i, v in enumerate(variants) if "H" in works and SIZES["HV"] >> i & 1]
        for work, where, order, op in chosen:
            plan = p.view(
                f"plan_{work}",
                f"SELECT _id, b, n FROM rows WHERE {where} ORDER BY {order} LIMIT {SIZES['H']}",
            )
            PROXY.cmd("rtt 0")
            run(p, plan)
            want = p.sql(f'SELECT sum(n) AS n FROM "plan_{work}"').to_pylist()[0]["n"]
            # A tag of its own per workload: no cell is a hit of an earlier workload's.
            plan["size"] = op(plan.b, tag=work)
            for f in (pathlib.Path(os.environ["XDG_CACHE_HOME"]) / "fieldgraph").rglob("blobs/*"):
                if f.is_file():
                    f.unlink()
            PROXY.cmd(f"rtt {rtt}")
            wall, s = timed(lambda plan=plan: run(p, plan.size))
            got = p.get(plan.size)
            assert len(got) == SIZES["H"] and sum(got) == want, (len(got), sum(got), want)
            row(work, SIZES["H"], wall, s, f"{want / 1e6 / wall:.2f} MB/s{fetching(want)}")
        if "S" in works:
            n_s = SIZES["S"] or SIZES["H"]
            plan = p.view("plan_S", f"SELECT _id, b, n FROM rows ORDER BY b LIMIT {n_s}")
            PROXY.cmd("rtt 0")
            run(p, plan)
            want = p.sql('SELECT sum(n) AS n FROM "plan_S"').to_pylist()[0]["n"]
            loaded = p.table("loaded", fg.op(load)(plan, tag="S"))
            for f in (pathlib.Path(os.environ["XDG_CACHE_HOME"]) / "fieldgraph").rglob("blobs/*"):
                if f.is_file():
                    f.unlink()
            PROXY.cmd(f"rtt {rtt}")
            wall, s = timed(lambda: run(p, loaded))
            got = p.sql("SELECT n, bytes FROM loaded").to_pylist()
            assert got == [{"n": n_s, "bytes": want}], (got, want)
            row("S", n_s, wall, s, f"{want / 1e6 / wall:.2f} MB/s{fetching(want)}")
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
    groups = [g for g in ("ABFG", "C", "D", "EHRS") if set(g) & set(works)]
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
                    rep(g, n_rep, rtt, out, works)
                    f.flush()
        finally:
            PROXY.close()


if __name__ == "__main__":
    main()
