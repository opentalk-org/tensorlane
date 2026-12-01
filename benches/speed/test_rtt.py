"""Sequential round trips of each local row of docs/requests.md shipped by MVP 2, through a 150 ms
proxy in front of the store: measured `(t₁₅₀ − t₀) / 150 ms` ≤ the row's RTT target + 0.5."""

import itertools
import re
import uuid
from pathlib import Path

import pytest
from _kit import client, record, rtts, s3, s3_env  # noqa: F401
from baselines import ROWS, Plain

import fieldgraph as fg

pytestmark, N = pytest.mark.speed, itertools.count(1000)


def f(x: int) -> int:
    return x + 1


def g(y: int) -> int:
    return y * 2


def cells(row: str) -> list[str]:
    """Row `row`'s cells in requests.md."""
    doc = (Path(__file__).parents[2] / "docs/requests.md").read_text()
    return re.search(rf"^\| `{re.escape(row)}` \|(.*)$", doc, re.MULTILINE).group(1).split("|")


def targets(row: str) -> tuple[float, float]:
    """Row `row`'s RTT target, and its plain script's RTTs."""
    c = cells(row)
    return float(c[3].split("/")[1].split()[0]), float(c[0].split("·")[1])


def append(p, id_: str) -> str:
    return p.table("t").append([{"id": id_, "x": 1}]) or id_


def rows(base: int, n: int = 100) -> list[dict]:
    return [{"id": f"k{i}", "x": base + i} for i in range(n)]


def table(p, name: str, base: int, chain: bool = False):
    """`name` with stored `y = f(x)` (and `z = g(y)` for a chain), not yet run."""
    t = p.table(name, rows(base))
    t["y"] = fg.op(f)(t.x)
    if chain:
        t["z"] = fg.op(g)(t.y)
    return t


CASES = {  # row: (setup(p) -> state, action(p, state))
    "table.create": (lambda p: f"t{next(N)}", lambda p, name: p.table(name, rows(0))),
    "edit.append": (lambda p: next(N), lambda p, i: append(p, f"a{i}")),
    "edit.update": (lambda p: next(N), lambda p, i: p.table("t").update("k5", x=i)),
    "edit.delete": (lambda p: append(p, f"d{next(N)}"), lambda p, id_: p.table("t").delete(id_)),
    "table.sync": (lambda p: next(N), lambda p, i: p.table("t", rows(i))),
    "table.same": (lambda p: p.table("t", rows(7)), lambda p, _: p.table("t", rows(7))),
    "run.cold": (lambda p: table(p, f"c{(i := next(N))}", i), lambda p, t: p.run(t).wait()),
    "run.chain": (lambda p: table(p, f"c{(i := next(N))}", i, True), lambda p, t: p.run(t).wait()),
    "run.warm": (lambda p: table(p, "t", 0), lambda p, t: p.run(t).wait()),
    "sql.small": (lambda p: None, lambda p, _: p.sql("SELECT x, y FROM t").to_arrow()),
    "sql.id": (lambda p: None, lambda p, _: p.sql("SELECT y FROM t WHERE _id = 'k5'").to_arrow()),
    "get": (lambda p: p.table("t"), lambda p, t: p.get(t.y)),
}


def round_trips(row: str, case, proxy, monkeypatch, tmp_path, plain=ROWS, check: str = "", **notes) -> None:
    """Records `row.local`'s RTTs (0 with the error when the case raises), then holds them to the doc.
    A `+ interval` row (a live job never ends, so its rounds commit at the interval) runs at 20 ms,
    which `rtts` cancels with the rest of the compute."""
    s3_env(monkeypatch, proxy, tmp_path)
    if "interval" in cells(f"{row}.local")[3]:
        monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "20")
    proxy.delay, bucket = 0.0, uuid.uuid4().hex[:12]
    client(proxy).create_bucket(Bucket=bucket)
    (setup, act), state, (want, doc) = case, {}, targets(f"{row}.local")
    check, store = check or f"rtt {row}.local", f"s3://{bucket}/p"
    monkeypatch.setenv("FG_SPEED_STORE", store)  # for cases that reopen the project
    try:
        p = fg.project("speed", store=store)
        p.run(table(p, "t", 0)).wait()
        measured = rtts(proxy, lambda: act(p, state["s"]), setup=lambda: state.update(s=setup(p)))
    except Exception as e:
        record(check, 0, 1, unit="RTT", error=repr(e)[:300])
        raise
    script = Plain(client(proxy), bucket, str(tmp_path / "plain.db"))
    ran = rtts(proxy, lambda: plain[row](script)) if row in plain else 0.0
    notes.update(unit="RTT target / measured (both at least 0.5)", rtts=round(measured, 2), plain_doc=doc)
    record(check, max(want, 0.5), max(measured, 0.5), plain=round(ran, 2), **notes)
    assert ran <= doc + 0.5, f"{row}: the plain script took {ran:.2f} RTT, requests.md says {doc}"
    assert measured <= want + 0.5, f"{row}.local: {measured:.2f} RTT > {want} + 0.5"


@pytest.mark.parametrize("row", CASES)
def test_round_trips_match_requests_md(row, s3, monkeypatch, tmp_path):  # noqa: F811
    round_trips(row, CASES[row], s3, monkeypatch, tmp_path)
