"""Sequential round trips of each local row of docs/requests.md shipped by MVP 2, through a 150 ms
proxy in front of the store: measured `(t₁₅₀ − t₀) / 150 ms` ≤ the row's RTT target + 0.5."""

import itertools
import re
import uuid
from pathlib import Path

import fieldgraph as fg
import pytest
import baselines
from _kit import client, record, rtts, s3, s3_env  # noqa: F401
from baselines import Plain

pytestmark = pytest.mark.speed
N = itertools.count(1000)


def f(x: int) -> int:
    return x + 1


def g(y: int) -> int:
    return y * 2


def targets(row: str) -> tuple[float, float]:
    """Row `row`'s RTT target, and its plain script's RTTs."""
    doc = (Path(__file__).parents[2] / "docs/requests.md").read_text()
    cells = re.search(rf"^\| `{re.escape(row)}` \|(.*)$", doc, re.M).group(1).split("|")
    return float(cells[3].split("/")[1].split()[0]), float(cells[0].split("·")[1])


def rows(base: int, n: int = 100) -> list[dict]:
    return [{"id": f"k{i}", "x": base + i} for i in range(n)]


def table(p, name: str, base: int, chain: bool = False):
    """`name` with stored `y = f(x)` (and `z = g(y)` for a chain), not yet run."""
    t = p.table(name, rows(base))
    t["y"] = fg.op(f)(t.x)
    if chain:
        t["z"] = fg.op(g)(t.y)
    return t


CASES = {
    # row: (setup(p) -> state, action(p, state))
    "table.create": (lambda p: f"t{next(N)}", lambda p, name: p.table(name, rows(0))),
    "edit.append": (lambda p: next(N), lambda p, i: p.table("t").append([{"id": f"a{i}", "x": i}])),
    "edit.update": (lambda p: next(N), lambda p, i: p.table("t").update("k5", x=i)),
    "edit.delete": (lambda p: p.table("t").append([{"id": f"d{(i := next(N))}", "x": i}]) or i,
                    lambda p, i: p.table("t").delete(f"d{i}")),
    "table.sync": (lambda p: next(N), lambda p, i: p.table("t", rows(i))),
    "table.same": (lambda p: p.table("t", rows(7)), lambda p, _: p.table("t", rows(7))),
    "run.cold": (lambda p: table(p, f"c{(i := next(N))}", i), lambda p, t: p.run(t).wait()),
    "run.chain": (lambda p: table(p, f"c{(i := next(N))}", i, True), lambda p, t: p.run(t).wait()),
    "run.warm": (lambda p: table(p, "t", 0), lambda p, t: p.run(t).wait()),
    "sql.small": (lambda p: None, lambda p, _: p.sql("SELECT x, y FROM t").to_arrow()),
    "sql.id": (lambda p: None, lambda p, _: p.sql("SELECT y FROM t WHERE _id = 'k5'").to_arrow()),
    "get": (lambda p: p.table("t"), lambda p, t: p.get(t.y)),
}


@pytest.mark.parametrize("row", CASES)
def test_round_trips_match_requests_md(row, s3, monkeypatch, tmp_path):  # noqa: F811
    s3_env(monkeypatch, s3, tmp_path)
    bucket = uuid.uuid4().hex[:12]
    s3.delay = 0.0
    client(s3).create_bucket(Bucket=bucket)
    p = fg.project("speed", store=f"s3://{bucket}/p")
    p.run(table(p, "t", 0)).wait()
    setup, act = CASES[row]
    state, (want, plain) = {}, targets(f"{row}.local")
    measured = rtts(s3, lambda: act(p, state["s"]), setup=lambda: state.update(s=setup(p)))
    script = Plain(client(s3), bucket, str(tmp_path / "plain.db"))
    ran = rtts(s3, lambda: baselines.ROWS[row](script)) if row in baselines.ROWS else 0.0
    record(f"rtt {row}.local", measured, want, unit="RTT", plain=round(ran, 2), plain_doc=plain)
    assert ran <= plain + 0.5, f"{row}: the plain script took {ran:.2f} RTT, requests.md says {plain}"
    assert measured <= want + 0.5, f"{row}.local: {measured:.2f} RTT > {want} + 0.5"
