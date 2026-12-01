"""Request scaling (docs/tests.md "Request matrix"): every shape of tests/test_requests_matrix.py, in
embed and cluster mode, at n and 10n, n = the matrix's input × 100. n scales `t`'s rows, the actor's
calls, the source's rows, the loop's policies, the follow append and the blob count; `s` keeps 10 rows
(`below` and `matches` read it once per row of `t`) and `value` has no input. Each size runs on its own
bucket, store and disk cache.

A size's rounds are the most `fg.versions` rows its action added to one table under a job. Rounds
that commit only `fg.calls` records (a system table) are not listed there, so they allow nothing.
Above n, a size may add only the PUTs requests.md gives each extra round of its shape (`ROUND`)."""

from collections.abc import Iterator

import pytest
from test_requests_matrix import HOLD, SHAPES, Matrix, detail, explorer, fmt, head, minimum, run

import fieldgraph as fg

N = 100 * 100  # rows at n
LATENCY = 0.15
# requests.md "Shape matrix": the PUTs of one round of each shape, as (its data files or cell runs,
# its manifests or edit-log objects, `fg.calls` records), and the PUTs its action makes once (`ONCE`:
# the bundle a run ships, the follow append's fragment and manifest). Together they are the row's P.
ROUND = {
    "row": (1, 0, 2),  # D1: a cell-only table's edits ride the records manifest
    "expand": (1, 1, 2),
    "reduce": (0, 0, 2),  # the value rides the records manifest
    "stream": (1, 1, 2),
    "row_stream": (1, 0, 2),
    "expand_stream": (1, 1, 2),
    "value": (0, 0, 2),
    "source": (1, 1, 2),
    "actor": (1, 1, 2),
    "loop": (2, 2, 2),
    "set_view": (1, 1, 0),
    "row_view": (1, 1, 0),  # the cell run, then the round in the edit log
    "live_join": (1, 1, 0),
    "follow": (1, 0, 2),
    "by": (2, 1, 2),
    "ranks": (1, 1, 2),
    "batch": (1, 0, 2),
    "blobs": (1, 0, 2),
}
ONCE = {"row": 1, "row_stream": 1, "batch": 1, "blobs": 1, "reduce": 1, "value": 1, "actor": 1, "follow": 2}
ROUND_RTT = 2  # requests.md `part.durable.local`: data PUT 1 → round PUT 1


def learner(samples: Iterator[dict], stop: int) -> Iterator[dict]:
    """The matrix's learner, ending after `stop` policies."""
    yield {"id": "p0", "w": 0}
    for seen, _ in enumerate(samples, 1):
        if seen % 2 == 0:
            yield {"id": f"p{seen // 2}", "w": seen // 2}
            if seen // 2 >= stop:
                return


def loop(m):
    samples = m.p.table("samples")
    m.p.table("policy", fg.op(learner)(samples, 3 * m.rows // 100))
    return run(m.p, m.p.table("samples", fg.op(explorer)(m.p.table("policy"))))


def blobs(m):
    """`3 · rows / 100` distinct 64 B blobs: 10n's fit one 256 KiB read block, so reads count rows."""
    paths = []
    for i in range(3 * m.rows // 100):
        paths.append(m.tmp / f"blob{i}")
        paths[-1].write_bytes(i.to_bytes(8, "little") * 8)
    b = m.p.table("b", [{"id": str(i), "f": path} for i, path in enumerate(paths)])
    b["head"] = fg.op(head)(b.f)
    return run(m.p, b.head)


BUILDS = SHAPES | {"loop": loop, "blobs": blobs}


def versions(m) -> dict[str, int]:
    q = "SELECT table_name, count(*) AS n FROM fg.versions WHERE job IS NOT NULL GROUP BY table_name"
    return {r["table_name"]: r["n"] for r in m.p.sql(q).to_pylist()}


def measure(shape: str, mode: str, rows: int, hold: float, s3, tmp_path, monkeypatch) -> tuple:
    """`shape` at `rows` on a fresh store, store requests held `hold` s: its counts, round trips,
    rounds, wall time and store log."""
    tmp = tmp_path / f"n{rows}-h{round(hold * 1000)}"
    tmp.mkdir()
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp / "cache"))  # the disk cache is per project name
    m = Matrix(mode, s3, tmp, monkeypatch, "1000" if shape == "follow" else "3600000", rows=rows, pad=0)
    before = {}

    def build(m):
        act = BUILDS[shape](m)
        before.update(versions(m))
        return act

    try:
        got, rtt, log, _, wall = m.measure(build, hold)
        after = versions(m)
    finally:
        m.close()
        m.p._conn.close()
    rounds = max((n - before.get(t, 0) for t, n in after.items()), default=0)
    print(f"shape.{shape} {mode} {rows} rows, {hold} s: {fmt(got)} RTT {rtt}, {rounds} rounds, {wall:.2f} s")
    return got, rtt, rounds, wall, log


def per_round(shape: str, mode: str) -> int:
    """The P of one more round of `shape`, checked against its requests.md row."""
    p = minimum(shape, mode == "cluster")[0]["P"]
    assert ONCE.get(shape, 0) + sum(ROUND[shape]) == p, f"shape.{shape}: ROUND and ONCE disagree with P{p}"
    return sum(ROUND[shape])


@pytest.mark.parametrize("mode", ["embed", "cluster"])
@pytest.mark.parametrize("shape", list(SHAPES))
def test_requests_scale_with_rounds_not_rows(shape, mode, s3, tmp_path, monkeypatch):
    each = per_round(shape, mode)
    (small, rtt, rounds, _, _), (big, big_rtt, big_rounds, _, log) = (
        measure(shape, mode, rows, HOLD, s3, tmp_path, monkeypatch) for rows in (N, 10 * N)
    )
    extra = max(0, big_rounds - rounds)
    allowed = small | {"P": small["P"] + extra * each}
    over = {k: big[k] - allowed[k] for k in "GPHLD" if big[k] > allowed[k]}
    line = (
        f"shape.{shape} {mode}: n {fmt(small)} RTT {rtt}, 10n {fmt(big)} RTT {big_rtt}; "
        f"{extra} extra rounds allow P{extra * each}"
    )
    assert not over, f"{line}: 10n is over by {over}" + detail(log)
    assert big["C"] == small["C"], f"{line}: client requests grew"
    assert big_rtt == rtt, f"{line}: sequential round trips changed" + detail(log)


@pytest.mark.parametrize("mode", ["embed", "cluster"])
@pytest.mark.parametrize("shape", list(SHAPES))
def test_round_trips_at_150ms_scale_with_rounds_not_rows(shape, mode, s3, tmp_path, monkeypatch):
    runs = {
        (hold, rows): measure(shape, mode, rows, hold, s3, tmp_path, monkeypatch)
        for hold in (0.0, LATENCY)
        for rows in (N, 10 * N)
    }
    wall = {k: r[3] for k, r in runs.items()}
    extra = max(0, runs[LATENCY, 10 * N][2] - runs[LATENCY, N][2])
    slower, grew = wall[LATENCY, 10 * N] - wall[LATENCY, N], wall[0.0, 10 * N] - wall[0.0, N]
    budget = extra * ROUND_RTT * LATENCY + grew * 1.2
    assert slower <= budget, (
        f"shape.{shape} {mode}: 10n is {slower:.2f} s slower than n at 150 ms, over {budget:.2f} s "
        f"({extra} extra rounds × {ROUND_RTT} RTT × 150 ms + 1.2 × {grew:.2f} s at 0 ms)"
    )
