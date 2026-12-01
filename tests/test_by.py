"""`by=`: one chain per key bucket, each continuing and rewinding on its own (core-model §5)."""

import dataclasses
import os
from collections.abc import Iterator

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(4)


@dataclasses.dataclass
class Sums:
    by_key: dict


FRESH = Sums({})


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def sums(rows: Iterator[dict], log: str, die: str = "", state: Sums = FRESH) -> Iterator[dict | Sums]:
    """Running sum per key; logs `pid:id` per row read and checkpoints after every row."""
    acc = dict(state.by_key)
    for r in rows:
        note(log, f"{os.getpid()}:{r['id']}")
        if r["id"] == die and not os.path.exists(log + ".died"):
            note(log + ".died", "x")
            os._exit(9)
        acc[r["k"]] = acc.get(r["k"], 0) + r["x"]
        yield {"id": f"s{r['id']}", "k": r["k"], "s": acc[r["k"]]}
        yield Sums(dict(acc))


def rows(n: int, keys: str = "abc") -> list[dict]:
    return [{"id": str(i), "k": keys[i % len(keys)], "x": i} for i in range(n)]


def vals(p, q: str) -> list:
    return [tuple(r.values()) for r in p.sql(q).to_pylist()]


def ok(job):
    assert job.wait(60).status == "succeeded", job.status
    return job


def expected(t: list[dict]) -> list[tuple]:
    acc: dict = {}
    out = []
    for r in t:
        acc[r["k"]] = acc.get(r["k"], 0) + r["x"]
        out.append((r["k"], acc[r["k"]]))
    return out


def read_ids(log: str) -> list[str]:
    return [line.split(":")[1] for line in lines(log)]


def test_by_routes_each_key_to_one_call_and_reads_in_table_order(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(30))
    o = p.table("o", fg.op(sums, by="k", resume="state")(t, log))
    ok(p.run(o))
    assert vals(p, "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos") == expected(rows(30))
    pids: dict = {}
    for ln in lines(log):
        pid, i = ln.split(":")
        pids.setdefault(rows(30)[int(i)]["k"], set()).add(pid)
    assert sorted(pids) == ["a", "b", "c"] and all(len(v) == 1 for v in pids.values()), "one call per key"


def test_by_append_continues_each_bucket_from_its_last_link(p, tmp_path, store):
    log = str(tmp_path / "log")
    t = p.table("t", rows(9))
    o = p.table("o", fg.op(sums, by="k", resume="state")(t, log))
    ok(p.run(o))
    t.append(rows(12)[9:])
    ok(p.run(o))
    assert sorted(read_ids(log)[9:], key=int) == ["9", "10", "11"], "each bucket reads only new rows"
    q = fg.project(p.name + "f", store=str(store) + "f")
    q.table("t", rows(12))
    ok(q.run(q.table("o", fg.op(sums, by="k", resume="state")(q.table("t"), str(tmp_path / "f")))))
    query = "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos"
    assert vals(p, query) == vals(q, query), "the continued buckets equal a fresh run"


def test_delete_restarts_only_its_bucket(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(30))
    o = p.table("o", fg.op(sums, by="k", resume="state")(t, log))
    ok(p.run(o))
    before = len(lines(log))
    t.delete("4")  # key "b"
    ok(p.run(o))
    reread = read_ids(log)[before:]
    assert reread and all(rows(30)[int(i)]["k"] == "b" for i in reread), reread
    assert "1" not in reread, "only rows after the deleted one are read again"
    left = [r for r in rows(30) if r["id"] != "4"]
    assert vals(p, "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos") == expected(left)


def test_buckets_move_with_their_state_when_a_process_dies(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", rows(30))
    op = fg.op(sums, by="k", resume="state")
    o = p.table("o", op(t, log, "13"))
    p.worker("w", ops=[op], count=2)
    ok(p.run(o))
    assert vals(p, "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos") == expected(rows(30))
    keys = vals(p, "SELECT call_key FROM fg.calls WHERE op = 'sums' ORDER BY call_key")
    assert keys, "fg.calls records the bucket calls"
    p.worker("w", ops=[op], count=3)
    job = ok(p.run(o))
    ran = vals(p, f"SELECT count(*) FROM fg.calls WHERE op = 'sums' AND job = '{job.id}'")
    assert ran == [(0,)], "bucket keys do not depend on count: the count=3 rerun is a full hit"
    assert vals(p, "SELECT call_key FROM fg.calls WHERE op = 'sums' ORDER BY call_key") == keys
    assert vals(p, "SELECT k, s FROM o WHERE s IS NOT NULL ORDER BY _pos") == expected(rows(30))


def test_thousand_keys_run_and_continue_and_a_hot_key_is_one_process(p, tmp_path):
    log = str(tmp_path / "log")
    data = [{"id": str(i), "k": "hot" if i % 2 else f"k{i}", "x": 1} for i in range(2000)]
    t = p.table("t", data)
    o = p.table("o", fg.op(sums, by="k", resume="state")(t, log))
    p.worker("w", ops=[sums], count=4)
    ok(p.run(o))
    assert vals(p, "SELECT count(DISTINCT k) FROM o") == [(1001,)]
    hot = {ln.split(":")[0] for ln in lines(log) if int(ln.split(":")[1]) % 2}
    assert len(hot) == 1, "a hot key stays on one process"
    assert len({ln.split(":")[0] for ln in lines(log)}) == 4, "bucket b runs on process b mod count"
    t.append([{"id": "2000", "k": "hot", "x": 1}])
    ok(p.run(o))
    assert vals(p, "SELECT max(s) FROM o WHERE k = 'hot'") == [(1001,)]
