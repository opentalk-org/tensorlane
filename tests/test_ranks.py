"""`count=N` rank groups: N chains of one stream call, granted together (core-model §5)."""

import json
import os
import random
from collections.abc import Iterator

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(4)

ENV = ("RANK", "WORLD_SIZE", "LOCAL_RANK", "PEERS", "MASTER_ADDR", "MASTER_PORT", "PATH", "FG_HOST")


def ranked(xs: Iterator[int], log: str, die: int = -1, slow: float = 0) -> Iterator[dict]:
    """Each rank yields its env, its rows and a seeded draw, then all-reduces the row count.
    Rank 1 then works `slow` seconds more, so the ranks end apart."""
    import time

    import torch
    import torch.distributed as dist

    rank = int(os.environ["RANK"])
    dist.init_process_group("gloo", init_method="env://")
    n = 0
    for x in xs:
        if rank == 1 and x == die and not os.path.exists(log + ".died"):
            open(log + ".died", "w").close()
            os._exit(9)
        n += 1
        yield {"id": f"{rank}-{x}", "rank": rank, "x": x, "draw": random.random()}
    total = torch.tensor([n])
    dist.all_reduce(total)
    with open(log, "a") as f:
        f.write(json.dumps({k: os.environ.get(k, "") for k in ENV} | {"total": int(total)}) + "\n")
    dist.destroy_process_group()
    time.sleep(slow * rank)
    return {"rank": rank, "total": int(total)}


def records(log: str) -> list[dict]:
    return [json.loads(line) for line in open(log)] if os.path.exists(log) else []


def ok(job):
    assert job.wait(120).status == "succeeded", job.status
    return job


def group(p, n: int, rows: int, log: str, *args, name: str | None = None, cpu: float = 1):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(rows)])
    op = fg.op(ranked, name=name)
    p.worker("ranks", ops=[op], count=n, cpu=cpu)
    return p.table("o", op(t.x, log, *args))


def test_count_sets_rank_env_and_all_reduce_ends(p, tmp_path):
    log = str(tmp_path / "log")
    ok(p.run(group(p, 2, 10, log)))
    recs = sorted(records(log), key=lambda r: r["RANK"])
    assert [r["RANK"] for r in recs] == ["0", "1"] and {r["WORLD_SIZE"] for r in recs} == {"2"}
    assert all(r["PEERS"] and r["MASTER_ADDR"] and r["MASTER_PORT"] and r["LOCAL_RANK"] for r in recs)
    assert {r["total"] for r in recs} == {10}, "the gloo all-reduce ends with every row counted"
    by_rank = p.sql("SELECT rank, x FROM o ORDER BY x").to_pylist()
    assert [r["rank"] for r in by_rank] == [i % 2 for i in range(10)], "row j goes to rank j mod N"
    assert all(r["PATH"] for r in recs), "the process environment still works"


def test_group_size_is_in_the_op_key(p, tmp_path):
    o = group(p, 2, 6, str(tmp_path / "a"))
    ok(p.run(o))
    key = lambda: p.sql("SELECT op_key FROM fg.ops WHERE name = 'ranked' AND current").to_pylist()
    two = key()
    p.worker("ranks", ops=["ranked"], count=2, hosts="*")
    ok(p.run(o))
    assert key() == two, "placement changes do not re-key"
    p.worker("ranks", ops=["ranked"], count=3)
    ok(p.run(o))
    assert key() != two, "changing count re-keys"


def test_dead_rank_restarts_the_whole_group(p, tmp_path, store):
    log = str(tmp_path / "log")
    ok(p.run(group(p, 2, 20, log, 11)))
    assert len(records(log)) == 2, "both ranks restarted and met again in the all-reduce"
    assert {r["total"] for r in records(log)} == {20}
    # The same call (same args, so the same call key and seed) run once without a death.
    q = fg.project(p.name + "f", store=str(store) + "f")
    ok(q.run(group(q, 2, 20, log, 11)))
    draws = "SELECT rank, x, draw FROM o ORDER BY x"
    assert p.sql(draws).to_pylist() == q.sql(draws).to_pylist(), "all ranks draw from the group's seed"


def test_more_ranks_than_rows_still_gives_rank_zero_a_row(p, tmp_path):
    o = group(p, 3, 1, str(tmp_path / "log"))
    ok(p.run(o))
    assert p.sql("SELECT rank FROM o").to_pylist() == [{"rank": 0}]
    assert p.get(o.result) == {"rank": 0, "total": 1}, "Table.result is rank 0's return"


@pytest.mark.cluster_only
def test_a_group_no_node_holds_spans_nodes_and_commits_once(p, tmp_path):
    # Each rank takes a whole node's CPUs, so the two ranks of the group run on two nodes.
    cpu = max(r["cpu"] for r in p.sql("SELECT cpu FROM fg.nodes").to_pylist())
    log = str(tmp_path / "log")
    job = p.run(group(p, 2, 10, log, -1, 3.0, cpu=cpu))
    assert job.wait(60).status == "succeeded", job.status
    recs = sorted(records(log), key=lambda r: r["RANK"])
    assert len({r["FG_HOST"] for r in recs}) == 2, "the ranks ran on two nodes"
    assert {r["total"] for r in recs} == {10}, "they met in one all-reduce across the nodes"
    by_rank = p.sql("SELECT rank, x FROM o ORDER BY x").to_pylist()
    assert [r["rank"] for r in by_rank] == [i % 2 for i in range(10)], "row j goes to rank j mod N"
    versions = "SELECT count(*) AS n FROM fg.versions WHERE table_name = 'o' AND job = ?"
    assert p.sql(versions, [job.id]).to_pylist() == [{"n": 1}], "rank 1 ends 3 s late; one commit"
