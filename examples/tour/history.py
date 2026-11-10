"""History and control: system tables, the job API, recipes and their conflicts, planning
errors, `refresh=` and `limit=`, and the `fg` CLI (docs/design.md 2, 3.4, 4)."""

import json
import pathlib
import time
from collections.abc import Iterable, Iterator

from modes import ORG, fg_cli, raises, wait_for

import fieldgraph as fg


def shout(text: str) -> str:
    print(f"shouting {text!r}")  # stdout of an op lands in fg.logs
    return text.upper()


def gated(x: int, gate: str) -> int:
    deadline = time.monotonic() + 60
    while not pathlib.Path(gate).exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    return x


def slow(x: int) -> int:
    time.sleep(2)
    return x


def double(x: int) -> int:
    return 2 * x


def counter(n: int) -> Iterator[dict]:  # a source: no table input
    for i in range(n):
        yield {"id": f"n{i:03d}", "v": i}


def total(xs: Iterable[dict]) -> int:
    return sum(r["v"] for r in xs)


def gen(x: int) -> Iterator[int]:
    yield x


def run(p: fg.Project, check, tmp: pathlib.Path, shop, mode) -> None:
    jobs = shop.jobs
    names = {r["status"] for r in p.sql("SELECT status FROM fg.jobs").to_pylist()}
    check("fg.jobs: every run, its status", {"succeeded", "partial", "cancelled"} <= names, names)
    [j1] = p.sql(
        "SELECT name, targets, inputs, git_commit FROM fg.jobs WHERE id = ?", [jobs[0].id]
    ).to_pylist()
    check(
        "fg.jobs: name, targets, inputs", j1["name"] == "shop" and len(j1["targets"]) == len(shop.targets), j1
    )
    fit_calls = p.sql("SELECT status, rows_out FROM fg.calls WHERE op = 'fit'").to_pylist()
    check("fg.calls: the trainer's calls", {c["status"] for c in fit_calls} == {"succeeded"}, fit_calls)
    [op] = p.sql("SELECT code_hash, reaches, doc FROM fg.ops WHERE name = 'price_band' LIMIT 1").to_pylist()
    check(
        "fg.ops: code hash and reached code",
        op["code_hash"] and any("price_band" in r for r in op["reaches"]),
        op,
    )
    errs = p.sql("SELECT DISTINCT error_type, message FROM fg.errors WHERE op = 'coupon'").to_pylist()
    check(
        "fg.errors: type and message",
        errs == [{"error_type": "ValueError", "message": "not a coupon: 'FREE'"}],
        errs,
    )
    workers = {r["name"] for r in p.sql("SELECT name FROM fg.workers").to_pylist()}
    check("fg.workers: defined workers", {"scorer", "trainer", "ddp"} <= workers, workers)
    recipes = p.sql("SELECT \"column\" FROM fg.recipes WHERE table_name = 'products' ORDER BY 1").to_pylist()
    check("fg.recipes: named columns", recipes == [{"column": "band"}, {"column": "orders"}], recipes)

    loud = fg.op(shout)
    shop.P["loud"] = loud(shop.P.title)
    j = p.run(shop.P.loud).wait()
    # The op's call logs also hold anything else its worker process wrote meanwhile.
    lines = list(j.logs(op=loud))
    shouted = {line for line in lines if line.startswith("shouting")}
    check("job.logs(op=) and fg.logs", shouted == {f"shouting 'item {i}'" for i in range(1, 9)}, lines)
    edges = p.sql(
        "SELECT upstream, downstream, rows_in, queued FROM fg.edges WHERE job = ? AND op = 'shout'", [j.id]
    ).to_pylist()
    check(
        "fg.edges: the job's graph with each op's rows in and queued",
        edges == [{"upstream": "products", "downstream": "products", "rows_in": 8, "queued": 0}],
        edges,
    )
    projects = {r["name"] for r in p.sql("SELECT name FROM fg.projects").to_pylist()}
    nodes = p.sql("SELECT host, alive FROM fg.nodes").to_pylist()
    check(
        "fg.projects and fg.nodes", p.name in projects and any(n["alive"] for n in nodes), (projects, nodes)
    )
    pr = {r["op"]: r for r in j.progress().to_pylist()}["shout"]
    check(
        "job.progress(): rows in, done, cached, failed",
        (pr["rows_in"], pr["done"], pr["failed"]) == (8, 8, 0),
        pr,
    )
    j.pin()
    again = p.job(j.id)
    check(
        "job.pin() and p.job(id)",
        again.status == "succeeded"
        and p.sql("SELECT pinned FROM fg.jobs WHERE id = ?", [j.id]).to_pylist() == [{"pinned": True}],
    )
    check("Op.name", loud.name == "shout")

    j = p.run(shop.P.loud, refresh=[loud]).wait()
    check(
        "refresh=: ignores the cache of that op",
        {r["op"]: r["done"] for r in j.progress().to_pylist()}["shout"] == 8,
    )
    del shop.P["loud"]
    cols = list(p.sql("SELECT * FROM products LIMIT 1").to_pylist()[0])
    check('del t["col"]: the recipe is gone', "loud" not in cols and "band" in cols, cols)

    nums = p.table("numbers", fg.op(counter)(n=50))
    nums["d"] = fg.op(double)(nums.v)
    p.run(nums, limit=10).wait()
    dev = p.sql("SELECT count(*) AS n FROM numbers").to_pylist()
    j = p.run(nums).wait()
    pr = {r["op"]: r for r in j.progress().to_pylist()}["double"]
    check(
        "limit=: a dev run, reused by the full run",
        dev == [{"n": 10}] and (pr["done"], pr["cached"]) == (40, 10),
    )

    tiny = p.table("tiny", [{"id": "a", "v": 1}])
    tiny["late"] = fg.op(slow, timeout=0.2, retries=1)(tiny.v)
    nums["tripled"] = fg.op(
        lambda v: [3 * x for x in v],
        name="tripled",
        batch=fg.Batch(max_items=8, max_cost=20, cost=lambda v: 1 + v),
    )(nums.v)
    j = p.run(tiny.late, nums.tripled).wait()
    errs = p.sql("SELECT DISTINCT error_type FROM fg.errors WHERE job = ?", [j.id]).to_pylist()
    check("timeout= counts as a failure", errs == [{"error_type": "TimeoutError"}], errs)
    check(
        "Batch(cost=callable)",
        p.sql("SELECT sum(tripled) AS s FROM numbers").to_pylist() == [{"s": 3 * 1225}],
    )

    res = p.sql("SELECT _id, _pos, _job, _call, _cursor FROM first_orders ORDER BY _pos LIMIT 3")
    batches = list(res)
    frame = res.to_pandas()
    check(
        "Result: Arrow batches, pandas; system columns _pos, _job, _call, _cursor",
        sum(b.num_rows for b in batches) == 3
        and list(frame.columns) == ["_id", "_pos", "_job", "_call", "_cursor"],
    )
    check("Table.name", nums.name == "numbers" and shop.R.name == "reviews")
    check(
        "job.logs(follow=True) ends with a finished job",
        list(jobs[0].logs(follow=True)) == list(jobs[0].logs()),
    )

    # A recipe changed while a job computing it runs: the second run is refused.
    gate = tmp / "gate"
    nums["g"] = fg.op(gated)(nums.v, gate=str(gate))
    running = p.run(nums.g)
    nums["g"] = fg.op(double)(nums.v)
    with raises(fg.RecipeConflict):
        p.run(nums.g)
    gate.touch()
    check("RecipeConflict between running jobs", running.wait(60).status == "succeeded")

    # Errors at definition time and at planning time, before any work starts.
    with raises(ValueError, match="batch="):
        fg.op(gen, batch=fg.Batch())
    with raises(ValueError, match="by="):
        fg.op(double, by="v")
    with raises(TypeError):
        fg.op(double, colour="red")
    with raises(ValueError, match="_id"):
        p.view("no_id", "SELECT v FROM numbers")
    with raises(Exception, match="waits for complete input"):
        p.run(nums, fg.op(total)(nums), follow=True)
    check("definition and planning errors raise before any work", True)

    # Dropping one job removes its history; its versions are gone.
    scratch = p.table("scratch", [{"id": "a", "v": 1}])
    scratch["d"] = fg.op(double)(scratch.v)
    old = p.run(scratch.d).wait()
    scratch["d"] = fg.op(gated)(scratch.v, gate=str(gate))
    p.run(scratch.d).wait()
    p.drop(old.id)
    with raises(fg.VersionGone):
        p.sql(f"SELECT * FROM scratch FOR VERSION AS OF '{old.id}'").to_arrow()
    check(
        "p.drop(job): its fg.jobs row and versions go",
        p.sql("SELECT id FROM fg.jobs WHERE id = ?", [old.id]).to_pylist() == [],
    )

    # The CLI reads the same project: `fg sql`, `fg gc`.
    env = mode.env(p)
    out = fg_cli(
        "sql", "SELECT _id, band FROM products ORDER BY _id LIMIT 2", env={**env, "FG_SQL_FORMAT": "json"}
    )
    check(
        "fg sql",
        [json.loads(ln) for ln in out.splitlines()]
        == [{"_id": "p1", "band": "budget"}, {"_id": "p2", "band": "mid"}],
        out,
    )
    if mode.name == "test":
        out = fg_cli("gc", env={**env, "FG_RETENTION": "0"})
        with raises(fg.VersionGone):
            p.sql(f"SELECT * FROM facts FOR VERSION AS OF '{jobs[1].id}'").to_arrow()
        check("fg gc, then VersionGone for a collected version", out.startswith("collected"), out)
    else:
        print("  skip  fg gc: it collects a local store; on a cluster the coordinator owns the store")
        with raises(fg.PermissionDenied):
            mode.project(f"{ORG}.{p.name}", token=mode.token("intruder")).sql("SELECT 1 AS one").to_pylist()
        mode.project(p.name)
        check("PermissionDenied: a token of another organization", True)
        hand = mode.hand_worker(p, "scorer")
        joined = wait_for(
            lambda: (
                str(hand.p.pid) in {r["process"] for r in p.sql("SELECT process FROM fg.workers").to_pylist()}
            ),
            what="the hand-started worker",
        )
        hand.kill()
        check("fg worker start: a process started by hand joins its worker", joined)
