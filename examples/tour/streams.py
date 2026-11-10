"""Streaming: a continuous job with live appends, a resumable call that continues and
rewinds, a DDP group, and a feedback loop (docs/design.md 3.5, 3.10)."""

import os
import pathlib
import threading
import time
from collections.abc import Generator, Iterable, Iterator
from dataclasses import dataclass, field

from modes import wait_for
from shop import ORDERS

import fieldgraph as fg


def length(text: str) -> int:
    return len(text)


@dataclass
class Seen:
    customers: list[str] = field(default_factory=list)


def first_orders(orders: Iterable[dict], log: str, seen: Seen | None = None) -> Iterator[dict | Seen]:
    """Each customer's first order. Yields its state after every row, so a later run
    continues from it (resume="seen")."""
    known = list(seen.customers) if seen else []
    for o in orders:
        with open(log, "a") as f:
            f.write(o["id"] + "\n")
        if o["customer"] not in known:
            known.append(o["customer"])
            yield {"id": o["customer"], "order": o["id"]}
        yield Seen(list(known))


def shard(rows: Iterable[dict]) -> Iterator[dict]:  # count=2 without by=: one call, two ranks
    rank, world = int(os.environ["RANK"]), int(os.environ["WORLD_SIZE"])
    ids = [r["id"] for r in rows]
    yield {"id": f"rank{rank}", "rank": rank, "world": world, "n": len(ids)}


def order_count(product: str, orders: Iterable[dict]) -> int:  # 1→1, a stream read in full per row
    return sum(o["product"] == product for o in orders)


def orders_of(product, orders):  # 1→N with a stream; unannotated, so stream= names it
    for o in orders:
        if o["product"] == product:
            yield {"order": o["id"], "day": o["day"]}


def last_day(orders: Iterable[dict]) -> int:  # N→1
    return max(o["day"] for o in orders)


def busy(day: int, threshold: int) -> bool:  # a value call: no table input, it returns
    return day >= threshold


@dataclass
class Policy:
    step: int


@dataclass
class Episode:
    id: str
    player: int
    policy_step: int
    reward: float


class Latest:
    """The newest item of a stream so far, followed in a background thread."""

    def __init__(self, stream, first):
        self.value = first
        threading.Thread(target=self._follow, args=(stream,), daemon=True).start()

    def _follow(self, stream):
        for item in stream:
            self.value = item


def play(player: dict, policies: Iterable[Policy], initial: Policy) -> Iterator[Episode]:
    policy = Latest(policies, initial)
    n = 0
    while True:  # players never return: the loop cancels them when the trainer returns
        yield Episode(f"{player['id']}:{n}", player["id"], policy.value.step, 1.0 / (1 + n))
        n += 1
        time.sleep(0.01)


def learn(episodes: Iterable[dict], steps: int) -> Generator[Policy, None, Policy]:
    step = 0
    for _ in episodes:
        step += 1
        if step % 5 == 0:
            yield Policy(step)
        if step == steps:
            return Policy(step)
    return Policy(step)


def run(p: fg.Project, check, tmp: pathlib.Path, shop) -> None:
    # follow=True: a continuous job; rows appended while it runs flow in.
    inbox = p.table("inbox", [{"id": "m0", "text": "hello"}])
    inbox["chars"] = fg.op(length)(inbox.text)
    job = p.run(inbox, follow=True)
    wait_for(lambda: p.sql("SELECT chars FROM inbox").to_pylist() == [{"chars": 5}], what="the first row")
    inbox.append([{"id": "m1", "text": "is anyone there"}])
    wait_for(
        lambda: p.sql("SELECT sum(chars) AS n FROM inbox").to_pylist() == [{"n": 20}], what="the appended row"
    )
    assert job.status == "running"
    job.cancel()
    check("follow=True: live appends, then cancel", job.wait(60).status == "cancelled")

    # resume=: a new run continues the call; an edit to a row it read rewinds it.
    log = tmp / "reads.txt"
    orders = p.table("order_log", ORDERS[:30])
    firsts = fg.op(first_orders, resume="seen")(orders, log=str(log))
    first = p.table("first_orders", firsts.of(dict))
    assert p.run(firsts, first).wait().status == "succeeded"
    log.unlink()
    orders.append(ORDERS[30:40])
    assert p.run(firsts, first).wait().status == "succeeded"
    continued = log.read_text().split()
    check(
        "resume=: a rerun reads only the new rows", continued == [o["id"] for o in ORDERS[30:40]], continued
    )
    log.unlink()
    orders.delete("o020")
    assert p.run(firsts, first).wait().status == "succeeded"
    reread = log.read_text().split()
    expected: dict[str, str] = {}
    for o in ORDERS[:40]:
        if o["id"] != "o020":
            expected.setdefault(o["customer"], o["id"])
    got = {r["_id"]: r["order"] for r in p.sql('SELECT _id, "order" FROM first_orders').to_pylist()}
    expected = {f"order_log:{c}": o for c, o in expected.items()}
    check(
        "rewind: an edit re-reads from the last state before it",
        reread[0] == "o021" and got == expected,
        reread,
    )

    # Per-row ops that also read a whole stream, and calls that give a single Value.
    products = shop.P
    products["orders"] = fg.op(order_count)(products.id, orders=orders)
    per_product = p.table(
        "orders_per_product", fg.op(orders_of, stream=["orders"], key=None)(products.id, orders)
    )
    last = fg.op(last_day)(orders)
    late = fg.op(busy)(day=last, threshold=15)
    assert p.run(products.orders, per_product, last, late).wait().status == "succeeded"
    counts = p.sql("SELECT sum(orders) AS n FROM products").to_pylist()
    rows = p.sql("SELECT count(*) AS n FROM orders_per_product").to_pylist()
    check("1→1 and 1→N with a stream read in full per row", counts == rows == [{"n": 39}], (counts, rows))
    check("N→1 into a value call", p.get(last) == 19 and p.get(late) is True)

    # count=2 on a streaming op without by=: one call with two ranks (DDP).
    ranks = fg.op(shard)
    p.worker("ddp", ops=[ranks], count=2)
    out = p.table("ranks", ranks(orders))
    assert p.run(out).wait().status == "succeeded"
    got = p.sql("SELECT rank, world, n FROM ranks").to_pylist()
    calls = p.sql("SELECT id FROM fg.calls WHERE op = 'shard'").to_pylist()
    check(
        "DDP: one call; ranks get equal shares, rank 0's yields are kept",
        got == [{"rank": 0, "world": 2, "n": 39 // 2}] and len(calls) == 1,
        (got, calls),
    )

    # A feedback loop: players read the policies the trainer downstream of them yields.
    policies = p.table("policies")  # declared: filled below, which closes the loop
    players = p.table("players", [{"id": i} for i in range(2)])
    episodes = p.table("episodes", fg.op(play)(players, policies=policies, initial=Policy(0)))
    trainer = fg.op(learn)(episodes, steps=40)
    p.table("policies", trainer.of(Policy))
    job = p.run(trainer).wait(120)
    assert job.status == "succeeded", job._error
    steps = p.sql("SELECT DISTINCT policy_step FROM episodes").to_pylist()
    check(
        "feedback loop: players read newer policies; it ends when the trainer returns",
        p.get(trainer.result) == Policy(40) and len(steps) > 1,
        steps,
    )
