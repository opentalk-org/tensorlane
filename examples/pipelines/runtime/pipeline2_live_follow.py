"""Pipeline 2: Live follow=True Streaming Clearing & Real-Time Risk Engine."""

from __future__ import annotations

import os
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


@dataclass
class PositionCheckpoint:
    account: str
    net_qty: int
    net_cash_cents: int
    orders_seen: int


class FillLeg(TypedDict):
    id: str
    order_id: str
    account: str
    leg: str
    qty_delta: int
    cash_delta: int


class OrderRow(TypedDict):
    id: str
    account: str
    side: str
    qty: int
    price_cents: int


class PositionUpdate(TypedDict):
    id: str
    account: str
    net_qty: int
    net_cash_cents: int
    orders_seen: int


# ── Pure-Python Ops ─────────────────────────────────────────────────────────────


def compute_fees_batch(qty: list[int], price_cents: list[int]) -> list[int]:
    return [(q * p * 10) // 10_000 for q, p in zip(qty, price_cents)]


def expand_fills(
    id: str,
    account: str,
    side: str,
    qty: int,
    price_cents: int,
    fee_cents: int,
) -> Iterator[FillLeg]:
    notional = qty * price_cents
    cash_delta = -(notional + fee_cents) if side == "BUY" else (notional - fee_cents)
    qty_delta = qty if side == "BUY" else -qty
    yield {"id": f"{id}:cash", "order_id": id, "account": account, "leg": "CASH", "qty_delta": 0, "cash_delta": cash_delta}
    yield {"id": f"{id}:pos", "order_id": id, "account": account, "leg": "POS", "qty_delta": qty_delta, "cash_delta": 0}


def _track_positions(
    orders: Iterator[OrderRow],
    state: PositionCheckpoint | None = None,
) -> Iterator[PositionUpdate | PositionCheckpoint]:
    net_qty = state.net_qty if state is not None else 0
    net_cash = state.net_cash_cents if state is not None else 0
    seen = state.orders_seen if state is not None else 0
    for o in orders:
        acc = o["account"]
        qty = int(o["qty"])
        price = int(o["price_cents"])
        fee = (qty * price * 10) // 10_000
        notional = qty * price
        if o["side"] == "BUY":
            net_qty += qty
            net_cash -= notional + fee
        else:
            net_qty -= qty
            net_cash += notional - fee
        seen += 1
        yield {
            "id": f"{acc}#{seen}",
            "account": acc,
            "net_qty": net_qty,
            "net_cash_cents": net_cash,
            "orders_seen": seen,
        }
        yield PositionCheckpoint(
            account=acc,
            net_qty=net_qty,
            net_cash_cents=net_cash,
            orders_seen=seen,
        )


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_orders() -> list[dict]:
    return [
        {"id": "O01", "account": "A1", "side": "BUY", "qty": 10, "price_cents": 1000},
        {"id": "O02", "account": "A2", "side": "SELL", "qty": 20, "price_cents": 2000},
    ]


def make_live_orders() -> list[dict]:
    return [
        {"id": "O01", "account": "ACC_1", "side": "BUY", "qty": 100, "price_cents": 5000},
        {"id": "O02", "account": "ACC_2", "side": "SELL", "qty": 50, "price_cents": 8000},
        {"id": "O03", "account": "ACC_1", "side": "SELL", "qty": 40, "price_cents": 5200},
        {"id": "O04", "account": "ACC_3", "side": "BUY", "qty": 200, "price_cents": 2500},
    ]


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p2_live_") as tmp:
        p = fg.project("p2_live_follow", store=os.path.join(tmp, "store"))
        ns = "p2_live_follow.pipeline2_live_follow"
        p.append(_LANE, f"{ns}.orders", make_orders())
        p.append(_LANE, f"{ns}.live_orders", make_live_orders())

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job = p.run_lane(TRUN_PATH, target="catchup_finite").wait(60)
        assert job.status == "succeeded", (
            f"catchup_finite failed: {job.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        pos = p.sql(_LANE, f"SELECT * FROM {ns}.account_positions").to_pylist()
        enr = p.sql(_LANE, f"SELECT * FROM {ns}.enriched_orders").to_pylist()
        tot = p.sql(_LANE, f"SELECT * FROM {ns}.order_totals").to_pylist()
        assert len(enr) == 4
        assert len(tot) == 3
        print(
            f"LIVE FOLLOW FINISHED in {time.monotonic() - t0:.2f}s "
            f"(positions={len(pos)}, enriched={len(enr)}, totals={len(tot)})"
        )


if __name__ == "__main__":
    main()
