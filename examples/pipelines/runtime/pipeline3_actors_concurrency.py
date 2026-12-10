"""Pipeline 3: Stateful Risk Actors, Crash Recovery, Contention & Concurrent Jobs."""

from __future__ import annotations

import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class InsufficientMarginError(Exception):
    pass


class OrderBookSnapshot(TypedDict):
    seq: int
    cash: int
    open: int


class AuditResult(TypedDict):
    seq: int
    audited: bool
    cash: int


class Quote(TypedDict):
    bid: int
    ask: int


class RiskStateView(TypedDict):
    balances: dict[str, int]
    seq: int
    pid: int


class OrderBookActor:
    def __init__(self, initial_cash: int = 1_000_000):
        self.cash = initial_cash
        self.orders: dict[str, tuple[str, int, int]] = {}
        self.seq = 0

    def __call__(self) -> OrderBookSnapshot:
        return self.snapshot()

    def submit_order(self, order_id: str, side: str, qty: int, price: int) -> OrderBookSnapshot:
        self.seq += 1
        cost = qty * price
        if side == "BUY" and cost > self.cash:
            raise InsufficientMarginError(f"need {cost}, have {self.cash}")
        if qty <= 0:
            raise ValueError(f"qty must be positive, got {qty}")
        if side == "BUY":
            self.cash -= cost
        else:
            self.cash += cost
        self.orders[order_id] = (side, qty, price)
        return {"seq": self.seq, "cash": self.cash, "open": len(self.orders)}

    def cancel_order(self, order_id: str) -> OrderBookSnapshot:
        self.seq += 1
        if order_id not in self.orders:
            raise KeyError(f"unknown order {order_id}")
        side, qty, price = self.orders.pop(order_id)
        if side == "BUY":
            self.cash += qty * price
        else:
            self.cash -= qty * price
        return {"seq": self.seq, "cash": self.cash, "open": len(self.orders)}

    def snapshot(self) -> OrderBookSnapshot:
        return {"seq": self.seq, "cash": self.cash, "open": len(self.orders)}

    def slow_audit(self, delay_s: float) -> AuditResult:
        time.sleep(delay_s)
        self.seq += 1
        return {"seq": self.seq, "audited": True, "cash": self.cash}

    def quote_or_err(self, idx: int) -> Quote | int:
        if idx % 2 == 0:
            return {"bid": 100 + idx, "ask": 101 + idx}
        return -idx


@dataclass
class RiskState:
    balances: dict[str, int]
    seq: int


class ResumableRiskActor:
    def __init__(self, state: RiskState | None = None):
        if state is not None:
            self.balances: dict[str, int] = dict(state.balances)
            self.seq: int = state.seq
        else:
            self.balances = {}
            self.seq = 0

    def __call__(self) -> RiskStateView:
        return self.get_state()

    def record_fill(self, account: str, delta: int) -> int:
        self.seq += 1
        self.balances[account] = self.balances.get(account, 0) + delta
        return self.balances[account]

    def checkpoint(self) -> RiskState:
        return RiskState(balances=dict(self.balances), seq=self.seq)

    def get_state(self) -> RiskStateView:
        return {"balances": dict(self.balances), "seq": self.seq, "pid": os.getpid()}

    def crash_now(self, code: int = 9) -> int:
        os._exit(code)


# ── Pure-Python Ops ─────────────────────────────────────────────────────────────


def slow_risk_v1(x: int) -> int:
    time.sleep(0.02)
    return x * 2


def slow_risk_v2(x: int) -> int:
    time.sleep(0.02)
    return x * 3 + 1


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p3_actors_") as tmp:
        p = fg.project("actors_p3", store=os.path.join(tmp, "store"))
        ns = "actors_p3.pipeline3_actors_concurrency"
        p.append(_LANE, f"{ns}.jobs_a", [{"id": f"a{i}", "x": i} for i in range(6)])
        p.append(_LANE, f"{ns}.jobs_b", [{"id": f"b{i}", "x": i + 10} for i in range(6)])

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        ja = p.run_lane(TRUN_PATH, target="disjoint_a")
        jb = p.run_lane(TRUN_PATH, target="disjoint_b")
        ja.wait(60)
        jb.wait(60)
        assert ja.status == "succeeded", f"disjoint_a failed: {ja.status}"
        assert jb.status == "succeeded", f"disjoint_b failed: {jb.status}"

        ra = p.sql(_LANE, f"SELECT _id, x, y FROM {ns}.jobs_a ORDER BY _pos").to_pylist()
        rb = p.sql(_LANE, f"SELECT _id, x, y FROM {ns}.jobs_b ORDER BY _pos").to_pylist()
        assert all(r["y"] == r["x"] * 2 for r in ra)
        assert all(r["y"] == r["x"] * 2 for r in rb)
        print(f"ACTORS CONCURRENCY FINISHED in {time.monotonic() - t0:.2f}s (jobs_a={len(ra)}, jobs_b={len(rb)})")


if __name__ == "__main__":
    main()
