import os
import time
from collections.abc import Iterator

from ops._types import (
    AuditResult,
    Balance,
    JobInput,
    OrderBookSnapshot,
    Quote,
    QuoteError,
    RiskStateView,
)


def jobs(prefix: str, offset: int, count: int) -> Iterator[JobInput]:
    for i in range(count):
        yield JobInput(f"{prefix}{i}", i + offset)


class InsufficientMarginError(ValueError):
    """The order exceeds the available cash."""


class OrderBookActor:
    def __init__(self, initial_cash: int):
        self.cash = initial_cash
        self.orders: dict[str, int] = {}
        self.seq = 0

    def __call__(self, order_id: str, action: str, qty: int, price: int) -> OrderBookSnapshot:
        if action == "CANCEL":
            return self.cancel_order(order_id)
        return self.submit_order(order_id, action, qty, price)

    def submit_order(self, order_id: str, side: str, qty: int, price: int) -> OrderBookSnapshot:
        if side not in ("BUY", "SELL") or qty <= 0 or price <= 0:
            raise ValueError(f"invalid order {order_id}")
        if order_id in self.orders:
            raise ValueError(f"duplicate order {order_id}")
        cost = qty * price if side == "BUY" else -qty * price
        if cost > self.cash:
            raise InsufficientMarginError(f"need {cost}, have {self.cash}")
        self.cash -= cost
        self.orders[order_id] = cost
        self.seq += 1
        return self.snapshot()

    def cancel_order(self, order_id: str) -> OrderBookSnapshot:
        self.cash += self.orders.pop(order_id)
        self.seq += 1
        return self.snapshot()

    def snapshot(self) -> OrderBookSnapshot:
        return OrderBookSnapshot(self.seq, self.cash, len(self.orders))


class AuditActor:
    def __init__(self, initial_cash: int):
        self.cash = initial_cash
        self.seq = 0

    def __call__(self, delay_s: float) -> AuditResult:
        time.sleep(delay_s)
        self.seq += 1
        return AuditResult(self.seq, True, self.cash)


class QuoteActor:
    def __init__(self):
        self.requests = 0

    def __call__(self, idx: int) -> Quote | QuoteError:
        self.requests += 1
        if idx % 2 == 0:
            return Quote(100 + idx, 101 + idx)
        return QuoteError(-idx)


class ResumableRiskActor:
    def __init__(self):
        self.balances: dict[str, int] = {}
        self.seq = 0

    def __call__(self, account: str, delta: int) -> RiskStateView:
        self.record_fill(account, delta)
        return self.checkpoint()

    def record_fill(self, account: str, delta: int) -> int:
        self.seq += 1
        self.balances[account] = self.balances.get(account, 0) + delta
        return self.balances[account]

    def checkpoint(self) -> RiskStateView:
        return RiskStateView(
            [Balance(k, v) for k, v in sorted(self.balances.items())], self.seq, os.getpid()
        )

    def restore(self, state: RiskStateView) -> None:
        self.balances = {b.account: b.amount for b in state.balances}
        self.seq = state.seq


def slow_risk_v1(x: int) -> int:
    time.sleep(0.02)
    return x * 2


def slow_risk_v2(x: int) -> int:
    time.sleep(0.02)
    return x * 3 + 1
