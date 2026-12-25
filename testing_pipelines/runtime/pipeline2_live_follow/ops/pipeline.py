from collections.abc import Iterator

from ops._types import FillLeg, Order, PositionCheckpoint, PositionUpdate


def compute_fees_batch(qty: list[int], price_cents: list[int]) -> list[int]:
    return [q * p // 1000 for q, p in zip(qty, price_cents, strict=True)]


def _deltas(order: Order, fee: int) -> tuple[int, int]:
    if order.side not in ("BUY", "SELL") or order.qty <= 0 or order.price_cents <= 0:
        raise ValueError(f"invalid order {order.id}")
    qty = order.qty if order.side == "BUY" else -order.qty
    return qty, -qty * order.price_cents - fee


def expand_fills(order: Order, fee_cents: int) -> Iterator[FillLeg]:
    qty, cash = _deltas(order, fee_cents)
    yield FillLeg(order.id + ":cash", order.id, order.account, "CASH", 0, cash)
    yield FillLeg(order.id + ":pos", order.id, order.account, "POS", qty, 0)


def track_positions(
    orders: Iterator[Order], fees: Iterator[int]
) -> Iterator[PositionUpdate | PositionCheckpoint]:
    # The group key supplies account on both output ports.
    net_qty = net_cash = 0
    for seen, (order, fee) in enumerate(zip(orders, fees, strict=True), start=1):
        qty, cash = _deltas(order, fee)
        net_qty += qty
        net_cash += cash
        yield PositionUpdate(f"{order.account}#{seen}", net_qty, net_cash, seen)
        yield PositionCheckpoint(net_qty, net_cash, seen)
