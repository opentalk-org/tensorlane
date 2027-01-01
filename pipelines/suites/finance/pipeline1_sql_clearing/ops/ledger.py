"""Generate balanced local-currency entries in integer cents."""

from collections.abc import Iterator

from ops._types import LedgerLeg, RiskInfo


def risk_classify(trade_id: str, notional_cents: int, fee_tier: str) -> RiskInfo:
    if notional_cents <= 0:
        raise ValueError("notional must be positive")
    bps = {"VIP": 5, "STD": 15, "RETAIL": 30}.get(fee_tier, 25)
    band = (
        "HIGH"
        if notional_cents >= 100_000
        else ("MED" if notional_cents >= 20_000 else "LOW")
    )
    return RiskInfo(trade_id, notional_cents * bps // 10_000, band)


def expand_ledger_legs(
    trade_id: str,
    buyer_id: str,
    seller_id: str,
    notional_cents: int,
    currency: str,
    fee_cents: int,
) -> Iterator[LedgerLeg]:
    gross = notional_cents + fee_cents
    yield LedgerLeg(
        f"{trade_id}:buyer",
        trade_id,
        buyer_id,
        seller_id,
        "BUY",
        currency,
        -gross,
        gross,
    )
    yield LedgerLeg(
        f"{trade_id}:seller",
        trade_id,
        seller_id,
        buyer_id,
        "SELL",
        currency,
        notional_cents,
        notional_cents,
    )
    if fee_cents:
        yield LedgerLeg(
            f"{trade_id}:fee",
            trade_id,
            "CLEARING_HOUSE",
            buyer_id,
            "FEE",
            currency,
            fee_cents,
            fee_cents,
        )
