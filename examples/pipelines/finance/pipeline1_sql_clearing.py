"""Pipeline 1: Double-Entry Clearing & Multi-Layer SQL Reconciliation Engine."""

from __future__ import annotations

import os
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


# ── Pure-Python Ops ─────────────────────────────────────────────────────────────


class RiskInfo(TypedDict):
    fee_cents: int
    risk_band: str


class LedgerLeg(TypedDict):
    id: str
    trade_id: str
    account_id: str
    counterparty_id: str
    leg_type: str
    currency: str
    signed_cents: int
    abs_cents: int


def risk_classify(notional_cents: int, _currency: str, fee_tier: str) -> RiskInfo:
    """1->1 computed column returning structured risk & fee info."""
    bps_map = {"VIP": 5, "STD": 15, "RETAIL": 30}
    bps = bps_map.get(fee_tier, 25)
    fee_cents = (notional_cents * bps) // 10_000
    risk_band = "HIGH" if notional_cents >= 100_000 else ("MED" if notional_cents >= 20_000 else "LOW")
    return {"fee_cents": fee_cents, "risk_band": risk_band}


def expand_ledger_legs(
    id: str,
    buyer_id: str,
    seller_id: str,
    notional_cents: int,
    currency: str,
    risk_info: RiskInfo,
) -> Iterator[LedgerLeg]:
    """1->N expansion: double-entry legs (debit buyer, credit seller, fee legs if > 0)."""
    fee = int(risk_info["fee_cents"])
    yield {
        "id": f"{id}:buyer",
        "trade_id": id,
        "account_id": buyer_id,
        "counterparty_id": seller_id,
        "leg_type": "BUY",
        "currency": currency,
        "signed_cents": -(notional_cents + fee),
        "abs_cents": notional_cents + fee,
    }
    yield {
        "id": f"{id}:seller",
        "trade_id": id,
        "account_id": seller_id,
        "counterparty_id": buyer_id,
        "leg_type": "SELL",
        "currency": currency,
        "signed_cents": notional_cents,
        "abs_cents": notional_cents,
    }
    if fee > 0:
        yield {
            "id": f"{id}:fee",
            "trade_id": id,
            "account_id": "CLEARING_HOUSE",
            "counterparty_id": buyer_id,
            "leg_type": "FEE",
            "currency": currency,
            "signed_cents": fee,
            "abs_cents": fee,
        }


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_initial_trades() -> list[dict]:
    return [
        {"id": "T01", "buyer_id": "ACC_A", "seller_id": "ACC_B", "notional_cents": 120000, "currency": "USD", "fee_tier": "STD"},
        {"id": "T02", "buyer_id": "ACC_B", "seller_id": "ACC_A", "notional_cents": 80000, "currency": "USD", "fee_tier": "VIP"},
        {"id": "T03", "buyer_id": "ACC_C", "seller_id": "ACC_D", "notional_cents": 60000, "currency": "EUR", "fee_tier": "RETAIL"},
        {"id": "T04", "buyer_id": "ACC_D", "seller_id": "ACC_C", "notional_cents": 30000, "currency": "GBP", "fee_tier": "VIP"},
        {"id": "T05", "buyer_id": "ACC_A", "seller_id": "ACC_C", "notional_cents": 250000, "currency": "EUR", "fee_tier": "STD"},
        {"id": "T06", "buyer_id": "ACC_B", "seller_id": "ACC_D", "notional_cents": 1000000, "currency": "JPY", "fee_tier": "STD"},
        {"id": "T07", "buyer_id": "ACC_C", "seller_id": "ACC_A", "notional_cents": 15000, "currency": "USD", "fee_tier": "RETAIL"},
        {"id": "T08", "buyer_id": "ACC_A", "seller_id": "ACC_D", "notional_cents": 95000, "currency": "GBP", "fee_tier": "VIP"},
    ]


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p1_clearing_") as tmp:
        p = fg.project("p1_sql_clearing", store=os.path.join(tmp, "store"))
        ns = "p1_sql_clearing.pipeline1_sql_clearing"
        p.append(_LANE, f"{ns}.trades", make_initial_trades())

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job1 = p.run_lane(TRUN_PATH, target="wave1_all").wait(60)
        assert job1.status == "succeeded", (
            f"wave1_all failed: {job1.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        job2 = p.run_lane(TRUN_PATH, target="wave1_self_join").wait(60)
        assert job2.status == "succeeded", (
            f"wave1_self_join failed: {job2.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )

        legs = p.sql(_LANE, f"SELECT * FROM {ns}.ledger_legs").to_pylist()
        bals = p.sql(_LANE, f"SELECT * FROM {ns}.account_balances").to_pylist()
        wash = p.sql(_LANE, f"SELECT * FROM {ns}.wash_trade_pairs").to_pylist()
        alerts = p.sql(_LANE, f"SELECT * FROM {ns}.risk_alerts").to_pylist()
        print(
            f"SQL CLEARING FINISHED in {time.monotonic() - t0:.2f}s "
            f"(legs={len(legs)}, balances={len(bals)}, wash={len(wash)}, alerts={len(alerts)})"
        )


if __name__ == "__main__":
    main()
