"""Batch-independent normalization and risk scoring."""

import random
from collections.abc import Iterator

from ops._types import NormalizedOrder, Order, RiskRow, RiskSummary

HIGH_RISK_COUNTRIES = ("NG", "RU", "BR", "ID")


def orders_feed(n: int, seed: int) -> Iterator[Order]:
    rng = random.Random(seed)
    merchants = [f"m_{i:02d}" for i in range(12)]
    countries = ["US", "GB", "DE", "CA", "JP", "BR", "NG", "FR"]
    currencies = ["USD", "GBP", "EUR", "CAD", "JPY"]
    methods = ["card", "apple_pay", "bank_transfer", "crypto", "bnpl"]
    for i in range(n):
        cur = rng.choice(currencies)
        amt = rng.randint(500, 180_000)
        if cur == "JPY":
            amt *= 100
        yield Order(
            id=f"ord_{i:05d}",
            order_ts=1_730_000_000 + i * 37,
            customer_id=f"cust_{rng.randint(1, 80):04d}",
            merchant=rng.choice(merchants),
            country=rng.choice(countries),
            currency=cur,
            amount_cents=amt,
            items_count=rng.randint(1, 8),
            payment_method=rng.choice(methods),
            ip_risk=round(rng.random(), 4),
            is_new_account=rng.random() < 0.25,
        )


def normalize_order(
    amount_cents: list[int],
    currency: list[str],
    items_count: list[int],
    country: list[str],
    payment_method: list[str],
) -> list[NormalizedOrder]:
    rates = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "JPY": 0.0067}
    out = []
    for amount, code, count, origin, method in zip(
        amount_cents, currency, items_count, country, payment_method, strict=True
    ):
        if count <= 0:
            raise ValueError("orders require at least one item")
        usd = round(amount / 100.0 * rates[code], 2)
        out.append(
            NormalizedOrder(
                usd, round(usd / count, 2), origin.upper(), method == "crypto"
            )
        )
    return out


def risk_score(
    ids: list[str],
    norm: list[NormalizedOrder],
    ip_risk: list[float],
    is_new_account: list[bool],
    version: int,
) -> list[RiskRow]:
    out = []
    for order_id, order, ip, is_new in zip(
        ids, norm, ip_risk, is_new_account, strict=True
    ):
        risky_origin = order.country_norm in HIGH_RISK_COUNTRIES
        if version == 1:
            score = ip * 45.0
            score += (
                22.0
                if order.amount_usd > 800
                else (10.0 if order.amount_usd > 300 else 0.0)
            )
            score += risky_origin * 18 + order.is_crypto * 15 + is_new * 12
            high, medium = 70, 40
        elif version == 2:
            score = ip * 40.0 + min(order.unit_usd / 40.0, 20.0)
            score += (order.amount_usd > 600) * 24
            score += risky_origin * 20 + order.is_crypto * 18 + is_new * 10
            high, medium = 65, 35
        else:
            raise ValueError(f"unsupported scoring policy {version}")
        score = round(min(score, 100.0), 2)
        band = "high" if score >= high else ("medium" if score >= medium else "low")
        out.append(RiskRow(order_id, order.amount_usd, score, band))
    return out


def summarize_risk(rows: Iterator[RiskRow]) -> RiskSummary:
    count = high = medium = 0
    score = gmv = 0.0
    for row in rows:
        count += 1
        score += row.score
        if row.band == "high":
            high += 1
            gmv += row.amount_usd
        elif row.band == "medium":
            medium += 1
    return RiskSummary(
        count, high, medium, round(score / max(count, 1), 3), round(gmv, 2)
    )


def diag_flag(band: str, country: str, merchant: str) -> str:
    if band != "high":
        return "OK"
    action = "ESCALATE" if country in HIGH_RISK_COUNTRIES else "REVIEW"
    return f"{action}:{merchant}"
