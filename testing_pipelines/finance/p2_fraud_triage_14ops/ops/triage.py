"""Payment and device features, gateway simulation and fraud decisions."""

import asyncio
import hashlib
from collections.abc import Iterator

from ops._types import (
    LineItem,
    LineItemSummary,
    LineItemSummaryRow,
    PortfolioOrderRow,
    PortfolioSummary,
    VelocityEvent,
    VelocityOrderRow,
)


def merchant_tier(chargeback_rate_bps: int, tenure_days: int, category: str) -> str:
    if chargeback_rate_bps >= 150 or (
        category in ("digital_goods", "gaming") and tenure_days < 90
    ):
        return "high_risk"
    if chargeback_rate_bps >= 75:
        return "elevated"
    return "standard"


def normalize_order(
    amount_cents: list[int],
    currency: list[str],
    items_count: list[int],
    country: list[str],
    payment_method: list[str],
) -> list[tuple[float, float, str, bool]]:
    rates = {
        "USD": 1.0,
        "EUR": 1.08,
        "GBP": 1.27,
        "CAD": 0.73,
        "JPY": 0.0067,
        "AUD": 0.65,
    }
    out = []
    for amount, code, count, origin, method in zip(
        amount_cents, currency, items_count, country, payment_method, strict=True
    ):
        if count <= 0:
            raise ValueError("orders require at least one item")
        usd = round(amount / 100.0 * rates[code], 2)
        out.append((usd, round(usd / count, 2), origin.upper(), method == "crypto"))
    return out


def parse_payment_payload(
    pay_meta: list[str], payment_method: list[str]
) -> list[tuple[str, bool, bool, float]]:
    out = []
    for raw, method in zip(pay_meta, payment_method, strict=True):
        fields = dict(part.split("=", 1) for part in raw.split(";"))
        avs = fields["avs"] != "Y"
        cvv = fields["cvv"] != "M"
        risk = avs * 15.0 + cvv * 20.0 + (fields["3ds"] != "1") * 8.0
        if method == "crypto":
            risk += 12.0
        out.append((fields["bin"][:4], avs, cvv, risk))
    return out


def hash_device_features(
    device_fp: list[str], customer_id: list[str]
) -> list[tuple[str, list[int], int]]:
    out = []
    for fp, customer in zip(device_fp, customer_id, strict=True):
        buckets = [0] * 8
        for token in fp.split(";") + [f"c={customer}"]:
            digest = hashlib.blake2b(token.encode(), digest_size=8).digest()
            buckets[digest[0] & 7] += 1 if digest[1] & 1 else -1
        fp_hash = hashlib.blake2b(fp.encode(), digest_size=6).hexdigest()
        out.append((fp_hash, buckets, sum(b * b for b in buckets)))
    return out


async def enrich_ip_intel(
    ip_addr: str, country: str
) -> tuple[str, bool, bool, float, float]:
    digest = hashlib.blake2b(ip_addr.encode(), digest_size=4).digest()
    h = int.from_bytes(digest, "little")
    delay_ms = 60.0 if h % 25 == 0 else 5.0 + h % 21
    await asyncio.sleep(delay_ms / 1000.0)
    countries = ("US", "GB", "DE", "CA", "JP", "AU", "FR", "BR", "NG", "RU")
    ip_country = country if h % 5 else countries[(h >> 8) % len(countries)]
    return ip_country, h % 11 == 0, h % 47 == 0, ((h >> 12) % 1000) / 1000.0, delay_ms


async def flaky_gateway_check(
    order_id: str, amount_cents: int
) -> tuple[bool, str | None, float | None, int]:
    """Replay the synthetic gateway's response sequence without worker-local files."""
    index = int(order_id.removeprefix("ord_"))
    await asyncio.sleep(0.002)
    if index in (100, 500, 1000, 1500, 2000):
        # Permanent rejections must reach triage and never receive an auth code.
        return False, None, None, 1
    transient_errors = int(index in range(50, 2950, 50)) + 2 * int(
        index in range(125, 2900, 200)
    )
    for _ in range(transient_errors):
        await asyncio.sleep(0.002)
    return (
        True,
        f"AUTH{amount_cents % 99991:05d}",
        5.0 if amount_cents > 150_000 else 1.0,
        1 + transient_errors,
    )


def geo_mismatch_score(
    country: list[str],
    ip_country: list[str],
    ip_score: list[float],
    is_vpn: list[bool],
    is_tor: list[bool],
) -> list[float]:
    out = []
    for origin, ip, risk, vpn, tor in zip(
        country, ip_country, ip_score, is_vpn, is_tor, strict=True
    ):
        score = risk * 30 + (origin != ip) * 22 + vpn * 12 + tor * 25
        if origin in ("NG", "RU", "BR", "ID", "VN"):
            score += 14
        out.append(round(min(score, 100.0), 2))
    return out


def behavioral_score(
    norm_sq: list[int], payment_risk: list[float], is_new_account: list[bool]
) -> list[float]:
    out = []
    for norm, risk, is_new in zip(norm_sq, payment_risk, is_new_account, strict=True):
        score = risk + min(norm * 1.5, 25.0) + is_new * 14
        out.append(round(min(score, 100.0), 2))
    return out


def fraud_composite_score(
    geo_score: list[float],
    behav_score: list[float],
    gateway_risk: list[float | None],
    amount_usd: list[float],
    version: int,
) -> list[float]:
    out = []
    for geo, behavior, gateway, amount in zip(
        geo_score, behav_score, gateway_risk, amount_usd, strict=True
    ):
        if gateway is None:
            out.append(99.9)
            continue
        if version == 1:
            boost = 15.0 if amount > 1000 else (6.0 if amount > 400 else 0.0)
            score = 0.45 * geo + 0.40 * behavior + gateway + boost
        elif version == 2:
            boost = 22.0 if amount > 750 else (8.0 if amount > 250 else 0.0)
            score = 0.35 * geo + 0.55 * behavior + gateway * 1.5 + boost
        else:
            raise ValueError(f"unknown scoring policy {version}")
        out.append(round(min(score, 100.0), 2))
    return out


def triage_decision(fraud_score: list[float], gw_ok: list[bool]) -> list[str]:
    out = []
    for score, ok in zip(fraud_score, gw_ok, strict=True):
        if not ok:
            out.append("gateway_error")
        elif score >= 72:
            out.append("block")
        elif score >= 45:
            out.append("review")
        else:
            out.append("approve")
    return out


def expand_line_items(
    order_id: str, merchant: str, skus_csv: str, unit_usd: float
) -> Iterator[LineItem]:
    for idx, sku in enumerate(skus_csv.split(",")):
        if not sku:
            raise ValueError(f"missing SKU in order {order_id}")
        yield LineItem(f"{order_id}_li{idx}", order_id, merchant, sku, unit_usd, idx)


def score_line_item(sku: list[str], unit_usd: list[float]) -> list[float]:
    hot = {"SKU-GIFT": 35.0, "SKU-GPU": 28.0, "SKU-WATCH": 22.0, "SKU-PHONE": 18.0}
    return [
        hot.get(code, 5.0) + (price > 500) * 20
        for code, price in zip(sku, unit_usd, strict=True)
    ]


def merchant_velocity(rows: Iterator[VelocityOrderRow]) -> Iterator[VelocityEvent]:
    """Keep independent rolling USD totals for each merchant invocation."""
    rolling = 0.0
    last_ts = None
    for seq, row in enumerate(rows, start=1):
        rolling = rolling * 0.9 + row.amount_usd
        dt = max(1, row.order_ts - last_ts) if last_ts is not None else 60
        last_ts = row.order_ts
        burst = round(row.amount_usd / max(rolling / min(seq, 10), 1.0), 3)
        yield VelocityEvent(f"vel_{row.id}", row.id, seq, round(rolling, 2), dt, burst)


def portfolio_summary(rows: Iterator[PortfolioOrderRow]) -> PortfolioSummary:
    counts = {"approve": 0, "review": 0, "block": 0, "gateway_error": 0}
    score_sum = 0.0
    for row in rows:
        counts[row.triage] += 1
        score_sum += row.fraud_score
    total = sum(counts.values())
    return PortfolioSummary(
        total=total, mean_fraud_score=round(score_sum / max(total, 1), 3), **counts
    )


def line_item_summary(rows: Iterator[LineItemSummaryRow]) -> LineItemSummary:
    n = high_risk = 0
    total_usd = 0.0
    for row in rows:
        n += 1
        total_usd += row.unit_usd
        high_risk += row.item_risk >= 35
    return LineItemSummary(n, high_risk, round(total_usd, 2))


def exploratory_vip_audit(amount_usd: list[float], triage: list[str]) -> list[str]:
    out = []
    for amount, decision in zip(amount_usd, triage, strict=True):
        if amount < 1500:
            out.append("STD")
        elif decision == "approve":
            out.append("VIP_CLEAR")
        else:
            out.append("VIP_HOLD")
    return out
