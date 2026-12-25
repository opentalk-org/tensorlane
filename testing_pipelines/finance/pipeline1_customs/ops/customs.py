"""Simulated schedule v2 for the synthetic shipment fixture."""

import asyncio
from collections.abc import Iterator

from ops._types import ExposureAudit, HsClassification, Shipment, ShipmentAuditRow


def shipments_feed(n: int) -> Iterator[Shipment]:
    categories = ("electronics", "apparel", "steel", "pharma", "machinery")
    origins = ("DE", "JP", "VN", "BR", "MX")
    for i in range(n):
        category = categories[i % len(categories)]
        yield Shipment(
            f"SHP-{i:04d}",
            f"{category} commercial consignment lot #{i}",
            category,
            origins[(i // len(categories)) % len(origins)],
            500.0 + (i % 25) * 185.5,
            round(12.0 + (i % 15) * 8.4, 2),
        )


async def classify_hs(description: str, origin_country: str) -> HsClassification:
    await asyncio.sleep(0.012)
    rates = {
        "electronics": ("8517.13", 0.025),
        "apparel": ("6204.62", 0.120),
        "steel": ("7208.51", 0.150),
        "pharma": ("3004.90", 0.000),
        "machinery": ("8479.89", 0.045),
    }
    preference = {"DE": 0.9, "JP": 0.95, "VN": 1.0, "BR": 1.05, "MX": 0.8}
    words = description.split()
    if not words or words[0] not in rates:
        raise ValueError(f"unclassified shipment {description!r}")
    code, base_rate = rates[words[0]]
    return HsClassification(
        code,
        code[:2],
        round(base_rate * preference.get(origin_country, 1.0), 6),
        "v2",
    )


def estimate_duty(
    declared_value_usd: float, weight_kg: float, chapter: str, effective_rate: float
) -> float:
    surcharge = 150.0 if chapter == "72" and declared_value_usd > 3000 else 0.0
    handling = 25.0 + 0.45 * weight_kg
    return round(declared_value_usd * effective_rate + surcharge + handling, 2)


def exposure_summary(
    rows: Iterator[ShipmentAuditRow], high_duty: float
) -> ExposureAudit:
    total_value = total_duty = 0.0
    count = high = 0
    for row in rows:
        count += 1
        total_value += row.declared_value_usd
        total_duty += row.duty
        high += row.duty >= high_duty
    return ExposureAudit(count, round(total_value, 2), round(total_duty, 2), high)
