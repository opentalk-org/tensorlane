"""Pipeline 1 (Small, 3 ops): Cross-Border Customs HS-Code Classification & Duty Estimation."""

from __future__ import annotations

import asyncio
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class HsClassification(TypedDict):
    hs_code: str
    chapter: str
    effective_rate: float
    schedule_ver: str


class ExposureAudit(TypedDict):
    shipment_count: int
    total_value_usd: float
    total_duty_usd: float
    high_duty_count: int


class ShipmentAuditRow(TypedDict):
    declared_value_usd: float
    duty: float

BASE_RATES_V1 = {
    "electronics": ("8517.13", "85", 0.025),
    "apparel": ("6204.62", "62", 0.120),
    "steel": ("7208.51", "72", 0.050),
    "pharma": ("3004.90", "30", 0.000),
    "machinery": ("8479.89", "84", 0.035),
}

BASE_RATES_V2 = {
    "electronics": ("8517.13", "85", 0.025),
    "apparel": ("6204.62", "62", 0.120),
    "steel": ("7208.51", "72", 0.150),  # Section 232 tariff hike: 5% -> 15%
    "pharma": ("3004.90", "30", 0.000),
    "machinery": ("8479.89", "84", 0.045),  # +1% adjustment
}

ORIGIN_PREFERENCE = {"DE": 0.90, "JP": 0.95, "VN": 1.00, "BR": 1.05, "MX": 0.80}


def make_shipments(n: int = 120) -> list[dict]:
    categories = list(BASE_RATES_V1.keys())
    origins = list(ORIGIN_PREFERENCE.keys())
    rows = []
    for i in range(n):
        cat = categories[i % len(categories)]
        orig = origins[(i // len(categories)) % len(origins)]
        rows.append(
            {
                "id": f"SHP-{i:04d}",
                "description": f"{cat} commercial consignment lot #{i}",
                "category": cat,
                "origin_country": orig,
                "declared_value_usd": round(500.0 + (i % 25) * 185.5, 2),
                "weight_kg": round(12.0 + (i % 15) * 8.4, 2),
            }
        )
    return rows


async def _classify_hs_v2(description: str, origin_country: str) -> HsClassification:
    """Updated tariff schedule v2 (steel hike + machinery adjustment)."""
    await asyncio.sleep(0.012)
    cat = description.split()[0]
    hs_code, chapter, base_rate = BASE_RATES_V2[cat]
    pref = ORIGIN_PREFERENCE.get(origin_country, 1.0)
    return {
        "hs_code": hs_code,
        "chapter": chapter,
        "effective_rate": round(base_rate * pref, 6),
        "schedule_ver": "v2",
    }


def _estimate_duty_fixed(declared_value_usd: float, weight_kg: float, hs: HsClassification) -> float:
    base_duty = declared_value_usd * hs["effective_rate"]
    quota_surcharge = 150.0 if (hs["chapter"] == "72" and declared_value_usd > 3000.0) else 0.0
    handling = 25.0 + 0.45 * weight_kg
    return round(base_duty + quota_surcharge + handling, 2)


def _single_use_exposure_audit(rows: Iterable[ShipmentAuditRow]) -> ExposureAudit:
    """One-off exposure summary across all classified shipments."""
    total_val = 0.0
    total_duty = 0.0
    high_duty_count = 0
    count = 0
    for r in rows:
        count += 1
        total_val += float(r["declared_value_usd"])
        d = float(r["duty"])
        total_duty += d
        if d >= 250.0:
            high_duty_count += 1
    return {
        "shipment_count": count,
        "total_value_usd": round(total_val, 2),
        "total_duty_usd": round(total_duty, 2),
        "high_duty_count": high_duty_count,
    }


def main() -> None:
    rows = make_shipments(120)
    with tempfile.TemporaryDirectory(prefix="fg_p1_customs_") as tmpdir:
        p = fg.project("customs_hs_triage", store=tmpdir)
        p.append(_LANE, "customs_hs_triage.pipeline1_customs.shipments", rows)

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"

        res = p.sql(_LANE, "SELECT _id, declared_value_usd, weight_kg, hs, duty FROM customs_hs_triage.pipeline1_customs.shipments").to_pylist()
        assert len(res) == 120
        assert all(r["duty"] is not None for r in res)
        print("PIPELINE 1 (Customs) PASSED ALL CHECKS!")


if __name__ == "__main__":
    main()
