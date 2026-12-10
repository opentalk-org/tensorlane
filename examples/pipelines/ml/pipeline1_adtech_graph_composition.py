"""Pipeline 1: Enterprise Ad-Tech Multi-Channel Attribution & Bidding Lakehouse."""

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


# ── Record types for union-typed stream ─────────────────────────────────────────


@dataclass
class ImpressionMetric:
    id: str
    campaign_id: str
    region: str
    impressions: int
    total_spend: float


@dataclass
class ConversionMetric:
    id: str
    campaign_id: str
    region: str
    conversions: int
    revenue: float


@dataclass
class FraudAlert:
    id: str
    campaign_id: str
    region: str
    severity: str
    max_risk: float


@dataclass
class AttributionState:
    impressions: int
    spend: float
    conversions: int
    revenue: float
    max_risk: float
    seen: int


class BidInfo(TypedDict):
    usd: float
    region: str
    high_value: bool


class EnrichedEvent(TypedDict):
    event_type: str
    campaign_id: str
    region: str
    usd: float
    risk: float
    revenue_usd: float


class StagedEvent(TypedDict):
    campaign_id: str
    enriched: EnrichedEvent


# ── Ops ─────────────────────────────────────────────────────────────────────────


def normalize_bid(bid_cents: int, currency: str, region: str) -> BidInfo:
    """Unstored intermediate: normalize bid to USD."""
    fx = {"USD": 1.0, "EUR": 1.1, "GBP": 1.25}.get(currency, 1.0)
    usd = round((bid_cents / 100.0) * fx, 4)
    return {"usd": usd, "region": region, "high_value": usd >= 5.0}


def score_fraud(bid_info: BidInfo, click_ms: int, ip_bucket: str) -> float:
    """Compute fraud risk score [0.0, 1.0]."""
    score = 0.05
    if click_ms < 50:
        score += 0.55
    elif click_ms < 150:
        score += 0.20
    if ip_bucket == "datacenter":
        score += 0.35
    if bid_info["high_value"]:
        score += 0.05
    return round(min(1.0, score), 4)


def enrich_event_record(
    event_type: str,
    campaign_id: str,
    region: str,
    bid_info: BidInfo,
    risk: float,
    revenue_usd: float,
) -> EnrichedEvent:
    """Combine into enriched event payload for streaming attribution."""
    return {
        "event_type": event_type,
        "campaign_id": campaign_id,
        "region": region,
        "usd": bid_info["usd"],
        "risk": risk,
        "revenue_usd": revenue_usd,
    }


def attribute_campaign(
    rows: Iterator[StagedEvent],
    state: AttributionState | None = None,
) -> Iterator[ImpressionMetric | ConversionMetric | FraudAlert | AttributionState]:
    """Stateful by-campaign stream emitting heterogeneous union record types."""
    st = state or AttributionState(
        impressions=0, spend=0.0, conversions=0, revenue=0.0, max_risk=0.0, seen=0
    )
    campaign_id = ""
    region = ""
    batch_imp = 0
    batch_conv = 0
    batch_fraud = False

    for row in rows:
        payload = row["enriched"]
        campaign_id = payload["campaign_id"]
        region = payload["region"]
        etype = payload["event_type"]
        risk = payload["risk"]
        st.seen += 1
        st.max_risk = max(st.max_risk, risk)

        if etype == "impression":
            st.impressions += 1
            st.spend = round(st.spend + payload["usd"], 4)
            batch_imp += 1
        elif etype == "conversion":
            st.conversions += 1
            st.revenue = round(st.revenue + payload["revenue_usd"], 4)
            batch_conv += 1
        elif etype == "fraud_probe":
            pass

        if risk >= 0.80:
            batch_fraud = True

    if st.seen == 0:
        return

    yield AttributionState(
        impressions=st.impressions,
        spend=st.spend,
        conversions=st.conversions,
        revenue=st.revenue,
        max_risk=st.max_risk,
        seen=st.seen,
    )

    if batch_imp > 0:
        yield ImpressionMetric(
            id=f"{region}:{campaign_id}:imp",
            campaign_id=campaign_id,
            region=region,
            impressions=st.impressions,
            total_spend=st.spend,
        )
    if batch_conv > 0:
        yield ConversionMetric(
            id=f"{region}:{campaign_id}:conv",
            campaign_id=campaign_id,
            region=region,
            conversions=st.conversions,
            revenue=st.revenue,
        )
    if batch_fraud:
        yield FraudAlert(
            id=f"{region}:{campaign_id}:fraud",
            campaign_id=campaign_id,
            region=region,
            severity="CRITICAL" if st.max_risk >= 0.90 else "HIGH",
            max_risk=st.max_risk,
        )


def triage_alert(region: str, campaign_id: str, severity: str, max_risk: float) -> str:
    """Format FraudAlert fields for triage."""
    return f"{region}|{campaign_id}|{severity}|{max_risk:.2f}"


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_events(region: str, currency: str) -> list[dict]:
    rows = []
    for i in range(20):
        rows.append(
            {
                "id": f"{region}_c1_{i}",
                "campaign_id": "camp_only_imp",
                "region": region,
                "event_type": "impression",
                "bid_cents": 150 + i * 5,
                "currency": currency,
                "click_ms": 400,
                "ip_bucket": "residential",
                "revenue_usd": 0.0,
            }
        )
    for i in range(15):
        rows.append(
            {
                "id": f"{region}_c2_{i}",
                "campaign_id": "camp_only_conv",
                "region": region,
                "event_type": "conversion",
                "bid_cents": 0,
                "currency": currency,
                "click_ms": 500,
                "ip_bucket": "mobile",
                "revenue_usd": 12.5 + i,
            }
        )
    for i in range(10):
        rows.append(
            {
                "id": f"{region}_c3_{i}",
                "campaign_id": "camp_only_fraud",
                "region": region,
                "event_type": "fraud_probe",
                "bid_cents": 600,
                "currency": currency,
                "click_ms": 10,
                "ip_bucket": "datacenter",
                "revenue_usd": 0.0,
            }
        )
    for i in range(10):
        rows.append(
            {
                "id": f"{region}_c4_imp_{i}",
                "campaign_id": "camp_all_three",
                "region": region,
                "event_type": "impression",
                "bid_cents": 800,
                "currency": currency,
                "click_ms": 20,
                "ip_bucket": "datacenter",
                "revenue_usd": 0.0,
            }
        )
        rows.append(
            {
                "id": f"{region}_c4_conv_{i}",
                "campaign_id": "camp_all_three",
                "region": region,
                "event_type": "conversion",
                "bid_cents": 200,
                "currency": currency,
                "click_ms": 300,
                "ip_bucket": "residential",
                "revenue_usd": 25.0,
            }
        )
    for i in range(5):
        rows.append(
            {
                "id": f"{region}_c5_{i}",
                "campaign_id": "camp_state_only",
                "region": region,
                "event_type": "fraud_probe",
                "bid_cents": 100,
                "currency": currency,
                "click_ms": 500,
                "ip_bucket": "residential",
                "revenue_usd": 0.0,
            }
        )
    return rows


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_adtech_") as tmp:
        p = fg.project("adtech_r3", store=os.path.join(tmp, "store"))
        ns = "adtech_r3.pipeline1_adtech_graph_composition"
        p.append(_LANE, f"{ns}.us_events", make_events("US", "USD"))
        p.append(_LANE, f"{ns}.eu_events", make_events("EU", "EUR"))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job = p.run_lane(TRUN_PATH, target="phase1_attribution").wait(60)
        assert job.status == "succeeded", (
            f"job failed: {job.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        alerts = p.sql(_LANE, f"SELECT * FROM {ns}.global_alerts").to_pylist()
        roi = p.sql(_LANE, f"SELECT * FROM {ns}.us_roi").to_pylist()
        print(f"ADTECH FINISHED in {time.monotonic() - t0:.2f}s (global_alerts={len(alerts)}, us_roi={len(roi)})")


if __name__ == "__main__":
    main()
