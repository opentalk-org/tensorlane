from collections.abc import Iterator

from ops._types import (
    AdEvent,
    AttributionState,
    BidInfo,
    ConversionMetric,
    EnrichedEvent,
    FraudAlert,
    ImpressionMetric,
)


def make_events(region: str, currency: str) -> Iterator[AdEvent]:
    for i in range(20):
        yield AdEvent(
            f"{region}_c1_{i}",
            "camp_only_imp",
            region,
            "impression",
            150 + i * 5,
            currency,
            400,
            "residential",
            0.0,
        )
    for i in range(15):
        yield AdEvent(
            f"{region}_c2_{i}",
            "camp_only_conv",
            region,
            "conversion",
            0,
            currency,
            500,
            "mobile",
            12.5 + i,
        )
    for i in range(10):
        yield AdEvent(
            f"{region}_c3_{i}",
            "camp_only_fraud",
            region,
            "fraud_probe",
            600,
            currency,
            10,
            "datacenter",
            0.0,
        )
    for i in range(10):
        yield AdEvent(
            f"{region}_c4_imp_{i}",
            "camp_all_three",
            region,
            "impression",
            800,
            currency,
            20,
            "datacenter",
            0.0,
        )
        yield AdEvent(
            f"{region}_c4_conv_{i}",
            "camp_all_three",
            region,
            "conversion",
            200,
            currency,
            300,
            "residential",
            25.0,
        )
    for i in range(5):
        yield AdEvent(
            f"{region}_c5_{i}",
            "camp_state_only",
            region,
            "fraud_probe",
            100,
            currency,
            500,
            "residential",
            0.0,
        )


def normalize_bid(bid_cents: int, currency: str, region: str) -> BidInfo:
    fx = {"USD": 1.0, "EUR": 1.1, "GBP": 1.25}[currency]
    usd = round(bid_cents / 100.0 * fx, 4)
    return BidInfo(usd, region, usd >= 5.0)


def score_fraud(bid_info: BidInfo, click_ms: int, ip_bucket: str) -> float:
    """Compute fraud risk score [0.0, 1.0]."""
    score = 0.05
    if click_ms < 50:
        score += 0.55
    elif click_ms < 150:
        score += 0.20
    if ip_bucket == "datacenter":
        score += 0.35
    if bid_info.high_value:
        score += 0.05
    return round(min(1.0, score), 4)


def enrich_event_record(
    event_type: str, campaign_id: str, bid: BidInfo, risk: float, revenue_usd: float
) -> EnrichedEvent:
    return EnrichedEvent(event_type, campaign_id, bid.region, bid.usd, risk, revenue_usd)


def attribute_campaign(
    rows: Iterator[EnrichedEvent],
) -> Iterator[ImpressionMetric | ConversionMetric | FraudAlert | AttributionState]:
    impressions = conversions = seen = 0
    spend = revenue = max_risk = 0.0
    for row in rows:
        seen += 1
        max_risk = max(max_risk, row.risk)
        if row.event_type == "impression":
            impressions += 1
            spend = round(spend + row.usd, 4)
        elif row.event_type == "conversion":
            conversions += 1
            revenue = round(revenue + row.revenue_usd, 4)
        elif row.event_type != "fraud_probe":
            raise ValueError(f"unknown event {row.event_type}")
    if not seen:
        return
    prefix = f"{row.region}:{row.campaign_id}"
    yield AttributionState(impressions, spend, conversions, revenue, max_risk, seen)
    if impressions:
        yield ImpressionMetric(f"{prefix}:imp", impressions, spend)
    if conversions:
        yield ConversionMetric(f"{prefix}:conv", conversions, revenue)
    if max_risk >= 0.80:
        yield FraudAlert(f"{prefix}:fraud", "CRITICAL" if max_risk >= 0.90 else "HIGH", max_risk)


def triage_alert(region: str, campaign_id: str, severity: str, max_risk: float) -> str:
    """Format FraudAlert fields for triage."""
    return f"{region}|{campaign_id}|{severity}|{max_risk:.2f}"
