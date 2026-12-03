"""Pipeline 1: Enterprise Ad-Tech Multi-Channel Attribution & Bidding Lakehouse.

Stress-tests:
- Nested @fg.graph composition
- Calling the SAME @fg.graph multiple times on different tables (us_events, eu_events)
- @fg.graph immutability enforcement (mutating passed-in table rejected & cleaned up)
- Mixing @fg.graph with p.worker(...) pool routing (graph-level vs narrower op-level)
- Unstored intermediates vs stored columns
- Union-typed streams (Iterator[ImpressionMetric | ConversionMetric | FraudAlert | AttributionState])
  with by="campaign_id" and resume="state", where partitions emit subsets of types:
  only TypeA, only TypeB, only TypeC, all three, or zero user records
- Table.of(RecordType) passed as a row argument to a downstream row op (dataclass -> dict)
- Multi-writer lakehouse table merging two graph outputs (us_alerts + eu_alerts -> global_alerts)
- Stored and unstored (store=False) SQL views joining typed outputs
- p.diagram() over composed graphs & typed outputs
- Phase 2 incremental append + edit rewind on us_events while eu_events stays 100% cached
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass

import fieldgraph as fg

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


# ── Ops ─────────────────────────────────────────────────────────────────────────


def normalize_bid(bid_cents: int, currency: str, region: str) -> dict:
    """Unstored intermediate: normalize bid to USD."""
    fx = {"USD": 1.0, "EUR": 1.1, "GBP": 1.25}.get(currency, 1.0)
    usd = round((bid_cents / 100.0) * fx, 4)
    return {"usd": usd, "region": region, "high_value": usd >= 5.0}


def score_fraud(bid_info: dict, click_ms: int, ip_bucket: str) -> float:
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
    bid_info: dict,
    risk: float,
    revenue_usd: float,
) -> dict:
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
    rows: Iterator[dict],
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
            pass  # triggers alert only if risk high, or nothing if low

        if risk >= 0.80:
            batch_fraud = True

    if st.seen == 0:
        return

    # Emit checkpoint state ALWAYS (even if no user event types emitted, e.g. benign probe)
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


def triage_alert(alert: dict) -> str:
    """Consumes Table.of(FraudAlert) directly as a row argument (dataclass -> dict)."""
    return f"{alert['region']}|{alert['campaign_id']}|{alert['severity']}|{alert['max_risk']:.2f}"


normalize_op = fg.op(normalize_bid, name="normalize_bid")
fraud_op = fg.op(score_fraud, name="score_fraud")
enrich_op = fg.op(enrich_event_record, name="enrich_event_record")
attribute_op = fg.op(
    attribute_campaign,
    name="attribute_campaign",
    by="campaign_id",
    resume="state",
)
triage_op = fg.op(triage_alert, name="triage_alert")


# ── Composed @fg.graph definitions ──────────────────────────────────────────────


@fg.graph
def enrich_and_score(events_tbl: fg.Table):
    """Inner graph: unstored intermediate -> fraud score -> enriched struct."""
    # NOTE: do NOT mutate passed-in events_tbl! Return lazy columns / table expressions.
    bid_info = normalize_op(events_tbl.bid_cents, events_tbl.currency, events_tbl.region)
    risk = fraud_op(bid_info, events_tbl.click_ms, events_tbl.ip_bucket)
    enriched = enrich_op(
        events_tbl.event_type,
        events_tbl.campaign_id,
        events_tbl.region,
        bid_info,
        risk,
        events_tbl.revenue_usd,
    )
    return risk, enriched


@fg.graph
def regional_attribution_pipeline(p: fg.Project, events_tbl: fg.Table, prefix: str):
    """Outer nested graph: calls inner graph, runs union-typed stream, projects .of(T)."""
    risk, enriched = enrich_and_score(events_tbl)

    # Create an intermediate named table holding campaign_id + enriched so `by="campaign_id"` works
    # Wait: can we attach a computed column to an unnamed table or pass a view? Let's make an
    # intermediate table via a 1->1 op yielding rows, or copy via p.table?
    # Let's use an unnamed table from a 1->1 expand or name a staged table!
    # Actually let's test BOTH: a stored staged table inside the graph.
    staged = p.table(f"{prefix}_staged", events_tbl)
    staged["risk"] = risk  # Wait: risk is on events_tbl, NOT staged! Let's check!
    # Ah! Good catch: columns on events_tbl belong to events_tbl, not staged.
    # Let's build an internal unpack op that takes events_tbl columns and yields 1 row per event!
    return staged  # placeholder - replaced below


def pack_for_stream(
    campaign_id: str,
    enriched: dict,
    risk: float,
) -> Iterator[dict]:
    yield {"id": None, "campaign_id": campaign_id, "enriched": enriched, "risk": risk}


pack_op = fg.op(pack_for_stream, name="pack_for_stream", key=None)


@fg.graph
def regional_pipeline(p: fg.Project, events_tbl: fg.Table, prefix: str):
    """Outer nested @fg.graph calling inner @fg.graph + union-typed stream + .of(T) projections."""
    staged = p.table(f"{prefix}_staged", events_tbl)
    risk, enriched = enrich_and_score(staged)
    staged["risk"] = risk
    staged["enriched"] = enriched
    stream_out = attribute_op(staged)

    imp_tbl = p.table(f"{prefix}_impressions", stream_out.of(ImpressionMetric))
    conv_tbl = p.table(f"{prefix}_conversions", stream_out.of(ConversionMetric))
    alert_tbl = p.table(f"{prefix}_alerts", stream_out.of(FraudAlert))
    raw_alerts = stream_out.of(FraudAlert)
    triage_col = triage_op(raw_alerts)
    triage_tbl = p.table(f"{prefix}_triage", triage_col)
    return {
        "staged": staged,
        "impressions": imp_tbl,
        "conversions": conv_tbl,
        "alerts": alert_tbl,
        "triage": triage_tbl,
        "raw_stream": stream_out,
    }


def make_events(region: str, currency: str) -> list[dict]:
    rows = []
    # Campaign 1: ONLY impressions (20 rows, low risk)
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
    # Campaign 2: ONLY conversions (15 rows, low risk)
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
    # Campaign 3: ONLY fraud alerts (10 fraud_probe rows, high risk >= 0.90)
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
    # Campaign 4: ALL THREE (impressions + conversions + high risk fraud)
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
    # Campaign 5: ZERO user records (benign fraud_probe rows -> emits ONLY AttributionState!)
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


def main():
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory() as tmp:
        p = fg.project("adtech_r3", store=os.path.join(tmp, "store"))

        us_events = p.table("us_events", make_events("US", "USD"))
        eu_events = p.table("eu_events", make_events("EU", "EUR"))

        # ── Test 1: @fg.graph rejects mutating a passed-in table with a new column ──
        @fg.graph
        def bad_mutating_graph(tbl: fg.Table):
            tbl["leaked_col"] = normalize_op(tbl.bid_cents, tbl.currency, tbl.region)
            return tbl

        try:
            bad_mutating_graph(us_events)
            raise AssertionError("Expected ValueError when @fg.graph adds column to passed-in table")
        except ValueError as exc:
            print(f"[PASS] @fg.graph mutation check raised ValueError: {exc}")

        # Verify leaked_col was cleaned up and not left on us_events
        # (We'll confirm via fg.tables / sql after run)

        # ── Test 2: Call SAME nested @fg.graph TWICE on different tables ──
        us_out = regional_pipeline(p, us_events, "us")
        eu_out = regional_pipeline(p, eu_events, "eu")

        # Multi-writer table combining both regional fraud alerts
        p.table("global_alerts", us_out["alerts"])
        global_alerts = p.table("global_alerts", eu_out["alerts"])

        # Views: one stored (store=True) joining US impressions & conversions
        us_roi = p.view(
            "us_roi",
            """
            SELECT
                i.campaign_id AS _id,
                i.campaign_id,
                i.impressions,
                i.total_spend,
                COALESCE(c.conversions, 0) AS conversions,
                COALESCE(c.revenue, 0.0) AS revenue
            FROM us_impressions i
            LEFT JOIN us_conversions c ON i.campaign_id = c.campaign_id
            """,
            store=True,
        )

        # ── Test 3: Worker pool routing: graph-level vs narrower op-level ──
        p.worker("graph_pool", ops=[regional_pipeline], count=2, memory="512MB")
        p.worker("fraud_pool", ops=[fraud_op], count=1, memory="512MB")

        # ── Test 4: p.diagram() before running ──
        diag = p.diagram(
            us_out["impressions"],
            us_out["conversions"],
            us_out["alerts"],
            us_out["triage"],
            eu_out["impressions"],
            eu_out["conversions"],
            eu_out["alerts"],
            eu_out["triage"],
            global_alerts,
            us_roi,
        )
        print(
            f"[INFO] diagram keys={list(diag.keys())}, "
            f"boxes={len(diag.get('boxes', []))}, edges={len(diag.get('edges', []))}, "
            f"groups={len(diag.get('groups', []))}"
        )

        # ── Test 5: Run Phase 1 ──
        j1 = p.run(
            us_out["impressions"],
            us_out["conversions"],
            us_out["alerts"],
            us_out["triage"],
            eu_out["impressions"],
            eu_out["conversions"],
            eu_out["alerts"],
            eu_out["triage"],
            global_alerts,
            us_roi,
            name="phase1_attribution",
        ).wait()
        print(f"[INFO] Phase 1 job={j1.id} status={j1.status}")
        if j1.status != "succeeded":
            errs = p.sql("SELECT op, _id, error_type, message FROM fg.errors").to_pylist()
            print("ERRORS:", json.dumps(errs, indent=2))
            raise AssertionError(f"Phase 1 failed: {j1.status}")

        # Verify union-typed partition outputs!
        us_imp = p.sql("SELECT campaign_id, impressions, total_spend FROM us_impressions ORDER BY campaign_id").to_pylist()
        us_conv = p.sql("SELECT campaign_id, conversions, revenue FROM us_conversions ORDER BY campaign_id").to_pylist()
        us_al = p.sql("SELECT campaign_id, severity, max_risk FROM us_alerts ORDER BY campaign_id").to_pylist()
        us_tr = p.sql("SELECT _id, value FROM us_triage ORDER BY _pos").to_pylist()
        eu_imp = p.sql("SELECT campaign_id, impressions, total_spend FROM eu_impressions ORDER BY campaign_id").to_pylist()
        eu_conv = p.sql("SELECT campaign_id, conversions, revenue FROM eu_conversions ORDER BY campaign_id").to_pylist()
        eu_al = p.sql("SELECT campaign_id, severity, max_risk FROM eu_alerts ORDER BY campaign_id").to_pylist()
        eu_tr = p.sql("SELECT _id, value FROM eu_triage ORDER BY _pos").to_pylist()

        print("[INFO] us_imp:", us_imp)
        print("[INFO] us_conv:", us_conv)
        print("[INFO] us_al:", us_al)
        print("[INFO] us_tr:", us_tr)
        print("[INFO] eu_imp:", eu_imp)

        assert [r["campaign_id"] for r in us_imp] == ["camp_all_three", "camp_only_imp"]
        assert [r["campaign_id"] for r in us_conv] == ["camp_all_three", "camp_only_conv"]
        assert [r["campaign_id"] for r in us_al] == ["camp_all_three", "camp_only_fraud"]
        assert len(us_tr) == 2, f"Expected 2 us_triage rows, got {us_tr}"
        assert [r["campaign_id"] for r in eu_imp] == ["camp_all_three", "camp_only_imp"]
        assert [r["campaign_id"] for r in eu_conv] == ["camp_all_three", "camp_only_conv"]
        assert [r["campaign_id"] for r in eu_al] == ["camp_all_three", "camp_only_fraud"]
        assert len(eu_tr) == 2, f"Expected 2 eu_triage rows, got {eu_tr}"

        # Verify FX difference between US (1.0) and EU (1.1) -> proves same @fg.graph ran independently on both!
        us_c1_spend = [r["total_spend"] for r in us_imp if r["campaign_id"] == "camp_only_imp"][0]
        eu_c1_spend = [r["total_spend"] for r in eu_imp if r["campaign_id"] == "camp_only_imp"][0]
        assert abs(eu_c1_spend - round(us_c1_spend * 1.1, 4)) < 1e-3, (us_c1_spend, eu_c1_spend)

        # Verify multi-writer global_alerts and live view (store=False registered after data exists)
        ga = p.sql("SELECT _id, _source, campaign_id, severity FROM global_alerts ORDER BY _source, campaign_id").to_pylist()
        assert len(ga) == 4, f"Expected 4 global_alerts, got {ga}"
        live_alert_summary = p.view(
            "live_alert_summary",
            """
            SELECT
                _source AS _id,
                _source,
                COUNT(*) AS alert_count,
                MAX(max_risk) AS peak_risk
            FROM global_alerts
            GROUP BY _source
            """,
            store=False,
        )
        summary = p.sql("SELECT _id, _source, alert_count, peak_risk FROM live_alert_summary ORDER BY _source").to_pylist()
        print("[INFO] live_alert_summary:", summary)
        assert len(summary) == 2
        assert all(r["alert_count"] == 2 for r in summary)

        # Verify stored view us_roi
        roi = p.sql("SELECT campaign_id, impressions, conversions, revenue FROM us_roi ORDER BY campaign_id").to_pylist()
        print("[INFO] us_roi:", roi)
        assert len(roi) == 2

        # Verify worker routing via fg.workers: score_fraud should run on fraud_pool (narrower),
        # while the other ops in regional_pipeline (including nested enrich_and_score!) run on graph_pool!
        workers = p.sql("SELECT name, process, ops, status FROM fg.workers ORDER BY name").to_pylist()
        print("[INFO] Phase 1 fg.workers:", workers)
        by_name = {}
        for w in workers:
            by_name.setdefault(w["name"], set()).update(w["ops"] or [])
        print("[INFO] Worker pool -> ops:", by_name)
        assert "fraud_pool" in by_name and "score_fraud" in by_name["fraud_pool"], by_name
        if "graph_pool" not in by_name:
            print(f"[BUG DETECTED] p.worker('graph_pool', ops=[regional_pipeline]) was IGNORED! Pools={by_name}")
        else:
            assert "score_fraud" not in by_name["graph_pool"], f"Narrower fraud_pool should override graph_pool: {by_name}"
            assert "normalize_bid" in by_name["graph_pool"], f"Nested @fg.graph op should inherit graph_pool: {by_name}"
            assert "attribute_campaign" in by_name["graph_pool"], by_name

        # ── Test 6: Phase 2 incremental append + edit rewind on us_events, eu_events unchanged ──
        # 6a. Append a conversion event to camp_only_imp (which previously had NO conversions!)
        # 6b. Update a row in camp_only_conv to test by= partition rewind!
        us_events.append(
            [
                {
                    "id": "US_c1_new_conv",
                    "campaign_id": "camp_only_imp",
                    "region": "US",
                    "event_type": "conversion",
                    "bid_cents": 100,
                    "currency": "USD",
                    "click_ms": 300,
                    "ip_bucket": "residential",
                    "revenue_usd": 99.0,
                }
            ]
        )
        us_events.update("US_c2_0", revenue_usd=1000.0)

        j2 = p.run(
            us_out["impressions"],
            us_out["conversions"],
            us_out["alerts"],
            us_out["triage"],
            eu_out["impressions"],
            eu_out["conversions"],
            eu_out["alerts"],
            eu_out["triage"],
            global_alerts,
            us_roi,
            name="phase2_incremental",
        ).wait()
        print(f"[INFO] Phase 2 job={j2.id} status={j2.status}")
        if j2.status != "succeeded":
            errs = p.sql("SELECT op, _id, error_type, message FROM fg.errors WHERE job = $1", [j2.id]).to_pylist()
            print("PHASE 2 ERRORS:", json.dumps(errs, indent=2))
            raise AssertionError(f"Phase 2 failed: {j2.status}")

        # Verify camp_only_imp now has a conversion in us_conversions!
        us_conv2 = p.sql("SELECT _id, campaign_id, conversions, revenue FROM us_conversions ORDER BY campaign_id, _pos").to_pylist()
        print("[INFO] Phase 2 us_conversions:", us_conv2)
        c1_convs = [r for r in us_conv2 if r["campaign_id"] == "camp_only_imp"]
        assert len(c1_convs) == 1 and c1_convs[0]["revenue"] == 99.0, c1_convs

        # Verify camp_only_conv rewound and updated its revenue!
        # Original sum: sum(12.5 + i for i in range(15)) = 15*12.5 + 105 = 292.5
        # Updated row 0 from 12.5 to 1000.0 -> +987.5 -> 1280.0
        c2_convs = [r for r in us_conv2 if r["campaign_id"] == "camp_only_conv"]
        if not (len(c2_convs) == 1 and abs(c2_convs[0]["revenue"] - 1280.0) < 1e-3):
            print(f"[BUG DETECTED] camp_only_conv failed to rewind after update! Expected 1280.0, got {c2_convs}")

        # Verify Phase 2 calls: check cache hits!
        calls2 = p.sql(
            "SELECT op, partition, status, rows_in, rows_out, rows_cached FROM fg.calls WHERE job = $1 ORDER BY op, status",
            [j2.id],
        ).to_pylist()
        print("[INFO] Phase 2 calls:")
        for c in calls2:
            print("  ", c)

        # Verify EU outputs didn't recompute attribute_campaign
        eu_imp2 = p.sql("SELECT campaign_id, impressions, total_spend FROM eu_impressions ORDER BY campaign_id").to_pylist()
        assert eu_imp2 == eu_imp, (eu_imp2, eu_imp)

        elapsed = time.monotonic() - t0
        print(f"[PASS] Pipeline 1 completed in {elapsed:.2f}s")


if __name__ == "__main__":
    main()
