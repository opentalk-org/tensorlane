import json
import time
from collections.abc import Iterator

from ops._types import (
    AffectedService,
    Alert,
    BlastRadius,
    ClassifiedAlert,
    Count,
    DedupedAlert,
    DedupState,
    EscalationSummary,
    ParsedAlert,
    SlaBreachSummary,
)

SERVICES = (
    "auth-api",
    "billing-svc",
    "checkout-api",
    "search-index",
    "feed-ranker",
    "notif-worker",
    "media-ingest",
    "ledger-db",
    "session-store",
    "edge-proxy",
    "fraud-scorer",
    "inventory-svc",
    "shipping-api",
    "analytics-pipe",
    "cache-router",
)
METRICS = ("p99_latency_ms", "error_rate_pct", "cpu_throttle_pct", "queue_depth", "oom_kills")
ENVS = ("prod", "prod", "prod", "staging")


def make_alerts(start_idx: int, count: int, faults: bool) -> Iterator[Alert]:
    for i in range(start_idx, start_idx + count):
        svc = SERVICES[i % len(SERVICES)]
        host = f"host-{i % 60:02d}.us-east"
        metric = METRICS[(i // 3) % len(METRICS)]
        env = ENVS[i % len(ENVS)]
        thresh = 100.0 if metric == "p99_latency_ms" else 5.0
        burst = 3.2 if (i % 19 == 0) else (1.8 if (i % 7 == 0) else 0.7)
        val = round(thresh * burst + (i % 11) * 0.4, 2)
        if faults and i % 250 == 19:
            raw_json = f"TRANSIENT_TRUNCATED:{i}"
        elif faults and i % 250 == 143:
            raw_json = "{malformed_json:::"
        else:
            raw_json = json.dumps(
                {
                    "metric": metric,
                    "value": val,
                    "threshold": thresh,
                    "service": svc,
                    "env": env,
                    "code": "E503" if burst > 2.5 else ("E429" if burst > 1.5 else "E200"),
                }
            )
        yield Alert(f"al-{i:05d}", host, 1_700_100_000 + i * 12, raw_json)


def parse_alert(row: Alert) -> ParsedAlert:
    if row.raw_payload.startswith("TRANSIENT_TRUNCATED:"):
        raise RuntimeError(f"truncated alert {row.id}")
    obj = json.loads(row.raw_payload)
    return ParsedAlert(
        row.id,
        row.id,
        row.host,
        row.ts,
        str(obj["metric"]),
        float(obj["value"]),
        float(obj["threshold"]),
        str(obj["service"]),
        str(obj["env"]),
        str(obj["code"]),
    )


def enrich_host_metadata(host: str) -> tuple[str, int, str, int]:
    """Return (owner_team, tier, region, sla_minutes) for an alert host."""
    time.sleep(0.0005)
    host_idx = int(host.split("-")[1].split(".")[0])
    teams = ("core-infra", "payments", "growth", "search-ml", "reliability")
    tier = 1 if host_idx < 20 else (2 if host_idx < 45 else 3)
    return (
        teams[host_idx % len(teams)],
        tier,
        "us-east-1" if host_idx % 2 == 0 else "us-west-2",
        (15, 30, 120)[tier - 1],
    )


def normalize_fingerprint(host: str, env: str, service: str, metric: str) -> str:
    cluster = host.split(".")[0][:-1]
    return f"{env}:{service}:{metric}:{cluster}"


def compute_alert_score(
    value: float, threshold: float, tier: int, env: str, code: str, revision: int
) -> float:
    ratio = value / max(0.01, threshold)
    if revision == 1:
        base = min(60.0, ratio * 22.0)
        tier_bonus = (4 - tier) * 10.0
        env_bonus = 12.0 if env == "prod" else 0.0
        code_bonus = {"E503": 10.0, "E429": 5.0}.get(code, 0.0)
    elif revision == 2:
        base = min(65.0, ratio * 25.0)
        tier_bonus = (4 - tier) * 12.0
        env_bonus = 15.0 if env == "prod" else -5.0
        code_bonus = {"E503": 12.0, "E429": 6.0}.get(code, 0.0)
    else:
        raise ValueError(f"unknown scoring revision {revision}")
    return round(max(0.0, min(100.0, base + tier_bonus + env_bonus + code_bonus)), 2)


def classify_priority(score: float, tier: int) -> tuple[str, bool]:
    """Return (priority, page_oncall) for a scored alert."""
    priority = "P1" if score >= 85 else "P2" if score >= 68 else "P3" if score >= 48 else "P4"
    return priority, priority in ("P1", "P2") and tier <= 2


def dedup_alerts_stream(rows: Iterator[ClassifiedAlert]) -> Iterator[DedupedAlert | DedupState]:
    emitted = 0
    last_ts = 0
    last_score = -1.0
    for row in rows:
        if emitted and row.ts - last_ts < 180 and row.score - last_score < 10:
            continue
        emitted += 1
        last_ts, last_score = row.ts, row.score
        yield DedupedAlert(
            f"dd-{row.alert_id}",
            row.alert_id,
            row.service,
            row.metric,
            row.env,
            row.owner_team,
            row.tier,
            row.sla_minutes,
            row.score,
            row.priority,
            row.page_oncall,
            row.ts,
        )
        if emitted % 10 == 0:
            yield DedupState(last_ts, last_score, emitted)
    if emitted % 10:
        yield DedupState(last_ts, last_score, emitted)


def expand_affected_services(row: DedupedAlert) -> Iterator[AffectedService]:
    dependencies = {
        "auth-api": ["checkout-api", "edge-proxy", "billing-svc"],
        "billing-svc": ["checkout-api", "ledger-db"],
        "checkout-api": ["edge-proxy", "shipping-api", "inventory-svc"],
        "search-index": ["feed-ranker", "edge-proxy"],
        "ledger-db": ["billing-svc", "fraud-scorer", "analytics-pipe"],
        "session-store": ["auth-api", "edge-proxy"],
        "cache-router": ["search-index", "feed-ranker", "checkout-api"],
    }
    for i, service in enumerate((row.service, *dependencies.get(row.service, ()))):
        score = round(row.score * 0.82, 2) if i else row.score
        yield AffectedService(
            f"{row.alert_id}:{i}:{service}",
            row.alert_id,
            row.service,
            service,
            int(i > 0),
            row.priority,
            score,
            row.owner_team,
        )


def estimate_blast_radius(row: AffectedService) -> BlastRadius:
    decay = 1.0 if row.hop == 0 else 0.72
    mult = {"P1": 2.0, "P2": 1.4, "P3": 0.9, "P4": 0.4}[row.priority]
    impact = round(row.base_score * decay * mult, 2)
    return BlastRadius(
        f"bl-{row.alert_id}-{row.hop}-{row.impacted_service}",
        row.alert_id,
        row.impacted_service,
        row.hop,
        row.base_score,
        row.priority,
        row.owner_team,
        impact,
        impact >= 110.0,
    )


def escalation_stream_agg(rows: Iterator[DedupedAlert]) -> EscalationSummary:
    total = p1 = p2 = paged = 0
    by_service: dict[str, int] = {}
    for row in rows:
        total += 1
        if row.priority not in ("P1", "P2"):
            continue
        p1 += row.priority == "P1"
        p2 += row.priority == "P2"
        paged += row.page_oncall
        by_service[row.service] = by_service.get(row.service, 0) + 1
    top = sorted(by_service.items(), key=lambda entry: (-entry[1], entry[0]))[:3]
    return EscalationSummary(total, p1, p2, paged, p1 + p2, [Count(*item) for item in top])


def sla_breach_summary(rows: Iterator[BlastRadius]) -> SlaBreachSummary:
    by_team: dict[str, int] = {}
    visible = 0
    peak = 0.0
    for row in rows:
        if row.customer_visible:
            visible += 1
            by_team[row.owner_team] = by_team.get(row.owner_team, 0) + 1
        peak = max(peak, row.impact_score)
    return SlaBreachSummary(
        len(by_team), visible, peak, [Count(*item) for item in sorted(by_team.items())]
    )
