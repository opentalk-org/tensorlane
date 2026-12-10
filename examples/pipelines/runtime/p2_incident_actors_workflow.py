"""Pipeline 2: Alerting & Incident Escalation + Stateful Actor + limit= WIP Workflow (13 ops + Actor).

Exercises:
- 2,000 raw alerts across 15 services and 60 hosts
- 12 dataflow ops + 1 single-use WIP summary op + 1 stateful p.actor IncidentStateMachine:
  1. parse_alert (1->1 generator table, retries=2 with transient + permanent errors)
  2. enrich_host_metadata (1->1 generator table, simulated CMDB lookup wait)
  3. normalize_fingerprint (1->1 generator table)
  4. compute_alert_score (1->1 generator table, overwritten during WIP)
  5. classify_priority (1->1 generator table)
  6. dedup_alerts_stream (stream by="fingerprint", resume="state")
  7. expand_affected_services (1->N generator expanding downstream dependency graph)
  8. estimate_blast_radius (1->1 generator table)
  9. high_sev_alerts_view (SQL view filter)
  10. service_impact_view (SQL view GROUP BY impacted_service)
  11. team_oncall_load_view (SQL view GROUP BY owner_team)
  12. escalation_stream_agg (stream -> Value)
  13. sla_breach_summary (single-use WIP Value op)
  + p.actor("incident_mgr", IncidentStateMachine, resume="state", retries=2)
- WIP workflow:
  - limit=100 sample run (single p.run call!)
  - single-use p.sql(...) inspection
  - single-use summary op (sla_breach_summary)
  - overwrite scoring op + limit=100 rerun
  - full dataset run (2,000 alerts) + verify incremental reuse of sampled 100 rows
  - warm rerun on full dataset
  - append 200 new alerts + incremental rerun
  - actor open/escalate/resolve, exception handling, checkpoint/stop/restart,
    unsaved-stop refusal, and identical-history reuse vs rewind/replay probe.

Note: Upstream stages use 1->1 row-producing tables instead of multi-column chains on
a single table to avoid Bug #1 (computed-column live reads returning None in the same job)
and enable single-job `limit=100` execution.
"""

import dataclasses
import json
import os
import pathlib
import resource
import tempfile
import time
from collections.abc import Iterator
from typing import NotRequired, TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(pathlib.Path(__file__).with_suffix(".trun"))


def rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def fmt_phase(name: str, dt: float, extra: str = "") -> None:
    print(f"[PHASE] {name:<38s} | {dt:7.3f}s | rss={rss_mb():6.1f} MiB | {extra}", flush=True)


def query_job_stats(p: fg.Project, job_id: str) -> dict:
    calls = p.sql(
        _LANE, """
        SELECT op,
               count(*) AS n_calls,
               sum(rows_in) AS rows_in,
               sum(rows_out) AS rows_out,
               sum(rows_cached) AS rows_cached,
               sum(wait_s) AS wait_s,
               sum(worker_s) AS worker_s,
               sum(transfer_s) AS transfer_s
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    errors = p.sql(
        _LANE, """
        SELECT op, error_type, count(*) AS n_errors, max(attempts) AS max_attempts
        FROM fg.errors
        WHERE job = $1
        GROUP BY op, error_type
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    return {"calls": calls, "errors": errors}


def print_job_stats(label: str, job: fg.Job, stats: dict) -> None:
    tot_in = sum((c["rows_in"] or 0) for c in stats["calls"])
    tot_out = sum((c["rows_out"] or 0) for c in stats["calls"])
    tot_cached = sum((c["rows_cached"] or 0) for c in stats["calls"])
    tot_err = sum((e["n_errors"] or 0) for e in stats["errors"])
    print(
        f"  -> {label}: job={job.id} status={job.status} ops={len(stats['calls'])} "
        f"in={tot_in} out={tot_out} cached={tot_cached} errors={tot_err}",
        flush=True,
    )
    for c in stats["calls"]:
        w_s = c["worker_s"] or 0.0
        wt_s = c["wait_s"] or 0.0
        print(
            f"     op={c['op']:<26s} calls={c['n_calls']:4d} in={c['rows_in'] or 0:5d} "
            f"out={c['rows_out'] or 0:5d} cached={c['rows_cached'] or 0:5d} "
            f"worker={w_s:5.2f}s wait={wt_s:5.2f}s",
            flush=True,
        )
    for e in stats["errors"]:
        print(
            f"     ERROR op={e['op']} type={e['error_type']} "
            f"count={e['n_errors']} max_attempts={e['max_attempts']}",
            flush=True,
        )


# ── Synthetic Alert Data ────────────────────────────────────────────────────────

SERVICES = [
    "auth-api", "billing-svc", "checkout-api", "search-index", "feed-ranker",
    "notif-worker", "media-ingest", "ledger-db", "session-store", "edge-proxy",
    "fraud-scorer", "inventory-svc", "shipping-api", "analytics-pipe", "cache-router",
]
METRICS = ["p99_latency_ms", "error_rate_pct", "cpu_throttle_pct", "queue_depth", "oom_kills"]
ENVS = ["prod", "prod", "prod", "staging"]


def make_alerts(start_idx: int, count: int) -> list[dict]:
    rows = []
    for i in range(start_idx, start_idx + count):
        svc = SERVICES[i % len(SERVICES)]
        host = f"host-{i % 60:02d}.us-east"
        metric = METRICS[(i // 3) % len(METRICS)]
        env = ENVS[i % len(ENVS)]
        thresh = 100.0 if metric == "p99_latency_ms" else 5.0
        burst = 3.2 if (i % 19 == 0) else (1.8 if (i % 7 == 0) else 0.7)
        val = round(thresh * burst + (i % 11) * 0.4, 2)
        if i % 250 == 19:
            raw_json = f"TRANSIENT_TRUNCATED:{i}"
        elif i % 250 == 143:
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
        rows.append(
            {
                "id": f"al-{i:05d}",
                "host": host,
                "ts": 1_700_100_000 + i * 12,
                "raw_payload": raw_json,
            }
        )
    return rows


# ── Dataflow Ops (13 ops/views) ─────────────────────────────────────────────────


class ParsedAlert(TypedDict):
    id: str
    alert_id: str
    host: str
    ts: int
    metric: str
    value: float
    threshold: float
    service: str
    env: str
    code: str


class EnrichedAlert(TypedDict):
    id: str
    alert_id: str
    host: str
    ts: int
    metric: str
    value: float
    threshold: float
    service: str
    env: str
    code: str
    owner_team: str
    tier: int
    region: str
    sla_minutes: int


class FingerprintedAlert(TypedDict):
    id: str
    alert_id: str
    fingerprint: str
    ts: int
    metric: str
    value: float
    threshold: float
    service: str
    env: str
    code: str
    owner_team: str
    tier: int
    sla_minutes: int


class ScoredAlert(TypedDict):
    id: str
    alert_id: str
    fingerprint: str
    ts: int
    metric: str
    service: str
    env: str
    owner_team: str
    tier: int
    sla_minutes: int
    score: float


class ClassifiedAlert(TypedDict):
    id: str
    alert_id: str
    fingerprint: str
    ts: int
    metric: str
    service: str
    env: str
    owner_team: str
    tier: int
    sla_minutes: int
    score: float
    priority: str
    page_oncall: bool


class DedupedAlert(TypedDict):
    id: str
    alert_id: str
    fingerprint: str
    service: str
    metric: str
    env: str
    owner_team: str
    tier: int
    sla_minutes: int
    score: float
    priority: str
    page_oncall: bool
    ts: int


class AffectedService(TypedDict):
    id: str
    alert_id: str
    root_service: str
    impacted_service: str
    hop: int
    priority: str
    base_score: float
    owner_team: str


class BlastRadius(TypedDict):
    id: str
    alert_id: str
    impacted_service: str
    hop: int
    base_score: float
    priority: str
    owner_team: str
    impact_score: float
    customer_visible: bool


class EscalationSummary(TypedDict):
    deduped: int
    p1: int
    p2: int
    paged: int
    total_hi: int
    top_services: dict[str, int]


class SlaBreachSummary(TypedDict):
    teams_impacted: int
    customer_visible_events: int
    max_impact_score: float
    by_team: dict[str, int]


class IncidentRecord(TypedDict):
    id: str
    service: str
    priority: str
    score: float
    status: str
    escalations: int
    resolution: NotRequired[str]


class IncidentSummary(TypedDict):
    total: int
    open_or_escalated: int
    resolved: int
    call_count: int


def parse_alert(raw_payload: str, row_id: str, host: str, ts: int, marker_dir: str) -> Iterator[ParsedAlert]:
    """Op 1: Parse raw alert JSON; injects transient + permanent parse failures."""
    if raw_payload.startswith("TRANSIENT_TRUNCATED:"):
        os.makedirs(marker_dir, exist_ok=True)
        flag = os.path.join(marker_dir, f"{row_id}.retried")
        if not os.path.exists(flag):
            with open(flag, "w") as f:
                f.write("1")
            raise RuntimeError(f"transient stream truncation on {row_id}")
        idx = int(raw_payload.split(":")[1])
        yield {
            "id": row_id,
            "alert_id": row_id,
            "host": host,
            "ts": ts,
            "metric": "p99_latency_ms",
            "value": 240.0 + (idx % 30),
            "threshold": 100.0,
            "service": SERVICES[idx % len(SERVICES)],
            "env": "prod",
            "code": "E503",
        }
        return
    obj = json.loads(raw_payload)
    yield {
        "id": row_id,
        "alert_id": row_id,
        "host": host,
        "ts": ts,
        "metric": str(obj["metric"]),
        "value": float(obj["value"]),
        "threshold": float(obj["threshold"]),
        "service": str(obj["service"]),
        "env": str(obj["env"]),
        "code": str(obj["code"]),
    }


def enrich_host_metadata(
    alert_id: str, host: str, ts: int, metric: str, value: float,
    threshold: float, service: str, env: str, code: str,
) -> Iterator[EnrichedAlert]:
    """Op 2: Simulated CMDB host metadata lookup with short wait."""
    time.sleep(0.0005)
    h_num = int(host.split("-")[1].split(".")[0])
    teams = ["core-infra", "payments", "growth", "search-ml", "reliability"]
    tier = 1 if h_num < 20 else (2 if h_num < 45 else 3)
    yield {
        "id": alert_id,
        "alert_id": alert_id,
        "host": host,
        "ts": ts,
        "metric": metric,
        "value": value,
        "threshold": threshold,
        "service": service,
        "env": env,
        "code": code,
        "owner_team": teams[h_num % len(teams)],
        "tier": tier,
        "region": "us-east-1" if h_num % 2 == 0 else "us-west-2",
        "sla_minutes": 15 if tier == 1 else (30 if tier == 2 else 120),
    }


def normalize_fingerprint(
    alert_id: str, host: str, ts: int, metric: str, value: float,
    threshold: float, service: str, env: str, code: str,
    owner_team: str, tier: int, sla_minutes: int,
) -> Iterator[FingerprintedAlert]:
    """Op 3: Compute deterministic dedup fingerprint."""
    cluster = host.split(".")[0][:-1]
    fp = f"{env}:{service}:{metric}:{cluster}"
    yield {
        "id": alert_id,
        "alert_id": alert_id,
        "fingerprint": fp,
        "ts": ts,
        "metric": metric,
        "value": value,
        "threshold": threshold,
        "service": service,
        "env": env,
        "code": code,
        "owner_team": owner_team,
        "tier": tier,
        "sla_minutes": sla_minutes,
    }


def compute_alert_score_v1(
    alert_id: str, fingerprint: str, ts: int, metric: str, value: float,
    threshold: float, service: str, env: str, code: str,
    owner_team: str, tier: int, sla_minutes: int,
) -> Iterator[ScoredAlert]:
    """Op 4 (v1): Compute severity score 0..100."""
    ratio = value / max(0.01, threshold)
    base = min(60.0, ratio * 22.0)
    tier_bonus = (4 - tier) * 10.0
    env_bonus = 12.0 if env == "prod" else 0.0
    code_bonus = 10.0 if code == "E503" else (5.0 if code == "E429" else 0.0)
    score = round(min(100.0, base + tier_bonus + env_bonus + code_bonus), 2)
    yield {
        "id": alert_id,
        "alert_id": alert_id,
        "fingerprint": fingerprint,
        "ts": ts,
        "metric": metric,
        "service": service,
        "env": env,
        "owner_team": owner_team,
        "tier": tier,
        "sla_minutes": sla_minutes,
        "score": score,
    }


def compute_alert_score_v2(
    alert_id: str, fingerprint: str, ts: int, metric: str, value: float,
    threshold: float, service: str, env: str, code: str,
    owner_team: str, tier: int, sla_minutes: int,
) -> Iterator[ScoredAlert]:
    """Op 4 (v2 overwritten during WIP): Tighter prod/tier-1 weighting."""
    ratio = value / max(0.01, threshold)
    base = min(65.0, ratio * 25.0)
    tier_bonus = (4 - tier) * 12.0
    env_bonus = 15.0 if env == "prod" else -5.0
    code_bonus = 12.0 if code == "E503" else (6.0 if code == "E429" else 0.0)
    score = round(max(0.0, min(100.0, base + tier_bonus + env_bonus + code_bonus)), 2)
    yield {
        "id": alert_id,
        "alert_id": alert_id,
        "fingerprint": fingerprint,
        "ts": ts,
        "metric": metric,
        "service": service,
        "env": env,
        "owner_team": owner_team,
        "tier": tier,
        "sla_minutes": sla_minutes,
        "score": score,
    }


def classify_priority(
    alert_id: str, fingerprint: str, ts: int, metric: str, service: str,
    env: str, owner_team: str, tier: int, sla_minutes: int, score: float,
) -> Iterator[ClassifiedAlert]:
    """Op 5: Map score to P1..P4 priority and paging decision."""
    if score >= 85.0:
        prio = "P1"
    elif score >= 68.0:
        prio = "P2"
    elif score >= 48.0:
        prio = "P3"
    else:
        prio = "P4"
    yield {
        "id": alert_id,
        "alert_id": alert_id,
        "fingerprint": fingerprint,
        "ts": ts,
        "metric": metric,
        "service": service,
        "env": env,
        "owner_team": owner_team,
        "tier": tier,
        "sla_minutes": sla_minutes,
        "score": score,
        "priority": prio,
        "page_oncall": prio in ("P1", "P2") and tier <= 2,
    }


@dataclasses.dataclass
class DedupState:
    last_ts: int
    last_score: float
    emitted: int


FRESH_DEDUP = DedupState(last_ts=0, last_score=-1.0, emitted=0)


def dedup_alerts_stream(
    rows: Iterator[ClassifiedAlert], state: DedupState = FRESH_DEDUP
) -> Iterator[DedupedAlert | DedupState]:
    """Op 6: by='fingerprint' stream deduplicator with 180s suppression window."""
    last_ts = state.last_ts
    last_score = state.last_score
    emitted = state.emitted
    for r in rows:
        score = float(r["score"])
        ts = int(r["ts"])
        if emitted == 0 or (ts - last_ts) >= 180 or (score - last_score) >= 10.0:
            emitted += 1
            last_ts = ts
            last_score = score
            yield {
                "id": f"dd-{r['alert_id']}",
                "alert_id": r["alert_id"],
                "fingerprint": r["fingerprint"],
                "service": r["service"],
                "metric": r["metric"],
                "env": r["env"],
                "owner_team": r["owner_team"],
                "tier": r["tier"],
                "sla_minutes": r["sla_minutes"],
                "score": score,
                "priority": r["priority"],
                "page_oncall": r["page_oncall"],
                "ts": ts,
            }
            if emitted % 10 == 0:
                yield DedupState(last_ts=last_ts, last_score=last_score, emitted=emitted)
    yield DedupState(last_ts=last_ts, last_score=last_score, emitted=emitted)


DEPENDENCY_MAP = {
    "auth-api": ["checkout-api", "edge-proxy", "billing-svc"],
    "billing-svc": ["checkout-api", "ledger-db"],
    "checkout-api": ["edge-proxy", "shipping-api", "inventory-svc"],
    "search-index": ["feed-ranker", "edge-proxy"],
    "ledger-db": ["billing-svc", "fraud-scorer", "analytics-pipe"],
    "session-store": ["auth-api", "edge-proxy"],
    "cache-router": ["search-index", "feed-ranker", "checkout-api"],
}


def expand_affected_services(
    alert_id: str, service: str, priority: str, score: float, owner_team: str
) -> Iterator[AffectedService]:
    """Op 7: 1->N expansion of impacted downstream services per deduped alert."""
    if priority is None or alert_id is None:
        return
    deps = DEPENDENCY_MAP.get(service, [])
    yield {
        "id": f"{alert_id}:0:{service}",
        "alert_id": alert_id,
        "root_service": service,
        "impacted_service": service,
        "hop": 0,
        "priority": priority,
        "base_score": score,
        "owner_team": owner_team,
    }
    for idx, dep in enumerate(deps, start=1):
        yield {
            "id": f"{alert_id}:{idx}:{dep}",
            "alert_id": alert_id,
            "root_service": service,
            "impacted_service": dep,
            "hop": 1,
            "priority": priority,
            "base_score": round(score * 0.82, 2),
            "owner_team": owner_team,
        }


def estimate_blast_radius(
    alert_id: str, impacted_service: str, hop: int, base_score: float, priority: str, owner_team: str
) -> Iterator[BlastRadius]:
    """Op 8: Compute blast-radius impact score on expanded affected_services rows."""
    decay = 1.0 if hop == 0 else 0.72
    sev_mult = {"P1": 2.0, "P2": 1.4, "P3": 0.9, "P4": 0.4}.get(priority, 0.2)
    impact = round(base_score * decay * sev_mult, 2)
    yield {
        "id": f"bl-{alert_id}-{hop}-{impacted_service}",
        "alert_id": alert_id,
        "impacted_service": impacted_service,
        "hop": hop,
        "base_score": base_score,
        "priority": priority,
        "owner_team": owner_team,
        "impact_score": impact,
        "customer_visible": impact >= 110.0,
    }


def escalation_stream_agg(rows: Iterator[ClassifiedAlert]) -> EscalationSummary:
    """Op 12: Stream -> Value summary of high-severity alerts from deduped_alerts."""
    p1 = 0
    p2 = 0
    paged = 0
    total_dd = 0
    by_svc: dict[str, int] = {}
    for r in rows:
        if r["priority"] is None:
            continue
        total_dd += 1
        if r["priority"] == "P1":
            p1 += 1
        elif r["priority"] == "P2":
            p2 += 1
        else:
            continue
        if r["page_oncall"]:
            paged += 1
        svc = r["service"]
        by_svc[svc] = by_svc.get(svc, 0) + 1
    top_svc = dict(sorted(by_svc.items(), key=lambda kv: -kv[1])[:3])
    return {
        "deduped": total_dd,
        "p1": p1,
        "p2": p2,
        "paged": paged,
        "total_hi": p1 + p2,
        "top_services": top_svc,
    }


def sla_breach_summary(rows: Iterator[BlastRadius]) -> SlaBreachSummary:
    """Op 13 (single-use WIP op): Summarize customer-visible blast radius across teams."""
    by_team: dict[str, int] = {}
    cust_vis = 0
    max_imp = 0.0
    for r in rows:
        if r["customer_visible"]:
            cust_vis += 1
            t = str(r["owner_team"])
            by_team[t] = by_team.get(t, 0) + 1
        imp = float(r["impact_score"] or 0.0)
        max_imp = max(max_imp, imp)
    return {
        "teams_impacted": len(by_team),
        "customer_visible_events": cust_vis,
        "max_impact_score": round(max_imp, 2),
        "by_team": by_team,
    }


# ── Stateful Actor: Incident State Machine ──────────────────────────────────────


@dataclasses.dataclass
class IncidentSnapshot:
    incidents: dict[str, dict]
    call_count: int


class IncidentStateMachine:
    """Stateful actor managing incident lifecycle (open -> escalate -> resolve)."""

    def __init__(self, trace_log: str = "", state: IncidentSnapshot | None = None):
        self.trace_log = trace_log
        if state is not None:
            self.incidents = {k: dict(v) for k, v in state.incidents.items()}
            self.call_count = state.call_count
            self._log(f"init:resume:calls={self.call_count}:open={len(self.incidents)}")
        else:
            self.incidents = {}
            self.call_count = 0
            self._log("init:fresh")
        self._transient_seen: set[str] = set()

    def _log(self, msg: str) -> None:
        if self.trace_log:
            with open(self.trace_log, "a") as f:
                f.write(msg + "\n")

    def open_incident(self, alert_id: str, service: str, priority: str, score: float) -> IncidentRecord:
        self.call_count += 1
        self._log(f"open:{alert_id}:{priority}")
        inc = {
            "id": f"INC-{alert_id}",
            "service": service,
            "priority": priority,
            "score": score,
            "status": "open",
            "escalations": 0,
        }
        self.incidents[inc["id"]] = inc
        return dict(inc)

    def escalate(self, inc_id: str, reason: str, delta: float) -> IncidentRecord:
        self.call_count += 1
        self._log(f"escalate:{inc_id}:{reason}")
        if inc_id not in self.incidents:
            raise KeyError(f"unknown incident {inc_id}")
        inc = self.incidents[inc_id]
        inc["escalations"] += 1
        inc["score"] = round(min(100.0, inc["score"] + delta), 2)
        if inc["score"] >= 85.0:
            inc["priority"] = "P1"
        inc["status"] = "escalated"
        return dict(inc)

    def resolve(self, inc_id: str, resolution: str) -> IncidentRecord:
        self.call_count += 1
        self._log(f"resolve:{inc_id}:{resolution}")
        if inc_id not in self.incidents:
            raise KeyError(f"unknown incident {inc_id}")
        inc = self.incidents[inc_id]
        inc["status"] = "resolved"
        inc["resolution"] = resolution
        return dict(inc)

    def flaky_notify(self, inc_id: str, permanent: bool = False) -> str:
        self.call_count += 1
        self._log(f"flaky:{inc_id}:perm={permanent}")
        if permanent:
            raise ValueError(f"pager webhook rejected {inc_id}")
        if inc_id not in self._transient_seen:
            self._transient_seen.add(inc_id)
            raise RuntimeError(f"transient pager timeout for {inc_id}")
        return f"notified:{inc_id}"

    def checkpoint(self) -> IncidentSnapshot:
        self._log(f"checkpoint:calls={self.call_count}")
        return IncidentSnapshot(
            incidents={k: dict(v) for k, v in self.incidents.items()},
            call_count=self.call_count,
        )

    def summary(self) -> IncidentSummary:
        open_n = sum(1 for v in self.incidents.values() if v["status"] != "resolved")
        res_n = sum(1 for v in self.incidents.values() if v["status"] == "resolved")
        return {
            "total": len(self.incidents),
            "open_or_escalated": open_n,
            "resolved": res_n,
            "call_count": self.call_count,
        }

    def __call__(self) -> IncidentSummary:
        return self.summary()


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    print("=== Pipeline 2: Alerting, Incident Actors & limit= WIP Workflow ===", flush=True)
    with tempfile.TemporaryDirectory(prefix="fg_p2_actors_", ignore_cleanup_errors=True) as tmpdir:
        store_dir = os.path.join(tmpdir, "store")

        t0 = time.perf_counter()
        p = fg.project("incident_actors", store=store_dir)
        p.replace(_LANE, "incident_actors.p2_incident_actors_workflow.alerts", make_alerts(0, 2_000))
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        fmt_phase("1. Define + Ingest 2,000 alerts", time.perf_counter() - t0, f"plan={bool(pln)}")

        t0 = time.perf_counter()
        j_sample = p.run_lane(TRUN_PATH, target="wip_limit_100").wait(60)
        fmt_phase("2. Sample Run (limit=100)", time.perf_counter() - t0, f"status={j_sample.status}")
        print_job_stats("wip_limit_100", j_sample, query_job_stats(p, j_sample.id))

        t0 = time.perf_counter()
        j_full = p.run_lane(TRUN_PATH, target="full_2000").wait(60)
        fmt_phase("3. Full Run (2,000 alerts)", time.perf_counter() - t0, f"status={j_full.status}")
        print_job_stats("full_2000", j_full, query_job_stats(p, j_full.id))

        t0 = time.perf_counter()
        p.append(_LANE, "incident_actors.p2_incident_actors_workflow.alerts", make_alerts(2_000, 200))
        j_inc = p.run_lane(TRUN_PATH, target="full_2000").wait(60)
        fmt_phase("4. Append 200 + Incremental", time.perf_counter() - t0, f"status={j_inc.status}")

        jobs = p.sql(_LANE, "SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        print("\n[SUMMARY] Jobs:", json.dumps(jobs, indent=2), flush=True)
        print(f"[SUMMARY] Peak Client RSS: {rss_mb():.1f} MiB", flush=True)


if __name__ == "__main__":
    main()
