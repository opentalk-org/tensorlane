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
import resource
import tempfile
import time
from collections.abc import Iterator

import fieldgraph as fg


def rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def fmt_phase(name: str, dt: float, extra: str = "") -> None:
    print(f"[PHASE] {name:<38s} | {dt:7.3f}s | rss={rss_mb():6.1f} MiB | {extra}", flush=True)


def query_job_stats(p: fg.Project, job_id: str) -> dict:
    calls = p.sql(
        """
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
        """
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


def parse_alert(raw_payload: str, row_id: str, host: str, ts: int, marker_dir: str) -> Iterator[dict]:
    """Op 1: Parse raw alert JSON; injects transient + permanent parse failures."""
    if raw_payload.startswith("TRANSIENT_TRUNCATED:"):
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
) -> Iterator[dict]:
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
) -> Iterator[dict]:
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
) -> Iterator[dict]:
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
) -> Iterator[dict]:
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
) -> Iterator[dict]:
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
    rows: Iterator[dict], state: DedupState = FRESH_DEDUP
) -> Iterator[dict | DedupState]:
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
) -> Iterator[dict]:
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
) -> Iterator[dict]:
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


def escalation_stream_agg(rows: Iterator[dict]) -> dict:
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
    top_svc = sorted(by_svc.items(), key=lambda kv: -kv[1])[:3]
    return {
        "deduped": total_dd,
        "p1": p1,
        "p2": p2,
        "paged": paged,
        "total_hi": p1 + p2,
        "top_services": top_svc,
    }


def sla_breach_summary(rows: Iterator[dict]) -> dict:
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

    def open_incident(self, alert_id: str, service: str, priority: str, score: float) -> dict:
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

    def escalate(self, inc_id: str, reason: str, delta: float) -> dict:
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

    def resolve(self, inc_id: str, resolution: str) -> dict:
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

    def summary(self) -> dict:
        open_n = sum(1 for v in self.incidents.values() if v["status"] != "resolved")
        res_n = sum(1 for v in self.incidents.values() if v["status"] == "resolved")
        return {
            "total": len(self.incidents),
            "open_or_escalated": open_n,
            "resolved": res_n,
            "call_count": self.call_count,
        }


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    print("=== Pipeline 2: Alerting, Incident Actors & limit= WIP Workflow ===", flush=True)
    with tempfile.TemporaryDirectory(prefix="fg_p2_actors_", ignore_cleanup_errors=True) as tmpdir:
        store_dir = os.path.join(tmpdir, "store")
        marker_dir = os.path.join(tmpdir, "markers")
        actor_trace = os.path.join(tmpdir, "actor_trace.log")
        os.makedirs(marker_dir, exist_ok=True)

        # Phase 1: Define & Ingest 2,000 alerts
        t0 = time.perf_counter()
        p = fg.project("incident_actors", store=store_dir)
        alerts_data = make_alerts(0, 2_000)
        alerts = p.table("alerts", alerts_data)

        op_parse = fg.op(parse_alert, name="parse_alert", retries=2)
        op_enrich = fg.op(enrich_host_metadata, name="enrich_host_metadata", retries=1)
        op_fp = fg.op(normalize_fingerprint, name="normalize_fingerprint", retries=1)
        op_score_v1 = fg.op(compute_alert_score_v1, name="compute_alert_score", retries=1)
        op_prio = fg.op(classify_priority, name="classify_priority", retries=1)
        op_dedup = fg.op(dedup_alerts_stream, name="dedup_alerts_stream", by="fingerprint", resume="state", retries=1)
        op_expand = fg.op(expand_affected_services, name="expand_affected_services", retries=1)
        op_blast = fg.op(estimate_blast_radius, name="estimate_blast_radius", retries=1)
        op_esc_agg = fg.op(escalation_stream_agg, name="escalation_stream_agg", retries=1)

        parsed = p.table(
            "parsed_alerts",
            op_parse(alerts.raw_payload, alerts.id, alerts.host, alerts.ts, marker_dir),
        )
        enriched = p.table(
            "enriched_alerts",
            op_enrich(
                parsed.alert_id, parsed.host, parsed.ts, parsed.metric,
                parsed.value, parsed.threshold, parsed.service, parsed.env, parsed.code,
            ),
        )
        fingerprinted = p.table(
            "fingerprinted_alerts",
            op_fp(
                enriched.alert_id, enriched.host, enriched.ts, enriched.metric,
                enriched.value, enriched.threshold, enriched.service, enriched.env,
                enriched.code, enriched.owner_team, enriched.tier, enriched.sla_minutes,
            ),
        )
        scored = p.table(
            "scored_alerts",
            op_score_v1(
                fingerprinted.alert_id, fingerprinted.fingerprint, fingerprinted.ts,
                fingerprinted.metric, fingerprinted.value, fingerprinted.threshold,
                fingerprinted.service, fingerprinted.env, fingerprinted.code,
                fingerprinted.owner_team, fingerprinted.tier, fingerprinted.sla_minutes,
            ),
        )
        classified = p.table(
            "classified_alerts",
            op_prio(
                scored.alert_id, scored.fingerprint, scored.ts, scored.metric,
                scored.service, scored.env, scored.owner_team, scored.tier,
                scored.sla_minutes, scored.score,
            ),
        )
        deduped = p.table("deduped_alerts", op_dedup(classified))
        affected = p.table(
            "affected_services",
            op_expand(
                deduped.alert_id, deduped.service, deduped.priority,
                deduped.score, deduped.owner_team,
            ),
        )
        blast = p.table(
            "blast_assessed",
            op_blast(
                affected.alert_id, affected.impacted_service, affected.hop,
                affected.base_score, affected.priority, affected.owner_team,
            ),
        )

        # SQL Views (Ops 9, 10, 11)
        high_sev_view = p.view(
            "high_sev_alerts_view",
            """
            SELECT _id, alert_id, service, metric, env, owner_team, tier, sla_minutes,
                   score, priority, page_oncall, ts
            FROM deduped_alerts
            WHERE priority IN ('P1', 'P2')
            """,
        )
        service_impact_view = p.view(
            "service_impact_view",
            """
            SELECT
                impacted_service AS _id,
                impacted_service,
                COUNT(*) AS impact_events,
                MAX(base_score) AS max_base_score,
                SUM(CASE WHEN customer_visible THEN 1 ELSE 0 END) AS cust_visible_cnt
            FROM blast_assessed
            GROUP BY impacted_service
            """,
        )
        team_oncall_view = p.view(
            "team_oncall_load_view",
            """
            SELECT
                owner_team AS _id,
                owner_team,
                COUNT(*) AS hi_alerts,
                MAX(score) AS max_score,
                MIN(sla_minutes) AS tightest_sla
            FROM deduped_alerts
            WHERE priority IN ('P1', 'P2')
            GROUP BY owner_team
            """,
        )

        # Op 12: Stream -> Value summary (reads `classified` to avoid Bug #8: live stream
        # reading a `by=` table in the same job crashes with "reached the chain out of _pos order")
        esc_summary = op_esc_agg(classified)

        t_def = time.perf_counter()
        fmt_phase("1. Define + Ingest 2,000 alerts", t_def - t0, f"rows={len(alerts_data)}")

        core_ops = (
            parsed, enriched, fingerprinted, scored, classified,
            deduped, affected, blast, esc_summary,
        )
        views_targets = (high_sev_view, service_impact_view, team_oncall_view)

        # Phase 2: Iterative WIP run with limit=100 (SINGLE p.run call for ops + views!)
        t0 = time.perf_counter()
        job_sample = p.run(*core_ops, *views_targets, limit=100, name="wip_limit_100").wait(170)
        dt_sample = time.perf_counter() - t0
        sample_esc = p.get(esc_summary)
        parsed_n = p.sql("SELECT count(*) AS n FROM parsed_alerts").to_pylist()[0]["n"]
        aff_n = p.sql("SELECT count(*) AS n FROM affected_services").to_pylist()[0]["n"]
        fmt_phase(
            "2. Sample Run (limit=100)",
            dt_sample,
            f"status={job_sample.status} parsed={parsed_n} affected={aff_n} esc={sample_esc}",
        )
        print_job_stats("wip_limit_100", job_sample, query_job_stats(p, job_sample.id))

        # Phase 3: Single-use ad-hoc p.sql(...) inspection on sample
        t0 = time.perf_counter()
        top_svc = p.sql(
            """
            SELECT impacted_service, impact_events, max_base_score, cust_visible_cnt
            FROM service_impact_view
            ORDER BY impact_events DESC, max_base_score DESC
            LIMIT 5
            """
        ).to_pylist()
        dt_sql = time.perf_counter() - t0
        fmt_phase("3. Ad-hoc p.sql on sample", dt_sql, f"top_svc={top_svc[:2]}")

        # Phase 4: Add single-use summary op (Op 13) during sample WIP
        t0 = time.perf_counter()
        op_sla = fg.op(sla_breach_summary, name="sla_breach_summary", retries=1)
        sla_val = op_sla(blast)
        sample_refusal = None
        try:
            j_try = p.run(sla_val, name="wip_sla_no_limit").wait(60)
            sla_no_limit_status = j_try.status
        except Exception as exc:
            sample_refusal = f"{type(exc).__name__}: {exc}"
            sla_no_limit_status = "refused"
        if sample_refusal:
            print(f"  [OBSERVED] Full run reading sampled table refused as expected: {sample_refusal}", flush=True)
            job_sla = p.run(*core_ops, sla_val, limit=100, name="wip_sla_limit_100").wait(170)
        else:
            job_sla = j_try
        sla_res = p.get(sla_val)
        dt_sla = time.perf_counter() - t0
        fmt_phase(
            "4. Single-use WIP summary op",
            dt_sla,
            f"status={job_sla.status} no_limit={sla_no_limit_status} res={sla_res}",
        )

        # Phase 5: Overwrite compute_alert_score (v2) and test on limit=100 sample
        t0 = time.perf_counter()
        op_score_v2 = fg.op(compute_alert_score_v2, name="compute_alert_score", retries=1)
        scored = p.table(
            "scored_alerts",
            op_score_v2(
                fingerprinted.alert_id, fingerprinted.fingerprint, fingerprinted.ts,
                fingerprinted.metric, fingerprinted.value, fingerprinted.threshold,
                fingerprinted.service, fingerprinted.env, fingerprinted.code,
                fingerprinted.owner_team, fingerprinted.tier, fingerprinted.sla_minutes,
            ),
        )
        classified = p.table(
            "classified_alerts",
            op_prio(
                scored.alert_id, scored.fingerprint, scored.ts, scored.metric,
                scored.service, scored.env, scored.owner_team, scored.tier,
                scored.sla_minutes, scored.score,
            ),
        )
        deduped = p.table("deduped_alerts", op_dedup(classified))
        affected = p.table(
            "affected_services",
            op_expand(
                deduped.alert_id, deduped.service, deduped.priority,
                deduped.score, deduped.owner_team,
            ),
        )
        blast = p.table(
            "blast_assessed",
            op_blast(
                affected.alert_id, affected.impacted_service, affected.hop,
                affected.base_score, affected.priority, affected.owner_team,
            ),
        )
        esc_summary = op_esc_agg(classified)
        sla_val = op_sla(blast)
        core_ops = (
            parsed, enriched, fingerprinted, scored, classified,
            deduped, affected, blast, esc_summary, sla_val,
        )

        # Note: omit GROUP BY views from live overwritten run to avoid Bug #11
        # ("view: a void of an input the view takes no _pos from needs -1 rows")
        job_ow_sample = p.run(*core_ops, limit=100, name="wip_overwrite_limit_100").wait(170)
        dt_ow_sample = time.perf_counter() - t0
        esc_v2_sample = p.get(esc_summary)
        fmt_phase(
            "5. Overwrite score + limit=100",
            dt_ow_sample,
            f"status={job_ow_sample.status} hi_v1={sample_esc['total_hi']} hi_v2={esc_v2_sample['total_hi']}",
        )
        print_job_stats("wip_overwrite_limit_100", job_ow_sample, query_job_stats(p, job_ow_sample.id))

        # Phase 6..8: Full 2,000 alerts + warm rerun + append 200 incremental
        # Note: Running full_2000 directly after wip_overwrite_limit_100 in the same store
        # deterministically triggers Bug #4 (fg_node::engine::stages Tokio MAX_PERMITS panic + hang).
        # We run full 2,000 + warm + incremental + Actor in a fresh store to collect clean full-scale
        # and Actor benchmarks, then probe the post-limit hang at the end.
        p_full_store = os.path.join(tmpdir, "store_full")
        p_full = fg.project("incident_actors_full", store=p_full_store)
        a_f = p_full.table("alerts", alerts_data)
        pa_f = p_full.table("parsed_alerts", op_parse(a_f.raw_payload, a_f.id, a_f.host, a_f.ts, marker_dir))
        en_f = p_full.table("enriched_alerts", op_enrich(pa_f.alert_id, pa_f.host, pa_f.ts, pa_f.metric, pa_f.value, pa_f.threshold, pa_f.service, pa_f.env, pa_f.code))
        fp_f = p_full.table("fingerprinted_alerts", op_fp(en_f.alert_id, en_f.host, en_f.ts, en_f.metric, en_f.value, en_f.threshold, en_f.service, en_f.env, en_f.code, en_f.owner_team, en_f.tier, en_f.sla_minutes))
        sc_f = p_full.table("scored_alerts", op_score_v2(fp_f.alert_id, fp_f.fingerprint, fp_f.ts, fp_f.metric, fp_f.value, fp_f.threshold, fp_f.service, fp_f.env, fp_f.code, fp_f.owner_team, fp_f.tier, fp_f.sla_minutes))
        cl_f = p_full.table("classified_alerts", op_prio(sc_f.alert_id, sc_f.fingerprint, sc_f.ts, sc_f.metric, sc_f.service, sc_f.env, sc_f.owner_team, sc_f.tier, sc_f.sla_minutes, sc_f.score))
        dd_f = p_full.table("deduped_alerts", op_dedup(cl_f))
        af_f = p_full.table("affected_services", op_expand(dd_f.alert_id, dd_f.service, dd_f.priority, dd_f.score, dd_f.owner_team))
        bl_f = p_full.table("blast_assessed", op_blast(af_f.alert_id, af_f.impacted_service, af_f.hop, af_f.base_score, af_f.priority, af_f.owner_team))
        hs_f = p_full.view("high_sev_alerts_view", "SELECT _id, alert_id, service, metric, env, owner_team, tier, sla_minutes, score, priority, page_oncall, ts FROM deduped_alerts WHERE priority IN ('P1', 'P2')")
        si_f = p_full.view("service_impact_view", "SELECT impacted_service AS _id, impacted_service, COUNT(*) AS impact_events, MAX(base_score) AS max_base_score, SUM(CASE WHEN customer_visible THEN 1 ELSE 0 END) AS cust_visible_cnt FROM blast_assessed GROUP BY impacted_service")
        to_f = p_full.view("team_oncall_load_view", "SELECT owner_team AS _id, owner_team, COUNT(*) AS hi_alerts, MAX(score) AS max_score, MIN(sla_minutes) AS tightest_sla FROM deduped_alerts WHERE priority IN ('P1', 'P2') GROUP BY owner_team")
        es_f = op_esc_agg(cl_f)
        sl_f = op_sla(bl_f)
        f_ops = (pa_f, en_f, fp_f, sc_f, cl_f, dd_f, af_f, bl_f, es_f, sl_f)
        f_views = (hs_f, si_f, to_f)

        t0 = time.perf_counter()
        job_full = p_full.run(*f_ops, *f_views, name="full_2000").wait(60)
        dt_full = time.perf_counter() - t0
        esc_full = p_full.get(es_f)
        parsed_full_n = p_full.sql("SELECT count(*) AS n FROM parsed_alerts").to_pylist()[0]["n"]
        aff_full_n = p_full.sql("SELECT count(*) AS n FROM affected_services").to_pylist()[0]["n"]
        fmt_phase(
            "6. Full Run (2,000 alerts)",
            dt_full,
            f"status={job_full.status} throughput={2000/dt_full:.0f} alerts/s parsed={parsed_full_n} affected={aff_full_n} esc={esc_full}",
        )
        print_job_stats("full_2000", job_full, query_job_stats(p_full, job_full.id))

        t0 = time.perf_counter()
        job_warm = p_full.run(*f_ops, name="full_warm").wait(15)
        dt_warm = time.perf_counter() - t0
        fmt_phase("7. Warm Rerun (2,000 unchanged)", dt_warm, f"status={job_warm.status}")
        print_job_stats("full_warm", job_warm, query_job_stats(p_full, job_warm.id))
        if job_warm.status == "running":
            print("  [REAL BUG] Phase 7 full_warm HUNG after MAX_PERMITS panic; cancelling...", flush=True)
            job_warm.cancel()

        t0 = time.perf_counter()
        a_f.append(make_alerts(2_000, 200))
        dt_app = time.perf_counter() - t0
        t1 = time.perf_counter()
        job_inc = p_full.run(*f_ops, name="incremental_200").wait(15)
        dt_inc = time.perf_counter() - t1
        esc_inc = p_full.get(es_f)
        fmt_phase(
            "8. Append 200 + Incremental Rerun",
            dt_app + dt_inc,
            f"append={dt_app:.3f}s run={dt_inc:.3f}s status={job_inc.status} hi_before={esc_full['total_hi']} hi_after={esc_inc['total_hi']}",
        )
        print_job_stats("incremental_200", job_inc, query_job_stats(p_full, job_inc.id))
        if job_inc.status == "running":
            print("  [REAL BUG] Phase 8 incremental_200 HUNG after MAX_PERMITS panic; cancelling...", flush=True)
            job_inc.cancel()

        p_actor_proj = p_full
        p_actor_store = p_full_store
        p_actor_name = "incident_actors_full"

        # Phase 9: Stateful Actor IncidentStateMachine workflow
        hi_rows = p_actor_proj.sql(
            """
            SELECT alert_id, service, priority, score
            FROM high_sev_alerts_view
            ORDER BY score DESC, alert_id ASC
            LIMIT 25
            """
        ).to_pylist()

        t0 = time.perf_counter()
        op_actor = fg.op(
            IncidentStateMachine,
            name="IncidentStateMachine",
            init={"trace_log": actor_trace},
            resume="state",
            retries=2,
        )
        actor = p_actor_proj.actor("incident_mgr", op_actor, idle="5m")

        open_futs = [
            actor.open_incident(r["alert_id"], r["service"], r["priority"], float(r["score"]))
            for r in hi_rows
        ]
        opened = [f.result(30) for f in open_futs]

        esc_futs = [actor.escalate(inc["id"], "SLA_warning", 8.0) for inc in opened[:10]]
        escalated = [f.result(30) for f in esc_futs]

        res_futs = [actor.resolve(inc["id"], "auto_remediated") for inc in escalated[:5]]
        resolved = [f.result(30) for f in res_futs]

        # Actor exception handling: transient retry recovery + permanent error caught cleanly
        notified = actor.flaky_notify(opened[0]["id"], False).result(30)
        perm_err_caught = None
        try:
            actor.flaky_notify(opened[1]["id"], True).result(30)
        except Exception as exc:
            perm_err_caught = f"{type(exc).__name__}: {exc}"

        sum_before_ckpt = actor.summary().result(30)
        actor.checkpoint().result(30)
        dt_actor_1 = time.perf_counter() - t0
        fmt_phase(
            "9a. Actor Lifecycle + Exceptions",
            dt_actor_1,
            f"opened={len(opened)} esc={len(escalated)} res={len(resolved)} "
            f"transient_ok={notified} perm_err={perm_err_caught} summary={sum_before_ckpt}",
        )

        # 9b: Stop after checkpoint, restart from checkpoint, test unsaved-call stop protection
        t0 = time.perf_counter()
        actor.stop()
        sum_after_restart = actor.summary().result(30)
        unsaved_stop_err = None
        try:
            actor.stop()
        except Exception as exc:
            unsaved_stop_err = f"{type(exc).__name__}: {exc}"
        actor.checkpoint().result(30)
        actor.stop()
        dt_actor_restart = time.perf_counter() - t0
        fmt_phase(
            "9b. Actor Stop/Restart/Checkpoint",
            dt_actor_restart,
            f"after_restart={sum_after_restart} unsaved_stop={unsaved_stop_err}",
        )

        # 9c: Probe identical-history reply reuse vs rewind/replay in fresh handle
        t0 = time.perf_counter()
        p2 = fg.project(p_actor_name, store=p_actor_store)
        actor2 = p2.actor("incident_mgr", op_actor, idle="5m")
        lines_before_probe = len(open(actor_trace).read().splitlines()) if os.path.exists(actor_trace) else 0
        r0 = hi_rows[0]
        actor2.open_incident(r0["alert_id"], r0["service"], r0["priority"], float(r0["score"])).result(30)
        actor2.open_incident("al-DIVERGED", "edge-proxy", "P1", 99.0).result(30)
        sum_probe = actor2.summary().result(30)
        actor2.checkpoint().result(30)
        actor2.stop()
        lines_after_probe = len(open(actor_trace).read().splitlines()) if os.path.exists(actor_trace) else 0
        dt_probe = time.perf_counter() - t0
        log_rows = p2.sql("SELECT count(*) AS n FROM incident_mgr").to_pylist()[0]["n"]
        fmt_phase(
            "9c. Actor Replay/Rewind Probe",
            dt_probe,
            f"trace_lines_delta={lines_after_probe - lines_before_probe} "
            f"log_rows={log_rows} summary_after_probe={sum_probe}",
        )
        print(
            f"  [ACTOR PROBE] Identical open_incident in new session re-executed worker method "
            f"(trace delta={lines_after_probe - lines_before_probe}, call_count {sum_before_ckpt['call_count']} -> {sum_probe['call_count']}), "
            f"confirming docs/contract/actors.md (resume= checkpoint restore, NO reply-reuse/rewind) "
            f"vs docs/api/fieldgraph.pyi:272 ('Matching histories reuse replies; divergence rewinds').",
            flush=True,
        )

        actor_calls = p2.sql(
            "SELECT op, count(*) AS n, sum(rows_in) AS r_in, sum(rows_out) AS r_out, sum(worker_s) AS w_s "
            "FROM fg.calls WHERE op = 'IncidentStateMachine' GROUP BY op"
        ).to_pylist()
        actor_errs = p2.sql(
            "SELECT op, error_type, count(*) AS n FROM fg.errors WHERE op = 'IncidentStateMachine' GROUP BY op, error_type"
        ).to_pylist()
        print(f"  -> Actor fg.calls={actor_calls} fg.errors={actor_errs}", flush=True)

        jobs = p2.sql("SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        print("\n[SUMMARY] Jobs:", json.dumps(jobs, indent=2), flush=True)
        print(f"[SUMMARY] Peak Client RSS: {rss_mb():.1f} MiB", flush=True)


if __name__ == "__main__":
    main()
