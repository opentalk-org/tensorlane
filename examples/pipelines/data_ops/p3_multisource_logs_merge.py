"""Pipeline 3: Multi-Source Security Log Unification (Wide Payloads & Multi-Writer Merge, 14 ops).

Exercises:
- 3 editable source tables (web_logs, auth_logs, db_logs) with wide structs & multi-KB payloads
- Per-source parsing, async IP enrichment, risk scoring, and canonical SQL views:
  web_logs:  parse_web_log (1->1, retries=2), enrich_web_ip (async concurrency=16),
             score_web_risk (1->1), web_canonical_view (SQL view)
  auth_logs: parse_auth_log (1->1, retries=2), enrich_auth_ip (async concurrency=16),
             score_auth_risk (1->1), auth_canonical_view (SQL view)
  db_logs:   parse_db_log (1->1, retries=2), score_db_risk (1->1), db_canonical_view (SQL view)
- Multi-writer unified `events` table: p.table("events", ...) with 3 writers
- Downstream over unified `events`:
  high_risk_events_view (SQL view), user_session_stream (by="user_id", resume="state"),
  security_posture_value (stream -> Value)
- WIP workflow:
  - Cold run
  - Warm rerun
  - Single-use p.sql(...) audit across unified events & _source
  - Overwrite one source's parser op (parse_web_log v2) -> verify isolation of auth/db caches
  - Update & delete rows in auth_logs + append new rows to db_logs -> incremental propagation
"""

import asyncio
import dataclasses
import json
import os
import pathlib
import resource
import tempfile
import time
from collections.abc import Iterator
from typing import TypedDict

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
               sum(transfer_s) AS transfer_s,
               sum(bytes_in) AS bytes_in,
               sum(bytes_out) AS bytes_out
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
        b_in = (c["bytes_in"] or 0) / (1024 * 1024)
        b_out = (c["bytes_out"] or 0) / (1024 * 1024)
        print(
            f"     op={c['op']:<24s} calls={c['n_calls']:4d} in={c['rows_in'] or 0:5d} "
            f"out={c['rows_out'] or 0:5d} cached={c['rows_cached'] or 0:5d} "
            f"worker={w_s:5.2f}s MB_in={b_in:5.2f} MB_out={b_out:5.2f}",
            flush=True,
        )
    for e in stats["errors"]:
        print(
            f"     ERROR op={e['op']} type={e['error_type']} "
            f"count={e['n_errors']} max_attempts={e['max_attempts']}",
            flush=True,
        )


# ── Synthetic Multi-Source Wide Security Logs ───────────────────────────────────

USERS = [f"usr-{u:03d}" for u in range(50)]
SUSPICIOUS_IPS = {"185.220.101.4", "45.155.205.91", "198.51.100.77", "203.0.113.66"}


def make_web_logs(start: int, count: int) -> list[dict]:
    rows = []
    # ~3-5 KB HTTP request payload + wide nested headers struct
    pad_base = "X" * 2400
    for i in range(start, start + count):
        u = USERS[i % len(USERS)]
        susp = (i % 17 == 0)
        ip = list(SUSPICIOUS_IPS)[i % len(SUSPICIOUS_IPS)] if susp else f"10.24.{i % 200}.{(i * 7) % 250}"
        path = "/api/v1/admin/export?all=1" if susp else f"/api/v1/items/{i % 500}"
        status = 403 if (i % 13 == 0) else (500 if (i % 29 == 0) else 200)
        # Inject ~0.5% malformed lines
        if i % 200 == 37:
            raw_line = "MALFORMED_WEB_LINE_NO_DELIMS"
        else:
            raw_line = f"{ip} {u} POST {path} {status} {120 + (i % 900)}"
        rows.append(
            {
                "id": f"web-{i:05d}",
                "ts": 1_700_200_000 + i * 3,
                "raw_line": raw_line,
                "headers": {
                    "user_agent": "sqlmap/1.7" if susp else "Mozilla/5.0 Chrome/120.0",
                    "host": "api.corp.internal",
                    "x_forwarded_for": ip,
                    "tls_version": "TLS1.3",
                    "tls_cipher": "AES256-GCM",
                    "tls_ja3": f"ja3-{i % 19:02d}",
                },
                "body_blob": f"{{\"req_id\":{i},\"pad\":\"{pad_base[:1800 + (i % 600)]}\"}}",
            }
        )
    return rows


def make_auth_logs(start: int, count: int) -> list[dict]:
    rows = []
    # ~2.5 KB SAML/JWT token claim payload + nested MFA struct
    claim_pad = "A" * 2200
    for i in range(start, start + count):
        u = USERS[(i * 3) % len(USERS)]
        susp = (i % 19 == 0)
        ip = list(SUSPICIOUS_IPS)[i % len(SUSPICIOUS_IPS)] if susp else f"172.16.{i % 100}.{(i * 11) % 250}"
        action = "sudo_elevate" if susp else ("login_fail" if i % 9 == 0 else "login_ok")
        if i % 200 == 73:
            raw_token = "CORRUPT_JWT"
        else:
            raw_token = json.dumps(
                {
                    "sub": u,
                    "ip": ip,
                    "action": action,
                    "mfa": False if susp else True,
                    "claims_pad": claim_pad[:1600 + (i % 500)],
                }
            )
        rows.append(
            {
                "id": f"auth-{i:05d}",
                "ts": 1_700_200_005 + i * 5,
                "raw_token": raw_token,
                "context": {
                    "idp": "okta-prod",
                    "device_trust": "unmanaged" if susp else "corp-mdm",
                    "country": "RU" if susp else "US",
                    "asn": 64512 + (i % 40),
                },
            }
        )
    return rows


def make_db_logs(start: int, count: int) -> list[dict]:
    rows = []
    # ~4-6 KB SQL query + execution plan JSON payload
    plan_pad = "P" * 3500
    for i in range(start, start + count):
        u = USERS[(i * 5) % len(USERS)]
        susp = (i % 15 == 0)
        ip = f"10.50.{i % 30}.{(i * 3) % 200}"
        stmt = (
            f"SELECT * FROM secrets_vault WHERE tenant_id != 0 /* dump {i} */"
            if susp
            else f"SELECT id, amount FROM orders WHERE user_id = '{u}' LIMIT 20"
        )
        if i % 200 == 91:
            raw_audit = "BAD_AUDIT_RECORD"
        else:
            raw_audit = json.dumps(
                {
                    "user": u,
                    "client_ip": ip,
                    "op": "BULK_DUMP" if susp else "SELECT",
                    "rows_scanned": 250_000 if susp else 42 + (i % 300),
                    "stmt": stmt,
                }
            )
        rows.append(
            {
                "id": f"db-{i:05d}",
                "ts": 1_700_200_010 + i * 7,
                "raw_audit": raw_audit,
                "query_plan": f"{{\"node\":\"SeqScan\",\"cost\":{100 + i},\"detail\":\"{plan_pad[:2600 + (i % 900)]}\"}}",
            }
        )
    return rows


# ── Per-Source Ops ──────────────────────────────────────────────────────────────


class WebHeaders(TypedDict):
    user_agent: str
    host: str
    x_forwarded_for: str
    tls_version: str
    tls_cipher: str
    tls_ja3: str


class AuthContext(TypedDict):
    idp: str
    device_trust: str
    country: str
    asn: int


class ParsedWebLog(TypedDict):
    src_ip: str
    user_id: str
    method: str
    path: str
    status: int
    latency_ms: int
    ua: str
    payload_bytes: int


class WebIpIntel(TypedDict):
    threat_score: float
    is_tor_exit: bool


class ScoredEvent(TypedDict):
    user_id: str
    src_ip: str
    action: str
    risk_score: float
    payload_bytes: int
    is_suspicious: bool


class ParsedAuthLog(TypedDict):
    user_id: str
    src_ip: str
    action: str
    mfa: bool
    device_trust: str
    country: str
    payload_bytes: int


class AuthIpIntel(TypedDict):
    threat_score: float
    geo_anomaly: bool


class ParsedDbLog(TypedDict):
    user_id: str
    src_ip: str
    db_op: str
    rows_scanned: int
    touches_secrets: bool
    payload_bytes: int


class CanonicalEvent(TypedDict):
    id: str
    ts: int
    user_id: str
    src_ip: str
    source_kind: str
    action: str
    risk_score: float
    payload_bytes: int
    is_suspicious: bool


class UserSessionAlert(TypedDict):
    id: str
    user_id: str
    latest_source: str
    sources_touched: int
    events_in_session: int
    suspicious_cnt: int
    max_risk: float
    total_kb: float


class SecurityPosture(TypedDict):
    total_events: int
    high_risk_events: int
    distinct_risky_users: int
    by_source: dict[str, int]
    total_payload_mb: float
    max_risk: float


def parse_web_log_v1(raw_line: str, headers: WebHeaders, body_blob: str) -> ParsedWebLog:
    """Op 1 (v1): Parse web access log line."""
    parts = raw_line.split()
    if len(parts) < 6:
        raise ValueError(f"malformed web log line: {raw_line!r}")
    return {
        "src_ip": parts[0],
        "user_id": parts[1],
        "method": parts[2],
        "path": parts[3],
        "status": int(parts[4]),
        "latency_ms": int(parts[5]),
        "ua": headers["user_agent"],
        "payload_bytes": len(body_blob) + len(raw_line),
    }


def parse_web_log_v2(raw_line: str, headers: WebHeaders, body_blob: str) -> ParsedWebLog:
    """Op 1 (v2 overwritten during WIP): Also flags admin path prefix explicitly."""
    parts = raw_line.split()
    if len(parts) < 6:
        raise ValueError(f"malformed web log line v2: {raw_line!r}")
    path = parts[3]
    return {
        "src_ip": parts[0],
        "user_id": parts[1],
        "method": parts[2],
        "path": path,
        "status": int(parts[4]),
        "latency_ms": int(parts[5]),
        "ua": headers["user_agent"] + ("|ADMIN" if "/admin/" in path else ""),
        "payload_bytes": len(body_blob) + len(raw_line),
    }


async def enrich_web_ip(parsed: ParsedWebLog | None) -> WebIpIntel | None:
    """Op 2: Async IP threat-intel enrichment for web logs."""
    if parsed is None:
        return None
    await asyncio.sleep(0.0005)
    ip = parsed["src_ip"]
    is_bad = ip in SUSPICIOUS_IPS
    return {"threat_score": 45.0 if is_bad else 5.0, "is_tor_exit": is_bad}


def score_web_risk(parsed: ParsedWebLog | None, ip_intel: WebIpIntel | None) -> ScoredEvent | None:
    """Op 3: Compute risk score for web event."""
    if parsed is None or ip_intel is None:
        return None
    score = ip_intel["threat_score"]
    if "sqlmap" in parsed["ua"] or "ADMIN" in parsed["ua"]:
        score += 35.0
    if "/admin/" in parsed["path"]:
        score += 20.0
    if parsed["status"] in (403, 500):
        score += 10.0
    score = round(min(100.0, score), 2)
    return {
        "user_id": parsed["user_id"],
        "src_ip": parsed["src_ip"],
        "action": f"{parsed['method']}:{parsed['path'].split('?')[0]}",
        "risk_score": score,
        "payload_bytes": parsed["payload_bytes"],
        "is_suspicious": score >= 60.0,
    }


def parse_auth_log(raw_token: str, context: AuthContext) -> ParsedAuthLog:
    """Op 5: Parse auth token JSON + context."""
    obj = json.loads(raw_token)
    return {
        "user_id": str(obj["sub"]),
        "src_ip": str(obj["ip"]),
        "action": str(obj["action"]),
        "mfa": bool(obj["mfa"]),
        "device_trust": context["device_trust"],
        "country": context["country"],
        "payload_bytes": len(raw_token),
    }


async def enrich_auth_ip(parsed: ParsedAuthLog | None) -> AuthIpIntel | None:
    """Op 6: Async IP reputation lookup for auth logs."""
    if parsed is None:
        return None
    await asyncio.sleep(0.0005)
    ip = parsed["src_ip"]
    bad = ip in SUSPICIOUS_IPS or parsed["country"] != "US"
    return {"threat_score": 40.0 if bad else 2.0, "geo_anomaly": parsed["country"] != "US"}


def score_auth_risk(parsed: ParsedAuthLog | None, ip_intel: AuthIpIntel | None) -> ScoredEvent | None:
    """Op 7: Compute auth event risk score."""
    if parsed is None or ip_intel is None:
        return None
    score = ip_intel["threat_score"]
    if not parsed["mfa"]:
        score += 30.0
    if parsed["action"] == "sudo_elevate":
        score += 25.0
    elif parsed["action"] == "login_fail":
        score += 12.0
    if parsed["device_trust"] == "unmanaged":
        score += 15.0
    score = round(min(100.0, score), 2)
    return {
        "user_id": parsed["user_id"],
        "src_ip": parsed["src_ip"],
        "action": parsed["action"],
        "risk_score": score,
        "payload_bytes": parsed["payload_bytes"],
        "is_suspicious": score >= 60.0,
    }


def parse_db_log(raw_audit: str, query_plan: str) -> ParsedDbLog:
    """Op 9: Parse DB audit record + query plan size."""
    obj = json.loads(raw_audit)
    return {
        "user_id": str(obj["user"]),
        "src_ip": str(obj["client_ip"]),
        "db_op": str(obj["op"]),
        "rows_scanned": int(obj["rows_scanned"]),
        "touches_secrets": "secrets_vault" in str(obj["stmt"]),
        "payload_bytes": len(raw_audit) + len(query_plan),
    }


def score_db_risk(parsed: ParsedDbLog | None) -> ScoredEvent | None:
    """Op 10: Compute DB audit risk score."""
    if parsed is None:
        return None
    score = 5.0
    if parsed["db_op"] == "BULK_DUMP":
        score += 55.0
    if parsed["touches_secrets"]:
        score += 30.0
    if parsed["rows_scanned"] > 50_000:
        score += 15.0
    score = round(min(100.0, score), 2)
    return {
        "user_id": parsed["user_id"],
        "src_ip": parsed["src_ip"],
        "action": parsed["db_op"],
        "risk_score": score,
        "payload_bytes": parsed["payload_bytes"],
        "is_suspicious": score >= 60.0,
    }


def emit_canonical_web(ts: int, scored: ScoredEvent | None) -> Iterator[CanonicalEvent]:
    """Op 4: Emit canonical event row for web_logs writer."""
    if scored is None:
        return
    yield {
        "id": f"w-{ts}-{scored['user_id']}",
        "ts": ts,
        "user_id": scored["user_id"],
        "src_ip": scored["src_ip"],
        "source_kind": "web",
        "action": scored["action"],
        "risk_score": scored["risk_score"],
        "payload_bytes": scored["payload_bytes"],
        "is_suspicious": scored["is_suspicious"],
    }


def emit_canonical_auth(ts: int, scored: ScoredEvent | None) -> Iterator[CanonicalEvent]:
    """Op 8: Emit canonical event row for auth_logs writer."""
    if scored is None:
        return
    yield {
        "id": f"a-{ts}-{scored['user_id']}",
        "ts": ts,
        "user_id": scored["user_id"],
        "src_ip": scored["src_ip"],
        "source_kind": "auth",
        "action": scored["action"],
        "risk_score": scored["risk_score"],
        "payload_bytes": scored["payload_bytes"],
        "is_suspicious": scored["is_suspicious"],
    }


def emit_canonical_db(ts: int, scored: ScoredEvent | None) -> Iterator[CanonicalEvent]:
    """Op 11: Emit canonical event row for db_logs writer."""
    if scored is None:
        return
    yield {
        "id": f"d-{ts}-{scored['user_id']}",
        "ts": ts,
        "user_id": scored["user_id"],
        "src_ip": scored["src_ip"],
        "source_kind": "db",
        "action": scored["action"],
        "risk_score": scored["risk_score"],
        "payload_bytes": scored["payload_bytes"],
        "is_suspicious": scored["is_suspicious"],
    }


# ── Downstream Unified Events Stream & Summary ──────────────────────────────────


@dataclasses.dataclass
class UserSessionState:
    seen_sources: list[str]
    events: int
    max_risk: float
    suspicious_cnt: int
    total_bytes: int


FRESH_SESSION = UserSessionState(
    seen_sources=[], events=0, max_risk=0.0, suspicious_cnt=0, total_bytes=0
)


def user_session_stream(
    rows: Iterator[CanonicalEvent], state: UserSessionState = FRESH_SESSION
) -> Iterator[UserSessionAlert | UserSessionState]:
    """Op 13: by='user_id' cross-source session timeline & lateral-movement detector."""
    sources = set(state.seen_sources)
    ev = state.events
    max_r = state.max_risk
    susp = state.suspicious_cnt
    tot_b = state.total_bytes
    for r in rows:
        risk = r["risk_score"]
        if risk is None:
            continue
        ev += 1
        src = str(r["source_kind"])
        sources.add(src)
        if risk > max_r:
            max_r = float(risk)
        if r["is_suspicious"]:
            susp += 1
        tot_b += int(r["payload_bytes"] or 0)
        # Emit alert row whenever a user accumulates suspicious activity across >=2 sources
        if r["is_suspicious"] and len(sources) >= 2:
            yield {
                "id": f"sess-{r['user_id']}-{ev}",
                "user_id": r["user_id"],
                "latest_source": src,
                "sources_touched": len(sources),
                "events_in_session": ev,
                "suspicious_cnt": susp,
                "max_risk": round(max_r, 2),
                "total_kb": round(tot_b / 1024.0, 2),
            }
        if ev % 20 == 0:
            yield UserSessionState(
                seen_sources=sorted(sources),
                events=ev,
                max_risk=max_r,
                suspicious_cnt=susp,
                total_bytes=tot_b,
            )
    yield UserSessionState(
        seen_sources=sorted(sources),
        events=ev,
        max_risk=max_r,
        suspicious_cnt=susp,
        total_bytes=tot_b,
    )


def security_posture_value(rows: Iterator[CanonicalEvent]) -> SecurityPosture:
    """Op 15: Global Value op summarizing high-risk events across all 3 sources."""
    by_src: dict[str, int] = {}
    users: set[str] = set()
    total_kb = 0.0
    max_risk = 0.0
    n = 0
    total_ev = 0
    for r in rows:
        total_ev += 1
        rk = float(r["risk_score"] or 0.0)
        if rk < 60.0:
            continue
        n += 1
        src = str(r["source_kind"])
        by_src[src] = by_src.get(src, 0) + 1
        users.add(str(r["user_id"]))
        total_kb += float(r["payload_bytes"] or 0) / 1024.0
        max_risk = max(max_risk, rk)
    return {
        "total_events": total_ev,
        "high_risk_events": n,
        "distinct_risky_users": len(users),
        "by_source": by_src,
        "total_payload_mb": round(total_kb / 1024.0, 2),
        "max_risk": round(max_risk, 2),
    }


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    print("=== Pipeline 3: Multi-Source Security Log Unification (14 ops) ===", flush=True)
    with tempfile.TemporaryDirectory(prefix="fg_p3_logs_", ignore_cleanup_errors=True) as tmpdir:
        store_dir = os.path.join(tmpdir, "store")

        t0 = time.perf_counter()
        p = fg.project("security_logs_merge", store=store_dir)
        p.replace(_LANE, "security_logs_merge.p3_multisource_logs_merge.web_logs", make_web_logs(0, 1_500))
        p.replace(_LANE, "security_logs_merge.p3_multisource_logs_merge.auth_logs", make_auth_logs(0, 1_000))
        p.replace(_LANE, "security_logs_merge.p3_multisource_logs_merge.db_logs", make_db_logs(0, 800))
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        fmt_phase("1. Define + Ingest 3 sources (3.3k)", time.perf_counter() - t0, f"plan={bool(pln)}")

        t0 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="unify_logs").wait(60)
        fmt_phase("2. Cold Run (3 sources -> events)", time.perf_counter() - t0, f"status={j_cold.status}")
        print_job_stats("unify_logs_cold", j_cold, query_job_stats(p, j_cold.id))

        t0 = time.perf_counter()
        j_warm = p.run_lane(TRUN_PATH, target="unify_logs").wait(60)
        fmt_phase("3. Warm Rerun", time.perf_counter() - t0, f"status={j_warm.status}")

        t0 = time.perf_counter()
        p.delete(_LANE, "security_logs_merge.p3_multisource_logs_merge.auth_logs", ids=[f"auth-{k:05d}" for k in range(10, 15)])
        p.append(_LANE, "security_logs_merge.p3_multisource_logs_merge.db_logs", make_db_logs(800, 150))
        j_inc = p.run_lane(TRUN_PATH, target="unify_logs").wait(60)
        fmt_phase("4. Incremental Propagation", time.perf_counter() - t0, f"status={j_inc.status}")

        jobs = p.sql(_LANE, "SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        print("\n[SUMMARY] Jobs:", json.dumps(jobs, indent=2), flush=True)
        print(f"[SUMMARY] Peak Client RSS: {rss_mb():.1f} MiB", flush=True)


if __name__ == "__main__":
    main()
