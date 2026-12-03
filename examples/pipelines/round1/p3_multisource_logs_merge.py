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
                    "tls": {"version": "TLS1.3", "cipher": "AES256-GCM", "ja3": f"ja3-{i % 19:02d}"},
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
                    "geo": {"country": "RU" if susp else "US", "asn": 64512 + (i % 40)},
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


def parse_web_log_v1(raw_line: str, headers: dict, body_blob: str) -> dict:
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


def parse_web_log_v2(raw_line: str, headers: dict, body_blob: str) -> dict:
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


async def enrich_web_ip(parsed: dict | None) -> dict | None:
    """Op 2: Async IP threat-intel enrichment for web logs."""
    if parsed is None:
        return None
    await asyncio.sleep(0.0005)
    ip = parsed["src_ip"]
    is_bad = ip in SUSPICIOUS_IPS
    return {"threat_score": 45.0 if is_bad else 5.0, "is_tor_exit": is_bad}


def score_web_risk(parsed: dict | None, ip_intel: dict | None) -> dict | None:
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


def parse_auth_log(raw_token: str, context: dict) -> dict:
    """Op 5: Parse auth token JSON + context."""
    obj = json.loads(raw_token)
    return {
        "user_id": str(obj["sub"]),
        "src_ip": str(obj["ip"]),
        "action": str(obj["action"]),
        "mfa": bool(obj["mfa"]),
        "device_trust": context["device_trust"],
        "country": context["geo"]["country"],
        "payload_bytes": len(raw_token),
    }


async def enrich_auth_ip(parsed: dict | None) -> dict | None:
    """Op 6: Async IP reputation lookup for auth logs."""
    if parsed is None:
        return None
    await asyncio.sleep(0.0005)
    ip = parsed["src_ip"]
    bad = ip in SUSPICIOUS_IPS or parsed["country"] != "US"
    return {"threat_score": 40.0 if bad else 2.0, "geo_anomaly": parsed["country"] != "US"}


def score_auth_risk(parsed: dict | None, ip_intel: dict | None) -> dict | None:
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


def parse_db_log(raw_audit: str, query_plan: str) -> dict:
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


def score_db_risk(parsed: dict | None) -> dict | None:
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


def emit_canonical_web(ts: int, scored: dict | None) -> Iterator[dict]:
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


def emit_canonical_auth(ts: int, scored: dict | None) -> Iterator[dict]:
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


def emit_canonical_db(ts: int, scored: dict | None) -> Iterator[dict]:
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
    rows: Iterator[dict], state: UserSessionState = FRESH_SESSION
) -> Iterator[dict | UserSessionState]:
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


def security_posture_value(rows: Iterator[dict]) -> dict:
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

        # Phase 1: Define & Ingest 3 wide source tables (1500 + 1000 + 800 = 3300 rows, ~10 MB)
        t0 = time.perf_counter()
        p = fg.project("security_logs_merge", store=store_dir)
        web_data = make_web_logs(0, 1_500)
        auth_data = make_auth_logs(0, 1_000)
        db_data = make_db_logs(0, 800)
        t_gen = time.perf_counter()

        web_logs = p.table("web_logs", web_data)
        auth_logs = p.table("auth_logs", auth_data)
        db_logs = p.table("db_logs", db_data)
        t_ing = time.perf_counter()

        # Wire web_logs ops (1..4)
        op_parse_web_v1 = fg.op(parse_web_log_v1, name="parse_web_log", retries=2)
        op_ip_web = fg.op(enrich_web_ip, name="enrich_web_ip", concurrency=16, retries=1)
        op_risk_web = fg.op(score_web_risk, name="score_web_risk", retries=1)
        op_emit_web = fg.op(emit_canonical_web, name="emit_canonical_web", retries=1)

        web_logs["parsed"] = op_parse_web_v1(web_logs.raw_line, web_logs.headers, web_logs.body_blob)
        web_logs["ip_intel"] = op_ip_web(web_logs.parsed)
        web_logs["scored"] = op_risk_web(web_logs.parsed, web_logs.ip_intel)
        web_events = p.table("web_events", op_emit_web(web_logs.ts, web_logs.scored))

        # Wire auth_logs ops (5..8)
        op_parse_auth = fg.op(parse_auth_log, name="parse_auth_log", retries=2)
        op_ip_auth = fg.op(enrich_auth_ip, name="enrich_auth_ip", concurrency=16, retries=1)
        op_risk_auth = fg.op(score_auth_risk, name="score_auth_risk", retries=1)
        op_emit_auth = fg.op(emit_canonical_auth, name="emit_canonical_auth", retries=1)

        auth_logs["parsed"] = op_parse_auth(auth_logs.raw_token, auth_logs.context)
        auth_logs["ip_intel"] = op_ip_auth(auth_logs.parsed)
        auth_logs["scored"] = op_risk_auth(auth_logs.parsed, auth_logs.ip_intel)
        auth_events = p.table("auth_events", op_emit_auth(auth_logs.ts, auth_logs.scored))

        # Wire db_logs ops (9..11)
        op_parse_db = fg.op(parse_db_log, name="parse_db_log", retries=2)
        op_risk_db = fg.op(score_db_risk, name="score_db_risk", retries=1)
        op_emit_db = fg.op(emit_canonical_db, name="emit_canonical_db", retries=1)

        db_logs["parsed"] = op_parse_db(db_logs.raw_audit, db_logs.query_plan)
        db_logs["scored"] = op_risk_db(db_logs.parsed)
        db_events = p.table("db_events", op_emit_db(db_logs.ts, db_logs.scored))

        # Multi-writer unified `events` table (3 writers)
        events = p.table("events", web_events)
        p.table("events", auth_events)
        p.table("events", db_events)

        # Downstream views, by="user_id" session stream, and posture Value (12..15)
        high_risk_events = p.view(
            "high_risk_events_view",
            """
            SELECT _id, _source, ts, user_id, src_ip, source_kind, action,
                   risk_score, payload_bytes, is_suspicious
            FROM events
            WHERE risk_score >= 60.0
            """,
        )
        source_risk_view = p.view(
            "source_risk_view",
            """
            SELECT
                _source AS _id,
                _source,
                COUNT(*) AS ev_cnt,
                AVG(risk_score) AS avg_risk,
                SUM(CASE WHEN is_suspicious THEN 1 ELSE 0 END) AS susp_cnt
            FROM events
            GROUP BY _source
            """,
        )
        op_session = fg.op(
            user_session_stream,
            name="user_session_stream",
            by="user_id",
            resume="state",
            retries=1,
        )
        user_sessions = p.table("user_sessions", op_session(events))

        op_posture = fg.op(security_posture_value, name="security_posture_value", retries=1)
        posture_val = op_posture(events)

        t_def = time.perf_counter()
        fmt_phase(
            "1. Define + Ingest 3 sources (3.3k)",
            t_def - t0,
            f"gen={t_gen - t0:.3f}s ingest={t_ing - t_gen:.3f}s wire={t_def - t_ing:.3f}s",
        )

        # Helper: stage one computed column per source table per p.run(...) to work around Bug #1
        # (different tables run concurrently in the same p.run, e.g., web + auth + db parsed together!)
        def run_multisource_staged(label: str) -> tuple[list[fg.Job], float]:
            jobs_out: list[fg.Job] = []
            t_start = time.perf_counter()
            stages = [
                ("s1_parse", (web_logs.parsed, auth_logs.parsed, db_logs.parsed)),
                ("s2_enrich", (web_logs.ip_intel, auth_logs.ip_intel, db_logs.scored)),
                ("s3_score", (web_logs.scored, auth_logs.scored)),
                ("s4_merge", (web_events, auth_events, db_events, events)),
                ("s5_downstream", (high_risk_events, source_risk_view, user_sessions, posture_val)),
            ]
            for sname, targets in stages:
                j = p.run(*targets, name=f"{label}_{sname}").wait(170)
                jobs_out.append(j)
            return jobs_out, time.perf_counter() - t_start

        def merge_jobs_stats(jobs_list: list[fg.Job]) -> dict:
            all_calls = []
            all_errors = []
            for j in jobs_list:
                st = query_job_stats(p, j.id)
                all_calls.extend(st["calls"])
                all_errors.extend(st["errors"])
            return {"calls": all_calls, "errors": all_errors}

        # Phase 2: Cold Run
        jobs_cold, dt_cold = run_multisource_staged("cold_ms")
        posture_cold = p.get(posture_val)
        ev_cnt = p.sql("SELECT _source, count(*) AS n FROM events GROUP BY _source ORDER BY _source").to_pylist()
        sess_cnt = p.sql("SELECT count(*) AS n FROM user_sessions WHERE user_id IS NOT NULL").to_pylist()[0]["n"]
        fmt_phase(
            "2. Cold Run (3 sources -> events)",
            dt_cold,
            f"statuses={set(j.status for j in jobs_cold)} throughput={3300/dt_cold:.0f} rows/s events_by_src={ev_cnt} sessions={sess_cnt} posture={posture_cold}",
        )
        print_job_stats("cold_multisource (staged)", jobs_cold[-1], merge_jobs_stats(jobs_cold))

        # Phase 3: Warm Rerun
        jobs_warm, dt_warm = run_multisource_staged("warm_ms")
        fmt_phase("3. Warm Rerun (unchanged)", dt_warm, f"statuses={set(j.status for j in jobs_warm)}")
        print_job_stats("warm_multisource (staged)", jobs_warm[-1], merge_jobs_stats(jobs_warm))

        # Phase 4: Single-use ad-hoc p.sql(...) audit
        t0 = time.perf_counter()
        audit = p.sql(
            """
            SELECT user_id,
                   COUNT(*) AS ev_cnt,
                   COUNT(DISTINCT _source) AS src_cnt,
                   MAX(risk_score) AS max_risk,
                   ROUND(SUM(payload_bytes) / 1024.0, 1) AS total_kb
            FROM events
            GROUP BY user_id
            ORDER BY max_risk DESC, ev_cnt DESC
            LIMIT 5
            """
        ).to_pylist()
        dt_sql = time.perf_counter() - t0
        fmt_phase("4. Ad-hoc p.sql Security Audit", dt_sql, f"top_user={audit[0] if audit else None}")

        # Phase 5: Overwrite ONE source's parser op (parse_web_log v2)
        op_parse_web_v2 = fg.op(parse_web_log_v2, name="parse_web_log", retries=2)
        web_logs["parsed"] = op_parse_web_v2(web_logs.raw_line, web_logs.headers, web_logs.body_blob)
        jobs_ow, dt_ow = run_multisource_staged("overwrite_web")
        posture_ow = p.get(posture_val)
        fmt_phase(
            "5. Overwrite parse_web_log (v2)",
            dt_ow,
            f"statuses={set(j.status for j in jobs_ow)} hi_before={posture_cold['high_risk_events']} hi_after={posture_ow['high_risk_events']}",
        )
        print_job_stats("overwrite_web_parser (staged)", jobs_ow[-1], merge_jobs_stats(jobs_ow))

        # Phase 6: Update & Delete rows in auth_logs + Append to db_logs -> incremental propagation
        t0 = time.perf_counter()
        # Update 5 rows in auth_logs to high-risk sudo_elevate from suspicious IP
        for k in range(5):
            auth_logs.update(
                f"auth-{k:05d}",
                raw_token=json.dumps(
                    {
                        "sub": f"usr-{k:03d}",
                        "ip": "185.220.101.4",
                        "action": "sudo_elevate",
                        "mfa": False,
                        "claims_pad": "U" * 1800,
                    }
                ),
            )
        # Delete 5 rows from auth_logs
        for k in range(10, 15):
            auth_logs.delete(f"auth-{k:05d}")
        # Append 150 new rows to db_logs
        db_logs.append(make_db_logs(800, 150))
        dt_edits = time.perf_counter() - t0
        fmt_phase("6a. Edits (5 upd, 5 del, +150 app)", dt_edits, "auth_logs upd/del + db_logs append")

        jobs_inc, dt_inc = run_multisource_staged("inc_edits")
        posture_inc = p.get(posture_val)
        ev_cnt_inc = p.sql("SELECT _source, count(*) AS n FROM events GROUP BY _source ORDER BY _source").to_pylist()
        sess_cnt_inc = p.sql("SELECT count(*) AS n FROM user_sessions WHERE user_id IS NOT NULL").to_pylist()[0]["n"]
        fmt_phase(
            "6b. Incremental Propagation",
            dt_inc,
            f"statuses={set(j.status for j in jobs_inc)} events_by_src={ev_cnt_inc} sessions={sess_cnt_inc} posture={posture_inc}",
        )
        print_job_stats("incremental_edits (staged)", jobs_inc[-1], merge_jobs_stats(jobs_inc))

        jobs = p.sql("SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        print("\n[SUMMARY] Jobs:", json.dumps(jobs, indent=2), flush=True)
        print(f"[SUMMARY] Peak Client RSS: {rss_mb():.1f} MiB", flush=True)


if __name__ == "__main__":
    main()
