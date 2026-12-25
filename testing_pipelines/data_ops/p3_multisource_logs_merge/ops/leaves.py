from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import Iterator

from ops._types import (
    AuthIpIntel,
    CanonicalEvent,
    InvalidLog,
    ParsedAuthLog,
    ParsedDbLog,
    ParsedWebLog,
    ScoredEvent,
    SecurityPosture,
    UserSessionAlert,
    WebIpIntel,
)

SUSPICIOUS_IPS = ("185.220.101.4", "45.155.205.91", "198.51.100.77", "203.0.113.66")


def parse_web_log(
    id: str, ts: int, raw_line: str, user_agent: str, body_blob: str
) -> ParsedWebLog | InvalidLog:
    parts = raw_line.split()
    if len(parts) != 6:
        return InvalidLog(id, "malformed web log")
    ip, user, method, path, status, latency = parts
    try:
        return ParsedWebLog(
            id,
            ts,
            ip,
            user,
            method,
            path,
            int(status),
            int(latency),
            user_agent + ("|ADMIN" if "/admin/" in path else ""),
            len(body_blob.encode()) + len(raw_line.encode()),
        )
    except ValueError:
        return InvalidLog(id, "invalid status or latency")


async def enrich_web_ip(parsed: ParsedWebLog) -> WebIpIntel:
    """Async IP threat-intel enrichment for web logs."""
    await asyncio.sleep(0.0005)
    ip = parsed.src_ip
    is_bad = ip in SUSPICIOUS_IPS
    return WebIpIntel(threat_score=45.0 if is_bad else 5.0, is_tor_exit=is_bad)


def score_web_risk(parsed: ParsedWebLog, ip_intel: WebIpIntel) -> ScoredEvent:
    """Compute risk score for web event."""
    score = ip_intel.threat_score
    if "sqlmap" in parsed.ua or "ADMIN" in parsed.ua:
        score += 35.0
    if "/admin/" in parsed.path:
        score += 20.0
    if parsed.status in (403, 500):
        score += 10.0
    score = round(min(100.0, score), 2)
    return ScoredEvent(
        user_id=parsed.user_id,
        src_ip=parsed.src_ip,
        action=f"{parsed.method}:{parsed.path.split('?')[0]}",
        risk_score=score,
        payload_bytes=parsed.payload_bytes,
        is_suspicious=score >= 60.0,
    )


def parse_auth_log(
    id: str, ts: int, raw_token: str, device_trust: str, country: str
) -> ParsedAuthLog | InvalidLog:
    try:
        obj = json.loads(raw_token)
        if not isinstance(obj["mfa"], bool):
            return InvalidLog(id, "invalid MFA flag")
        return ParsedAuthLog(
            id,
            ts,
            str(obj["sub"]),
            str(obj["ip"]),
            str(obj["action"]),
            obj["mfa"],
            device_trust,
            country,
            len(raw_token.encode()),
        )
    except (KeyError, ValueError, TypeError):
        return InvalidLog(id, "invalid authentication log")


async def enrich_auth_ip(parsed: ParsedAuthLog) -> AuthIpIntel:
    """Async IP reputation lookup for auth logs."""
    await asyncio.sleep(0.0005)
    ip = parsed.src_ip
    bad = ip in SUSPICIOUS_IPS or parsed.country != "US"
    return AuthIpIntel(threat_score=40.0 if bad else 2.0, geo_anomaly=parsed.country != "US")


def score_auth_risk(parsed: ParsedAuthLog, ip_intel: AuthIpIntel) -> ScoredEvent:
    """Compute auth event risk score."""
    score = ip_intel.threat_score
    if not parsed.mfa:
        score += 30.0
    if parsed.action == "sudo_elevate":
        score += 25.0
    elif parsed.action == "login_fail":
        score += 12.0
    if parsed.device_trust == "unmanaged":
        score += 15.0
    score = round(min(100.0, score), 2)
    return ScoredEvent(
        user_id=parsed.user_id,
        src_ip=parsed.src_ip,
        action=parsed.action,
        risk_score=score,
        payload_bytes=parsed.payload_bytes,
        is_suspicious=score >= 60.0,
    )


def parse_db_log(id: str, ts: int, raw_audit: str, query_plan: str) -> ParsedDbLog | InvalidLog:
    try:
        obj = json.loads(raw_audit)
        return ParsedDbLog(
            id,
            ts,
            str(obj["user"]),
            str(obj["client_ip"]),
            str(obj["op"]),
            int(obj["rows_scanned"]),
            "secrets_vault" in str(obj["stmt"]),
            len(raw_audit.encode()) + len(query_plan.encode()),
        )
    except (KeyError, ValueError, TypeError):
        return InvalidLog(id, "invalid database audit")


def score_db_risk(parsed: ParsedDbLog) -> ScoredEvent:
    """Compute DB audit risk score."""
    score = 5.0
    if parsed.db_op == "BULK_DUMP":
        score += 55.0
    if parsed.touches_secrets:
        score += 30.0
    if parsed.rows_scanned > 50000:
        score += 15.0
    score = round(min(100.0, score), 2)
    return ScoredEvent(
        user_id=parsed.user_id,
        src_ip=parsed.src_ip,
        action=parsed.db_op,
        risk_score=score,
        payload_bytes=parsed.payload_bytes,
        is_suspicious=score >= 60.0,
    )


def emit_canonical(id: str, ts: int, scored: ScoredEvent, source_kind: str) -> CanonicalEvent:
    return CanonicalEvent(
        f"{source_kind}:{id}",
        ts,
        scored.user_id,
        scored.src_ip,
        source_kind,
        scored.action,
        scored.risk_score,
        scored.payload_bytes,
        scored.is_suspicious,
    )


def user_session_stream(rows: Iterator[CanonicalEvent]) -> Iterator[UserSessionAlert]:
    sources = set()
    maximum = 0.0
    suspicious = total_bytes = 0
    for i, row in enumerate(rows, 1):
        sources.add(row.source_kind)
        maximum = max(maximum, row.risk_score)
        suspicious += row.is_suspicious
        total_bytes += row.payload_bytes
        if row.is_suspicious and len(sources) >= 2:
            yield UserSessionAlert(
                row.id, row.source_kind, len(sources), i, suspicious, maximum, round(total_bytes / 1024, 2)
            )


def security_posture_value(rows: Iterator[CanonicalEvent]) -> SecurityPosture:
    counts = Counter()
    users = set()
    total = total_bytes = 0
    maximum = 0.0
    for row in rows:
        total += 1
        if row.is_suspicious:
            counts[row.source_kind] += 1
            users.add(row.user_id)
            total_bytes += row.payload_bytes
            maximum = max(maximum, row.risk_score)
    return SecurityPosture(
        total,
        sum(counts.values()),
        len(users),
        counts["web"],
        counts["auth"],
        counts["db"],
        round(total_bytes / 1048576, 2),
        maximum,
    )
