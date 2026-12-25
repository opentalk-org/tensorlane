from __future__ import annotations

import json
from collections.abc import Iterator

from ops._types import AuthLog, DbLog, WebLog
from ops.leaves import SUSPICIOUS_IPS

USERS = tuple(f"usr-{u:03d}" for u in range(50))


def make_web_logs(start: int, count: int) -> Iterator[WebLog]:
    pad_base = "X" * 2400
    for i in range(start, start + count):
        u = USERS[i % len(USERS)]
        susp = i % 17 == 0
        ip = SUSPICIOUS_IPS[i % len(SUSPICIOUS_IPS)] if susp else f"10.24.{i % 200}.{i * 7 % 250}"
        path = "/api/v1/admin/export?all=1" if susp else f"/api/v1/items/{i % 500}"
        status = 403 if i % 13 == 0 else 500 if i % 29 == 0 else 200
        if i % 200 == 37:
            raw_line = "MALFORMED_WEB_LINE_NO_DELIMS"
        else:
            raw_line = f"{ip} {u} POST {path} {status} {120 + i % 900}"
        yield (
            WebLog(
                id=f"web-{i:05d}",
                ts=1700200000 + i * 3,
                raw_line=raw_line,
                user_agent="sqlmap/1.7" if susp else "Mozilla/5.0 Chrome/120.0",
                host="api.corp.internal",
                x_forwarded_for=ip,
                tls_version="TLS1.3",
                tls_cipher="AES256-GCM",
                tls_ja3=f"ja3-{i % 19:02d}",
                body_blob=f'{{"req_id":{i},"pad":"{pad_base[: 1800 + i % 600]}"}}',
            )
        )


def make_auth_logs(start: int, count: int) -> Iterator[AuthLog]:
    claim_pad = "A" * 2200
    for i in range(start, start + count):
        u = USERS[i * 3 % len(USERS)]
        susp = i % 19 == 0
        ip = SUSPICIOUS_IPS[i % len(SUSPICIOUS_IPS)] if susp else f"172.16.{i % 100}.{i * 11 % 250}"
        action = "sudo_elevate" if susp else "login_fail" if i % 9 == 0 else "login_ok"
        if i % 200 == 73:
            raw_token = "CORRUPT_JWT"
        else:
            raw_token = json.dumps(
                {
                    "sub": u,
                    "ip": ip,
                    "action": action,
                    "mfa": not susp,
                    "claims_pad": claim_pad[: 1600 + i % 500],
                }
            )
        yield (
            AuthLog(
                id=f"auth-{i:05d}",
                ts=1700200005 + i * 5,
                raw_token=raw_token,
                idp="okta-prod",
                device_trust="unmanaged" if susp else "corp-mdm",
                country="RU" if susp else "US",
                asn=64512 + i % 40,
            )
        )


def make_db_logs(start: int, count: int) -> Iterator[DbLog]:
    plan_pad = "P" * 3500
    for i in range(start, start + count):
        u = USERS[i * 5 % len(USERS)]
        susp = i % 15 == 0
        ip = f"10.50.{i % 30}.{i * 3 % 200}"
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
                    "rows_scanned": 250000 if susp else 42 + i % 300,
                    "stmt": stmt,
                }
            )
        yield (
            DbLog(
                id=f"db-{i:05d}",
                ts=1700200010 + i * 7,
                raw_audit=raw_audit,
                query_plan=f'{{"node":"SeqScan","cost":{100 + i},"detail":"{plan_pad[: 2600 + i % 900]}"}}',
            )
        )
