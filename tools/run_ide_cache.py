"""Thin IDE Cache Manager HTTP adapter delegating 100% to `project.cache` (Rust coordinator RPCs)."""

from __future__ import annotations

import contextlib
import re
from typing import Any
from urllib.parse import parse_qs

import fieldgraph as fg


def _classify_table_roles(project: Any) -> dict[str, str]:
    """Map short table names to `'SQL view'`, `'Table rows'`, or `'Source'` from latest `.tlane`."""
    roles: dict[str, str] = {}
    with contextlib.suppress(Exception):
        q = (
            "SELECT tlane FROM fg.jobs WHERE status IN ('succeeded', 'partial') "
            "AND tlane IS NOT NULL AND tlane != '' ORDER BY started DESC LIMIT 4"
        )
        for row in project.sql(None, q).to_pylist():
            src = str(row.get("tlane") or "")
            if not src.strip():
                continue
            rep = fg.inspect_lane(src, None)
            tbls = rep.get("tables") or {}
            lines = src.splitlines()
            ordered = sorted(tbls.items(), key=lambda kv: kv[1].get("line") or 0)
            for idx, (tname, tinfo) in enumerate(ordered):
                if tname in roles:
                    continue
                if tinfo.get("kind") == "view":
                    roles[tname] = "SQL view"
                    continue
                has_row_op = any(c.get("name") == "_id" and c.get("op") for c in (tinfo.get("columns") or []))
                start = max(0, int(tinfo.get("line") or 1) - 1)
                end = int(ordered[idx + 1][1].get("line") or len(lines) + 1) - 1 if idx + 1 < len(ordered) else len(lines)
                has_from_sql = bool(re.search(r"\bfrom\s+sql`", "\n".join(lines[start:end])))
                if tinfo.get("sources") or has_row_op or has_from_sql:
                    roles[tname] = "Table rows"
                else:
                    roles[tname] = "Source"
    return roles


def dispatch_cache_get(
    project: Any, _store_label: str, path: str, query: str
) -> tuple[int, dict[str, Any]] | None:
    if path != "/api/cache/summary":
        return None
    qs = parse_qs(query)
    ov = {
        k: float(qs[k][0])
        for k in ("storage_usd_per_gb_month", "cpu_usd_per_hr", "gpu_usd_per_hr")
        if qs.get(k)
    }
    summary = project.cache.summary(pricing=ov or None)
    roles = _classify_table_roles(project)
    for it in summary.get("items") or []:
        if it.get("kind") == "group":
            short = str(it.get("label") or "").split(".")[-1]
            it["table_role"] = roles.get(short, "Source")
    return 200, summary


def _opt_float(body: dict[str, Any], key: str) -> float | None:
    v = body.get(key)
    return None if v in (None, "") else float(v)


def dispatch_cache_post(
    project: Any, _store_label: str, path: str, body: dict[str, Any]
) -> tuple[int, dict[str, Any]] | None:
    if path == "/api/cache/simulate":
        return 200, project.cache.simulate(
            mode=str(body.get("mode") or "budget"),
            max_gb=_opt_float(body, "max_gb"),
            max_usd_mo=_opt_float(body, "max_usd_mo"),
            retention_days=_opt_float(body, "retention_days"),
            pricing=body.get("pricing"),
        )
    if path in ("/api/cache/pin", "/api/cache/unpin"):
        kind, key = str(body.get("kind") or "edge"), str(body.get("key") or "").strip()
        if not key:
            return 400, {"error": "key is required"}
        pinning = path.endswith("/pin")
        if pinning:
            project.cache.pin(key, kind=kind, label=body.get("label"))
        else:
            project.cache.unpin(key, kind=kind)
        return 200, {"ok": True, "kind": kind, "key": key, "pinned": pinning}
    if path == "/api/cache/drop":
        target = str(body.get("target") or "").strip()
        if not target:
            return 400, {"error": "target is required"}
        return 200, project.cache.drop(
            target, dry_run=bool(body.get("dry_run", True)), force=bool(body.get("force", False))
        )
    if path == "/api/cache/gc":
        return 200, project.cache.gc(
            mode=str(body.get("mode") or "budget"),
            max_gb=_opt_float(body, "max_gb"),
            max_usd_mo=_opt_float(body, "max_usd_mo"),
            retention_days=_opt_float(body, "retention_days"),
            pricing=body.get("pricing"),
        )
    return None
