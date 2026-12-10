"""Thin IDE Cache Manager HTTP adapter delegating 100% to `project.cache` (Rust coordinator RPCs)."""

from __future__ import annotations

from typing import Any
from urllib.parse import parse_qs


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
    return 200, project.cache.summary(pricing=ov or None)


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
