"""Thin IDE actions delegating to `project.{check_lane,plan_lane,run_lane,sql,job}`."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

from fieldgraph.cache import materialize_bundle


def _ser(v: Any) -> Any:
    return v.isoformat() if isinstance(v, datetime) else v


def _safe_sql(project: Any, sql: str, params: list[Any], limit: int = 100) -> list[dict[str, Any]]:
    try:
        _, rows, _, _ = project.sql(None, sql, params).take(limit)
        return [{k: _ser(v) for k, v in r.items()} for r in rows]
    except Exception:  # noqa: BLE001
        return []


def check_job_diagnostics(project: Any, _cache_root: Path, job: dict[str, Any]) -> dict[str, Any]:
    """Run `project.check_lane("job:<id>", strict=True)`."""
    try:
        rep = project.check_lane(f"job:{job['id']}", strict=True)
        return {"ok": bool(rep.get("ok")), "diagnostics": rep.get("diagnostics", [])}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "diagnostics": [{"start": 0, "end": 0, "message": str(exc)}]}


def plan_job_overlay(project: Any, _cache_root: Path, job: dict[str, Any]) -> dict[str, Any]:
    """Run `project.plan_lane("job:<id>")`."""
    try:
        rep = project.plan_lane(f"job:{job['id']}")
        return {
            "entries": rep.get("entries", []),
            "cached": int(rep.get("cached", 0)),
            "stale": int(rep.get("stale", 0)),
            "new_nodes": int(rep.get("new_nodes", 0)),
        }
    except Exception as exc:  # noqa: BLE001
        return {"entries": [], "cached": 0, "stale": 0, "new_nodes": 0, "error": str(exc)}


def fetch_job_telemetry(project: Any, job_id: str) -> dict[str, Any]:
    """Fetch `fg.calls`, `fg.errors`, `fg.logs`, and `fg.ops` using bound SQL parameters."""
    calls = _safe_sql(
        project,
        "SELECT op, status, rows_in, rows_out, rows_cached, worker_s, finished FROM fg.calls WHERE job = $1 ORDER BY finished DESC LIMIT 100",
        [job_id],
    )
    errors = _safe_sql(
        project,
        "SELECT op, call, attempts, error_type, message, traceback, time, _id FROM fg.errors WHERE job = $1 ORDER BY time DESC LIMIT 50",
        [job_id],
    )
    logs = _safe_sql(
        project,
        "SELECT op, worker, time, stream, line FROM fg.logs WHERE job = $1 ORDER BY time DESC LIMIT 100",
        [job_id],
    )
    ops = _safe_sql(
        project,
        "SELECT name, op_key, current, code_hash, reaches FROM fg.ops WHERE defined_in_job = $1 ORDER BY name LIMIT 100",
        [job_id],
    )
    return {"job_id": job_id, "calls": calls, "errors": errors, "logs": logs, "ops": ops}


def pin_job(project: Any, job_id: str) -> dict[str, Any]:
    try:
        project.job(job_id).pin()
        return {"ok": True, "id": job_id, "pinned": True}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}


def tag_job(project: Any, job_id: str, tag: str) -> dict[str, Any]:
    clean = tag.strip()
    if not clean:
        return {"error": "tag must not be empty"}
    try:
        project.job(job_id).tag(clean)
        return {"ok": True, "id": job_id, "tag": clean}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}


JOBS_SQL = """
SELECT id, name, description, status, submitted, started, finished,
       targets, inputs, options, git_commit, git_dirty_hash,
       client_host, error, pinned, tlane, trun, tvar
FROM fg.jobs
ORDER BY submitted DESC
"""


def fetch_jobs(project: Any) -> list[dict[str, Any]]:
    rows = project.sql(None, JOBS_SQL).to_pylist()
    return [{k: _ser(v) for k, v in row.items()} for row in rows]


def make_bundle_zip(job: dict[str, Any]) -> bytes:
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for key, name in (("tlane", "pipeline.tlane"), ("trun", "pipeline.trun"), ("tvar", "pipeline.tvar")):
            if job.get(key):
                zf.writestr(name, job[key])
    return buf.getvalue()


def fetch_refs(project: Any) -> list[dict[str, Any]]:
    rows = _safe_sql(
        project, "SELECT name, run_id, kind, updated_ms FROM fg.refs ORDER BY kind, name", [], 200
    )
    out = []
    for r in rows:
        name = str(r.get("name") or "")
        short = name.removeprefix("refs/heads/").removeprefix("refs/tags/").removeprefix("refs/failed/")
        out.append(
            {
                "name": name,
                "short": short,
                "run_id": r.get("run_id"),
                "kind": r.get("kind"),
                "updated_ms": r.get("updated_ms"),
            }
        )
    return out


def sandbox_check_or_run(
    project: Any,
    tlane: str,
    trun: str,
    tvar: Any,
    mode: str = "check",
    target: Any = None,
    branch: Any = None,
) -> dict[str, Any]:
    """Check, plan, or submit edited `.tlane`/`.trun`/`.tvar` using `materialize_bundle`."""
    tvar_s = tvar if isinstance(tvar, str) else ""
    target_s = target.strip() if isinstance(target, str) and target.strip() else None
    branch_s = branch.strip() if isinstance(branch, str) and branch.strip() else None
    if not tlane.strip() and not trun.strip():
        return {"error": "tlane or trun source required"}
    entry = materialize_bundle(project, tlane, trun, tvar_s, remap_project=True)
    try:
        if mode == "check":
            return project.check_lane(entry, strict=True)
        if mode == "plan":
            return project.plan_lane(entry, target=target_s, branch=branch_s)
        if mode == "run":
            job = project.run_lane(entry, target=target_s, branch=branch_s)
            return {"ok": True, "job_id": job.id, "status": "submitted"}
        return {"error": f"unknown sandbox mode: {mode}"}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}


def lsp_request(body: dict[str, Any]) -> dict[str, Any]:
    """Run a stateless `fg-lane` LSP request (`diagnostics`, `completion`, `hover`, `definition`, `formatting`, `inlayHint`, `codeAction`)."""
    import json

    from fieldgraph import _native

    text = str(body.get("text") or "")
    uri = str(body.get("uri") or "file:///pipeline.tlane")
    method = str(body.get("method") or "diagnostics")
    line = int(body.get("line") or 0)
    col = int(body.get("col") or 0)
    try:
        raw = _native.lsp_query(text, uri, method, line, col)
        return {"result": json.loads(raw)}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}


def list_projects(project: Any, current_name: str) -> list[str]:
    """Discover all project names present in the store's `fg.tables` and `fg.jobs`."""
    import contextlib
    import re

    projs: set[str] = {current_name} if current_name else set()
    with contextlib.suppress(Exception):
        for row in project.sql(None, "SELECT name FROM fg.tables").to_pylist():
            parts = str(row.get("name") or "").split(".")
            if len(parts) >= 3 and parts[0] and parts[0] != "fg":
                projs.add(parts[0])
    with contextlib.suppress(Exception):
        for row in project.sql(None, "SELECT targets FROM fg.jobs").to_pylist():
            for m in re.finditer(
                r'"([A-Za-z_]\w*)\.[A-Za-z_]\w*\.[A-Za-z_]\w*"', str(row.get("targets") or "")
            ):
                if m.group(1) != "fg":
                    projs.add(m.group(1))
    return sorted(projs)


def filter_jobs_by_project(jobs: list[dict[str, Any]], proj_filter: str) -> list[dict[str, Any]]:
    """Keep jobs belonging to `proj_filter` (or all jobs when `proj_filter == '__all__'`)."""
    if not proj_filter or proj_filter == "__all__":
        return jobs
    prefix = f'"{proj_filter}.'
    out: list[dict[str, Any]] = []
    for j in jobs:
        tgts = str(j.get("targets") or "")
        if prefix in tgts or f" {proj_filter}." in tgts or not tgts or tgts == "[]" or '"fg.' in tgts:
            out.append(j)
    return out


def switch_project(server: Any, target: str) -> dict[str, Any]:
    """Switch the IDE server's active project or filter to `'__all__'`."""
    import contextlib

    import fieldgraph as fg

    t = str(target or "").strip()
    if not t:
        return {"error": "project name required"}
    if t == "__all__":
        server.project_filter = "__all__"
        return {"ok": True, "project": server.project_name, "project_filter": "__all__"}
    if t in (".", "..") or any(c in t for c in "/\\\0"):
        return {"error": f"invalid project name: {t!r}"}
    if t != server.project_name:
        with contextlib.suppress(Exception):
            server.fg_project._conn.close()
        server.fg_project = fg.project(t, store=server.store_label)
        server.project_name = t
    server.project_filter = t
    return {"ok": True, "project": server.project_name, "project_filter": server.project_filter}
