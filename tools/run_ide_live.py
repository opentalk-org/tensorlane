"""Live execution, fleet, worker, lease, and edge-counter API for the Fieldgraph Run IDE."""

from __future__ import annotations

import time
from datetime import datetime
from http import HTTPStatus
from typing import Any
from urllib.parse import parse_qs

NODES_SQL = """
SELECT id, host, labels, cpu, gpu, memory, budget, started, alive, version
FROM fg.nodes
ORDER BY id
"""

WORKERS_SQL = """
SELECT name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason
FROM fg.workers
ORDER BY name, process
"""

LEASES_SQL = """
SELECT node, org, project, job, generation
FROM fg.leases
ORDER BY node, job
"""

LIVE_JOBS_SQL = """
SELECT id, name, status, submitted, started, finished, targets, error, pinned
FROM fg.jobs
ORDER BY submitted DESC
LIMIT 50
"""

EDGES_SQL = """
SELECT job, upstream, downstream, op, label, rows_in, queued, read,
       starved_s, saturated_s, blocked_s
FROM fg.edges
ORDER BY job, upstream, downstream
"""

CALLS_BY_OP_SQL = """
SELECT job, op,
       COUNT(*) AS calls,
       COALESCE(SUM(rows_in), 0) AS rows_in,
       COALESCE(SUM(rows_out), 0) AS rows_out,
       COALESCE(SUM(rows_cached), 0) AS rows_cached,
       COALESCE(SUM(worker_s), 0.0) AS worker_s,
       COALESCE(SUM(gpu_seconds), 0.0) AS gpu_s
FROM fg.calls
WHERE job = $1
GROUP BY job, op
"""

ERRORS_BY_OP_SQL = """
SELECT job, op, COUNT(*) AS errors
FROM fg.errors
WHERE job = $1
GROUP BY job, op
"""


def _ser(val: Any) -> Any:
    if isinstance(val, datetime):
        return val.isoformat()
    return val


def _query_rows(project: Any, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    try:
        res = project.sql(None, sql, params=params) if params is not None else project.sql(None, sql)
        return [{k: _ser(v) for k, v in row.items()} for row in res.to_pylist()]
    except Exception:  # noqa: BLE001
        return []


def fetch_live_snapshot(project: Any, job_id: str | None = None) -> dict[str, Any]:
    """Return live cluster nodes, workers, leases, active jobs, edges, and per-op call stats."""
    nodes = _query_rows(project, NODES_SQL)
    workers = _query_rows(project, WORKERS_SQL)
    leases = _query_rows(project, LEASES_SQL)
    jobs = _query_rows(project, LIVE_JOBS_SQL)
    all_edges = _query_rows(project, EDGES_SQL)

    active_ids = {
        str(j["id"])
        for j in jobs
        if str(j.get("status") or "").lower() in ("running", "queued", "pending", "cancelling")
    }
    watch_ids = set(active_ids)
    if job_id:
        watch_ids.add(job_id)

    edges = [e for e in all_edges if not watch_ids or str(e.get("job") or "") in watch_ids]

    op_stats: dict[str, list[dict[str, Any]]] = {}
    error_counts: dict[str, dict[str, int]] = {}
    for jid in sorted(watch_ids):
        stats = _query_rows(project, CALLS_BY_OP_SQL, params=[jid])
        if stats:
            op_stats[jid] = stats
        errs = _query_rows(project, ERRORS_BY_OP_SQL, params=[jid])
        if errs:
            error_counts[jid] = {str(r.get("op") or ""): int(r.get("errors") or 0) for r in errs}

    return {
        "server_ts_ms": int(time.time() * 1000),
        "active_job_ids": sorted(active_ids),
        "nodes": nodes,
        "workers": workers,
        "leases": leases,
        "jobs": jobs,
        "edges": edges,
        "op_stats": op_stats,
        "error_counts": error_counts,
    }


def cancel_job(project: Any, job_id: str) -> dict[str, Any]:
    """Request cancellation of a running or queued job via the public Project.job().cancel() API."""
    if not job_id.strip():
        return {"error": "job_id is required"}
    try:
        project.job(job_id).cancel()
        return {"job_id": job_id, "cancelled": True}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}


def dispatch_live_get(project: Any, path: str, query: str) -> tuple[int, dict[str, Any]] | None:
    if path != "/api/live":
        return None
    qs = parse_qs(query)
    job_id = (qs.get("job_id") or [None])[0]
    return HTTPStatus.OK, fetch_live_snapshot(project, job_id=job_id)


def dispatch_live_post(project: Any, path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]] | None:
    if path != "/api/live/cancel":
        return None
    res = cancel_job(project, str(body.get("job_id") or ""))
    return (HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK), res
