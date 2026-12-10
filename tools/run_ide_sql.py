"""Thin IDE SQL, sample, and trace adapters delegating to `fieldgraph` SDK APIs."""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from run_ide_media import encode_cell_value

from fieldgraph.cache import resolve_lane_arg, sample_target


def _json_val(v: Any, max_len: int = 1200) -> str:
    if v is None:
        return "null"
    if isinstance(v, datetime):
        return v.isoformat()
    s = json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else str(v)
    cap = max(4, min(max_len, 250_000))
    return s if len(s) <= cap else s[: cap - 1] + "…"


def fetch_sample_data(
    project: Any,
    _cache_root: Path,
    job: dict[str, Any],
    table: str,
    column: str | None = None,
    limit: int = 5,
    offset: int = 0,
    max_len: int = 80,
    sort_by: str | None = None,
    sort_dir: str = "asc",
) -> dict[str, Any]:
    """Query live sample/paginated rows or scalar `$=` values via `fieldgraph.cache.sample_target`."""
    try:
        return sample_target(
            project,
            f"job:{job['id']}",
            table,
            column=column,
            limit=limit,
            offset=offset,
            max_len=max_len,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )
    except Exception as exc:  # noqa: BLE001
        return {
            "table": table,
            "column": column,
            "total_rows": 0,
            "columns": [],
            "rows": [],
            "note": str(exc),
        }


def run_sql_query(
    project: Any,
    _cache_root: Path,
    job: dict[str, Any] | None,
    query: str,
    scope: str = "lane",
    max_rows: int = 200,
) -> dict[str, Any]:
    """Execute bounded DataFusion SQL via `project.sql(...).take(max_rows)`."""
    sql = query.strip()
    if not sql:
        return {"error": "empty SQL query"}
    cap = max(1, min(max_rows, 500))
    cands: list[str | None] = [None]
    if scope != "system" and job is not None:
        jid = f"job:{job['id']}"
        try:
            cands = [resolve_lane_arg(project, jid)]
            remapped = resolve_lane_arg(project, jid, remap_project=True)
            if remapped not in cands:
                cands.append(remapped)
        except Exception as exc:  # noqa: BLE001
            if scope != "auto":
                return {"error": str(exc)}
            cands = []
        if scope == "auto" and None not in cands:
            cands.append(None)
    elif scope == "lane" and job is None:
        return {"error": "no job selected for lane-scoped SQL"}

    t0 = time.perf_counter()
    last_err = ""
    for lane_arg in cands:
        try:
            cols, sliced, total, truncated = project.sql(lane_arg, sql).take(cap)
            return {
                "columns": cols,
                "rows": [[_json_val(r.get(c)) for c in cols] for r in sliced],
                "row_count": total,
                "truncated": truncated,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
            }
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
    return {"error": last_err, "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2)}


def trace_row_provenance(
    project: Any, _cache_root: Path, job: dict[str, Any], table: str, row_id: str
) -> dict[str, Any]:
    """Delegate row provenance (`{table, id, row, errors, logs}`) directly to `project.trace`."""
    try:
        res = project.trace(f"job:{job['id']}", table, id=row_id)
        if res.get("row") is not None:
            res["row"] = {
                k: encode_cell_value(v, job_id=job["id"], table=table, row_id=row_id, col=k, max_len=250_000)
                for k, v in res["row"].items()
            }
        for k in ("errors", "logs"):
            res[k] = [
                {ck: _json_val(cv, max_len=4000) for ck, cv in item.items()} for item in (res.get(k) or [])
            ]
        return res
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
