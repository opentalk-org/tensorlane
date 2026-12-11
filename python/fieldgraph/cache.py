"""First-class Python SDK cache management (`p.cache`), AST inspection, job-snapshot lanes, trace, and sampling."""

from __future__ import annotations

import contextlib
import hashlib
import json
import re
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any

from fieldgraph import _native

_RE_PROJ_HDR = re.compile(r'^(project\()"[^"]+"', re.MULTILINE)
_HIDE_COLS = {"_pos", "_job", "_parent", "_call", "_source"}


def inspect_lane(tlane: str, tvar: str | None = None) -> dict[str, Any]:
    """Parse `.tlane` (and optional `.tvar`) with `fg-lane` and return schemas, ops, values, and DAG."""
    return _native.inspect_lane(tlane, tvar)


class CacheManager:
    """Dollar-priced cache inspection, pinning, surgical drop, and GC (`project.cache`)."""

    def __init__(self, conn: Any):
        self._conn = conn

    def summary(self, *, pricing: dict[str, Any] | None = None) -> dict[str, Any]:
        pjson = json.dumps(pricing) if pricing is not None else None
        return json.loads(_native.cache_summary(self._conn._rt, pjson))

    def simulate(
        self,
        *,
        mode: str = "budget",
        max_gb: float | None = None,
        max_usd_mo: float | None = None,
        retention_days: float | None = None,
        pricing: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        spec = {
            "mode": mode,
            "max_gb": max_gb,
            "max_usd_mo": max_usd_mo,
            "retention_days": retention_days,
            "pricing": pricing,
        }
        return json.loads(_native.cache_simulate(self._conn._rt, json.dumps(spec)))

    def gc(
        self,
        *,
        mode: str = "budget",
        max_gb: float | None = None,
        max_usd_mo: float | None = None,
        retention_days: float | None = None,
        pricing: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        spec = {
            "mode": mode,
            "max_gb": max_gb,
            "max_usd_mo": max_usd_mo,
            "retention_days": retention_days,
            "pricing": pricing,
        }
        return json.loads(_native.cache_dollar_gc(self._conn._rt, json.dumps(spec)))

    def pin(self, key: str, *, kind: str = "edge", label: str | None = None) -> None:
        if kind == "job":
            self._conn._rt.pin(key)
        else:
            _native.pin_edge(self._conn._rt, key, kind, label)

    def unpin(self, key: str, *, kind: str = "edge") -> None:
        if kind == "job":
            _native.unpin_job(self._conn._rt, key)
        else:
            _native.unpin_edge(self._conn._rt, key)

    def drop(self, target: str, *, dry_run: bool = True, force: bool = False) -> dict[str, Any]:
        return json.loads(_native.cache_drop(self._conn._rt, target, dry_run, force))


def _project_cache_dir(project: Any) -> Path:
    td = getattr(project, "_snapshot_dir", None)
    if td is None:
        td = tempfile.TemporaryDirectory(prefix="fg_sdk_snap_")
        project._snapshot_dir = td
    return Path(td.name)


def materialize_bundle(
    project: Any, tlane: str, trun: str = "", tvar: str = "", *, remap_project: bool = False
) -> str:
    """Materialize an in-memory `(tlane, trun, tvar)` bundle into the project's managed cache dir."""
    if remap_project and trun and getattr(project, "name", None):
        esc_p = project.name.replace("\\", "\\\\").replace('"', '\\"')
        trun = _RE_PROJ_HDR.sub(rf'\1"{esc_p}"', trun, count=1)
    h = hashlib.sha256(f"{tlane}\0{trun}\0{tvar}".encode()).hexdigest()[:16]
    d = _project_cache_dir(project) / h
    d.mkdir(parents=True, exist_ok=True)
    if tlane:
        (d / "pipeline.tlane").write_text(tlane, encoding="utf-8")
    if tvar:
        (d / "pipeline.tvar").write_text(tvar, encoding="utf-8")
    if trun:
        p = d / "pipeline.trun"
        p.write_text(trun, encoding="utf-8")
        return str(p)
    return str(d / "pipeline.tlane")


def resolve_lane_arg(project: Any, lane: str, *, remap_project: bool = False) -> str:
    """Resolve `job:<id>` into the job's pruned snapshot path; pass normal paths/sources through."""
    if not lane.startswith("job:"):
        return lane
    jid = lane[4:].strip()
    rows = project.sql(None, "SELECT tlane, trun, tvar FROM fg.jobs WHERE id = $1 LIMIT 1", [jid]).to_pylist()
    if not rows or (not rows[0].get("tlane") and not rows[0].get("trun")):
        raise ValueError(f"job {jid!r} has no recorded lane snapshot")
    r = rows[0]
    return materialize_bundle(
        project, r.get("tlane") or "", r.get("trun") or "", r.get("tvar") or "", remap_project=remap_project
    )


def take_result(result: Any, max_rows: int) -> tuple[list[str], list[dict[str, Any]], int, bool]:
    """Stream up to `max_rows` rows from a `Result` without materializing the full table."""
    cap = max(1, int(max_rows))
    cols: list[str] = []
    sliced: list[dict[str, Any]] = []
    total = 0
    for batch in result:
        if not cols and hasattr(batch, "schema"):
            cols = list(batch.schema.names)
        n = int(batch.num_rows)
        total += n
        if len(sliced) < cap:
            sliced.extend(batch.slice(0, min(n, cap - len(sliced))).to_pylist())
        if total > cap:
            break
    if not cols and sliced:
        cols = list(sliced[0].keys())
    return cols, sliced, total, total > cap


def trace_row(
    project: Any, lane: str, target: str, row_id: str, var_file: str | None = None
) -> dict[str, Any]:
    """Return `{table, id, row, errors, logs}` for one row using bound SQL parameters."""
    qt = '"' + target.replace('"', '""') + '"'
    cands: list[str] = []
    if lane.startswith("job:"):
        cands.append(resolve_lane_arg(project, lane, remap_project=True))
    plain = resolve_lane_arg(project, lane)
    if plain not in cands:
        cands.append(plain)
    rows: list[dict[str, Any]] = []
    for lp in cands:
        try:
            rows = [
                r
                for b in project.sql(
                    lp, f"SELECT * FROM {qt} WHERE _id = $1 LIMIT 1", [row_id], var_file=var_file
                )
                for r in project._conn._decode(b)
            ]
            if rows:
                break
        except Exception:  # noqa: BLE001
            rows = []
    errors: list[dict[str, Any]] = []
    with contextlib.suppress(Exception):
        errors = project.sql(None, "SELECT * FROM fg.errors WHERE _id = $1 LIMIT 20", [row_id]).to_pylist()
    logs: list[dict[str, Any]] = []
    job_ref = (rows[0].get("_job") if rows else None) or (
        lane[4:].strip() if lane.startswith("job:") else None
    )
    if job_ref and job_ref != "-":
        with contextlib.suppress(Exception):
            logs = project.sql(
                None,
                "SELECT job, op, worker, time, stream, line FROM fg.logs WHERE job = $1 ORDER BY time DESC LIMIT 30",
                [str(job_ref)],
            ).to_pylist()
    return {"table": target, "id": row_id, "row": rows[0] if rows else None, "errors": errors, "logs": logs}


def _fmt_val(v: Any, cap: int) -> str:
    if v is None:
        return "null"
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw = bytes(v)
        return json.dumps({"__fg_media__": True, "mime": "application/octet-stream", "size": len(raw)})
    if hasattr(v, "hash") and hasattr(v, "blob_name"):
        return json.dumps(
            {
                "__fg_media__": True,
                "mime": "",
                "size": getattr(v, "size", 0) or 0,
                "name": v.blob_name or v.hash[:12],
                "hash": v.hash,
            }
        )
    s = json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else str(v)
    return s if len(s) <= cap else s[: cap - 1] + "…"


def sample_target(
    project: Any,
    lane: str,
    target: str,
    *,
    column: str | None = None,
    limit: int = 5,
    offset: int = 0,
    max_len: int = 80,
    sort_by: str | None = None,
    sort_dir: str = "asc",
) -> dict[str, Any]:
    """Unified preview for both SQL tables and scalar `$=` Value nodes."""
    cands: list[str] = []
    if lane.startswith("job:"):
        cands.append(resolve_lane_arg(project, lane, remap_project=True))
    plain = resolve_lane_arg(project, lane)
    if plain not in cands:
        cands.append(plain)
    qt = '"' + target.replace('"', '""') + '"'
    lim, off, cap = max(1, min(limit, 200)), max(0, offset), max(4, min(max_len, 4000))
    lp, total, last_err = cands[0], 0, ""
    for cand in cands:
        try:
            cnt = project.sql(cand, f"SELECT count(*) AS cnt FROM {qt}").to_pylist()
            lp, total, last_err = cand, int(cnt[0]["cnt"]) if cnt else 0, ""
            if total > 0:
                break
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
    if last_err and total == 0:
        for cand in cands:
            try:
                val = project.get(cand, target)
            except Exception as exc:  # noqa: BLE001
                last_err = str(exc)
                continue
            if isinstance(val, dict):
                if column is not None:
                    if column not in val:
                        return {
                            "table": target,
                            "column": column,
                            "total_rows": 1,
                            "columns": [],
                            "rows": [],
                            "note": f"field '{column}' not in value",
                        }
                    return {
                        "table": target,
                        "column": column,
                        "total_rows": 1,
                        "offset": 0,
                        "limit": lim,
                        "columns": ["field", "value"],
                        "rows": [[column, _fmt_val(val[column], cap)]],
                        "stats": {},
                    }
                cols = [str(k) for k in val]
                return {
                    "table": target,
                    "column": None,
                    "total_rows": 1,
                    "offset": 0,
                    "limit": lim,
                    "columns": cols,
                    "rows": [[_fmt_val(val[k], cap) for k in val]],
                    "stats": {},
                }
            if isinstance(val, list) and val and isinstance(val[0], dict):
                cols = [str(k) for k in val[0]]
                return {
                    "table": target,
                    "column": column,
                    "total_rows": len(val),
                    "offset": 0,
                    "limit": lim,
                    "columns": cols,
                    "rows": [[_fmt_val(r.get(k), cap) for k in cols] for r in val[:lim]],
                    "stats": {},
                }
            return {
                "table": target,
                "column": column,
                "total_rows": 1,
                "offset": 0,
                "limit": lim,
                "columns": [target],
                "rows": [[_fmt_val(val, cap)]],
                "stats": {},
            }
        return {
            "table": target,
            "column": column,
            "total_rows": 0,
            "columns": [],
            "rows": [],
            "note": last_err,
        }

    order_sql = (
        f' ORDER BY "{sort_by.replace(chr(34), chr(34) * 2)}" {"DESC" if sort_dir.lower() == "desc" else "ASC"}'
        if sort_by
        else ""
    )
    stats: dict[str, Any] = {}
    if column:
        qc = '"' + column.replace('"', '""') + '"'
        with contextlib.suppress(Exception):
            st = project.sql(
                lp, f"SELECT count(*) - count({qc}) AS nulls, count(DISTINCT {qc}) AS distinct_n FROM {qt}"
            ).to_pylist()
            if st:
                stats = {"nulls": int(st[0]["nulls"]), "distinct": int(st[0]["distinct_n"])}
        try:
            py_rows = project.sql(
                lp, f"SELECT _id, {qc} FROM {qt}{order_sql} LIMIT {lim} OFFSET {off}"
            ).to_pylist()
        except Exception:  # noqa: BLE001
            py_rows = project.sql(
                lp, f"SELECT {qc} FROM {qt}{order_sql} LIMIT {lim} OFFSET {off}"
            ).to_pylist()
    else:
        py_rows = project.sql(lp, f"SELECT * FROM {qt}{order_sql} LIMIT {lim} OFFSET {off}").to_pylist()
    if not py_rows:
        return {
            "table": target,
            "column": column,
            "total_rows": total,
            "columns": [],
            "rows": [],
            "stats": stats,
        }
    cols = (
        [c for c in ("_id", column) if c in py_rows[0]]
        if (column and column in py_rows[0])
        else [c for c in py_rows[0] if c not in _HIDE_COLS]
    )
    return {
        "table": target,
        "column": column,
        "total_rows": total,
        "offset": off,
        "limit": lim,
        "columns": cols,
        "rows": [[_fmt_val(r.get(c), cap) for c in cols] for r in py_rows],
        "stats": stats,
    }


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def preview_rows(
    project: Any, lane: str, target: str, *, limit: int = 3, ids: Any = None, var_file: str | None = None
) -> list[dict[str, Any]]:
    tbl, _, col = target.partition(".")
    q = f"SELECT {'id, ' + _ident(col) if col else '*'} FROM {_ident(tbl)}"
    if ids is not None:
        q += " WHERE id IN (" + ", ".join("'" + str(i).replace("'", "''") + "'" for i in ids) + ")"
    return [
        r
        for b in project.sql(lane, f"{q} LIMIT {limit}", var_file=var_file)
        for r in project._conn._decode(b)
    ]


def input_row(
    project: Any, lane: str, target: str, *, id: str, var_file: str | None = None
) -> dict[str, Any]:
    from fieldgraph.project import _materialize

    tbl, _, col = target.partition(".")
    q = f"SELECT * FROM {_ident(tbl)} WHERE _id = $1 LIMIT 1"
    rows = [r for b in project.sql(lane, q, [id], var_file=var_file) for r in project._conn._decode(b)]
    if not rows:
        raise KeyError(f"{tbl}: row id {id!r} not found")
    row = {k: _materialize(v) for k, v in rows[0].items() if not k.startswith("__fg_")}
    if col:
        row.pop(col, None)
    return row
