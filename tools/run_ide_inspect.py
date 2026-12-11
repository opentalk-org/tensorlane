"""Thin IDE symbol inspection delegating to `fieldgraph.inspect_lane` (`fg-lane` real AST)."""

from __future__ import annotations

import re
import tempfile
from pathlib import Path
from typing import Any

import fieldgraph as fg

_SAFE_ID = re.compile(r"[^A-Za-z0-9_.-]")


def safe_job_dirname(job_id: str) -> str:
    cleaned = _SAFE_ID.sub("_", str(job_id or "unknown")).strip(".")
    return cleaned or "unknown"


def make_cache_dir() -> tempfile.TemporaryDirectory[str]:
    return tempfile.TemporaryDirectory(prefix="fg_run_ide_")


def read_allowed_py_source(job: dict[str, Any], requested_path: str) -> dict[str, Any] | None:
    """Return Python source text only if `requested_path` is imported by `job['tlane']`."""
    tlane = job.get("tlane") or ""
    if not tlane:
        return None
    try:
        rep = fg.inspect_lane(tlane, job.get("tvar"))
    except Exception:  # noqa: BLE001
        return None
    allowed = {o.get("source") for o in (rep.get("ops") or {}).values() if o.get("source")}
    if requested_path not in allowed:
        return None
    p = Path(requested_path)
    if not p.is_file():
        return None
    try:
        return {"path": str(p), "name": p.name, "content": p.read_text(encoding="utf-8")}
    except (OSError, UnicodeDecodeError):
        return None


def inspect_job_symbols(project: Any, job: dict[str, Any]) -> dict[str, Any]:
    """Inspect a job's `.tlane`/`.tvar` using `fg-lane`'s real AST parser + `fg.ops` metadata."""
    tlane = job.get("tlane") or ""
    if not tlane.strip():
        return {
            "tables": {},
            "ops": {},
            "types": {},
            "values": {},
            "consts": {},
            "actors": [],
            "views": [],
            "dag": {"edges": []},
        }
    rep = fg.inspect_lane(tlane, job.get("tvar"))
    # Backfill `sources` for `from sql\`... ${tbl} ...\`` inside table blocks if AST inspect omitted them.
    tbls = rep.get("tables") or {}
    if tbls:
        lines = tlane.splitlines()
        ordered = sorted(tbls.items(), key=lambda kv: kv[1].get("line") or 0)
        for idx, (tname, tinfo) in enumerate(ordered):
            if tinfo.get("sources"):
                continue
            start = max(0, int(tinfo.get("line") or 1) - 1)
            end = int(ordered[idx + 1][1].get("line") or len(lines) + 1) - 1 if idx + 1 < len(ordered) else len(lines)
            block = "\n".join(lines[start:end])
            if re.search(r"\bfrom\s+sql`", block):
                srcs = [
                    m.group(1)
                    for m in re.finditer(r"\$\{([A-Za-z_]\w*)\}", block)
                    if m.group(1) in tbls and m.group(1) != tname
                ]
                if srcs:
                    tinfo["sources"] = list(dict.fromkeys(srcs))
    def _job_num(jid: Any) -> tuple[int, str]:
        s = str(jid or "")
        m = re.search(r"(\d+)$", s)
        return (int(m.group(1)) if m else 0, s)

    op_rows_by_name: dict[str, list[dict[str, Any]]] = {}
    try:
        for row in project.sql(
            None, "SELECT name, op_key, current, defined_in_job, reaches, doc FROM fg.ops"
        ).to_pylist():
            op_rows_by_name.setdefault(str(row.get("name") or ""), []).append(row)
    except Exception:  # noqa: BLE001
        op_rows_by_name = {}
    calls_by_op_key: dict[tuple[str, str], dict[str, Any]] = {}
    latest_job_for_op: dict[str, str] = {}
    job_ops_used: dict[tuple[str, str], set[str]] = {}
    job_has_keep: dict[str, bool] = {}
    import contextlib

    with contextlib.suppress(Exception):
        for row in project.sql(None, "SELECT id, options FROM fg.jobs").to_pylist():
            opts = str(row.get("options") or "")
            job_has_keep[str(row.get("id") or "")] = '"keep":[' in opts.replace(" ", "") and '"keep":[]' not in opts.replace(" ", "")
    job_op_stats: dict[tuple[str, str], dict[str, int]] = {}
    try:
        q = "SELECT op, op_key, job, status, rows_out, rows_cached FROM fg.calls"
        for row in project.sql(None, q).to_pylist():
            op_n = str(row.get("op") or "")
            op_k = str(row.get("op_key") or "")
            jid = str(row.get("job") or "")
            st = str(row.get("status") or "").lower()
            r_out, r_cac = int(row.get("rows_out") or 0), int(row.get("rows_cached") or 0)
            if jid:
                jst = job_op_stats.setdefault((jid, op_n), {"out": 0, "cached": 0, "failed": 0})
                if st == "failed":
                    jst["failed"] += 1
                else:
                    jst["out"] += r_out
                    jst["cached"] += r_cac
            if st not in ("succeeded", "cached"):
                continue
            agg = calls_by_op_key.setdefault((op_n, op_k), {"rows_out": 0, "rows_cached": 0, "jobs": set()})
            agg["rows_out"] += r_out
            agg["rows_cached"] += r_cac
            if jid:
                agg["jobs"].add(jid)
                if _job_num(jid) > _job_num(latest_job_for_op.get(op_n, "")):
                    latest_job_for_op[op_n] = jid
                if r_out + r_cac > 0:
                    job_ops_used.setdefault((jid, op_n), set()).add(op_k)
    except Exception:  # noqa: BLE001
        calls_by_op_key = {}
    job_id_cur = str(job.get("id") or "")
    err_rows_by_op: dict[str, int] = {}
    with contextlib.suppress(Exception):
        for row in project.sql(None, "SELECT job, op FROM fg.errors").to_pylist():
            if str(row.get("job") or "") == job_id_cur:
                op_n = str(row.get("op") or "")
                err_rows_by_op[op_n] = err_rows_by_op.get(op_n, 0) + 1
    for op_n, cnt in err_rows_by_op.items():
        job_op_stats.setdefault((job_id_cur, op_n), {"out": 0, "cached": 0, "failed": 0})["failed"] = cnt
    for local, info in (rep.get("ops") or {}).items():
        py_name = str(info.get("py_name") or "")
        raw_vers = op_rows_by_name.get(local) or op_rows_by_name.get(py_name) or []
        seen_keys: dict[str, dict[str, Any]] = {}
        for r in raw_vers:
            k = str(r.get("op_key") or "")
            if k not in seen_keys or bool(r.get("current")):
                seen_keys[k] = r
        ordered_vers = sorted(
            seen_keys.values(),
            key=lambda r: (1 if r.get("current") else 0, _job_num(r.get("defined_in_job"))),
        )
        cur_row = next((r for r in reversed(ordered_vers) if r.get("current")), None) or (
            ordered_vers[-1] if ordered_vers else {}
        )
        info["op_key"] = str(cur_row.get("op_key") or "")
        info["reaches"] = str(cur_row.get("reaches") or "")
        if not info.get("doc"):
            info["doc"] = str(cur_row.get("doc") or "")
        job_id = str(job.get("id") or "")
        used_in_this = job_ops_used.get((job_id, local)) or job_ops_used.get((job_id, py_name)) or set()
        last_j = latest_job_for_op.get(local) or latest_job_for_op.get(py_name) or ""
        used_in_last = job_ops_used.get((last_j, local)) or job_ops_used.get((last_j, py_name)) or set()
        kept_in_last = bool(job_has_keep.get(last_j))
        vers_out: list[dict[str, Any]] = []
        ran_ver: int | None = None
        for idx, r in enumerate(ordered_vers, 1):
            op_k = str(r.get("op_key") or "")
            op_n = str(r.get("name") or local)
            cs = calls_by_op_key.get((op_n, op_k)) or calls_by_op_key.get((local, op_k)) or {}
            r_out = int(cs.get("rows_out") or 0)
            r_cac = int(cs.get("rows_cached") or 0)
            is_cur = bool(r.get("current"))
            if op_k in used_in_this:
                ran_ver = idx
            is_kept_live = (not is_cur) and (r_out + r_cac) > 0 and (kept_in_last or op_k in used_in_last)
            if is_cur or is_kept_live or op_k in used_in_this:
                vers_out.append(
                    {
                        "ver": idx,
                        "op_key": op_k,
                        "current": is_cur,
                        "defined_in_job": str(r.get("defined_in_job") or ""),
                        "rows_out": r_out,
                        "rows_cached": r_cac,
                        "jobs": len(cs.get("jobs") or ()),
                    }
                )
        if ordered_vers:
            cur_ver = ran_ver or next((v["ver"] for v in reversed(vers_out) if v["current"]), len(ordered_vers))
            older_active = 0 if ran_ver and ran_ver < len(ordered_vers) else sum(1 for v in vers_out if not v["current"] and v["ver"] < cur_ver)
            info["version"] = cur_ver
            info["older_active"] = older_active
            info["version_badge"] = f"v{cur_ver} (+{older_active})" if older_active > 0 else f"v{cur_ver}"
            info["versions"] = list(reversed(vers_out))
        jst = job_op_stats.get((job_id, local)) or job_op_stats.get((job_id, py_name))
        if jst:
            if jst["failed"] > 0:
                info["job_outcome"] = {"status": "failed", "failed": jst["failed"], "out": jst["out"], "cached": jst["cached"]}
            elif jst["out"] > 0:
                info["job_outcome"] = {"status": "computed", "out": jst["out"], "cached": jst["cached"], "failed": 0}
            elif jst["cached"] > 0:
                info["job_outcome"] = {"status": "cached", "out": 0, "cached": jst["cached"], "failed": 0}
        elif str(job.get("status") or "").lower() == "succeeded":
            info["job_outcome"] = {"status": "cached", "out": 0, "cached": 0, "failed": 0}
    return rep
