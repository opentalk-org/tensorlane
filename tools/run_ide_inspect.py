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
    op_meta: dict[str, dict[str, Any]] = {}
    try:
        for row in project.sql(
            None, "SELECT name, op_key, reaches, doc FROM fg.ops WHERE current"
        ).to_pylist():
            op_meta[row["name"]] = row
    except Exception:  # noqa: BLE001
        op_meta = {}
    for local, info in (rep.get("ops") or {}).items():
        db = op_meta.get(local) or op_meta.get(info.get("py_name") or "") or {}
        info["op_key"] = db.get("op_key") or ""
        info["reaches"] = db.get("reaches") or ""
        if not info.get("doc"):
            info["doc"] = db.get("doc") or ""
    return rep
