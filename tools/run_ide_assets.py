"""Store-wide Data Asset aggregator: real SQL coverage, active-only errors, cross-run lineage, and code."""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from pathlib import Path
from typing import Any

from run_ide_inspect import inspect_job_symbols
from run_ide_recipe import build_asset_recipe

from fieldgraph.cache import resolve_lane_arg

_RE_CALL = re.compile(r"^let\s+(\w+)(?:\s*:\s*[^$~=]+)?\s*(?:\$=|~=|=)\s*(\w+)\s*\(([^)]*)\)")
_RE_PYIMP = re.compile(r'from\s+python\("([^"]+)"\)\s+import\s+(.+)', re.DOTALL)
_RE_REF = re.compile(r"\b([A-Za-z_]\w*)\.([A-Za-z_]\w*)\b")


def _q(project: Any, sql: str) -> list[dict[str, Any]]:
    try:
        return project.sql(None, sql).to_pylist()
    except Exception:  # noqa: BLE001
        return []


def _short_tbl(full: str) -> tuple[str, str]:
    parts = [p for p in full.split(".") if p]
    return (parts[-1], parts[-2]) if len(parts) >= 2 else (full, "")


def _op_short(name: str) -> str:
    head = name.split("(", 1)[0].strip() if name else ""
    return head.rsplit(".", 1)[-1] if head else ""


def _extract_tlane_block(tlane: str, name: str, start_line: int | None) -> str:
    """Extract the exact `let <name> ...` declaration block from a `.tlane` file."""
    lines = tlane.splitlines()
    idx = (start_line - 1) if (start_line and 0 < start_line <= len(lines)) else -1
    if idx < 0 or not re.search(rf"\blet\s+{re.escape(name)}\b", lines[idx]):
        idx = next((i for i, l in enumerate(lines) if re.match(rf"\s*let\s+{re.escape(name)}\b", l)), -1)
    if idx < 0:
        return ""
    out = [lines[idx]]
    if "{" in lines[idx] and "}" not in lines[idx]:
        d = lines[idx].count("{") - lines[idx].count("}")
        for l in lines[idx + 1 :]:
            out.append(l)
            d += l.count("{") - l.count("}")
            if d <= 0:
                break
    elif "`" in lines[idx] and lines[idx].count("`") % 2 == 1:
        for l in lines[idx + 1 :]:
            out.append(l)
            if "`" in l:
                break
    return "\n".join(out)


def _extract_py_ops(tlane: str, wanted_ops: set[str]) -> list[dict[str, Any]]:
    """Read actual Python source definitions for ops imported in `tlane`."""
    if not wanted_ops or not tlane:
        return []
    paths: list[str] = []
    for m in re.finditer(r'from\s+python\("([^"]+)"\)', tlane):
        p = m.group(1)
        if p not in paths and Path(p).is_file():
            paths.append(p)
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    for p in paths:
        try:
            src = Path(p).read_text(encoding="utf-8")
            tree = ast.parse(src)
        except (OSError, SyntaxError):
            continue
        src_lines = src.splitlines()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.name in wanted_ops:
                if node.name in seen:
                    continue
                seen.add(node.name)
                s = (node.decorator_list[0].lineno if node.decorator_list else node.lineno) - 1
                e = getattr(node, "end_lineno", node.lineno)
                found.append({"name": node.name, "path": p, "line": s + 1, "code": "\n".join(src_lines[s:e])})
    return found


def _live_sql_coverage(project: Any, job_id: str | None, table: str) -> tuple[int | None, dict[str, int]]:
    if not job_id:
        return None, {}
    try:
        lp = resolve_lane_arg(project, f"job:{job_id}", remap_project=True)
        qt = '"' + table.replace('"', '""') + '"'
        cnt = project.sql(lp, f"SELECT count(*) AS _n FROM {qt}").to_pylist()
        total = int(cnt[0]["_n"]) if cnt else 0
        sample = project.sql(lp, f"SELECT * FROM {qt} LIMIT 1").to_pylist() if total > 0 else []
        cols = [c for c in (sample[0] if sample else {}) if not c.startswith("__fg_") and c not in ("_rowaddr", "_job")]
        out: dict[str, int] = {}
        for c in cols:
            try:
                r = project.sql(lp, f'SELECT count("{c.replace(chr(34), chr(34) * 2)}") AS n FROM {qt}').to_pylist()
                out[c] = int(r[0]["n"] or 0) if r else 0
            except Exception:  # noqa: BLE001
                out[c] = 0
        return total, out
    except Exception:  # noqa: BLE001
        return None, {}


def _build_asset_index(project: Any) -> dict[str, dict[str, Any]]:
    jobs = [j for j in _q(project, "SELECT id, name, status, submitted, finished, tlane, trun, tvar FROM fg.jobs ORDER BY submitted DESC LIMIT 200") if j.get("tlane")]
    fg_tables = _q(project, "SELECT name, kind, rows FROM fg.tables")
    fg_ops = _q(project, "SELECT name, op_key, current, defined_in_job FROM fg.ops")
    fg_calls = _q(project, "SELECT job, op, op_key, status, rows_in, rows_out, rows_cached, finished FROM fg.calls")
    fg_errors = _q(project, "SELECT job, op, _id, error_type, message, time FROM fg.errors ORDER BY time DESC LIMIT 2000")
    cache_items: list[dict[str, Any]] = []
    try:
        cache_items = project.cache.summary().get("items") or []
    except Exception:  # noqa: BLE001
        cache_items = []

    bytes_by_op: dict[str, int] = defaultdict(int)
    bytes_by_tbl: dict[str, int] = defaultdict(int)
    for it in cache_items:
        sz = int(it.get("bytes") or 0)
        on = _op_short(str(it.get("op_name") or ""))
        if on:
            bytes_by_op[on] += sz
        short, _ = _short_tbl(str(it.get("table") or ""))
        if short:
            bytes_by_tbl[short] += sz

    ops_by_short: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for o in fg_ops:
        ops_by_short[_op_short(str(o.get("name") or ""))].append(o)

    calls_by_job_op: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    calls_by_op: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for c in fg_calls:
        os_name = _op_short(str(c.get("op") or ""))
        calls_by_job_op[(str(c.get("job") or ""), os_name)].append(c)
        calls_by_op[os_name].append(c)

    errs_by_job_op: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for e in fg_errors:
        errs_by_job_op[(str(e.get("job") or ""), _op_short(str(e.get("op") or "")))].append(e)

    live_rows: dict[str, tuple[str, int, str]] = {}
    for t in fg_tables:
        full = str(t.get("name") or "")
        if full and not full.startswith(("fg.", "_")):
            short, ns = _short_tbl(full)
            live_rows[short] = (full, int(t.get("rows") or 0), ns)

    assets: dict[str, dict[str, Any]] = {}

    def ensure(name: str, *, full: str = "", ns: str = "", kind: str = "table") -> dict[str, Any]:
        if name not in assets:
            lr = live_rows.get(name)
            assets[name] = {
                "name": name, "full_name": full or (lr[0] if lr else name), "namespace": ns or (lr[2] if lr else ""),
                "kind": kind, "rows": lr[1] if lr else 0, "bytes": bytes_by_tbl.get(name, 0),
                "latest_job_id": None, "latest_tlane": "", "latest_syms": None, "tlane_line": 1, "tlane_block": "", "last_updated": None,
                "columns": {}, "producers": {}, "consumers": {}, "jobs": {}, "op_names": set(),
            }
        a = assets[name]
        if kind == "view" and a["kind"] == "table":
            a["kind"] = "view"
        if ns and not a["namespace"]:
            a["namespace"] = ns
        return a

    seen_tlane: dict[str, dict[str, Any]] = {}
    for j in jobs:
        jid, tl = str(j.get("id") or ""), j.get("tlane") or ""
        syms = seen_tlane.get(tl) or seen_tlane.setdefault(tl, inspect_job_symbols(project, j))
        ns, tbls, vals = syms.get("namespace") or "", syms.get("tables") or {}, syms.get("values") or {}
        raw_dag = syms.get("dag")
        dag = raw_dag.get("edges") or [] if isinstance(raw_dag, dict) else (raw_dag or [])

        for tname, tinfo in tbls.items():
            block = _extract_tlane_block(tl, tname, tinfo.get("line"))
            is_view = bool(tinfo.get("is_view") or "sql`" in block)
            kind = "view" if is_view else "table"
            a = ensure(tname, ns=ns, kind=kind)
            if a["latest_job_id"] is None:
                a["latest_job_id"], a["latest_tlane"], a["latest_syms"] = jid, tl, syms
                a["tlane_line"], a["tlane_block"] = int(tinfo.get("line") or 1), block
                a["last_updated"] = j.get("finished") or j.get("submitted")
            if jid not in a["jobs"]:
                a["jobs"][jid] = {
                    "job_id": jid, "name": j.get("name") or "", "status": j.get("status") or "",
                    "submitted": j.get("submitted"), "finished": j.get("finished"), "ops": set(),
                }
            for col in tinfo.get("columns") or []:
                cname = col.get("name") or ""
                if not cname:
                    continue
                op_name = _op_short(str(col.get("op") or ""))
                if cname not in a["columns"]:
                    a["columns"][cname] = {
                        "name": cname, "type": col.get("type") or "", "op": op_name,
                        "bytes": bytes_by_op.get(op_name, 0) if op_name else 0,
                    }
                if op_name:
                    a["op_names"].add(op_name)
                    a["jobs"][jid]["ops"].add(op_name)

            # Parse 1->N table producers like `let out_links $= extract_links(hn_stories.hn_id, ...)`
            m_call = _RE_CALL.match(block.strip())
            if m_call and m_call.group(2) != "sql":
                w_op = m_call.group(2)
                a["op_names"].add(w_op)
                a["jobs"][jid]["ops"].add(w_op)
                for ref_tbl, ref_col in _RE_REF.findall(m_call.group(3)):
                    if ref_tbl != tname and ref_tbl in tbls:
                        p = a["producers"].setdefault(ref_tbl, {"name": ref_tbl, "kind": "table", "namespace": ns, "jobs": set(), "ops": set(), "columns": set()})
                        p["jobs"].add(jid)
                        p["ops"].add(w_op)
                        p["columns"].add(ref_col)
                        c_slot = ensure(ref_tbl, ns=ns)["consumers"].setdefault(
                            tname, {"name": tname, "kind": kind, "namespace": ns, "columns": set(), "ops": set(), "last_job": jid, "last_status": j.get("status") or ""}
                        )
                        c_slot["columns"].add(ref_col)
                        c_slot["ops"].add(w_op)

            for src in tinfo.get("sources") or []:
                sname = str(src).split(".", 1)[0]
                if sname and sname != tname:
                    a["producers"].setdefault(sname, {"name": sname, "kind": "table", "namespace": ns, "jobs": set(), "ops": set(), "columns": set()})["jobs"].add(jid)
                    ensure(sname, ns=ns)["consumers"].setdefault(
                        tname, {"name": tname, "kind": kind, "namespace": ns, "columns": set(), "ops": set(), "last_job": jid, "last_status": j.get("status") or ""}
                    )

        for vname, vinfo in vals.items():
            vblk = _extract_tlane_block(tl, vname, vinfo.get("line"))
            for ref_tbl, ref_col in _RE_REF.findall(vblk):
                if ref_tbl in assets:
                    c_slot = assets[ref_tbl]["consumers"].setdefault(
                        vname, {"name": vname, "kind": "value", "namespace": ns, "columns": set(), "ops": set(), "last_job": jid, "last_status": j.get("status") or ""}
                    )
                    c_slot["columns"].add(ref_col)

        for edge in dag:
            ftbl, _, fcol = str(edge.get("from") or "").partition(".")
            ttbl = str(edge.get("to") or "").partition(".")[0]
            if ftbl and ttbl and ftbl != ttbl and ftbl in assets:
                c_slot = assets[ftbl]["consumers"].setdefault(
                    ttbl, {"name": ttbl, "kind": "view" if "sql`" in assets.get(ttbl, {}).get("tlane_block", "") else "table", "namespace": ns, "columns": set(), "ops": set(), "last_job": jid, "last_status": j.get("status") or ""}
                )
                if fcol:
                    c_slot["columns"].add(fcol)
                if ttbl in assets:
                    assets[ttbl]["producers"].setdefault(ftbl, {"name": ftbl, "kind": "table", "namespace": ns, "jobs": set(), "ops": set(), "columns": set()})["jobs"].add(jid)

    for a in assets.values():
        _enrich_asset(a, ops_by_short, calls_by_op, calls_by_job_op, errs_by_job_op, bytes_by_op)
    return assets


def _enrich_asset(
    a: dict[str, Any],
    ops_by_short: dict[str, list[dict[str, Any]]],
    calls_by_op: dict[str, list[dict[str, Any]]],
    calls_by_job_op: dict[tuple[str, str], list[dict[str, Any]]],
    errs_by_job_op: dict[tuple[str, str], list[dict[str, Any]]],
    bytes_by_op: dict[str, int],
) -> None:
    latest_jid = a["latest_job_id"] or ""
    op_bytes = sum(bytes_by_op.get(op, 0) for op in a["op_names"])
    a["bytes"] = max(a["bytes"], op_bytes)

    all_err_rows: set[tuple[str, str]] = set()
    err_groups: dict[tuple[str, str, str], dict[str, Any]] = {}
    for cname, cinfo in a["columns"].items():
        op_name = cinfo["op"]
        op_rows = ops_by_short.get(op_name, []) if op_name else []
        cur_keys = {str(o.get("op_key") or "") for o in op_rows if o.get("current")}
        versions_map: dict[str, dict[str, Any]] = {
            str(o.get("op_key") or ""): {
                "op_key": str(o.get("op_key") or ""), "op_name": op_name, "current": bool(o.get("current")),
                "defined_in_job": o.get("defined_in_job") or "", "rows_out": 0, "rows_cached": 0, "jobs": set(),
            }
            for o in op_rows
        }
        by_job_ok: dict[tuple[str, str], tuple[int, int]] = defaultdict(lambda: (0, 0))
        for c in calls_by_op.get(op_name, []) if op_name else []:
            ok, jc = str(c.get("op_key") or ""), str(c.get("job") or "")
            slot = versions_map.setdefault(
                ok, {"op_key": ok, "op_name": op_name, "current": ok in cur_keys or not cur_keys, "defined_in_job": "", "rows_out": 0, "rows_cached": 0, "jobs": set()}
            )
            po, pc = by_job_ok[(jc, ok)]
            by_job_ok[(jc, ok)] = (po + int(c.get("rows_out") or 0), pc + int(c.get("rows_cached") or 0))
            if jc:
                slot["jobs"].add(jc)
        for (_, ok), (ro, rc) in by_job_ok.items():
            versions_map[ok]["rows_out"] = max(versions_map[ok]["rows_out"], ro)
            versions_map[ok]["rows_cached"] = max(versions_map[ok]["rows_cached"], rc)
        cinfo["versions"] = sorted(({**v, "jobs": sorted(v["jobs"])} for v in versions_map.values()), key=lambda x: (not x["current"], -x["rows_out"]))

        # Active errors = ONLY errors from the latest job for this asset (not dead historical jobs!)
        active_errs = errs_by_job_op.get((latest_jid, op_name), []) if (op_name and latest_jid) else []
        fail_ids = {str(e.get("_id") or "") for e in active_errs if e.get("_id")}
        for e in active_errs:
            rid = str(e.get("_id") or "")
            if rid:
                all_err_rows.add((op_name, rid))
            gk = (op_name, str(e.get("error_type") or "Error"), str(e.get("message") or "")[:140])
            g = err_groups.setdefault(
                gk, {"op": op_name, "column": cname, "error_type": gk[1], "message": gk[2], "count": 0, "sample_ids": [], "last_job": latest_jid}
            )
            g["count"] += 1
            if rid and rid not in g["sample_ids"] and len(g["sample_ids"]) < 6:
                g["sample_ids"].append(rid)
        cinfo["failed_rows"] = len(fail_ids)

    history = []
    for jid, jinfo in a["jobs"].items():
        rin = rout = rcached = rfail = 0
        for op in jinfo["ops"]:
            for c in calls_by_job_op.get((jid, op), []):
                rin += int(c.get("rows_in") or 0)
                rout += int(c.get("rows_out") or 0)
                rcached += int(c.get("rows_cached") or 0)
            rfail += len(errs_by_job_op.get((jid, op), []))
        history.append({
            "job_id": jid, "name": jinfo["name"], "status": jinfo["status"],
            "submitted": jinfo["submitted"], "finished": jinfo["finished"],
            "ops": sorted(jinfo["ops"]), "rows_in": rin, "rows_out": rout, "rows_cached": rcached, "rows_failed": rfail,
        })
    a["history"] = history
    a["errors"] = sorted(err_groups.values(), key=lambda x: -x["count"])
    a["active_errors"] = len(all_err_rows)
    a["producers_list"] = sorted(
        ({**p, "jobs_count": len(p["jobs"]), "jobs": sorted(p["jobs"]), "ops": sorted(p["ops"]), "columns": sorted(p["columns"])} for p in a["producers"].values()),
        key=lambda x: (-x["jobs_count"], x["name"]),
    )
    a["consumers_list"] = sorted(
        ({**c, "columns": sorted(c["columns"]), "ops": sorted(c["ops"])} for c in a["consumers"].values()),
        key=lambda x: x["name"],
    )


def list_assets(project: Any) -> dict[str, Any]:
    idx = _build_asset_index(project)
    items = [
        {
            "name": a["name"], "full_name": a["full_name"], "namespace": a["namespace"],
            "kind": a["kind"], "rows": a["rows"], "bytes": a["bytes"],
            "columns_count": len(a["columns"]), "producers_count": len(a["producers_list"]),
            "consumers_count": len(a["consumers_list"]), "jobs_count": len(a["history"]),
            "active_errors": a["active_errors"], "latest_job_id": a["latest_job_id"],
        }
        for a in idx.values()
    ]
    items.sort(key=lambda x: (-(x["bytes"] > 0), -x["jobs_count"], x["namespace"], x["name"]))
    return {"assets": items}


def get_asset_detail(project: Any, name: str) -> dict[str, Any] | None:
    idx = _build_asset_index(project)
    a = idx.get(name) or next((v for v in idx.values() if v["full_name"] == name), None)
    if a is None:
        return None
    # Query REAL live SQL counts for exact row count & exact per-column non-null coverage!
    live_n, col_counts = _live_sql_coverage(project, a["latest_job_id"], a["name"])
    total = live_n if live_n is not None else a["rows"]
    for cname, non_null in col_counts.items():
        if cname not in a["columns"]:
            a["columns"][cname] = {"name": cname, "type": "", "op": "", "bytes": 0, "versions": [], "failed_rows": 0}
        c = a["columns"][cname]
        c["current_rows"] = non_null
        c["stale_rows"] = 0
        c["missing_rows"] = max(0, total - non_null - min(max(0, total - non_null), c.get("failed_rows", 0)))
        c["failed_rows"] = min(max(0, total - non_null), c.get("failed_rows", 0))
    for c in a["columns"].values():
        c.setdefault("current_rows", total if not c.get("op") else 0)
        c.setdefault("stale_rows", 0)
        c.setdefault("failed_rows", 0)
        c.setdefault("missing_rows", max(0, total - c["current_rows"] - c["failed_rows"]))

    py_ops = _extract_py_ops(a["latest_tlane"], a["op_names"])
    recipe = build_asset_recipe(idx, a["name"], _extract_py_ops)
    return {
        "name": a["name"], "full_name": a["full_name"], "namespace": a["namespace"], "kind": a["kind"],
        "rows": total, "bytes": a["bytes"], "latest_job_id": a["latest_job_id"], "last_updated": a["last_updated"],
        "active_errors": a["active_errors"], "tlane_block": a["tlane_block"],
        "latest_tlane": a["latest_tlane"], "tlane_line": a["tlane_line"], "syms": a["latest_syms"],
        "py_ops": py_ops, **recipe, "columns": list(a["columns"].values()), "producers": a["producers_list"],
        "consumers": a["consumers_list"], "history": a["history"], "errors": a["errors"],
    }


def compute_live_job_ids(project: Any) -> list[str]:
    """Return job IDs whose ops match current code (fg.ops WHERE current) and still have non-GC'd data."""
    try:
        cs = project.cache.summary().get("items") or []
    except Exception:  # noqa: BLE001
        cs = []
    live_ops = {_op_short(str(it.get("op_name") or "")) for it in cs if int(it.get("bytes") or 0) > 0 and it.get("op_name")}
    cur_ops = {(_op_short(str(o.get("name") or "")), str(o.get("op_key") or "")) for o in _q(project, "SELECT name, op_key FROM fg.ops WHERE current")}
    by_job: dict[str, set[tuple[str, str]]] = defaultdict(set)
    for c in _q(project, "SELECT DISTINCT job, op, op_key FROM fg.calls"):
        by_job[str(c.get("job") or "")].add((_op_short(str(c.get("op") or "")), str(c.get("op_key") or "")))
    return sorted(j for j, pairs in by_job.items() if j and pairs and all(p in cur_ops for p in pairs) and any(op in live_ops for op, _ in pairs))


def dispatch_assets_get(project: Any, path: str) -> tuple[int, Any] | None:
    if path == "/api/assets":
        return 200, list_assets(project)
    if path.startswith("/api/assets/"):
        from urllib.parse import unquote

        name = unquote(path[len("/api/assets/") :]).strip("/")
        detail = get_asset_detail(project, name)
        return (200, detail) if detail is not None else (404, {"error": f"asset {name!r} not found"})
    return None
