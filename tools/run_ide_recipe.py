"""Single-recipe synthesizer for the Assets Workbench: pruned transitive `.tlane`, ops, and provenance."""

from __future__ import annotations

import re
from typing import Any


def _extract_type_blocks(tlane: str) -> list[tuple[str, str]]:
    """Return `(type_name, block_text)` for every `type Name { ... }` in `tlane`."""
    lines = tlane.splitlines()
    out: list[tuple[str, str]] = []
    i = 0
    while i < len(lines):
        m = re.match(r"^\s*type\s+(\w+)\s*\{", lines[i])
        if not m:
            i += 1
            continue
        name, buf, d = m.group(1), [lines[i]], lines[i].count("{") - lines[i].count("}")
        i += 1
        while i < len(lines) and d > 0:
            buf.append(lines[i])
            d += lines[i].count("{") - lines[i].count("}")
            i += 1
        out.append((name, "\n".join(buf)))
    return out


def _extract_let_block(tlane: str, name: str) -> tuple[int, str]:
    """Return `(line_index, block_text)` for `let <name> ...` in `tlane`, or `(-1, '')`."""
    lines = tlane.splitlines()
    idx = next((i for i, ln in enumerate(lines) if re.match(rf"^\s*let\s+{re.escape(name)}\b", ln)), -1)
    if idx < 0:
        return -1, ""
    out = [lines[idx]]
    if "{" in lines[idx] and "}" not in lines[idx]:
        d = lines[idx].count("{") - lines[idx].count("}")
        for ln in lines[idx + 1 :]:
            out.append(ln)
            d += ln.count("{") - ln.count("}")
            if d <= 0:
                break
    elif "`" in lines[idx] and lines[idx].count("`") % 2 == 1:
        for ln in lines[idx + 1 :]:
            out.append(ln)
            if "`" in ln:
                break
    elif "(" in lines[idx] and lines[idx].count("(") > lines[idx].count(")"):
        d = lines[idx].count("(") - lines[idx].count(")")
        for ln in lines[idx + 1 :]:
            out.append(ln)
            d += ln.count("(") - ln.count(")")
            if d <= 0:
                break
    return idx, "\n".join(out)


def _prune_imports(tlane: str, used_ops: set[str]) -> list[str]:
    """Keep only `from python(...) import ...` entries for ops actually used in the recipe."""
    out: list[str] = []
    for m in re.finditer(r'from\s+python\("([^"]+)"\)\s+import\s+(\([^)]+\)|[^\n]+)', tlane):
        path, raw = m.group(1), m.group(2)
        names = [n.strip() for n in raw.strip("() \n\t").split(",") if n.strip()]
        kept = [n for n in names if n in used_ops]
        if kept:
            out.append(f'from python("{path}") import ({", ".join(kept)})')
    return out


def _transitive_closure(idx: dict[str, dict[str, Any]], target: str) -> list[str]:
    """Collect `target` and all upstream producer tables in topological order (roots first)."""
    visited: set[str] = set()
    order: list[str] = []

    def dfs(name: str) -> None:
        if name in visited or name not in idx:
            return
        visited.add(name)
        for pname in sorted(idx[name].get("producers", {}).keys()):
            dfs(pname)
        order.append(name)

    dfs(target)
    return order


def _fmt_jobs(jobs: list[str]) -> str:
    if not jobs:
        return ""
    if len(jobs) <= 3:
        return ", ".join(jobs)
    return f"{jobs[0]}..{jobs[-1]} ({len(jobs)} runs)"


def build_asset_recipe(
    idx: dict[str, dict[str, Any]],
    target: str,
    extract_py_ops: Any,
) -> dict[str, Any]:
    """Build a single pruned `.tlane` recipe, transitive Python ops, and inline provenance for `target`."""
    a = idx[target]
    base_tlane = a.get("latest_tlane") or ""
    closure = _transitive_closure(idx, target)

    # Extract each table's `let` block from the latest `.tlane` (falling back to that asset's own block).
    blocks: list[tuple[int, str, str]] = []
    for pos, name in enumerate(closure):
        li, blk = _extract_let_block(base_tlane, name)
        if not blk:
            blk = idx[name].get("tlane_block") or ""
            li = 10_000 + pos
        if blk:
            blocks.append((li, name, blk))
    blocks.sort(key=lambda x: x[0])

    # Collect transitive ops in pipeline order + their version metadata.
    op_order: list[tuple[str, str]] = []
    seen_ops: set[str] = set()
    op_meta: dict[str, dict[str, Any]] = {}
    for _, name, _ in blocks:
        asset = idx[name]
        for cinfo in asset.get("columns", {}).values():
            op = cinfo.get("op") or ""
            if not op:
                continue
            if op not in seen_ops:
                seen_ops.add(op)
                op_order.append((op, name))
            vers = cinfo.get("versions") or []
            if op not in op_meta or len(vers) > len(op_meta[op].get("versions", [])):
                op_meta[op] = {"table": name, "versions": vers}
        for op in sorted(asset.get("op_names") or ()):
            if op not in seen_ops:
                seen_ops.add(op)
                op_order.append((op, name))
                op_meta.setdefault(op, {"table": name, "versions": []})

    used_ops = {op for op, _ in op_order}
    blocks_text = "\n\n".join(blk for _, _, blk in blocks)

    # Assemble pruned single-recipe `.tlane`: namespace + pruned imports + referenced types + closure blocks.
    sections: list[str] = []
    ns_m = re.search(r"^\s*namespace\s+[^\n]+", base_tlane, re.MULTILINE)
    if ns_m:
        sections.append(ns_m.group(0).strip())
    imports = _prune_imports(base_tlane, used_ops)
    if imports:
        sections.append("\n".join(imports))
    for tname, tblk in _extract_type_blocks(base_tlane):
        if re.search(rf"\b{re.escape(tname)}\b", blocks_text):
            sections.append(tblk)
    for _, _, blk in blocks:
        sections.append(blk)

    recipe_tlane = "\n\n".join(sections) if sections else (base_tlane or a.get("tlane_block") or "")

    # Compute inline version pills + clean cached status (matching Runs view).
    def _fmt_bytes(n: int) -> str:
        if not n:
            return ""
        if n >= 1073741824:
            return f"{n / 1073741824:.2f} GB"
        if n >= 1048576:
            return f"{n / 1048576:.1f} MB"
        if n >= 1024:
            return f"{n / 1024:.1f} KB"
        return f"{n} B"

    def _ver_pill(op_name: str) -> tuple[str, bool]:
        vers = op_meta.get(op_name, {}).get("versions") or []
        if not vers:
            return ("", False)
        older = sum(1 for v in vers if not v.get("current") and (int(v.get("rows_out") or 0) + int(v.get("rows_cached") or 0)) > 0)
        vnum = len(vers)
        return (f"v{vnum} (+{older})" if older > 0 else f"v{vnum}", older > 0)

    provenance: list[dict[str, Any]] = []
    recipe_lines = recipe_tlane.splitlines()
    cur_tbl_name: str | None = None
    for i, ln in enumerate(recipe_lines):
        mt = re.match(r"^\s*let\s+(\w+)\b", ln)
        if mt and mt.group(1) in idx:
            tname = mt.group(1)
            cur_tbl_name = tname
            ta = idx[tname]
            bits = []
            if ta.get("rows"):
                bits.append(f"{ta['rows']:,} rows")
            if ta.get("bytes"):
                bits.append(_fmt_bytes(int(ta["bytes"])))
            mc = re.search(r"\$?=\s*(\w+)\s*\(", ln)
            if mc and mc.group(1) in op_meta:
                vtag, multi = _ver_pill(mc.group(1))
                lbl = "✓ cached" + (" · " + " · ".join(bits) if bits else "")
                provenance.append({"line": i + 1, "ver": vtag, "multi": multi, "label": lbl, "kind": "op"})
            elif bits:
                provenance.append({"line": i + 1, "label": "✓ cached · " + " · ".join(bits), "kind": "table"})
            continue
        mc = re.match(r"^\s*(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\s*\(", ln)
        if mc and mc.group(2) in op_meta:
            col_name, op = mc.group(1), mc.group(2)
            vtag, multi = _ver_pill(op)
            ta = idx.get(cur_tbl_name or "") or {}
            col_info = next((c for c in (ta.get("columns") or []) if isinstance(c, dict) and c.get("name") == col_name), {})
            bits = []
            r_cnt = int(col_info.get("current_rows") or 0) + int(col_info.get("stale_rows") or 0)
            if r_cnt:
                bits.append(f"{r_cnt:,} rows")
            elif ta.get("rows"):
                bits.append(f"{ta['rows']:,} rows")
            if col_info.get("bytes"):
                bits.append(_fmt_bytes(int(col_info["bytes"])))
            lbl = "✓ cached" + (" · " + " · ".join(bits) if bits else "")
            provenance.append({"line": i + 1, "ver": vtag, "multi": multi, "label": lbl, "kind": "op"})

    # Extract Python source for all transitive ops in pipeline order.
    raw_py = {o["name"]: o for o in extract_py_ops(base_tlane, used_ops)}
    recipe_py_ops: list[dict[str, Any]] = []
    for op, tname in op_order:
        if op not in raw_py:
            continue
        item = dict(raw_py[op])
        item["table"] = tname
        item["versions"] = op_meta.get(op, {}).get("versions", [])
        recipe_py_ops.append(item)

    # Target line inside `recipe_tlane`.
    target_line = next(
        (i + 1 for i, ln in enumerate(recipe_lines) if re.match(rf"^\s*let\s+{re.escape(target)}\b", ln)),
        1,
    )
    return {
        "recipe_tlane": recipe_tlane,
        "recipe_line": target_line,
        "recipe_tables": [name for _, name, _ in blocks],
        "recipe_provenance": provenance,
        "recipe_py_ops": recipe_py_ops,
    }
