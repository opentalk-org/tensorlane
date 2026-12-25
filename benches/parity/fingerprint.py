"""Output fingerprints compared between Tensorlane and the Python baseline on every trial.

A fingerprint is the row count plus per-column aggregates: sum/min/max for numbers and summed
byte length for strings and binary. Both sides compute it from their own output: pyarrow for the
script, one SQL query for Tensorlane, so a check never transfers a large result as JSON."""

import math

NUMERIC = ("int", "float", "double", "decimal", "uint")


def of_table(table, columns: dict[str, str]) -> dict:
    """`columns` maps column -> "num" | "f32" | "len". "f32" is "num" for values computed in
    float32 under a batching the language leaves open (`@batch<=N`), compared within float32
    precision. "len" is the summed byte length of a binary column. `table` is a pyarrow Table."""
    import pyarrow.compute as pc

    out = {"rows": table.num_rows}
    for name, kind in columns.items():
        col = table[name]
        if kind in ("num", "f32"):
            out[name] = [_n(pc.sum(col).as_py()), _n(pc.min(col).as_py()), _n(pc.max(col).as_py())]
        else:
            out[name] = [_n(pc.sum(pc.binary_length(col)).as_py())]
    return out


def sql(table: str, columns: dict[str, str]) -> str:
    """The query whose single row is the same fingerprint for a Tensorlane table."""
    parts = ["COUNT(*) AS rows"]
    for name, kind in columns.items():
        if kind in ("num", "f32"):
            parts += [f'SUM("{name}") AS "{name}_sum"', f'MIN("{name}") AS "{name}_min"', f'MAX("{name}") AS "{name}_max"']
        else:
            # DataFusion has no byte length for Binary (length() decodes UTF-8): halve the hex.
            parts.append(f'SUM(octet_length(encode("{name}", \'hex\')) / 2) AS "{name}_len"')
    return f'SELECT {", ".join(parts)} FROM "{table}"'


def of_sql_row(row: dict, columns: dict[str, str]) -> dict:
    out = {"rows": row["rows"]}
    for name, kind in columns.items():
        if kind in ("num", "f32"):
            out[name] = [_n(row[f"{name}_sum"]), _n(row[f"{name}_min"]), _n(row[f"{name}_max"])]
        else:
            out[name] = [_n(row[f"{name}_len"])]
    return out


def _n(v):
    return 0 if v is None else v


# Relative tolerance per column kind: float64 results must agree to rounding; float32 results
# whose batch composition differs (BLAS kernels per batch shape) agree to ~100 float32 ulps.
TOLERANCE = {"f32": 1e-5}


def equal(a: dict, b: dict, columns: dict[str, str] | None = None) -> bool:
    if a.keys() != b.keys():
        return False
    for k in a:
        rel = TOLERANCE.get((columns or {}).get(k, "num"), 1e-9)
        x, y = a[k], b[k]
        xs, ys = (x, y) if isinstance(x, list) else ([x], [y])
        if len(xs) != len(ys):
            return False
        for p, q in zip(xs, ys):
            if isinstance(p, float) or isinstance(q, float):
                if not math.isclose(float(p), float(q), rel_tol=rel, abs_tol=1e-6):
                    return False
            elif p != q:
                return False
    return True
