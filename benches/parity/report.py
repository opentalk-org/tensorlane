"""Renders `trials.jsonl` as a Markdown report: one row per point with the verdict, paired
p50/p95 ratios and intervals, requests by method, added RTTs, goodput against the floor client,
peak memory and CPU time, then every failure and every point where Tensorlane is slower."""

import json
import sys

import checks
from pathlib import Path


def load(path: Path) -> tuple[list[dict], list[dict], list[dict]]:
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    by = lambda t: [r for r in rows if r["type"] == t]  # noqa: E731
    return by("session"), by("summary"), by("calibration")


def ratio(s: dict, q: str) -> str:
    st = s.get("stats")
    if not st:
        return "-"
    x = st[q]
    mark = "" if x["claimed"] else " (n<20)"
    return f"{x['ratio']:.2f} [{x['ci'][0]:.2f}, {x['ci'][1]:.2f}]{mark}"


def methods(side: dict) -> str:
    req = side.get("requests_max") or {}
    return " ".join(f"{m}:{n}" for m, n in sorted(req.items())) or "0"


def added_rtts(s: dict, by_id: dict) -> str:
    twin = by_id.get(s.get("rtt_pair") or "")
    rtt = {"150ms": 0.150, "200ms": 0.200, "200ms-100mbit": 0.200}.get(s["profile"])
    if not twin or not rtt or not s.get("tl") or not twin.get("tl"):
        return "-"
    return f"{(s['tl']['elapsed_min'] - twin['tl']['elapsed_min']) / rtt:.1f}"


def goodput(s: dict) -> str:
    g = s.get("goodput")
    if not g:
        return "-"
    return f"{g['tl_mbps']:.0f}/{g['floor_mbps']:.0f} MB/s ({g['tl_mbps'] / g['floor_mbps']:.0%})"


MB = 1 << 20


def statistics(summaries: list[dict]) -> list[str]:
    """Throughput, network, memory and storage per point for both contenders. Net MB/s and MB
    in/out count object-store traffic; wire MB is all loopback traffic in the lab (store, peers,
    relay, client-host, control). Storage overhead is object-storage growth relative to the
    script's (stored tl / stored py)."""
    head = ["Point", "Deploy", "Input rows", "Payload MB", "tl s", "py s", "tl rows/s", "py rows/s",
            "tl net MB/s", "py net MB/s", "tl MB in/out", "py MB in/out", "tl wire MB", "py wire MB", "tl req", "py req", "tl conns",
            "py conns", "tl stored MB", "py stored MB", "storage overhead", "tl catalog MB", "tl cache MB",
            "tl peak MB", "py peak MB", "tl CPU s", "py CPU s", "py+guarantees s"]
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for s in summaries:
        tl, py = s.get("tl") or {}, s.get("py") or {}
        rows = s.get("input_rows") or tl.get("rows") or py.get("rows")
        cells = [s["point"], s.get("deployment", "local"), _n(rows, "d"), _n((s.get("payload_bytes") or 0) / MB or None, ".0f"),
                 _n(tl.get("elapsed_p50"), ".3f"), _n(py.get("elapsed_p50"), ".3f"),
                 _rate(rows, tl), _rate(rows, py), _bandwidth(tl), _bandwidth(py), _inout(tl), _inout(py),
                 _mb(tl.get("loopback_p50")), _mb(py.get("loopback_p50")),
                 _n(tl.get("requests_p50"), ".0f"), _n(py.get("requests_p50"), ".0f"),
                 _n(tl.get("connections_max"), "d"), _n(py.get("connections_max"), "d"),
                 _mb(tl.get("stored_p50")), _mb(py.get("stored_p50")), _overhead(tl, py),
                 _mb(tl.get("catalog_max")), _mb(tl.get("cache_max")),
                 _n(tl.get("peak_mb_max"), ".0f"), _n(py.get("peak_mb_max"), ".0f"),
                 _n(tl.get("cpu_s_p50"), ".2f"), _n(py.get("cpu_s_p50"), ".2f"), _n(py.get("guarantees_p50"), ".3f")]
        out.append("| " + " | ".join(cells) + " |")
    return out


def _n(v, fmt: str) -> str:
    if not isinstance(v, (int, float)):
        return "-"
    return format(int(v), fmt) if fmt == "d" else format(v, fmt)


def _mb(v) -> str:
    return _n(v / MB if isinstance(v, (int, float)) else None, ".1f")


def _rate(rows, side: dict) -> str:
    t = side.get("elapsed_p50")
    return _n(rows / t if rows and t else None, ",.0f")


def _bandwidth(side: dict) -> str:
    t, moved = side.get("elapsed_p50"), (side.get("bytes_in_p50") or 0) + (side.get("bytes_out_p50") or 0)
    return _n(moved / MB / t if t and moved else None, ".1f")


def _inout(side: dict) -> str:
    if not side:
        return "-"
    # The stub's view: bytes in = uploaded by the contender, bytes out = downloaded.
    return f"{_mb(side.get('bytes_in_p50'))}/{_mb(side.get('bytes_out_p50'))}"


def _overhead(tl: dict, py: dict) -> str:
    a, b = tl.get("stored_p50"), py.get("stored_p50")
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        return "-"
    return f"{a / b:.2f}x" if b > 0 else ("0" if a == 0 else "py stores none")


def cause(s: dict) -> str:
    """Measured attribution of a slow point: the p50 gap, requests beyond the
    script's, serial storage waits beyond the script's priced at the measured
    RTT, and CPU time beyond the script's."""
    tl, py = s.get("tl") or {}, s.get("py") or {}
    gap = (tl.get("elapsed_p50") or 0) - (py.get("elapsed_p50") or 0)
    parts = [f"p50 +{gap:.2f} s"] if gap > 0 else []
    theirs = py.get("requests_max") or {}
    extra = {m: n - theirs.get(m, 0) for m, n in (tl.get("requests_max") or {}).items() if n > theirs.get(m, 0)}
    if extra:
        parts.append("extra requests " + ", ".join(f"{m} +{n}" for m, n in sorted(extra.items())))
    rtt = max(((s.get("network") or {}).get("measured_rtt_ms") or {}).values(), default=0) / 1000
    waits = (tl.get("serial_waits_max") or 0) - (py.get("serial_waits_max") or 0)
    if waits > 0 and rtt:
        parts.append(f"{waits} more serial storage waits (up to {waits * rtt:.1f} s at {rtt * 1000:.0f} ms)")
    cpu = (tl.get("cpu_s_p50") or 0) - (py.get("cpu_s_p50") or 0)
    if cpu > 0.05:
        parts.append(f"CPU +{cpu:.2f} s")
    return "; ".join(parts)


def render(path: Path) -> str:
    sessions, summaries, calibrations = load(path)
    by_id = {s["point"]: s for s in summaries}
    lines = ["# Tensorlane vs Python parity report", ""]
    if sessions:
        s = sessions[0]
        lines += [f"Tier `{s['tier']}`, {len(summaries)} points. Network: {json.dumps(s['network'])}. "
                  f"Memory: {s['cgroup']}.", ""]
    drifted = [c for c in calibrations if c["drifted"]]
    lines += [f"Calibrations: {len(calibrations)}, drifted (>5%): {len(drifted)}"
              + (f" (worst {max(c['drift'] for c in drifted):.0%})" if drifted else ""), ""]
    lines += ["| Point | Verdict | Title | Profile | p50 tl/py [95% CI] | p95 tl/py [95% CI] | tl p50 s | py p50 s "
              "| tl requests (max/trial) | py requests | added RTTs | goodput tl/floor | tl peak MB | tl CPU s | py CPU s |",
              "|" + "---|" * 15]
    for s in summaries:
        tl, py = s.get("tl") or {}, s.get("py") or {}
        f = lambda v, fmt: format(v, fmt) if isinstance(v, (int, float)) else "-"  # noqa: E731
        lines.append(
            f"| {s['point']} | {s['verdict']} | {s['title']} | {s['profile']} | {ratio(s, 'p50')} | {ratio(s, 'p95')} "
            f"| {f(tl.get('elapsed_p50'), '.3f')} | {f(py.get('elapsed_p50'), '.3f')} | {methods(tl)} | {methods(py)} "
            f"| {added_rtts(s, by_id)} | {goodput(s)} | {f(tl.get('peak_mb_max'), '.0f')} | {f(tl.get('cpu_s_p50'), '.2f')} "
            f"| {f(py.get('cpu_s_p50'), '.2f')} |")
    lines += ["", "## Statistics (p50 per trial; Python = the bare tuned script)", ""] + statistics(summaries)
    bad = [s for s in summaries if s["verdict"] in ("failed", "slower", "inconclusive", "endpoint-bound")]
    if bad:
        lines += ["", "## Not passed", ""]
        for s in bad:
            detail = "; ".join(s.get("failures") or []) or s.get("cause") or cause(s)
            lines.append(f"- **{s['point']}** {s['verdict']}: {detail}")
    flat = checks.flatness(summaries)
    if flat:
        lines += ["", "## Memory flatness by size series", ""] + [f"- **{k}**: {v}" for k, v in flat.items()]
    unsupported = [s for s in summaries if s["verdict"] == "unsupported"]
    if unsupported:
        lines += ["", "## Unsupported (product gaps)", ""] + [f"- **{s['point']}** {s['title']}: {s['reason']}" for s in unsupported]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    print(render(Path(sys.argv[1])))
