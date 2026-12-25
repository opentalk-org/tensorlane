"""Pass-rule checks beyond the paired race: goodput against the floor client on capped links,
endpoint-bound detection, request baselines where the docs set no budget, and memory flatness
per size series (DESIGN.md "A point passes only if all hold")."""

import json
import subprocess
from pathlib import Path

import stub as stubmod

GOODPUT_MIN = 0.90
ENDPOINT_MARGIN = 2.0
FLATNESS_SLOPE = 0.01


def floor(lab, op: str, count: int, size: int, conns: int, prefix: str) -> dict:
    command = [str(stubmod.BIN / "floor"), "--endpoint", lab.stub.endpoint, "--bucket", "pybench", "--op", op,
               "--count", str(count), "--size", str(size), "--conns", str(max(1, conns)), "--prefix", prefix]
    result = json.loads(subprocess.check_output(["taskset", "-c", "0-3", *command]))
    lab.stub.cut()
    return result


def goodput(lab, p, summary: dict) -> list[str]:
    """Criterion 4: only on capped profiles for transfers of at least 10 x BDP."""
    profile = lab.profile
    tl = summary.get("tl") or {}
    if not (p.floor and p.payload_bytes and profile.mbit and tl.get("elapsed_min")):
        return []
    bdp = profile.mbit * 1e6 / 8 * profile.rtt_ms / 1000
    if p.payload_bytes < 10 * bdp:
        return []
    conns = tl.get("connections_max", 1)
    put = floor(lab, "put", p.floor["count"], p.floor["size"], conns, f"floor-{p.id}")
    get = floor(lab, "get", p.floor["count"], p.floor["size"], conns, f"floor-{p.id}")
    floor_mbps = (put["bytes"] + get["bytes"]) / (put["elapsed"] + get["elapsed"]) / 1e6
    tl_mbps = p.payload_bytes / tl["elapsed_min"] / 1e6
    summary["goodput"] = {"tl_mbps": tl_mbps, "floor_mbps": floor_mbps, "connections": conns, "bdp_bytes": bdp}
    if tl_mbps < GOODPUT_MIN * floor_mbps:
        return [f"goodput {tl_mbps:.1f} MB/s < {GOODPUT_MIN:.0%} of floor {floor_mbps:.1f} MB/s"]
    return []


def endpoint_capacity(lab) -> dict:
    """Unshaped stub capacity: bulk bytes/s and small-request rate through the floor client."""
    bulk_put = floor(lab, "put", 4, 64 << 20, 8, "capacity")
    bulk_get = floor(lab, "get", 4, 64 << 20, 8, "capacity")
    small = floor(lab, "put", 4000, 1024, 64, "capacity-small")
    return {"bytes_per_s": (bulk_put["bytes"] + bulk_get["bytes"]) / (bulk_put["elapsed"] + bulk_get["elapsed"]),
            "requests_per_s": small["requests"] / small["elapsed"]}


def endpoint_bound(capacity: dict, summary: dict) -> str:
    """The endpoint must be at least 2x faster than the faster contender, in bytes and requests."""
    worst = []
    for side in ("tl", "py"):
        s = summary.get(side) or {}
        if not s.get("elapsed_min"):
            continue
        moved = (s.get("bytes_in_p50") or 0) + (s.get("bytes_out_p50") or 0)
        requests = sum((s.get("requests_max") or {}).values())
        worst.append(max(moved / s["elapsed_min"] / capacity["bytes_per_s"],
                         requests / s["elapsed_min"] / capacity["requests_per_s"]))
    if worst and max(worst) * ENDPOINT_MARGIN > 1:
        return f"contender uses {max(worst):.0%} of endpoint capacity (needs < {1 / ENDPOINT_MARGIN:.0%})"
    return ""


def baseline(path: Path, summary: dict) -> list[str]:
    """Criterion 2 where the docs set no budget: record the first measured counts; any later
    increase fails. Only a point without failures records: a crashed or wrong run's counts
    measure a different (broken) execution, never the baseline."""
    if summary.get("budget") is not None or not summary.get("tl"):
        return []
    known = json.loads(path.read_text()) if path.exists() else {}
    current = summary["tl"].get("requests_max") or {}
    key = f"{summary['point']}@{summary['profile']}"
    if key not in known and summary.get("failures"):
        summary["baseline"] = "not recorded: point failed"
        return []
    if key not in known:
        known[key] = current
        path.write_text(json.dumps(known, indent=1, sort_keys=True))
        summary["baseline"] = "recorded"
        return []
    summary["baseline"] = known[key]
    return [f"requests {m}={n} above recorded baseline {known[key].get(m, 0)}"
            for m, n in current.items() if n > known[key].get(m, 0)]


def flatness(summaries: list[dict]) -> dict[str, str]:
    """Criterion 5 per series: least-squares slope of (peak - idle) MB against payload MB."""
    series: dict[str, list[tuple[float, float]]] = {}
    for s in summaries:
        tl = s.get("tl") or {}
        if s.get("series") and s.get("payload_bytes") and tl.get("peak_mb_max") is not None:
            series.setdefault(s["series"], []).append((s["payload_bytes"] / 1e6, tl["peak_mb_max"] - tl["idle_mb_p50"]))
    out = {}
    for name, points in series.items():
        sizes = [x for x, _ in points]
        if len(points) < 3 or max(sizes) < 16 * min(sizes):
            out[name] = f"not evaluated: {len(points)} sizes spanning {max(sizes) / min(sizes):.0f}x (needs >= 3, >= 16x)"
            continue
        mx, my = sum(sizes) / len(points), sum(y for _, y in points) / len(points)
        slope = sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x in sizes)
        verdict = "flat" if slope < FLATNESS_SLOPE else "NOT flat"
        out[name] = f"{verdict}: slope {slope:.4f} MB/MB over {len(points)} sizes"
    return out
