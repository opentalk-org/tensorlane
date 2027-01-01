"""Tensorlane vs Python parity benchmarks (benches/parity/DESIGN.md).

    python3 benches/parity/run.py smoke|standard [--points P1,P2] [--retune] [--out DIR]

Build first: `cargo build --release -p tl -p rs-worker`, a release build of crates/worker/tl-python,
then `python3 benches/parity/prepare.py`. The command re-executes itself in a user + network
namespace (no root). Results: DIR/trials.jsonl (every trial and point summary) and
DIR/report.md. A calibration point runs before the first point and every `CALIBRATE_EVERY`
points; drift above 5% marks the session."""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import net  # noqa: E402

CALIBRATE_EVERY = 8
DRIFT_LIMIT = 0.05


def calibrate(lab) -> dict:
    """A fixed unshaped transfer through the floor client plus a fixed CPU loop."""
    import measure
    import stub as stubmod

    lab.shape("0ms")
    floor = [str(stubmod.BIN / "floor"), "--endpoint", lab.stub.endpoint, "--bucket", "pybench", "--size", str(64 << 20),
             "--count", "4", "--conns", "4", "--prefix", "calibration"]
    put = json.loads(subprocess.check_output(["taskset", "-c", "0-3", *floor, "--op", "put"]))
    get = json.loads(subprocess.check_output(["taskset", "-c", "0-3", *floor, "--op", "get"]))
    start = time.perf_counter()
    subprocess.run(["taskset", "-c", "0", sys.executable, "-c", "import hashlib;hashlib.sha256(bytes(256<<20)).digest()"],
                   check=True)
    cpu = time.perf_counter() - start
    lab.stub.cut()
    return {"put_s": put["elapsed"], "get_s": get["elapsed"], "cpu_s": cpu, "host": measure.host_info()}


ESTIMATES = HERE.parents[1] / "target/parity/estimates.json"
DEFAULT_POINT_S = 120.0


def budget_table(selected, pairs: int) -> str:
    """Published before running: points x pairs x 2 x expected seconds per trial. Per-trial
    seconds come from the last measured run of each point (estimates.json), else a default."""
    known = json.loads(ESTIMATES.read_text()) if ESTIMATES.exists() else {}
    lines = ["| Point | Pairs (min-max) | Expected s/trial | Expected total s |", "|---|---|---|---|"]
    total = 0.0
    for p in selected:
        if p.unsupported:
            lines.append(f"| {p.id} | - | - | 0 (unsupported) |")
            continue
        lo, hi = (pairs, pairs) if pairs else (p.min_pairs, p.max_pairs)
        trial = known.get(p.id, {}).get("trial_s")
        point = known.get(p.id, {}).get("point_s") if not pairs else None
        estimate = point or ((trial or DEFAULT_POINT_S / (2 * hi)) * 2 * hi + known.get(p.id, {}).get("setup_s", 30))
        total += estimate
        lines.append(f"| {p.id} | {lo}-{hi} | {f'{trial:.1f}' if trial else '?'} | {estimate:.0f} |")
    lines.append(f"| **all** | | | **{total:.0f} s = {total / 3600:.2f} h** |")
    return "\n".join(lines) + "\n"


def learn(summary: dict, whole_point: bool) -> None:
    known = json.loads(ESTIMATES.read_text()) if ESTIMATES.exists() else {}
    tl, py = summary.get("tl") or {}, summary.get("py") or {}
    trials = [x for x in (tl.get("elapsed_p50"), py.get("elapsed_p50")) if x]
    if trials and summary.get("seconds"):
        entry = {"trial_s": max(trials)}
        if whole_point:
            entry["point_s"] = summary["seconds"]
        known[summary["point"]] = {**known.get(summary["point"], {}), **entry}
        ESTIMATES.parent.mkdir(parents=True, exist_ok=True)
        ESTIMATES.write_text(json.dumps(known, indent=1, sort_keys=True))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("tier", choices=["smoke", "standard"])
    parser.add_argument("--points", default="")
    parser.add_argument("--retune", action="store_true")
    parser.add_argument("--pairs", type=int, default=0, help="debug: fixed pair count per point")
    parser.add_argument("--out", default=str(HERE.parents[1] / "target/parity/results" / time.strftime("%Y%m%d-%H%M%S")))
    args = parser.parse_args()
    net.enter([str(Path(__file__).resolve()), *sys.argv[1:]])

    import harness
    import points
    import report
    import tournament

    out = Path(args.out).resolve()  # tl runs from each project directory
    out.mkdir(parents=True, exist_ok=True)
    work = out / "work"
    work.mkdir(exist_ok=True)
    selected = points.select(args.tier, [p for p in args.points.split(",") if p])
    for point in selected if args.pairs else []:
        point.min_pairs = point.max_pairs = args.pairs
    lab = harness.Lab(work, out / "trials.jsonl")
    lab.record({"type": "session", "tier": args.tier, "points": [p.id for p in selected], "network": lab.settings,
                "cgroup": "unsupported: service cgroup is root-owned; PSS sampling used", "pid": os.getpid()})
    table = budget_table(selected, args.pairs)
    (out / "budget.md").write_text(table)
    print(table, flush=True)
    import checks
    lab.capacity = checks.endpoint_capacity(lab)
    lab.record({"type": "capacity", **lab.capacity})
    reference = None
    try:
        for index, point in enumerate(selected):
            if index % CALIBRATE_EVERY == 0:
                cal = calibrate(lab)
                reference = reference or cal
                worst = max(abs(cal[k] - reference[k]) / reference[k] for k in ("put_s", "get_s", "cpu_s"))
                lab.record({"type": "calibration", "before": point.id, "drift": worst, "drifted": worst > DRIFT_LIMIT, **cal})
            variant = tournament.DEFAULT
            try:
                if point.py_job and not point.unsupported:
                    harness.setup(lab, point)
                    lab.shape(point.profile)
                    variant, log = tournament.choose(lab.runner, point, args.retune,
                                                     large=point.payload_bytes >= 32 << 20)
                    lab.record({"type": "tournament", "point": point.id, "winner": variant, "log": log})
                summary = harness.run_point(lab, point, variant)
            except Exception as e:  # a crashed point is a failed point, never a skipped one
                summary = {"type": "summary", "point": point.id, "family": point.family, "title": point.title,
                           "profile": point.profile, "verdict": "failed", "failures": [f"{type(e).__name__}: {e}"[-3000:]]}
                if (status := lab.stub.proc.poll()) is not None:
                    # Record how the endpoint died, then give later points a fresh one.
                    summary["failures"].append(f"stub exited with status {status} (negative: killed by that signal)")
                    lab.restart_stub()
                lab.record(summary)
                lab.ready = ""  # a crashed setup must not be reused by the next point
            learn(summary, whole_point=not args.pairs)
            print(f"{point.id:5} {summary['verdict']:13} {point.title}", flush=True)
    finally:
        lab.close()
    (out / "report.md").write_text(report.render(out / "trials.jsonl"))
    print(f"report: {out / 'report.md'}")


if __name__ == "__main__":
    main()
