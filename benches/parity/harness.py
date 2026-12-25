"""Runs points: setup, tournament choice, ABBA paired trials, checks and one JSONL record per
trial plus one summary per point. Must run inside the lab namespace (see run.py)."""

import json
import os
import subprocess
import time
from pathlib import Path

import checks
import fingerprint
import hosted
import measure
import net
import stats
import stub as stubmod
import tlproj
import tournament
from points.base import Point

ROOT = Path(__file__).resolve().parents[2]
RUNNER_PY = ROOT / "target/parity/runner/bin/python"
WORK_CORES, STUB_CORES = "0-3", "4,5"
TL_MARKERS = (str(tlproj.TL), "tensorlane", "rs-worker")
PY_MARKERS = ("baselines/runner.py",)


class Runner:
    """The persistent Python baseline process."""

    def __init__(self, endpoint: str):
        self.endpoint = endpoint
        self.proc = subprocess.Popen(
            ["taskset", "-c", WORK_CORES, str(RUNNER_PY), "-u", str(Path(__file__).parent / "baselines/runner.py")],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.variant = None

    def call(self, **request) -> dict:
        self.proc.stdin.write(json.dumps(request) + "\n")
        self.proc.stdin.flush()
        reply = json.loads(self.proc.stdout.readline())
        if "error" in reply:
            raise RuntimeError(f"baseline {request.get('name', request['cmd'])}: {reply['error']}")
        return reply

    def client(self, variant: dict) -> None:
        if variant != self.variant:
            self.call(cmd="client", endpoint=self.endpoint, bucket="pybench", **variant)
            self.variant = variant

    def job(self, spec: tuple, **extra) -> dict:
        module, name, params = spec
        return self.call(cmd="job", module=module, name=name, params={**params, **extra})

    def stop(self) -> None:
        self.proc.kill()
        self.proc.wait()


class Lab:
    def __init__(self, work: Path, out: Path):
        self.work, self.out = work, out
        self.settings = net.setup()
        self.stub = stubmod.Stub(work, STUB_CORES, ["tlbench", "pybench"])
        self.runner = Runner(self.stub.endpoint)
        self.project: tlproj.Project | None = None
        self.profile = net.PROFILES["0ms"]
        self.ready = ""  # id of the point whose setup is current
        self.setups = 0
        self.capacity: dict | None = None  # endpoint capacity, measured once by run.py
        self.baselines = ROOT / "target/parity/baseline.json"

    def shape(self, name: str) -> dict:
        self.profile = net.PROFILES[name]
        extra = self.project.ports if self.project else []
        ports = None if extra is None else [self.stub.port, *extra]
        info = net.shape(self.profile, ports)
        if self.profile.rtt_ms:
            probed = ports or [self.stub.port]
            info["measured_rtt_ms"] = {str(port): net.verify(self.profile, port) for port in probed}
        return info

    def record(self, row: dict) -> None:
        with self.out.open("a") as f:
            f.write(json.dumps(row) + "\n")

    def restart_stub(self) -> None:
        if self.project:
            self.project.close()
            self.project = None
        self.runner.stop()
        self.stub.stop()
        self.stub = stubmod.Stub(self.work, STUB_CORES, ["tlbench", "pybench"])
        self.runner = Runner(self.stub.endpoint)

    def close(self) -> None:
        if self.project:
            self.project.close()
        self.runner.stop()
        self.stub.stop()


def setup(lab: Lab, p: Point) -> None:
    """Fresh project and buckets, seeds and baseline inputs, all on the unshaped link. Runs once
    per point; the tournament and the trials share it."""
    if lab.ready == p.id:
        return
    lab.setups += 1
    lab.shape("0ms")
    if lab.project:
        lab.project.close()
    lab.stub.clear()
    lab.stub.faults()  # no fault survives into another point
    lab.project = None
    if p.files:
        root = lab.work / "projects" / f"{p.id}-{lab.setups}"
        lab.project = (hosted.HostedProject(root, lab.stub, "tlbench", WORK_CORES, p.tune.get("topology"))
                       if p.deployment == "hosted" else tlproj.Project(root, lab.stub, "tlbench", WORK_CORES))
        lab.project.write(p.files(0))
        if p.deps:
            lab.project.dependencies()
        lab.project.check()
    # Baseline inputs first: external-input points (I) seed Tensorlane from the script's object.
    if p.py_setup:
        lab.runner.client(tournament.DEFAULT)
        lab.runner.job(p.py_setup)
    for target in p.seeds if p.files else []:
        lab.project.run(target)
    lab.ready = p.id


def salt_of(p: Point, i: int) -> int:
    """Cold trials compute new values; warm and client trials reuse the seeded salt 0."""
    return i + 1 if p.mode == "cold" else 0


def tl_trial(lab: Lab, p: Point, i: int) -> dict:
    project = lab.project
    salt = salt_of(p, i)
    if p.hook:
        p.hook(lab, p, salt)
    elif p.mode == "cold":
        project.write(p.files(salt))
    elif p.mode == "client":
        project.stop()
    lab.stub.cut()
    stored, wire = lab.stub.stats()["bytes"], measure.loopback_bytes()
    with measure.Sampler(TL_MARKERS) as sampler:
        if p.action:
            result, wall = p.action(lab, p, salt)
        elif p.mode == "client":
            result, wall = project.sql(p.query)
            result = {"rows": len(result)}
        else:
            result, wall = project.run(p.target)
    records = lab.stub.cut()
    requests = stubmod.summarize(records)
    if dump := os.environ.get("TL_PARITY_RECORDS"):  # diagnostics: raw per-request records
        Path(dump).mkdir(parents=True, exist_ok=True)
        with open(Path(dump) / f"{p.id}-{salt}.jsonl", "w") as f:
            f.writelines(json.dumps(r) + "\n" for r in records)
    # Object-storage growth and local state (catalog, residency cache) after the trial.
    row = {"contender": "tl", "salt": salt, "elapsed": wall, "requests": requests, **sampler.result(),
           "stored_bytes": lab.stub.stats()["bytes"] - stored, "loopback_bytes": measure.loopback_bytes() - wire,
           **project.local_state(),
           "leases": result.get("leases"), "cached": result.get("cached"), "facts": result.get("facts")}
    if p.check:
        row["check_failures"] = p.check(records, row)
    if p.columns:
        query = fingerprint.sql(p.table, p.columns)
        rows, _ = project.sql(query)
        row["fingerprint"] = fingerprint.of_sql_row(rows[0], p.columns)
        lab.stub.cut()
    return row


def py_trial(lab: Lab, p: Point, i: int) -> dict:
    salt = salt_of(p, i)
    if p.py_hook:
        p.py_hook(lab, p, salt)
    lab.stub.cut()
    stored, wire = lab.stub.stats()["bytes"], measure.loopback_bytes()
    with measure.Sampler(PY_MARKERS) as sampler:
        reply = lab.runner.job(p.py_job, salt=salt)
    wire = measure.loopback_bytes() - wire
    records = lab.stub.cut()
    requests = stubmod.summarize(records)
    row = {"contender": "py", "salt": salt, "elapsed": reply["elapsed"], "fingerprint": reply["fingerprint"],
           "requests": requests, "stored_bytes": lab.stub.stats()["bytes"] - stored, "loopback_bytes": wire,
           **sampler.result()}
    # The bare script never reads its earlier outputs: free them so repeated GiB-scale trials
    # do not exhaust the in-memory endpoint. Tensorlane's objects stay referenced by its catalog.
    written = sorted({r["key"] for r in records if r["op"] in ("put", "copy", "complete_multipart")})
    if written:
        lab.stub.call(cmd="delete", bucket="pybench", keys=written)
    if p.guarantees_job:
        # Reported only: the cost of the same reuse written by hand (never the pass bar).
        if p.py_hook:
            p.py_hook(lab, p, salt)
        guaranteed = lab.runner.job(p.guarantees_job, salt=salt)
        row["guarantees"] = {"elapsed": guaranteed["elapsed"], "requests": stubmod.summarize(lab.stub.cut())}
        if not fingerprint.equal(guaranteed["fingerprint"], reply["fingerprint"], p.columns):
            row["guarantees"]["mismatch"] = True
    return row


def within(budget: dict | None, by_method: dict) -> list[str]:
    """Methods over budget; methods the budget omits must be zero."""
    if budget is None:
        return []
    return [f"{m}={n}>{budget.get(m, 0)}" for m, n in by_method.items() if n > budget.get(m, 0)]


def run_point(lab: Lab, p: Point, variant: dict) -> dict:
    base = {"point": p.id, "family": p.family, "title": p.title, "profile": p.profile, "deployment": p.deployment}
    if p.unsupported:
        summary = {**base, "verdict": "unsupported", "reason": p.unsupported}
        lab.record({"type": "summary", **summary})
        return summary
    started = time.time()
    setup(lab, p)
    shaping = lab.shape(p.profile)
    if p.py_job:
        lab.runner.client(variant)
    tl_times, py_times, trials, failures = [], [], [], []
    pair = {"tl": 0, "py": 0}
    while True:
        for contender in stats.order(1):
            i = pair[contender]
            if contender == "tl" and p.files:
                row = tl_trial(lab, p, i)
                tl_times.append(row["elapsed"])
                failures += [f"trial {i}: over budget {v}" for v in within(p.budget, row["requests"]["by_method"])]
                failures += [f"trial {i}: {f}" for f in row.get("check_failures", [])]
            elif contender == "py" and p.py_job:
                row = py_trial(lab, p, i)
                py_times.append(row["elapsed"])
            else:
                continue
            pair[contender] += 1
            trials.append(row)
            lab.record({"type": "trial", **base, "pair": i, **row})
        n = min(len(tl_times), len(py_times)) if p.py_job else len(tl_times)
        if n >= p.max_pairs or (p.py_job and stats.settled(tl_times[:n], py_times[:n], p.min_pairs)):
            break
        if not p.py_job and n >= p.min_pairs:
            break
    for t in (r for r in trials if r["contender"] == "tl"):
        match = next((q for q in trials if q["contender"] == "py" and q["salt"] == t["salt"]), None)
        if match and "fingerprint" in t and not fingerprint.equal(t["fingerprint"], match["fingerprint"], p.columns):
            failures.append(f"salt {t['salt']}: output differs tl={t['fingerprint']} py={match['fingerprint']}")
    n = min(len(tl_times), len(py_times))
    summary = {**base, "network": shaping, "variant": variant if p.py_job else None, "seconds": time.time() - started,
               "budget": p.budget, "budget_source": p.budget_source, "rtt_pair": p.rtt_pair, "series": p.series,
               "payload_bytes": p.payload_bytes, "input_rows": p.input_rows, "trials": len(trials), "failures": failures,
               "tl": aggregate([r for r in trials if r["contender"] == "tl"]),
               "py": aggregate([r for r in trials if r["contender"] == "py"])}
    failures += checks.goodput(lab, p, summary)
    failures += checks.baseline(lab.baselines, summary)
    if p.py_job and n:
        summary["stats"] = stats.summary(tl_times[:n], py_times[:n])
        summary["verdict"] = "failed" if failures else stats.verdict(summary["stats"])
    else:
        summary["verdict"] = "failed" if failures else "passed"
    bound = checks.endpoint_bound(lab.capacity, summary) if lab.capacity else ""
    if bound and summary["verdict"] != "failed":
        summary["verdict"], summary["cause"] = "endpoint-bound", bound
    lab.record({"type": "summary", **summary})
    return summary


def aggregate(rows: list[dict]) -> dict:
    if not rows:
        return {}
    req = [r["requests"] for r in rows]
    methods = sorted({m for q in req for m in q["by_method"]})
    p50 = lambda key: stats.quantile([r[key] for r in rows], 0.5) if all(key in r for r in rows) else None  # noqa: E731
    return {
        "n": len(rows),
        "rows": next((r["fingerprint"].get("rows") for r in rows if r.get("fingerprint")), None),
        "requests_p50": stats.quantile([q["requests"] for q in req], 0.5),
        "stored_p50": p50("stored_bytes"),
        "loopback_p50": p50("loopback_bytes"),
        "catalog_max": max((r.get("catalog_bytes") or 0) for r in rows),
        "cache_max": max((r.get("cache_bytes") or 0) for r in rows),
        "elapsed_p50": stats.quantile([r["elapsed"] for r in rows], 0.5),
        "elapsed_min": min(r["elapsed"] for r in rows),
        "requests_max": {m: max(q["by_method"].get(m, 0) for q in req) for m in methods},
        "bytes_in_p50": stats.quantile([q["bytes_in"] for q in req], 0.5),
        "bytes_out_p50": stats.quantile([q["bytes_out"] for q in req], 0.5),
        "serial_waits_max": max(q["serial_waits"] for q in req),
        "connections_max": max(q["connections"] for q in req),
        "peak_mb_max": max(r["peak_mb"] for r in rows),
        "idle_mb_p50": stats.quantile([r["idle_mb"] for r in rows], 0.5),
        "cpu_s_p50": stats.quantile([r["cpu_s"] for r in rows], 0.5),
        "faults": [q["faults"] for q in req if q["faults"]],
        "guarantees_p50": stats.quantile([r["guarantees"]["elapsed"] for r in rows], 0.5)
        if all("guarantees" in r for r in rows) else None,
    }
