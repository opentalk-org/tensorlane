"""Chooses each point's Python baseline before timing: every client variant at its own
concurrency, plus the winner at other concurrencies and part sizes. The fastest of two runs per
candidate wins and is frozen in `target/parity/tournament.json`, keyed by point, so later runs
race the same script unless `--retune` is given. Tournament runs are untimed for the verdict."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FROZEN = ROOT / "target/parity/tournament.json"
MIB = 1 << 20
DEFAULT = {"variant": "boto3", "concurrency": 32, "part": 16 * MIB}
VARIANTS = ("boto3", "boto3-crt", "obstore", "pyarrow-fs")
CONCURRENCY = (8, 64)
PARTS = (8 * MIB, 32 * MIB)


def load() -> dict:
    return json.loads(FROZEN.read_text()) if FROZEN.exists() else {}


def save(frozen: dict) -> None:
    FROZEN.parent.mkdir(parents=True, exist_ok=True)
    FROZEN.write_text(json.dumps(frozen, indent=1, sort_keys=True))


def race(runner, spec: tuple, candidate: dict) -> float:
    runner.client(candidate)
    return min(runner.job(spec, salt=0)["elapsed"] for _ in range(2))


def choose(runner, point, retune: bool, large: bool) -> tuple[dict, list]:
    """Returns the frozen or newly chosen variant and the tournament log."""
    frozen = load()
    key = f"{point.id}@{point.profile}"
    if key in frozen and not retune:
        return frozen[key]["winner"], frozen[key]["log"]
    log = []
    for variant in VARIANTS:
        candidate = dict(DEFAULT, variant=variant)
        try:
            log.append((candidate, race(runner, point.py_job, candidate)))
        except RuntimeError as e:
            log.append((candidate, f"failed: {str(e)[-300:]}"))
    timed = [(c, t) for c, t in log if isinstance(t, float)]
    if not timed:
        raise RuntimeError(f"{point.id}: every baseline variant failed: {log}")
    best = min(timed, key=lambda ct: ct[1])[0]
    tuning = [dict(best, concurrency=c) for c in CONCURRENCY]
    if large:
        tuning += [dict(best, part=s) for s in PARTS]
    for candidate in tuning:
        try:
            log.append((candidate, race(runner, point.py_job, candidate)))
        except RuntimeError as e:
            log.append((candidate, f"failed: {str(e)[-300:]}"))
    timed = [(c, t) for c, t in log if isinstance(t, float)]
    winner = min(timed, key=lambda ct: ct[1])[0]
    frozen[key] = {"winner": winner, "log": log}
    save(frozen)
    return winner, log
