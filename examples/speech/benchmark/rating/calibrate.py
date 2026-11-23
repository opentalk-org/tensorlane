"""Picks the takes a listener marks on the rating page's Calibrate deck, the most useful first.

`python -m examples.speech.benchmark.rating.calibrate SITE [STATE]` (with `FG_CLUSTER`, `FG_TOKEN`, `FG_CA`)
reads `stage_checks` and writes `SITE/rating/calibrate.json`: `TAKES` takes of the page's pair files, in
the order the deck deals them. A card marks every check of the stages up to its first failing one, so a
take is worth the checks whose cut it can move:

- per check side whose limit the votes set (not a fixed one), takes near its current cut in rank, with
  a spread around it (`SPREAD`), so a wrong cut can still move;
- weighed by the check's importance, by whether the take reaches that check's stage (it fails no
  earlier stage) and by whether its pair is near being put out by that check (`NEAR`);
- less the more takes already picked or marked (in the rating server's state file `STATE`) cover
  that side, and the more the take's pair already has.

Languages alternate, and every `RANDOM_EVERY`th take is drawn uniformly at random and tagged
`random`: only those estimate how often a check fails the takes a listener passes.
"""

import json
import os
import random
import sys
from datetime import date
from pathlib import Path

import numpy as np

TAKES = 300
SPREAD = 0.15  # the rank distance from a cut at which a take is worth e^-1 of one at the cut
RANDOM_EVERY = 5
NEAR = (0.05, 0.35)  # a pair's share of takes failing a check where its out or passed decision can flip
WEIGHT = {"fatal": 3.0, "major": 2.0, "minor": 1.0}
UNREACHED = 0.15  # the worth of a check on a take an earlier stage likely stops


def columns(checks):
    """The (check, side) pairs whose cut the votes set."""
    return [(name, at) for name, check in checks.items() for at, side in check.sides() if side.limit is None]


def worth(rows, takes, cols):
    """A takes x columns matrix: what a mark of each take is worth to each column's cut."""
    index = {t: i for i, t in enumerate(takes)}
    col = {c: j for j, c in enumerate(cols)}
    first_fail = {}
    for r in rows:
        if r["take"] in index and r["verdict"] == -1:
            first_fail[r["take"]] = min(first_fail.get(r["take"], 99), r["stage"])
    fails = {}
    for r in rows:
        if r["verdict"] is not None and r["importance"] != "minor":
            key = (takes[r["take"]], r["failure"]) if r["take"] in index else None
            if key:
                n, f = fails.get(key, (0, 0))
                fails[key] = (n + 1, f + (r["verdict"] == -1))
    by_col = {c: [] for c in cols}
    for r in rows:
        for at in ("low", "high"):
            if (
                (r["failure"], at) in col
                and r["take"] in index
                and r["score"] is not None
                and r[at] is not None
            ):
                by_col[(r["failure"], at)].append(r)
    out = np.zeros((len(takes), len(cols)))
    for c, rs in by_col.items():
        if not rs:
            continue
        scores = np.sort([r["score"] for r in rs])
        cut = np.searchsorted(scores, rs[0][c[1]]) / len(scores)
        for r in rs:
            q = np.searchsorted(scores, r["score"]) / len(scores)
            reach = 1.0 if r["stage"] <= first_fail.get(r["take"], 99) else UNREACHED
            n, f = fails.get((takes[r["take"]], r["failure"]), (0, 0))
            near = 1.5 if n and NEAR[0] <= f / n <= NEAR[1] else 1.0
            out[index[r["take"]], col[c]] = (
                WEIGHT[r["importance"]] * np.exp(-(((q - cut) / SPREAD) ** 2)) * reach * near
            )
    return out


def pick(rows, takes, cols, marked=(), budget=TAKES, seed=0):
    """`budget` takes of `takes` (take -> (pair, language)), the most useful first, every `RANDOM_EVERY`th
    one at random; `marked` are takes already marked, which count as covering what they are worth."""
    names = list(takes)
    w = worth(rows, takes, cols)
    done = np.array([t in set(marked) for t in names])
    covered = w[done].sum(axis=0)
    per_pair, per_lang = {}, {}
    rng = random.Random(seed)
    out = []
    while len(out) < budget and not done.all():
        if len(out) % RANDOM_EVERY == RANDOM_EVERY - 1:
            i = rng.choice(np.flatnonzero(~done).tolist())
            tag = True
        else:
            langs = {takes[t][1] for t, d in zip(names, done, strict=True) if not d}
            lang = min(sorted(langs), key=lambda g: per_lang.get(g, 0))
            gain = w @ (1.0 / (1.0 + covered))
            gain /= 1.0 + 0.5 * np.array([per_pair.get(takes[t][0], 0) for t in names])
            gain[done | np.array([takes[t][1] != lang for t in names])] = -1.0
            i = int(np.argmax(gain))
            tag = False
        t = names[i]
        done[i] = True
        covered += w[i]
        per_pair[takes[t][0]] = per_pair.get(takes[t][0], 0) + 1
        per_lang[takes[t][1]] = per_lang.get(takes[t][1], 0) + 1
        out.append(dict(take=t, pair=takes[t][0], random=tag))
    return out


if __name__ == "__main__":
    import fieldgraph as fg

    from .. import stages

    project = fg.project(os.environ.get("FG_PROJECT", "tts-benchmark"), cluster=os.environ["FG_CLUSTER"])
    rating = Path(sys.argv[1]) / "rating"
    marked = json.loads(Path(sys.argv[2]).read_text()).get("calib", {}) if len(sys.argv) > 2 else {}
    takes = {}
    for p in json.loads((rating / "pairs.json").read_text()):
        for t in json.loads((rating / p["file"]).read_text())["takes"]:
            if t["ok"] and t.get("audio"):
                takes[t["id"]] = (p["key"], p["language"])
    rows = project.sql(
        "SELECT take, failure, stage, importance, score, low, high, verdict FROM stage_checks"
    ).to_pylist()
    cols = columns(stages.CHECKS)
    deck = pick(rows, takes, cols, marked)
    (rating / "calibrate.json").write_text(json.dumps(dict(made=str(date.today()), takes=deck)))
    print(f"{len(deck)} takes ({sum(d['random'] for d in deck)} random) of {len(takes)}")
    w = worth(rows, takes, cols)
    picked = [list(takes).index(d["take"]) for d in deck]
    for j, (name, at) in enumerate(cols):
        print(f"{name} {at}: {int((w[picked, j] > np.exp(-1)).sum())} takes near the cut")
