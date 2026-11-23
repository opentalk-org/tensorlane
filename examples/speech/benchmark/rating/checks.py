"""Builds the checks page: per check of the stages, takes to vote -1 (bad), 0 (on the edge) or 1 (fine).

`python -m examples.speech.benchmark.rating.checks SITE` (with `FG_CLUSTER`, `FG_TOKEN`, `FG_CA`) reads
`stage_checks` and writes `SITE/checks/`: the page and `data.json`. Each check gets the GROUP takes
with the highest value, the lowest, and per side the bad ones nearest its fail limit and the others
nearest it, at most one per model in a group where the models allow. A listener's votes go to the
rating server under `detectors/<check>/<take>` (the votes `stages` sets limits from) and notes under
`detector_notes/<check>/<take>`.
"""

import json
import os
import shutil
import sys
from pathlib import Path

from ..failures import FAILURES, words_of
from ..stages import CHECKS, EMPTY, STAGE_OF, STAGES
from .thresholds import JUDGE_WORDS, REFERENCED, SHORT_OK, _site_takes

GROUP = 5
LABELS = {
    "wer": "Word errors (WER)",
    "cer": "Character errors (CER)",
    "quality": "Sound quality (metallic)",
    "pace": "Pace",
    "expressiveness": "Expressiveness",
    EMPTY: "Empty audio",
} | {
    f"pause_{kind}": f"Pause at {mark}"
    for kind, mark in (
        ("comma", ","),
        ("colon", ":"),
        ("period", "."),
        ("question", "?"),
        ("exclamation", "!"),
        ("ellipsis", "…"),
    )
}
# How a check's value reads, where it is not a detector's 0-1 score: (scale, unit) of the value shown.
SHOWN = {
    "wer": (100, "% words"),
    "cer": (100, "% characters"),
    "clipping": (100, "% clipped"),
    "pace": (100, "% faster than the other models"),
    "different_accent": (100, "% swaps over voice median"),
    "odd_pauses": (1, "s silence"),
    "question": (1, "semitones rise"),
    "exclamation": (1, "dB / semitones over the limit"),
    "expressiveness": (1, "semitones of melody"),
} | {
    f"pause_{kind}": (1, "s pause")
    for kind in ("comma", "colon", "period", "question", "exclamation", "ellipsis")
}


def _bad(r: dict, at: str) -> bool:
    limit = r[at]
    return limit is not None and (r["score"] <= limit if at == "low" else r["score"] >= limit)


def groups(rows: list[dict], words: dict[str, int], least: int, sides: list[str]) -> list[tuple[str, dict]]:
    """The takes a check shows: (group, row) for the highest, the lowest, and per side the bad ones
    nearest its fail limit and the others nearest it, each take once."""
    scored = sorted(
        (r for r in rows if r["score"] is not None and words.get(r["take"], 0) >= least),
        key=lambda r: r["score"],
    )
    taken, out = set(), []

    def pick(name, ordered):
        models = set()
        for spread in (True, False):
            for r in ordered:
                if sum(g == name for g, _ in out) >= GROUP:
                    return
                if r["take"] not in taken and not (spread and r["model"] in models):
                    taken.add(r["take"])
                    models.add(r["model"])
                    out.append((name, r))

    pick("highest", scored[::-1])
    pick("lowest", scored)
    for at in sides:
        bad = [r for r in scored if _bad(r, at)]
        other = [r for r in scored if not _bad(r, at)]
        if at == "low":
            bad, other = bad[::-1], other
        else:
            other = other[::-1]
        pick(f"{at}_bad", bad)
        pick(f"{at}_ok", other)
    return out


def build(p, site: Path) -> Path:
    on_site = _site_takes(site)
    rows = [
        r
        for r in p.sql(
            "SELECT take, model, voice, failure, stage, importance, score, low, low_edge, high, high_edge, verdict "
            "FROM stage_checks"
        ).to_pylist()
        if r["take"] in on_site
    ]
    texts = {r["take"]: r["text"] for r in p.sql("SELECT take, text FROM failure_scores").to_pylist()}
    words = {t: words_of(x or "") for t, x in texts.items()}
    by_check = {}
    for r in rows:
        by_check.setdefault(r["failure"], []).append(r)
    checks = []
    order = [n for _, names in STAGES for n in names if n != EMPTY]
    order += sorted(n for n, k in STAGE_OF.items() if k == len(STAGES))
    for name in order:
        check, found = CHECKS[name], by_check.get(name, [])
        least = 0 if name in SHORT_OK else JUDGE_WORDS
        scale, unit = SHOWN.get(name, (1, "score"))
        sides = [at for at, _ in check.sides()]
        takes = []
        for group, r in groups(found, words, least, sides):
            audio, model, voice, reference = on_site[r["take"]]
            takes.append(
                dict(
                    take=r["take"],
                    group=group,
                    audio="../rating/" + audio,
                    reference="../rating/" + reference if reference and name in REFERENCED else None,
                    model=model,
                    voice=voice,
                    text=texts.get(r["take"]),
                    value=round(scale * r["score"], 4),
                    verdict=r["verdict"],
                )
            )
        first = found[0] if found else {}
        limits = {
            at: dict(
                label=side.label,
                limit=None if first.get(at) is None else round(scale * first[at], 4),
                edge=None if first.get(f"{at}_edge") is None else round(scale * first[f"{at}_edge"], 4),
            )
            for at, side in check.sides()
        }
        fixed = [side.limit is not None for _, side in check.sides()]
        checks.append(
            dict(
                check=name,
                label=LABELS.get(name) or FAILURES[name]["label"],
                stage="minor" if STAGE_OF[name] == len(STAGES) else STAGES[STAGE_OF[name]][0],
                rule="fixed" if all(fixed) else "votes" if not any(fixed) else "fixed and votes",
                unit=unit,
                sides=limits,
                edge=check.edge,
                good=check.good,
                takes=takes,
            )
        )
    page_dir = site / "checks"
    page_dir.mkdir(exist_ok=True)
    (page_dir / "data.json").write_text(json.dumps(dict(checks=checks), ensure_ascii=False))
    shutil.copyfile(Path(__file__).with_name("checks.html"), page_dir / "index.html")
    return page_dir


if __name__ == "__main__":
    import fieldgraph as fg

    project = fg.project(os.environ.get("FG_PROJECT", "tts-benchmark"), cluster=os.environ["FG_CLUSTER"])
    print(build(project, Path(sys.argv[1])))
