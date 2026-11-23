"""The staged benchmark: the failure checks in gates, weighed by how much each failure matters and
by how accurate its detector is.

Every model output and failure score is computed for every take (`failures.failure_graph`); the
stages only gate the checks. A check (`CHECKS`) has a value per take and one or two sides where the
value is bad: a take is -1 (bad) past a side's fail limit, 0 (on the edge) between that and the
side's edge limit, else 1 (fine). The listener votes the same scale on the checks page; a side's
limits are the cuts those votes disagree with least, or fixed ones (physical rules, real
recordings, the owner's). Each check has an importance: a fatal or major check puts a model's voice
(a model x voice pair) out when more than its LIMIT of the pair's takes really are -1; a minor check
never puts a pair out and only lowers its points.

"Really fail" corrects the share the detector reports for its false alarms. On a pair, the share of
takes failing a check is `tpr * t + fpr * (1 - t)` for a true share `t`, so `t >= share - fpr`.
The pair is out when that lower bound, with the pair's share at the lower end of its one-sided
95 % Wilson interval and the false-alarm rate `fpr` at the upper end of its own, exceeds the limit.
`fpr` is measured on the takes the detector should pass: those the Calibrate marks call fine or on the
edge. A check with few such takes has a wide bound and cannot put a pair out, however often it fires;
it gains that power as marks accumulate. A side no mark has failed yet fails no take.

A pair's stage is the first one where a check puts it out. Its points are the share of its takes
usable (bad, -1, on no fatal or major check) times their quality: per check, the mean credit of the
usable takes it judges (1 fine, 0.5 on the edge, 0 bad), weighed by importance (WEIGHT) times
n / (n + SHRINK) for the n takes it judged, so a check of a few takes (a question, an exclamation)
counts as much as one of every take once it has judged several. Per stage, the pair also gets the mean
credit of its takes on the stage's checks weighed by importance (WEIGHT) times the detector's accuracy (Youden's
J = tpr - fpr, from the marks and the kept takes, with one success and one failure added to each).

`python -m examples.speech.benchmark.stages STATE` (with `FG_CLUSTER`, `FG_TOKEN`, `FG_CA`) stores
the thresholds and accuracy the Calibrate marks of the rating server's state file `STATE` set in
`failure_thresholds`, runs
the stage views over the stored `failure_scores` and prints each model x voice's stage and points.
"""

import json
import math
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .failure_timing import MARK_NEEDS_S
from .failure_words import ACCENT_EXCESS, ACCENT_LEAST_MODELS
from .failures import FAILURES, REASONS

EMPTY = "empty_audio"  # the model returned no audio
STAGES = (
    ("valid", (EMPTY, "no_speech", "clipping")),
    # the owner judges a foreign accent, a pause inside a phrase and long silence before or after the speech
    # with the words
    (
        "words",
        ("wer", "cer", "mispronunciation", "different_accent", "odd_pauses", "lead_silence", "trail_silence"),
    ),
    ("sound", ("quality", "glitch")),
    ("identity", ("voice_similarity", "voice_changes")),
    # listeners hear a missed or overlong pause at a period, colon or ellipsis as wrong pace
    ("delivery", ("pace", "unnatural_prosody", "pause_period", "pause_colon", "pause_ellipsis")),
)
MINOR = "minor"  # the checks of no stage: points only, judged on every pair
# Failures the benchmark does not score (listeners can still mark them on the page); speech defects: its
# detector is at chance on the takes listeners rejected with artifacts (AUC 0.52).
UNSCORED = {
    "echo",
    "uneven_tempo",
    "too_loud",
    "too_quiet",
    "style_differs",
    "different_room",
    "continuing",
    "continuation",
    "speech_defect",
}
FATAL = {EMPTY, "no_speech", "wer", "cer"}
LIMIT = {"fatal": 0.05, "major": 0.15}
WEIGHT = {"fatal": 3, "major": 2, "minor": 1}
SHRINK = 10  # a pair's check counts half in its quality at this many takes judged
# A model's voice reads too fast (slow) when its typical take is this much faster (slower) than the median
# of all models reading the same text. At 0.25 the check put out whole voices whose takes listeners kept
# (pocket-base, dots-tts: 87 % and 79 % kept); at 0.35 the order of the models matches the share of takes
# listeners kept better (English rank correlation 0.70 -> 0.76, Polish 0.79 -> 0.78).
PACE_LIMIT = 0.35
# a melody (pitch_spread_st, p90 - p10 of the voiced semitones) wider than 99 % of 400 real read clips
# (LJSpeech, Polish audiobooks); their median is 10.1, the takes' 8.6
TOO_EXPRESSIVE_ST = 15.1
MARKS = {"comma": ",", "colon": ":", "period": ".", "question": "?", "exclamation": "!", "ellipsis": "…"}
# The longest pause at a mark that 99 % of the pauses at that mark in 800 real read clips (LJSpeech,
# Polish audiobooks, measured as takes are) stay under.
LONG_PAUSE_S = {
    "comma": 0.6,
    "colon": 0.65,
    "period": 1.07,
    "question": 1.08,
    "exclamation": 1.0,
    "ellipsis": 1.18,
}


@dataclass(frozen=True)
class Side:
    """An end of a check's value where takes fail: the failures whose marks and listeners' reasons say a
    take fails there, the vote button saying so, and a fixed limit (None: the cut the votes set)."""

    judged_by: tuple[str, ...]
    label: str
    limit: float | None = None


@dataclass(frozen=True)
class Check:
    """A query of take, model, speaker, value; the take fails at a value at or below `low`'s limit or at
    or above `high`'s. A listener votes -1 (bad, at the side its button names), 0 (`edge`: not
    decidable, acceptable) or 1 (`good`)."""

    value: str
    low: Side | None = None
    high: Side | None = None
    edge: str = "On the edge"
    good: str = "Fine"

    def sides(self) -> list[tuple[str, Side]]:
        return [(name, side) for name, side in (("low", self.low), ("high", self.high)) if side]


def _take(expr: str, where: str = "") -> str:
    return f"""SELECT s.take, s.model, s.speaker, {expr} AS value
        FROM failure_scores s LEFT JOIN detections d ON d.take = s.take {where}"""


def _pace_sql() -> str:
    """Each take's value: how much faster (above 0) or slower its model x voice typically reads than the
    median of all models reading the same text (`split_part(take, '+', 2)`: language and text)."""
    return """
        WITH s AS (
            SELECT take, model, speaker, split_part(take, '+', 2) AS text, "values"['syllables_per_second'] AS rate
            FROM failure_scores WHERE score['too_fast'] IS NOT NULL
        ),
        t AS (SELECT text, median(rate) AS rate FROM s GROUP BY text),
        p AS (SELECT s.model, s.speaker, median(s.rate / t.rate) AS speed FROM s JOIN t ON t.text = s.text GROUP BY 1, 2)
        SELECT s.take, s.model, s.speaker, p.speed - 1 AS value
        FROM s JOIN p ON p.model = s.model AND p.speaker = s.speaker"""


def _detector(name: str) -> Check:
    return Check(_take(f"s.score['{name}']"), high=Side((name,), "Has it"))


WORDS = ("missing_words", "extra_words", "repeated_words", "cut_off")
CHECKS = {
    EMPTY: Check(_take("CASE WHEN s.status = 'ok' THEN 0.0 ELSE 1.0 END"), high=Side((), "Empty", 0.5)),
    # 1 % of the samples of the worst second
    "clipping": Check(_take("s.\"values\"['clipped_share_1s']"), high=Side(("clipping",), "Clipped", 0.01)),
    "wer": Check(_take("d.asr['wer']"), high=Side(WORDS, "Word errors")),
    "cer": Check(_take("d.asr['cer']"), high=Side(WORDS, "Character errors")),
    "quality": Check(
        _take("greatest(s.score['metallic'], s.score['noise'])"),
        high=Side(("metallic", "noise"), "Bad sound"),
    ),
    # the excess of foreign sound swaps over the whole model x voice (`failure_words.ACCENT_SWAPS`) above
    # the median of the models on that voice: a pair fails it on every take it was measured on, or on none
    "different_accent": Check(
        f"""
        WITH p AS (
            SELECT model, speaker, sum("values"['accent_swaps']) / nullif(sum("values"['accent_swap_phones']), 0) AS rate
            FROM failure_scores GROUP BY model, speaker
        ),
        v AS (SELECT speaker, median(rate) AS rate, count(rate) AS models FROM p GROUP BY speaker),
        a AS (SELECT median(rate) AS rate FROM p)
        SELECT s.take, s.model, s.speaker,
               CASE WHEN s."values"['accent_swap_phones'] IS NOT NULL
                    THEN p.rate - CASE WHEN v.models >= {ACCENT_LEAST_MODELS} THEN v.rate ELSE a.rate END END AS value
        FROM failure_scores s JOIN p ON p.model = s.model AND p.speaker = s.speaker
        JOIN v ON v.speaker = s.speaker CROSS JOIN a
        """,
        high=Side(("different_accent",), "Accent", ACCENT_EXCESS),
    ),
    "pace": Check(
        _pace_sql(),
        low=Side(("too_slow",), "Too slow", -PACE_LIMIT),
        high=Side(("too_fast",), "Too fast", PACE_LIMIT),
        edge="Not decidable",
    ),
    # the width of the melody: pitch_spread_st ranks the takes marked flat above the others in 94 % of
    # pairs, pitch_range in 77 %
    "expressiveness": Check(
        _take("s.\"values\"['pitch_spread_st']"),
        low=Side(("flat",), "Flat"),
        high=Side(("too_expressive",), "Too expressive", TOO_EXPRESSIVE_ST),
        edge="Acceptable",
    ),
    # a silence between two words with no punctuation between them: 0.2 % of the takes listeners kept
    # have one of 0.4 s or more, 3.8 % of those they rejected
    "odd_pauses": Check(
        _take("s.\"values\"['unmarked_pause_s']"), high=Side(("odd_pauses",), "Odd pause", 0.4)
    ),
    # the owner's limit: a second or more of silence before the first word or after the last one
    "lead_silence": Check(
        _take("s.\"values\"['lead_to_words_s']"), high=Side(("lead_silence",), "Long silence", 1.0)
    ),
    "trail_silence": Check(
        _take("s.\"values\"['trail_after_words_s']"), high=Side(("trail_silence",), "Long silence", 1.0)
    ),
    # the shortest pause at a mark when it is under the owner's limit, else the longest; at the marks of
    # 800 real read clips a pause under the limit is at a comma 24 %, a colon 7 %, a period 19 %, a
    # question mark 23 %, an exclamation mark 13 %, an ellipsis 11 %
    **{
        f"pause_{kind}": Check(
            _take(
                f"""CASE WHEN s."values"['{kind}_pause_s'] <= {need} THEN s."values"['{kind}_pause_s']
                    ELSE s."values"['{kind}_pause_long_s'] END"""
            ),
            low=Side((f"ignores_{kind}",), f"Ignores {MARKS[kind]}", need),
            high=Side((), "Pause too long", LONG_PAUSE_S[kind]),
            edge="Acceptable",
        )
        for kind, need in MARK_NEEDS_S.items()
    },
    # limits under which 5 % of real yes/no questions and exclamations fall (HiFi-TTS, LJSpeech and
    # Polish audiobooks, 526 clips measured as takes are): a question's end falls 8 semitones or more
    # in 4 % of them (and of takes); an exclamation is both 10 dB or more quieter than its text and
    # under 5 semitones of pitch range in 2.7 % of them, 9.1 % of takes
    "question": Check(
        _take("s.\"values\"['question_rise']"),
        low=Side(("question",), "Flat", -8.0),
        edge="Semi-good",
        good="Good",
    ),
    "exclamation": Check(
        _take("greatest(s.\"values\"['exclamation_energy'] + 10.0, s.\"values\"['exclamation_range'] - 5.0)"),
        low=Side(("exclamation",), "Flat", 0.0),
        edge="Semi-good",
        good="Good",
    ),
}
_JUDGED = {name for check in CHECKS.values() for _, side in check.sides() for name in side.judged_by}
CHECKS |= {
    name: _detector(name) for name in FAILURES if name not in _JUDGED | UNSCORED and name not in CHECKS
}
STAGE_OF = {name: k for k, (_, names) in enumerate(STAGES) for name in names}
STAGE_OF |= {name: len(STAGES) for name in CHECKS if name not in STAGE_OF}
assert set(STAGE_OF) == set(CHECKS), "every check has one stage"
Z = 1.645


def sides_of(failure: str) -> list[tuple[str, str]]:
    """The (check, side) pairs a failure's marks and listeners' reasons judge."""
    return [
        (name, at)
        for name, check in CHECKS.items()
        for at, side in check.sides()
        if failure in side.judged_by
    ]


def side_votes(marks: dict[str, dict[str, dict]], values: dict[str, dict[str, float]]) -> dict:
    """{(check, side): {take: -1 | 0 | 1}} from the rating server's `detectors` marks. A vote on a check
    of -1 is bad at its `side` (the check's only side if it has one) and good at the other; 0 is on the
    edge of the side the take's value is nearer to; 1 is good at every side. A mark of a failure (`heard`)
    is -1 or 1 at the sides it judges. A take with several marks at a side keeps the worst."""
    out = {}

    def put(key, take, vote):
        held = out.setdefault(key, {}).get(take)
        out[key][take] = vote if held is None else min(held, vote)

    for name, takes in marks.items():
        for take, mark in takes.items():
            if mark.get("vote") is not None and name in CHECKS:
                check, vote = CHECKS[name], int(mark["vote"])
                sides = [at for at, _ in check.sides()]
                if vote == 0 and len(sides) == 2:
                    value = (values.get(name) or {}).get(take)
                    if value is None:
                        continue
                    low, high = check.low.limit, check.high.limit
                    sides = [
                        "low" if low is not None and high is not None and value < (low + high) / 2 else "high"
                    ]
                bad = mark.get("side") or sides[0]
                for at in sides:
                    put((name, at), take, vote if vote >= 0 or at == bad else 1)
            elif mark.get("heard") is not None:
                keys = set(sides_of(name))
                if name in CHECKS and len(CHECKS[name].sides()) == 1:
                    keys.add((name, CHECKS[name].sides()[0][0]))
                for key in keys:
                    put(key, take, -1 if mark["heard"] else 1)
    return out


def calib_marks(calib: dict[str, dict]) -> dict[str, dict[str, dict]]:
    """The rating server's Calibrate cards (`calib`: take -> {marks: check -> 1 | -1 | 0 | "?"}) as
    `side_votes` marks; "?" (not possible to decide) is no vote."""
    out = {}
    for take, card in calib.items():
        for check, vote in (card.get("marks") or {}).items():
            if vote in (1, -1, 0):
                out.setdefault(check, {})[take] = {"vote": vote}
    return out


def importance(name: str) -> str:
    return "fatal" if name in FATAL else "minor" if STAGE_OF[name] == len(STAGES) else "major"


def wilson(k: int, n: int, z: float = Z) -> tuple[float, float]:
    """The one-sided Wilson bounds (lower, upper) of the share k / n; (0, 1) without data."""
    if n == 0:
        return 0.0, 1.0
    p, d = k / n, 1 + z * z / n
    centre, spread = p + z * z / (2 * n), z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return max(0.0, (centre - spread) / d), min(1.0, (centre + spread) / d)


# A threshold flags at most this share of the takes where the failure is not there; a weak detector may
# flag more, where that still matches listeners: at 5 % prosody caught 2 % (Polish) and 7 % (English) of the
# takes they rejected for it, at 12 % 16 % and 18 %; quality at 8 % catches 55 % and 41 % of their
# "Artifacts", at 5 % 45 % and 29 %, the order of the models matching the share of takes kept as well.
FALSE_ALARMS = 0.05
# Glitch flags fewer: at 5 % its abrupt-end inputs fail whole models with clean ends (Polish match 0.75, at
# 2 % 0.77).
# Mispronunciation flags more: at 10 % it catches the models listeners rejected for pronunciation and accent
# (Polish match 0.77 -> 0.82).
FALSE_ALARMS_OF = {"unnatural_prosody": 0.12, "quality": 0.08, "glitch": 0.02, "mispronunciation": 0.10}
# A minor check whose failed takes listeners kept about as often as the rest (lead and trail silence, English:
# 50 % and 60 % against 56 %) fails only its rarest takes (English match 0.77 -> 0.79).
UNHEARD_MARGIN = 0.1
UNHEARD_FALSE_ALARMS = 0.005


def best_cut(heard: list[float], clean: list[float], false_alarms: float = FALSE_ALARMS) -> float | None:
    """The score cut with the most heard scores at or above it less clean ones (share of each), among
    the cuts flagging at most `false_alarms` of the clean ones, midway between two scores; None without
    both."""
    if not heard or not clean:
        return None
    edges = sorted(set(heard) | set(clean))
    cuts = (
        [edges[0] - 1e-6] + [(a + b) / 2 for a, b in zip(edges, edges[1:], strict=False)] + [edges[-1] + 1e-6]
    )
    h, c = np.sort(heard), np.sort(clean)

    def gain(at):
        return (len(h) - np.searchsorted(h, at)) / len(h) - (len(c) - np.searchsorted(c, at)) / len(c)

    allowed = [at for at in cuts if len(c) - np.searchsorted(c, at) <= false_alarms * len(c)]
    return max(allowed, key=gain)


def _above(values: list[float], share: float) -> float:
    """The cut above which at most `share` of `values` lie."""
    ordered = np.sort(values)
    return float(ordered[min(int(np.ceil((1 - share) * len(ordered))), len(ordered) - 1)]) + 1e-9


def _minor_cut(cut: float, clean: list[float], refused: list[float]) -> float:
    """A minor side's `cut`, raised to fail at most FALSE_ALARMS of the `clean` values, and UNHEARD_FALSE_ALARMS
    when the takes it fails are about as clean as all of them."""
    if not clean:
        return cut
    cut = max(cut, _above(clean, FALSE_ALARMS))
    failed_clean = sum(s >= cut for s in clean)
    failed = failed_clean + sum(s >= cut for s in refused)
    if failed and failed_clean / failed > len(clean) / (len(clean) + len(refused)) - UNHEARD_MARGIN:
        cut = max(cut, _above(clean, UNHEARD_FALSE_ALARMS))
    return cut


def threshold_rows(
    votes: dict[tuple[str, str], dict[str, int]],
    values: dict[str, dict[str, float]],
    kept: set[str],
    rejected: dict[tuple[str, str], set[str]],
    refused: set[str],
) -> list[dict]:
    """One row per check: its stage, importance, limit and weight, per side the fail limit and the edge
    limit on the takes' current `values`, and the detector's accuracy there. A side fails a take at its
    fixed limit, or at the cut between the takes voted -1 there and the others (with the `kept` takes);
    the takes listeners rejected for a reason naming its failure count as -1 votes. A minor check fails at most
    FALSE_ALARMS of the `kept` takes, and only its rarest ones when the takes it fails were kept about as often
    as all the `kept` and `refused` ones. A take between the fail cut and the edge limit, the cut between the takes voted -1
    or 0 and those voted 1, is on the edge. Values
    are compared with the side's sign, so that a low side's takes fail at the low end."""
    rows = []
    for name, check in CHECKS.items():
        level = importance(name)
        row = dict(id=name, stage=STAGE_OF[name], importance=level, limit_share=LIMIT.get(level))
        row |= dict(low=None, low_edge=None, high=None, high_edge=None, bad=0, edge=0, good=0, kept=0)
        tp = fn = fp = negatives = 0
        fprs, fpr_highs, measured = [], [], False
        taken = values.get(name) or {}
        for at, side in check.sides():
            sign = -1 if at == "low" else 1
            voted = [
                (sign * taken[t], v)
                for t, v in (votes.get((name, at)) or {}).items()
                if taken.get(t) is not None
            ]
            voted += [(sign * taken[t], -1) for t in rejected.get((name, at), ()) if taken.get(t) is not None]
            clean = [sign * taken[t] for t in kept if taken.get(t) is not None]
            row["bad"] += sum(v == -1 for _, v in voted)
            row["edge"] += sum(v == 0 for _, v in voted)
            row["good"] += sum(v == 1 for _, v in voted)
            row["kept"] = max(row["kept"], len(clean))
            if side.limit is not None:
                cut = sign * side.limit
                if level == "minor":
                    # (the comma pause failed 19 % of the kept takes, the exclamation 13 %)
                    cut = _minor_cut(
                        cut, clean, [sign * taken[t] for t in refused if taken.get(t) is not None]
                    )
                edge = cut
            else:
                alarms = FALSE_ALARMS_OF.get(name, FALSE_ALARMS)
                cut = best_cut(
                    [s for s, v in voted if v == -1], [s for s, v in voted if v >= 0] + clean, alarms
                )
                if cut is None:
                    continue
                if level == "minor":
                    cut = _minor_cut(
                        cut, clean, [sign * taken[t] for t in refused if taken.get(t) is not None]
                    )
                edge = best_cut(
                    [s for s, v in voted if v <= 0], [s for s, v in voted if v == 1] + clean, alarms
                )
                edge = cut if edge is None or not any(v == 0 for _, v in voted) else min(edge, cut)
                measured = True
                bad = [s for s, v in voted if v == -1]
                good = [s for s, v in voted if v >= 0] + clean
                tp_side = sum(s >= cut for s in bad)
                fp_side = sum(s >= cut for s in good)
                tp, fn, fp, negatives = (
                    tp + tp_side,
                    fn + len(bad) - tp_side,
                    fp + fp_side,
                    negatives + len(good),
                )
                fprs.append((fp_side + 1) / (len(good) + 2))
                fpr_highs.append(wilson(fp_side, len(good))[1])
            row[at], row[f"{at}_edge"] = sign * cut, sign * edge
        if not measured:
            fixed = all(side.limit is not None for _, side in check.sides())
            accuracy = 1.0 if fixed else 0.0
            rows.append(
                row
                | dict(
                    errors=0,
                    tpr=accuracy,
                    fpr=0.0,
                    fpr_high=0.0 if fixed else 1.0,
                    accuracy=accuracy,
                    weight=WEIGHT[level] * accuracy,
                )
            )
            continue
        tpr, fpr = (tp + 1) / (tp + fn + 2), min(1.0, sum(fprs))
        accuracy = max(0.0, tpr - fpr)
        rows.append(
            row
            | dict(
                errors=fn + fp,
                tpr=tpr,
                fpr=fpr,
                fpr_high=min(1.0, sum(fpr_highs)),
                accuracy=accuracy,
                weight=WEIGHT[level] * accuracy,
            )
        )
    return rows


def rejected_takes(rows: list[dict]) -> dict[tuple[str, str], set[str]]:
    """{(check, side): takes} of the rejected votes `rows` (take, reasons): every failure a reason names
    ("Artifacts": metallic, glitch, clipping) counts it; each check's cut keeps its false alarms under its
    cap, so a reason shared with another check cannot make it flag clean takes."""
    rejected = {}
    for r in rows:
        for reason in r["reasons"] or []:
            for failure in REASONS.get(reason, ()):
                for key in sides_of(failure):
                    rejected.setdefault(key, set()).add(r["take"])
    return rejected


def store_thresholds(p, rows: list[dict]) -> None:
    """Puts `rows` in the editable table `failure_thresholds`: new checks appended, changed ones updated."""
    table = p.table(
        "failure_thresholds",
        doc="Each check's stage, importance, limit, per side its fail and edge limits, and its detector's "
        "accuracy (`stages`).",
    )
    stored = {}
    if p.sql("SELECT 1 FROM fg.tables WHERE name = 'failure_thresholds' AND rows > 0").to_pylist():
        stored = {r["_id"]: r for r in p.sql("SELECT * FROM failure_thresholds").to_pylist()}
    table.append([r for r in rows if r["id"] not in stored])
    for gone in stored.keys() - {r["id"] for r in rows}:
        table.delete(gone)
    for r in rows:
        if r["id"] in stored and any(stored[r["id"]].get(k) != v for k, v in r.items() if k != "id"):
            table.update(r["id"], **{k: v for k, v in r.items() if k != "id"})


def values_sql() -> str:
    """Every take's value on every check: take, model, speaker, failure (the check), score."""
    return " UNION ALL ".join(
        f"SELECT f.take, f.model, f.speaker, '{name}' AS failure, f.value AS score FROM ({check.value}) f"
        for name, check in CHECKS.items()
    )


def _checks_sql() -> str:
    def side(at, sign):
        limit, edge = f"t.{at}", f"t.{at}_edge"
        return (
            f"CASE WHEN {limit} IS NULL THEN 1 WHEN {sign} * c.score >= {sign} * {limit} THEN -1 "
            f"WHEN {sign} * c.score >= {sign} * {edge} THEN 0 ELSE 1 END"
        )

    return f"""
        SELECT _id, take, model, voice, failure, stage, importance, limit_share, fpr_high, weight, score,
               low, low_edge, high, high_edge, verdict, verdict = -1 AS failed
        FROM (
            SELECT c.take || '|' || c.failure AS _id, c.take, c.model, c.speaker AS voice, c.failure, t.stage,
                   t.importance, t.limit_share, t.fpr_high, t.weight, c.score, t.low, t.low_edge, t.high, t.high_edge,
                   CASE WHEN c.score IS NULL THEN NULL ELSE least({side("low", -1)}, {side("high", 1)}) END AS verdict
            FROM ({values_sql()}) c JOIN requests q ON q.id = c.take JOIN failure_thresholds t ON t._id = c.failure
        ) x
    """


def _rates_sql() -> str:
    lower = (
        f"greatest(0.0, (share + {Z * Z} / (2.0 * judged) - {Z} * sqrt(share * (1 - share) / judged"
        f" + {Z * Z} / (4.0 * judged * judged))) / (1 + {Z * Z} / judged))"
    )
    return f"""
        SELECT _id, model, voice, stage, failure, importance, limit_share, weight, judged, failed, share, credit,
               greatest(0.0, {lower} - fpr_high) AS true_low,
               limit_share IS NOT NULL AND {lower} - fpr_high > limit_share AS out
        FROM (
            SELECT model || '|' || voice || '|' || failure AS _id, model, voice, stage, failure,
                   min(importance) AS importance, min(limit_share) AS limit_share, min(fpr_high) AS fpr_high,
                   min(weight) AS weight, count(*) AS judged, sum(CASE WHEN failed THEN 1 ELSE 0 END) AS failed,
                   sum(CASE WHEN failed THEN 1 ELSE 0 END) * 1.0 / count(*) AS share,
                   avg((verdict + 1) / 2.0) AS credit
            FROM stage_checks WHERE score IS NOT NULL
            GROUP BY model, voice, stage, failure
        ) r
    """


NAMES = [stage for stage, _ in STAGES] + [MINOR]


def _report_sql() -> str:
    def passed(where):
        return f"sum(CASE WHEN {where} THEN weight * credit END) / nullif(sum(CASE WHEN {where} THEN weight END), 0)"

    points = ", ".join(
        f"CASE WHEN {k} <= r.reached OR {k} = {len(STAGES)} THEN {passed(f'p.stage = {k}')} END AS {stage}"
        for k, stage in enumerate(NAMES)
    )
    names = " ".join(f"WHEN {k} THEN '{stage}'" for k, (stage, _) in enumerate(STAGES))
    weight = " ".join(f"WHEN '{level}' THEN {w}" for level, w in WEIGHT.items())
    return f"""
        WITH takes AS (
            SELECT model, voice, take, NOT bool_or(failed AND importance <> 'minor') AS usable
            FROM stage_checks WHERE verdict IS NOT NULL GROUP BY model, voice, take
        ),
        credits AS (
            SELECT c.model, c.voice, c.failure, min(CASE c.importance {weight} END) AS w, count(*) AS n,
                   avg((c.verdict + 1) / 2.0) AS credit
            FROM stage_checks c JOIN takes t ON t.take = c.take
            WHERE c.verdict IS NOT NULL AND t.usable GROUP BY c.model, c.voice, c.failure
        ),
        quality AS (
            SELECT model, voice, sum(w * n / (n + {SHRINK}.0) * credit) / sum(w * n / (n + {SHRINK}.0)) AS quality
            FROM credits GROUP BY model, voice
        ),
        pairs AS (
            SELECT t.model, t.voice, avg(CASE WHEN t.usable THEN 1.0 ELSE 0.0 END) * coalesce(min(q.quality), 0.0) AS points
            FROM takes t LEFT JOIN quality q ON q.model = t.model AND q.voice = t.voice GROUP BY t.model, t.voice
        ),
        reached AS (
            SELECT model, voice, coalesce(min(CASE WHEN out THEN stage END), {len(STAGES)}) AS reached
            FROM stage_rates GROUP BY model, voice
        ),
        outs AS (
            SELECT model, voice, stage,
                   string_agg(failure || ' ' || CAST(CAST(round(100 * share) AS BIGINT) AS VARCHAR) || '% (≥'
                     || CAST(CAST(round(100 * true_low) AS BIGINT) AS VARCHAR) || '% real)', ', ') AS out_by
            FROM stage_rates WHERE out GROUP BY model, voice, stage
        )
        SELECT r.model || '|' || r.voice AS _id, r.model, r.voice, r.reached,
               CASE r.reached {names} ELSE 'passed' END AS out_at, o.out_by,
               min(t.points) AS points, {points}
        FROM reached r JOIN stage_rates p ON p.model = r.model AND p.voice = r.voice
        JOIN pairs t ON t.model = r.model AND t.voice = r.voice
        LEFT JOIN outs o ON o.model = r.model AND o.voice = r.voice AND o.stage = r.reached
        GROUP BY r.model, r.voice, r.reached, o.out_by
    """


def stage_graph(p):
    """The stage views over `failure_scores` and `failure_thresholds`, in the order they read each other."""
    checks = p.view(
        "stage_checks", _checks_sql(), doc="Every take's score, threshold and verdict on every check."
    )
    rates = p.view(
        "stage_rates",
        _rates_sql(),
        doc="Per model x voice and check: the takes judged, the share failing it, the lower bound of the share "
        "really failing it, and whether that puts the pair out.",
    )
    report = p.view(
        "benchmark_stages",
        _report_sql(),
        doc="Per model x voice: the stage it is out at, the checks that put it out, its points over the stages it "
        "reached and the minor checks, and the points per stage (a stage after the one it is out at is not judged).",
    )
    return checks, rates, report


if __name__ == "__main__":
    import fieldgraph as fg

    project = fg.project(os.environ.get("FG_PROJECT", "tts-benchmark"), cluster=os.environ["FG_CLUSTER"])
    state = json.loads(Path(sys.argv[1]).read_text())
    # from zero: the limits the votes set come from the Calibrate deck's marks alone; the pair votes
    # (`ratings`) stay out, to check the ranking against
    marks = calib_marks(state.get("calib") or {})
    listed = ",".join(
        "'" + t.replace("'", "''") + "'" for t in sorted({t for takes in marks.values() for t in takes})
    )
    values = {}
    for r in project.sql(
        f"SELECT take, failure, score FROM ({values_sql()}) v WHERE score IS NOT NULL AND take IN ({listed})"
    ).to_pylist():
        values.setdefault(r["failure"], {})[r["take"]] = r["score"]
    votes = side_votes(marks, values)
    store_thresholds(project, threshold_rows(votes, values, set(), {}, set()))
    job = project.run(*stage_graph(project)).wait()
    print(job.id, job.status)
    print(
        json.dumps(
            project.sql(
                "SELECT * EXCLUDE (_pos, _job, _parent, _call, _cursor) FROM failure_thresholds ORDER BY stage, _id"
            ).to_pylist(),
            default=str,
        )
    )
    rows = project.sql(
        f"SELECT model, voice, out_at, out_by, points, {', '.join(NAMES)} FROM benchmark_stages ORDER BY reached DESC, points DESC"
    ).to_pylist()
    for r in rows:
        print(json.dumps(r, ensure_ascii=False, default=str))
