"""Writes where in each take of the Calibrate deck the benchmark measured each check, for the rating page.

`python -m examples.speech.benchmark.rating.segments SITE` (with `FG_CLUSTER`, `FG_TOKEN`, `FG_CA`) reads
`SITE/rating/calibrate.json`, the takes' `detections` and `stage_checks`, and writes `SITE/rating/segments.json`:
`takes`, per take, per check it fails, the parts of the audio its failures' detectors measured (`thresholds.spans`: a pause at a mark,
a mid-phrase pause, the silence before or after the speech, a word heard wrong, a glitch, a breath, ...),
each {start, end, note}. The page draws them on the take's waveform, to play and mark one by one.
"""

import json
import os
import sys
from pathlib import Path

from ..audio import load_audio
from ..stages import CHECKS
from .thresholds import _site_takes, spans

# Checks a take fails at a spot of its audio; the others (sound quality, pace, voice similarity, loudness
# jumps) are about the whole take, and their detectors mark a stretch of nearly every take.
LOCAL = {
    *("clipping", "wer", "mispronunciation", "different_accent", "odd_pauses", "lead_silence"),
    *("trail_silence", "glitch", "voice_changes", "question", "exclamation", "filler", "breathing"),
    *(f"pause_{kind}" for kind in ("comma", "colon", "period", "question", "exclamation", "ellipsis")),
}
WHOLE_TAKE = {"cut_off"}  # its span is the end of every take


def check_failures():
    """Per check a take fails at a spot, the failures whose detectors say where, and per check the one
    drawn for it: of checks sharing their failures, the first (cer draws as wer)."""
    failures_of = {
        name: tuple(sorted({f for _, side in check.sides() for f in side.judged_by} - WHOLE_TAKE))
        for name, check in CHECKS.items()
    }
    out = {}
    for name in CHECKS:
        if name in LOCAL and failures_of[name] and failures_of[name] not in out.values():
            out[name] = failures_of[name]
    first = {f: name for name, f in out.items()}
    drawn = {name: first[f] for name, f in failures_of.items() if f in first}
    return out, drawn


def take_segments(row, native, rate, checks, failing):
    """The spots of the checks in `failing`."""
    out = {}
    for name, failures in checks.items():
        if name not in failing:
            continue
        found = sorted(
            {(s["start"], s["end"], s["note"]) for f in failures for s in spans(f, row, native, rate)}
        )
        if found:
            out[name] = [dict(start=a, end=b, note=n) for a, b, n in found]
    return out


if __name__ == "__main__":
    import fieldgraph as fg

    project = fg.project(os.environ.get("FG_PROJECT", "tts-benchmark"), cluster=os.environ["FG_CLUSTER"])
    site = Path(sys.argv[1])
    deck = [d["take"] for d in json.loads((site / "rating" / "calibrate.json").read_text())["takes"]]
    on_site = _site_takes(site)
    listed = ",".join("'" + t.replace("'", "''") + "'" for t in deck)
    rows = project.sql(
        f"""SELECT take, language, text, "values", signal, vad, ecapa, failure_events, asr, pronunciation,
                   reference, speaker_windows FROM detections WHERE take IN ({listed})"""
    ).to_pylist()
    checks, drawn = check_failures()
    failing = {}
    for r in project.sql(
        f"SELECT take, failure FROM stage_checks WHERE verdict = -1 AND take IN ({listed})"
    ).to_pylist():
        if r["failure"] in drawn:
            failing.setdefault(r["take"], set()).add(drawn[r["failure"]])
    out = {}
    for row in rows:
        if row["take"] not in failing:
            continue
        native, rate = load_audio(str((site / "rating" / on_site[row["take"]][0]).resolve()))
        out[row["take"]] = take_segments(row, native, rate, checks, failing[row["take"]])
    (site / "rating" / "segments.json").write_text(json.dumps(dict(takes=out), ensure_ascii=False))
    print(
        f"{len(out)} of {len(deck)} takes, {sum(len(s) for t in out.values() for s in t.values())} segments"
    )
