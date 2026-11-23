"""Builds the threshold page: per failure, takes from its highest score down, to mark heard or not.

`python -m examples.speech.benchmark.rating.thresholds SITE [STATE [SHOWN]]` (with `FG_CLUSTER`, `FG_TOKEN`,
`FG_CA`) reads the scores of `failure_scores` and writes `SITE/thresholds/`: the page and
`data.json`. Each failure gets the takes a listener already marked in the rating server's state file
`STATE`, the unmarked takes the page `SHOWN` (an earlier `data.json`) listed, and new takes up to `TAKES`
unmarked ones (`pick`), and the spans of the audio where its detector heard it, where a detector can tell. A listener's marks
go to the rating server under `detectors/<failure>/<take>`; the page sets each failure's threshold
from them.
"""

import json
import math
import os
import re
import shutil
import sys
from pathlib import Path

import numpy as np

from ..alignment import match_words, tokens
from ..audio import load_audio, resample
from ..failure_artifacts import clipping_spans, glitches, sibilant_spans
from ..failure_prosody import k_power, k_weighted, loudness_spans, question_spans, semitones
from ..failure_timing import energy, timing_spans
from ..failure_voice import (
    breaths,
    change_spans,
    energy_db,
    noise_spans,
    speech_frames,
    voice_change,
    voice_drift,
)
from ..failure_words import word_spans
from ..failures import FAILURES, RATE, WINDOW_S, speech_windows, words_of
from ..metrics import normalize

TAKES = 10
# The page lists the failures from the detectors that work best on the marks and votes to those that
# work least, so the listener's next marks go where the evidence is thinnest last.
PAGE_ORDER = (
    *("voice_similarity", "metallic", "cut_off", "too_quiet", "uneven_loudness", "too_fast", "missing_words"),
    *("extra_words", "mispronunciation", "no_speech", "lead_silence", "trail_silence", "filler", "noise"),
    *(
        "breathing",
        "voice_changes",
        "continuation",
        "flat",
        "echo",
        "too_loud",
        "repeated_words",
        "style_differs",
    ),
    *("clipping", "speech_defect", "different_accent", "unnatural_prosody", "odd_pauses", "different_room"),
    *("continuing", "too_slow", "question", "ignores_comma", "ignores_ellipsis", "ignores_period"),
    *("exclamation", "uneven_tempo", "too_expressive", "glitch"),
    *("ignores_colon", "ignores_question", "ignores_exclamation"),
)
# New takes come from either side of the cut the marks set: the share ABOVE of them over the scores above
# it, the rest the nearest below; without a heard mark, the highest scores of at least FLOOR.
ABOVE = 0.6
FLOOR = 0.05
PER_MODEL = 2
# A failure a listener judges on the words or the voice needs a few words to judge (the notes: "single
# word, not possible to judge"); these failures are judged on silence, level or noise.
SHORT_OK = {
    "no_speech",
    "lead_silence",
    "trail_silence",
    "clipping",
    "too_quiet",
    "too_loud",
    "noise",
    "glitch",
}
JUDGE_WORDS = 3
EVENTS = {
    "noise": {"Noise", "White noise", "Pink noise", "Static", "Mains hum", "Hum", "Environmental noise"},
    "echo": {"Echo", "Reverberation", "Inside, small room", "Inside, large room or hall"},
    "breathing": {"Breathing", "Gasp"},
    "metallic": {"Speech synthesizer"},
}
EVENT_FLOOR = 0.1
# Failures heard against the voice's reference recording: the page plays it beside the take.
REFERENCED = {"voice_similarity", "voice_changes", "style_differs", "different_accent", "different_room"}
TIMING = {
    "ignores_comma",
    "ignores_period",
    "ignores_ellipsis",
    "ignores_colon",
    "ignores_question",
    "ignores_exclamation",
    "odd_pauses",
    "too_fast",
    "too_slow",
    "uneven_tempo",
    "lead_silence",
    "trail_silence",
    "cut_off",
    "continuing",
}
WORDS = {
    "extra_words",
    "missing_words",
    "repeated_words",
    "filler",
    "mispronunciation",
    "different_accent",
}


def _word_spans(words, indices, note):
    return [
        dict(start=words[i]["start"], end=words[i]["end"], note=note) for i in indices if 0 <= i < len(words)
    ]


def spans(name, row, native, rate):
    """The parts of a take where the detector of failure `name` heard it; empty where it cannot tell."""
    vad, signal = row.get("vad") or {}, row.get("signal") or {}
    asr = row.get("asr") or {}
    words = asr.get("words") or [] if asr.get("status") == "ok" else []
    text = row.get("text") or ""
    samples = resample(native, rate, RATE)
    duration = len(samples) / RATE
    speech, hop_s = vad.get("speech") or [], vad.get("hop_s")
    out = []
    if name in TIMING:
        out += timing_spans(name, energy(samples), text, row["language"], words, duration)
    elif name in WORDS | {"no_speech"} and vad.get("status") == "ok":
        out += word_spans(name, text, words, vad, samples, row.get("pronunciation"))
    elif name == "voice_changes" and (row.get("speaker_windows") or {}).get("status") == "ok":
        found = row["speaker_windows"]
        size = (found["window_s"], found["step_s"])
        for measure, threshold in ((voice_change, 0.25), (voice_drift, 0.40)):
            out += change_spans(measure(found["embeddings"], *size), speech, hop_s, threshold)
    elif name == "voice_similarity":
        ecapa = row.get("ecapa") or {}
        windows, reference = speech_windows(ecapa.get("windows"), vad), ecapa.get("reference")
        if windows and reference:
            vectors = np.array([w["embedding"] for w in windows])
            ref = np.asarray(reference)
            cos = vectors @ ref / (np.linalg.norm(vectors, axis=1) * np.linalg.norm(ref) + 1e-12)
            worst = int(cos.argmin())
            start = windows[worst]["start_s"]
            out.append(
                dict(
                    start=start,
                    end=min(duration, start + WINDOW_S),
                    note=f"least similar 3 s of speech: {cos[worst]:.2f}",
                )
            )
    elif name == "clipping":
        out += clipping_spans(native, rate)
    elif name == "speech_defect" and row.get("reference"):
        out += sibilant_spans(samples, None, row["reference"])
    elif name == "glitch" and vad.get("status") == "ok":
        out += glitches(samples, np.asarray(speech) > 0.5, hop_s, words)[1]
    elif name in ("noise", "breathing") and vad.get("status") == "ok":
        level_db = energy_db(samples)
        frames = speech_frames(speech, hop_s, len(level_db))
        if name == "noise":
            out += noise_spans(level_db, frames)
        else:
            out += [
                dict(start=a, end=b, note=f"breath {db:.0f} dB")
                for a, b, db in breaths(samples, level_db, frames, words)
            ]
    elif name == "uneven_loudness" and vad.get("status") == "ok":
        out += loudness_spans(k_power(k_weighted(samples)), np.asarray(speech) > 0.5, hop_s)
    elif name == "question" and words:
        hop = signal.get("hop_s") or 0.0125
        out += question_spans(text, words, semitones(signal.get("f0_hz"), hop, words), hop)
    elif name == "exclamation" and words:
        out += _sentence_ends(text, words, "!")
    if name in EVENTS:
        for e in (row.get("failure_events") or {}).get("events") or []:
            if e["label"] in EVENTS[name] and e["score"] >= EVENT_FLOOR:
                out.append(
                    dict(
                        start=e["start_s"],
                        end=min(duration, e["end_s"]),
                        note=f"{e['label']} {e['score']:.2f}",
                    )
                )
    return [
        dict(
            start=round(float(s["start"]), 3), end=round(float(max(s["end"], s["start"])), 3), note=s["note"]
        )
        for s in out
    ]


def _sentence_ends(text, words, mark):
    """The last word before each `mark` of `text`, as heard."""
    marks = list(re.finditer(r"[^\W_]+", text, re.UNICODE))
    mapping = match_words(tokens(text), [normalize(w["word"]) for w in words])
    ends = [
        mapping[i]
        for i in range(len(marks))
        if i in mapping
        and mark in text[marks[i].end() : marks[i + 1].start() if i + 1 < len(marks) else len(text)]
    ]
    return _word_spans(words, ends, mark)


def _site_takes(site: Path):
    """take id -> (audio path relative to the rating page, model label, voice label, the voice's
    reference recording relative to the rating page or None)."""
    pairs = json.loads((site / "rating" / "pairs.json").read_text())
    out = {}
    for pair in pairs:
        data = json.loads((site / "rating" / pair["file"]).read_text())
        reference = (data.get("refs") or [{}])[0].get("audio")
        for take in data.get("takes") or []:
            if take.get("ok") and take.get("audio"):
                out[take["id"]] = (take["audio"], pair["model_label"], pair["voice_label"], reference)
    return out


def _reference(name, take, reference, on_site):
    """What the page plays beside a take: the voice's reference recording for a failure heard against
    it; for continuation the other generation of the same text (take ids end in +0 and +1)."""
    if name == "continuation":
        stem, k = take.rsplit("+", 1)
        other = on_site.get(f"{stem}+{1 - int(k)}") if k in ("0", "1") else None
        return "../rating/" + other[0] if other else None
    return "../rating/" + reference if reference and name in REFERENCED else None


def cut(marks: list[tuple[float, bool]]):
    """The score cut that disagrees with the fewest (score, heard) marks, midway between two scores;
    None without a heard and a not-heard mark."""
    if {h for _, h in marks} != {True, False}:
        return None
    edges = sorted({s for s, _ in marks})
    cuts = (
        [edges[0] - 1e-6] + [(a + b) / 2 for a, b in zip(edges, edges[1:], strict=False)] + [edges[-1] + 1e-6]
    )
    return min(cuts, key=lambda c: sum((s >= c) != h for s, h in marks))


def pick(ranked: list[tuple[float, str, str]], at: float | None, count: int):
    """`count` takes of `ranked` ((score, take, model), highest first): with a cut `at`, the share ABOVE spread over
    the scores above it, then the nearest below with distinct scores, then more above; without a cut, the
    highest of at least FLOOR. No more than PER_MODEL takes of one model."""
    if at is None:
        sides = [([r for r in ranked if r[0] >= FLOOR], count, False)]
    else:
        high = math.ceil(count * ABOVE)
        above = [r for r in ranked if r[0] >= at]
        spread = [above[round(i * (len(above) - 1) / max(high - 1, 1))] for i in range(high)] if above else []
        sides = [
            (spread + above, high, False),
            ([r for r in ranked if r[0] < at], count - high, True),
            (above, count, False),
        ]
    out, models, seen = [], {}, set()
    for side, limit, distinct in sides:
        taken = 0
        for score, take, model in side:
            if len(out) >= count or taken >= limit:
                break
            if take in {t for _, t in out} or models.get(model, 0) >= PER_MODEL:
                continue
            if distinct and round(score, 3) in seen:
                continue
            out.append((score, take))
            models[model] = models.get(model, 0) + 1
            seen.add(round(score, 3))
            taken += 1
    return out


def build(p, site: Path, scores: list[dict], marked: dict[str, dict[str, bool]], shown: dict[str, list[str]]):
    """`scores`: every take's {"take", "score", "text"}; `marked`: per failure, the listener's marks
    {take: heard}; `shown`: per failure, the takes an earlier page listed, kept while unmarked."""
    on_site = _site_takes(site)
    by_take = {r["take"]: r["score"] or {} for r in scores}
    words = {r["take"]: words_of(r["text"]) for r in scores}
    picked = {}
    for name, spec in FAILURES.items():
        least = 0 if name in SHORT_OK else max(JUDGE_WORDS, spec.get("min_words", 0))
        mine = {t: h for t, h in marked.get(name, {}).items() if t in on_site and h is not None}
        chosen = [(by_take.get(t, {}).get(name), t) for t in mine]
        chosen += [
            (by_take.get(t, {}).get(name), t) for t in shown.get(name, []) if t in on_site and t not in mine
        ]
        ranked = sorted(
            (
                (r["score"][name], r["take"], on_site[r["take"]][1])
                for r in scores
                if r["score"]
                and r["score"].get(name) is not None
                and r["take"] in on_site
                and r["take"] not in {t for _, t in chosen}
                and words[r["take"]] >= least
                and (name not in REFERENCED or on_site[r["take"]][3])
            ),
            reverse=True,
        )
        at = cut([(by_take[t][name], h) for t, h in mine.items() if by_take.get(t, {}).get(name) is not None])
        chosen += pick(ranked, at, TAKES - (len(chosen) - len(mine)))
        picked[name] = sorted(chosen, key=lambda c: -1 if c[0] is None else c[0], reverse=True)
    wanted = sorted({t for chosen in picked.values() for _, t in chosen})
    listed = ",".join("'" + t.replace("'", "''") + "'" for t in wanted)
    rows = {
        r["take"]: r
        for r in p.sql(
            f"""SELECT take,model,language,text,generated,"values",signal,vad,ecapa,failure_events,asr,pronunciation,reference,speaker_windows
                FROM detections WHERE take IN ({listed})"""
        ).to_pylist()
    }
    page_dir = site / "thresholds"
    page_dir.mkdir(exist_ok=True)
    failures = []
    for name in PAGE_ORDER:
        spec = FAILURES[name]
        takes = []
        for score, take in picked[name]:
            row = rows[take]
            audio, model, voice, reference = on_site[take]
            native, rate = load_audio(str((site / "rating" / audio).resolve()))
            values = row.get("values") or {}
            shown = dict.fromkeys([v for v, _ in spec["values"]] + [r[0] for r in spec.get("rules", ())])
            takes.append(
                dict(
                    take=take,
                    audio="../rating/" + audio,
                    reference=_reference(name, take, reference, on_site),
                    model=model,
                    voice=voice,
                    language=row["language"],
                    text=row["text"],
                    score=None if score is None else round(score, 4),
                    duration=len(native) / rate,
                    values={v: values.get(v) for v in shown},
                    spans=spans(name, row, native, rate),
                )
            )
        failures.append(dict(failure=name, label=spec["label"], takes=takes))
    (page_dir / "data.json").write_text(json.dumps(dict(failures=failures), ensure_ascii=False))
    shutil.copyfile(Path(__file__).with_name("thresholds.html"), page_dir / "index.html")
    return page_dir


if __name__ == "__main__":
    import fieldgraph as fg

    project = fg.project(os.environ.get("FG_PROJECT", "tts-benchmark"), cluster=os.environ["FG_CLUSTER"])
    state = json.loads(Path(sys.argv[2]).read_text()) if len(sys.argv) > 2 else {}
    marked = {
        name: {take: mark.get("heard") for take, mark in takes.items()}
        for name, takes in (state.get("detectors") or {}).items()
    }
    earlier = json.loads(Path(sys.argv[3]).read_text())["failures"] if len(sys.argv) > 3 else []
    shown = {f["failure"]: [t["take"] for t in f["takes"]] for f in earlier}
    scores = project.sql(
        "SELECT s.take, s.score, d.text FROM failure_scores s JOIN detections d ON s.take = d.take"
    ).to_pylist()
    print(build(project, Path(sys.argv[1]), scores, marked, shown))
