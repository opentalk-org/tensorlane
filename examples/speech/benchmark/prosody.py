"""Pitch, energy and tempo features located by Parakeet word alignments."""

from collections import Counter
from dataclasses import dataclass

import numpy as np

from .alignment import interval_union, match_words, tokens


@dataclass
class MarkedEnding:
    kind: str
    pitch_range: float | None
    pitch_slope: float | None
    energy_delta: float | None


def aligned_prosody(text, words, f0_hz, hop, audio, rate):
    import re

    import librosa

    expected = tokens(text)
    mapping = match_words(expected, [w["word"] for w in words])
    pitch = np.array([v if v and v > 0 else np.nan for v in f0_hz], dtype=float)
    aligned = np.zeros(len(pitch), dtype=bool)
    for word in words:
        aligned[max(0, int(word["start"] / hop)) : min(len(pitch), int(word["end"] / hop))] = True
    pitch[~aligned] = np.nan
    voiced = pitch[np.isfinite(pitch)]
    semitones = 12 * np.log2(pitch / np.median(voiced)) if len(voiced) else np.full(len(pitch), np.nan)
    spans = Counter((w["start"], w["end"]) for w in words)
    rms = librosa.feature.rms(y=audio, frame_length=1024, hop_length=round(rate * hop))[0]
    energy = 20 * np.log10(np.maximum(rms, 1e-6))
    profile, durations, endings = [], [], []
    positions = list(re.finditer(r"[^\W_]+", text, re.UNICODE))

    def frames(track, start, end):
        values = track[max(0, int(start / hop)) : min(len(track), int(end / hop))]
        return values[np.isfinite(values)]

    for i in range(len(expected)):
        w = words[mapping[i]] if i in mapping else None
        if not w:
            profile.extend([None, None])
            durations.append(None)
            continue
        start, end = w["start"], w["end"]
        middle = (start + end) / 2
        timed_word = spans[start, end] == 1
        for a, b in [(start, middle), (middle, end)]:
            values = frames(semitones, a, b)
            profile.append(float(np.median(values)) if timed_word and len(values) >= 2 else None)
        # Expanded numerals share an observed span; individual word timings are unknown.
        durations.append(max(0, end - start) if timed_word else None)
        tail = text[positions[i].end() : positions[i + 1].start() if i + 1 < len(positions) else len(text)]
        kinds = [kind for mark, kind in [("?", "question"), ("!", "exclamation")] if mark in tail]
        if not kinds:
            continue
        previous_start = words[mapping[i - 1]]["start"] if i - 1 in mapping else start
        part = frames(semitones, max(previous_start, end - 0.8), end)
        movement = float(np.percentile(part, 90) - np.percentile(part, 10)) if len(part) >= 5 else None
        first, last = (
            frames(semitones, max(previous_start, end - 0.5), end - 0.15),
            frames(semitones, end - 0.15, end),
        )
        slope = float(np.median(last) - np.median(first)) if len(first) >= 3 and len(last) >= 3 else None
        ending_energy = frames(energy, start, end)
        context = list(
            {
                (words[mapping[j]]["start"], words[mapping[j]]["end"]): words[mapping[j]]
                for j in range(max(0, i - 5), i)
                if j in mapping and (words[mapping[j]]["start"], words[mapping[j]]["end"]) != (start, end)
            }.values()
        )
        context_energy = (
            np.concatenate([frames(energy, w["start"], w["end"]) for w in context])
            if context
            else np.array([])
        )
        delta = (
            float(np.median(ending_energy) - np.median(context_energy))
            if len(ending_energy) and len(context_energy)
            else None
        )
        endings.extend(MarkedEnding(kind, movement, slope, delta) for kind in kinds)
    marked_positions = sum(
        "?" in text[m.end() : positions[i + 1].start() if i + 1 < len(positions) else len(text)]
        or "!" in text[m.end() : positions[i + 1].start() if i + 1 < len(positions) else len(text)]
        for i, m in enumerate(positions)
    )
    if len(endings) < marked_positions:
        endings.extend(
            MarkedEnding("unaligned", None, None, None) for _ in range(marked_positions - len(endings))
        )
    return endings, profile, durations


def local_tempo_ratio(words):
    atomic = []
    for w in words:
        if atomic and (w["start"], w["end"]) == (atomic[-1]["start"], atomic[-1]["end"]):
            atomic[-1]["word"] += w["word"]
        else:
            atomic.append(dict(w))
    rates = []
    for start in range(0, len(atomic) - 3, 4):
        group = atomic[start : start + 4]
        duration = sum(b - a for a, b in interval_union((w["start"], w["end"]) for w in group))
        if duration > 0:
            rates.append(sum(len(tokens(w["word"])[0]) if tokens(w["word"]) else 0 for w in group) / duration)
    return float(np.percentile(rates, 90) / max(np.percentile(rates, 10), 1e-6)) if len(rates) >= 2 else None
