"""Timing detectors: pauses at marks and elsewhere, speaking rate, silence at the edges, the ending.

Every measure reads one short-time energy track of the take (`energy`: 10 ms windows every 5 ms)
instead of the VAD (32 ms hops, smoothed), so a 60 ms comma pause or a word cut mid-syllable shows.
A frame is quiet when it is 30 dB under the speech around it, or within 8 dB of the take's noise
floor; a pause is a run of quiet frames. Word times come from the ASR, whose timestamps sit on an
80 ms grid, so every search around a word boundary allows that slack.
"""

import math
import re
from dataclasses import dataclass

import numpy as np

from .alignment import match_words, tokens

RATE = 16000
HOP_S = 0.005
WINDOW_S = 0.010
QUIET_BELOW_SPEECH_DB = 30.0
QUIET_ABOVE_FLOOR_DB = 8.0
LEVEL_S = 0.6  # a frame's speech level: the loudest energy within this many seconds of it
SLACK_S = 0.16  # two ASR timestamp steps
SUSTAINED_S = 0.03  # sound at least this long starts or ends speech
BRIDGE = 2  # frames of sound inside quiet that still count as quiet
PAUSE_S = 0.15  # a quiet run at least this long is a pause, not a closure
RATE_WORDS = 5  # words per window of the local rate
RATE_MIN_S = 0.5  # the least articulation time a rate is measured over
TAIL_S = 0.02
# The pause a mark allows before it sounds odd; a pause where the text has no mark gets none.
MARK_ALLOWS_S = {
    None: 0.0,
    "comma": 0.4,
    "colon": 0.6,
    "period": 0.6,
    "question": 0.6,
    "exclamation": 0.6,
    "ellipsis": 1.0,
}
# The shortest pause that keeps a mark from sounding ignored: the owner's limits.
MARK_NEEDS_S = {
    "comma": 0.015,
    "colon": 0.05,
    "period": 0.035,
    "question": 0.035,
    "exclamation": 0.035,
    "ellipsis": 0.05,
}


@dataclass
class Energy:
    db: np.ndarray  # energy per frame, dBFS
    quiet: np.ndarray  # bool per frame
    level: np.ndarray  # speech level around each frame, dBFS

    def frame(self, t):
        return int(round(t / HOP_S))


def energy(samples) -> Energy:
    """Energy frames of `samples` (16 kHz) without what is under 60 Hz, and which are quiet."""
    from scipy.ndimage import binary_closing, maximum_filter1d
    from scipy.signal import lfilter

    x = lfilter([1, -1], [1, -0.977], np.asarray(samples, np.float64))
    hop, size = int(HOP_S * RATE), int(WINDOW_S * RATE)
    if len(x) < size:
        x = np.pad(x, (0, size - len(x)))
    frames = np.lib.stride_tricks.sliding_window_view(x, size)[::hop]
    db = 10 * np.log10(np.mean(frames**2, axis=1) + 1e-10)
    level = maximum_filter1d(db, 2 * int(LEVEL_S / HOP_S) + 1)
    floor = max(float(np.percentile(db, 5)), -90.0)
    quiet = (db < level - QUIET_BELOW_SPEECH_DB) | (db < floor + QUIET_ABOVE_FLOOR_DB)
    quiet = binary_closing(quiet, np.ones(BRIDGE + 1, bool)) | quiet
    return Energy(db, quiet, level)


def runs(mask):
    """(start, end) frame pairs of the runs of True in `mask`, end exclusive."""
    padded = np.concatenate([[False], np.asarray(mask, bool), [False]])
    edges = np.flatnonzero(np.diff(padded.astype(np.int8)))
    return list(zip(edges[::2], edges[1::2], strict=True))


def _sounds(e: Energy):
    return [(a * HOP_S, b * HOP_S) for a, b in runs(~e.quiet) if (b - a) * HOP_S >= SUSTAINED_S]


def _longest_quiet(e: Energy, a, b):
    """Seconds of the longest quiet run between times a and b, and its (start, end) seconds."""
    i, j = max(0, e.frame(a)), min(len(e.quiet), e.frame(b))
    found = runs(e.quiet[i:j]) if j > i else []
    if not found:
        return 0.0, None
    s, t = max(found, key=lambda r: r[1] - r[0])
    return (t - s) * HOP_S, ((i + s) * HOP_S, (i + t) * HOP_S)


def mark_kind(between):
    if "…" in between or "..." in between:
        return "ellipsis"
    if "?" in between:
        return "question"
    if "!" in between:
        return "exclamation"
    if "." in between:
        return "period"
    if ":" in between:
        return "colon"
    if any(c in between for c in ",;–—"):
        return "comma"
    return None


def boundaries(text, words, e: Energy):
    """Every gap between two consecutive ASR words: the mark the text has there (`kind` None for no
    mark; the words must match the text on at least one side), the ASR times, and the pause: the
    longest quiet run from the middle of the word before to the middle of the word after, at most
    SLACK_S past either timestamp."""
    from .metrics import normalize

    found = list(re.finditer(r"[^\W_]+", text, re.UNICODE))
    after_word = [
        text[m.end() : found[i + 1].start()] if i + 1 < len(found) else "" for i, m in enumerate(found)
    ]
    heard = {j: i for i, j in match_words(tokens(text), [normalize(w["word"]) for w in words]).items()}
    out = []
    for k in range(len(words) - 1):
        if k in heard and (k + 1 not in heard or heard[k + 1] == heard[k] + 1):
            between = after_word[heard[k]]
        elif k + 1 in heard and k not in heard and heard[k + 1] > 0:
            between = after_word[heard[k + 1] - 1]
        else:
            continue
        before, after = words[k], words[k + 1]
        a = max((before["start"] + before["end"]) / 2, before["end"] - SLACK_S)
        b = min((after["start"] + after["end"]) / 2, after["start"] + SLACK_S)
        pause, where = _longest_quiet(e, a, b)
        out.append(
            dict(
                kind=mark_kind(between),
                mark=between.strip(),
                end=before["end"],
                start=after["start"],
                pause=pause,
                where=where,
            )
        )
    return out


def syllables(word, language):
    """Syllables of a written word: its vowel groups; in English a silent final e or -ed does not count."""
    word = word.casefold()
    vowels = "aąeęioóuy" if language == "pl" else "aeiouy"
    count = len(re.findall(f"[{vowels}]+", word))
    if language != "pl" and count > 1:
        if word.endswith("e") and not re.search(r"[^aeiouy]le$|ee$", word):
            count -= 1
        elif re.search(r"[^aeiouytd]ed$", word):
            count -= 1
    return max(1, count)


def spoken_span(e: Energy, words):
    """(onset, offset) seconds of the speech the ASR words cover: from the start of the sound under
    the first word to the end of the sound under the last one."""
    first, last = words[0]["start"] - SLACK_S, words[-1]["end"] + SLACK_S
    inside = [(a, b) for a, b in _sounds(e) if b > first and a < last]
    return (inside[0][0], inside[-1][1]) if inside else None


def _pauses(e: Energy, a, b):
    """(start, end) seconds of the quiet runs at least PAUSE_S long between a and b."""
    i, j = max(0, e.frame(a)), min(len(e.quiet), e.frame(b))
    return [((i + s) * HOP_S, (i + t) * HOP_S) for s, t in runs(e.quiet[i:j]) if (t - s) * HOP_S >= PAUSE_S]


def _counts(words, language):
    return [sum(syllables(t, language) for t in re.findall(r"[^\W_]+", w["word"])) or 1 for w in words]


def _articulation(e: Energy, words, counts, span, i, j):
    """(start, end, syllables per second of articulation) of words i to j-1: from the start of word i
    to the start of word j (the end of speech for the last word), pauses taken out."""
    a = max(words[i]["start"], span[0])
    b = words[j]["start"] if j < len(words) else span[1]
    time = b - a - sum(q - p for p, q in _pauses(e, a, b))
    return a, b, (sum(counts[i:j]) / time if time >= RATE_MIN_S else None)


def local_rates(e: Energy, words, language):
    """(start, end, syllables per second of articulation) of every window of RATE_WORDS words."""
    span = spoken_span(e, words)
    if span is None or len(words) < 2 * RATE_WORDS:
        return []
    counts = _counts(words, language)
    found = [
        _articulation(e, words, counts, span, i, i + RATE_WORDS) for i in range(len(words) - RATE_WORDS + 1)
    ]
    return [w for w in found if w[2]]


def rate_values(e: Energy, words, language):
    """Syllables per second of articulation (pauses of PAUSE_S or more taken out) and of the whole
    spoken span; the log ratio of the fastest window of RATE_WORDS words to the slowest, and of the
    last third of the words to the first (signed, and its size as `rate_change`)."""
    span = spoken_span(e, words)
    if span is None:
        return {}
    counts = _counts(words, language)
    total = span[1] - span[0]
    paused = sum(b - a for a, b in _pauses(e, *span))
    out = dict(
        syllables_per_second=sum(counts) / max(total - paused, 0.1),
        speech_syllables_per_second=sum(counts) / max(total, 0.1),
    )
    rates = [r for _, _, r in local_rates(e, words, language)]
    if len(rates) >= 2:
        out["rate_spread"] = math.log(max(rates) / min(rates))
    if len(words) >= 2 * RATE_WORDS:
        third = len(words) // 3
        first = _articulation(e, words, counts, span, 0, third)[2]
        last = _articulation(e, words, counts, span, len(words) - third, len(words))[2]
        if first and last:
            out["rate_drift"] = math.log(last / first)
            out["rate_change"] = abs(out["rate_drift"])
    return out


def ending_values(e: Energy):
    """How the sound ends: the level of the file's last TAIL_S under the speech level (near 0 dB when
    the file stops mid-sound), and the seconds the last sound takes to fall from within 10 dB of the
    speech level to quiet."""
    sounds = _sounds(e)
    if not sounds:
        return {}
    speech = float(np.median(e.level[~e.quiet]))
    tail = e.db[-max(1, int(TAIL_S / HOP_S)) :].mean()
    end = min(len(e.db), e.frame(sounds[-1][1]))
    loud = np.flatnonzero(e.db[:end] >= speech - 10)
    decay = (end - loud[-1]) * HOP_S if len(loud) else None
    return dict(
        end_level_db=float(tail - speech),
        end_decay_s=decay,
        trail_silence_s=len(e.db) * HOP_S - sounds[-1][1],
    )


def pause_values(gaps):
    """Per mark kind, the shortest and the longest pause at a mark of that kind; the longest pause
    where the text has no mark; and the longest pause beyond what the text allows there
    (MARK_ALLOWS_S)."""
    out = {}
    for kind in MARK_NEEDS_S:
        pauses = [g["pause"] for g in gaps if g["kind"] == kind]
        if pauses:
            out[f"{kind}_pause_s"], out[f"{kind}_pause_long_s"] = min(pauses), max(pauses)
    if gaps:
        out["unmarked_pause_s"] = max((g["pause"] for g in gaps if g["kind"] is None), default=0.0)
        out["odd_pause_s"] = max(g["pause"] - MARK_ALLOWS_S[g["kind"]] for g in gaps)
    return out


def timing_values(e: Energy, text, language, words, duration):
    """Every timing value of a take from its energy track and its ASR words (word, start, end)."""
    out = ending_values(e)
    if words:
        span = spoken_span(e, words)
        if span:
            out["lead_to_words_s"], out["trail_after_words_s"] = span[0], max(0.0, duration - span[1])
        out |= rate_values(e, words, language)
        out |= pause_values(boundaries(text, words, e))
    return out


def timing_spans(name, e: Energy, text, language, words, duration):
    """Where in the take the detector of failure `name` measured it: (start, end, note) dicts."""
    span = spoken_span(e, words) if words else None
    if name.startswith("ignores_") and words:
        kind = name.removeprefix("ignores_")
        return [
            dict(
                start=g["where"][0] if g["where"] else g["end"],
                end=g["where"][1] if g["where"] else max(g["start"], g["end"] + 0.05),
                note=f"{g['mark']} {g['pause'] * 1000:.0f} ms"
                + (" short" if g["pause"] < MARK_NEEDS_S[kind] else ""),
            )
            for g in boundaries(text, words, e)
            if g["kind"] == kind
        ]
    if name == "odd_pauses" and words:
        return [
            dict(
                start=g["where"][0],
                end=g["where"][1],
                note=f"{g['mark'] or 'no mark'} {g['pause'] * 1000:.0f} ms",
            )
            for g in boundaries(text, words, e)
            if g["where"] and g["pause"] - MARK_ALLOWS_S[g["kind"]] >= PAUSE_S
        ]
    if name in ("too_fast", "too_slow", "uneven_tempo") and words:
        rates = local_rates(e, words, language)
        if not rates:
            return [dict(start=span[0], end=span[1], note="whole take")] if span else []
        fast, slow = max(rates, key=lambda r: r[2]), min(rates, key=lambda r: r[2])
        return [
            dict(start=a, end=b, note=f"{label} {r:.1f} syllables/s")
            for (a, b, r), label in ((fast, "fastest"), (slow, "slowest"))
        ]
    if name == "lead_silence" and span:
        return [dict(start=0.0, end=span[0], note=f"{span[0]:.2f} s")]
    if name == "trail_silence" and span:
        return [dict(start=span[1], end=duration, note=f"{duration - span[1]:.2f} s")]
    if name in ("cut_off", "continuing"):
        ending, sounds = ending_values(e), _sounds(e)
        if sounds:
            return [
                dict(
                    start=max(0.0, sounds[-1][1] - 0.3),
                    end=duration,
                    note=f"ends {ending['end_level_db']:.0f} dB under speech",
                )
            ]
    return []
