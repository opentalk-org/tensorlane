"""Prosody and loudness detectors: pitch from the stored JDC track (`signal.f0_hz`), loudness from the
BS.1770 K-weighted power of the 16 kHz samples, both located by the ASR words.

Pitch is in semitones against the median of the take's voiced frames inside words.
"""

import math
import re

import numpy as np

from .alignment import match_words, tokens

RATE = 16000
FRAME = 160  # 10 ms power frames
END_S = 0.15
SENTENCE_END = re.compile(r"[.!?…]")
ALTERNATIVE = {"or", "czy", "albo", "lub"}  # "X, or Y?" rises on X and falls at its end


def _biquad(kind, fc, gain, q):
    a = 10 ** (gain / 40)
    w0 = 2 * math.pi * fc / RATE
    alpha, c = math.sin(w0) / (2 * q), math.cos(w0)
    if kind == "high_shelf":
        b = [
            a * ((a + 1) + (a - 1) * c + 2 * math.sqrt(a) * alpha),
            -2 * a * ((a - 1) + (a + 1) * c),
            a * ((a + 1) + (a - 1) * c - 2 * math.sqrt(a) * alpha),
        ]
        d = [
            (a + 1) - (a - 1) * c + 2 * math.sqrt(a) * alpha,
            2 * ((a - 1) - (a + 1) * c),
            (a + 1) - (a - 1) * c - 2 * math.sqrt(a) * alpha,
        ]
    else:
        b = [(1 + c) / 2, -(1 + c), (1 + c) / 2]
        d = [1 + alpha, -2 * c, 1 - alpha]
    return np.array(b) / d[0], np.array(d) / d[0]


def k_weighted(samples):
    """`samples` (16 kHz) through the BS.1770 K-weighting filter."""
    from scipy.signal import lfilter

    x = np.asarray(samples, dtype=np.float64)
    for kind, fc, gain, q in (("high_shelf", 1500.0, 4.0, 1 / math.sqrt(2)), ("high_pass", 38.0, 0.0, 0.5)):
        b, a = _biquad(kind, fc, gain, q)
        x = lfilter(b, a, x)
    return x


def k_power(x):
    """Mean square of every 10 ms frame of K-weighted samples."""
    n = len(x) // FRAME
    return (x[: n * FRAME].reshape(n, FRAME) ** 2).mean(1)


def _lufs(power):
    return float(-0.691 + 10 * np.log10(np.mean(power) + 1e-12))


def _windows(power, voiced, hop_s):
    """(start frame, loudness) of the 1 s windows every 0.25 s that are at least half speech, from the
    power of their speech frames only, so pauses do not pull them down."""
    voiced = np.asarray(voiced, bool)
    speech = voiced[np.minimum((np.arange(len(power)) * 0.01 / hop_s).astype(int), len(voiced) - 1)]
    out = []
    for s in range(0, max(0, len(power) - 99), 25):
        inside = speech[s : s + 100]
        if inside.mean() >= 0.5:
            level = _lufs(power[s : s + 100][inside])
            if level > -70:
                out.append((s, level))
    return out


def _step(levels):
    """(largest |mean before - mean after| over the splits with 2+ windows on each side, split index)."""
    total, n = np.cumsum(levels), len(levels)
    k = np.arange(2, n - 1)
    before = total[k - 1] / k
    after = (total[-1] - total[k - 1]) / (n - k)
    i = int(np.argmax(np.abs(before - after)))
    return float(abs(before[i] - after[i])), int(k[i])


def loudness_step(power, voiced, hop_s):
    """The largest difference in loudness between the speech before and after one point of the take,
    over 1 s windows of speech every 0.25 s (LU); None below 4 windows (about 1.75 s of speech)."""
    windows = _windows(power, voiced, hop_s)
    return _step(np.array([level for _, level in windows]))[0] if len(windows) >= 4 else None


def loudness_spans(power, voiced, hop_s):
    """The speech before and after the largest loudness step, each with its mean loudness."""
    windows = _windows(power, voiced, hop_s)
    if len(windows) < 4:
        return []
    levels = np.array([level for _, level in windows])
    size, k = _step(levels)
    middle = windows[k][0] * 0.01 + 0.5
    return [
        dict(start=windows[0][0] * 0.01, end=middle, note=f"{levels[:k].mean():.1f} LUFS"),
        dict(
            start=middle,
            end=windows[-1][0] * 0.01 + 1.0,
            note=f"{levels[k:].mean():.1f} LUFS ({size:.1f} LU step)",
        ),
    ]


def semitones(f0_hz, hop, words=None):
    """Pitch in semitones against the median voiced frame inside the words (every frame without
    words: a reference recording); NaN elsewhere. None below 5 voiced frames."""
    pitch = np.array([v if v and v > 0 else np.nan for v in f0_hz or []], dtype=np.float64)
    if words is not None:
        inside = np.zeros(len(pitch), bool)
        for w in words:
            inside[max(0, int(w["start"] / hop)) : min(len(pitch), int(w["end"] / hop) + 1)] = True
        pitch[~inside] = np.nan
    voiced = pitch[np.isfinite(pitch)]
    if len(voiced) < 5:
        return None
    return 12 * np.log2(pitch / np.median(voiced))


def pitch_spread(st):
    """p90 - p10 of the voiced semitones: the width of the melody."""
    if st is None:
        return None
    voiced = st[np.isfinite(st)]
    return float(np.percentile(voiced, 90) - np.percentile(voiced, 10))


def sentences(text, words):
    """Each sentence of `text` as heard: (its end mark or "", the ASR indices of its words, the ASR
    index of the word a question rises on or None: the last word, or in an alternative question the
    word before its "or")."""
    from .metrics import normalize

    marks = list(re.finditer(r"[^\W_]+", text, re.UNICODE))
    expected = tokens(text)
    mapping = match_words(expected, [normalize(w["word"]) for w in words])
    out, first = [], 0
    for i, m in enumerate(marks):
        tail = text[m.end() : marks[i + 1].start() if i + 1 < len(marks) else len(text)]
        end = SENTENCE_END.search(tail)
        if end or i == len(marks) - 1:
            mark = "?" if "?" in tail else "!" if "!" in tail else end.group() if end else ""
            pivot = next((j - 1 for j in range(first + 1, i + 1) if expected[j] in ALTERNATIVE), i)
            out.append((mark, [mapping[j] for j in range(first, i + 1) if j in mapping], mapping.get(pivot)))
            first = i + 1
    return out


def _frames(track, hop, start, end):
    part = track[max(0, int(start / hop)) : max(0, int(end / hop) + 1)]
    return part[np.isfinite(part)]


def _rise(st, hop, words, idx, pivot):
    """The median pitch of the last END_S of voiced frames of word `pivot` minus the median of the
    sentence `idx` before it; None with too few voiced frames."""
    if pivot is None or not idx:
        return None
    word = words[pivot]
    voiced = _frames(st, hop, word["start"], word["end"])
    before = _frames(st, hop, words[idx[0]]["start"], word["start"])
    if len(voiced) < 4 or len(before) < 5:
        return None
    return float(np.median(voiced[-max(4, int(END_S / hop)) :]) - np.median(before))


def question_rise(text, words, st, hop):
    """Over the sentences ending in "?", the smallest rise (`_rise`) of the word a question rises on."""
    if st is None or not words or "?" not in text:
        return None
    rises = [_rise(st, hop, words, idx, pivot) for mark, idx, pivot in sentences(text, words) if mark == "?"]
    rises = [r for r in rises if r is not None]
    return min(rises) if rises else None


def question_spans(text, words, st, hop):
    """The word each question rises on, with its rise."""
    if st is None or not words or "?" not in text:
        return []
    out = []
    for mark, idx, pivot in sentences(text, words):
        if mark == "?" and (value := _rise(st, hop, words, idx, pivot)) is not None:
            out.append(dict(start=words[pivot]["start"], end=words[pivot]["end"], note=f"? {value:+.1f} st"))
    return out


def emotion_values(text, words, emotion, reference):
    """Values of the emotion dimensions (`failure_models.EmotionDimensions`) of the take and of its
    reference recording: the take's arousal and valence, the spread of arousal over its windows, the
    distance of (arousal, dominance, valence) from the reference and the change of arousal, and over the
    sentences ending in "!", the lowest of the highest arousal of the windows inside each (the whole
    take's when its words were not heard)."""
    get = lambda e, k: e.get(k) if isinstance(e, dict) else getattr(e, k, None)  # noqa: E731
    out = {}
    if get(emotion, "status") != "ok":
        return out
    dims = ("arousal", "dominance", "valence")
    take = np.array([get(emotion, k) for k in dims])
    windows = get(emotion, "windows") or []
    out["arousal"], out["valence"] = float(take[0]), float(take[2])
    if len(windows) > 1:
        out["arousal_spread"] = float(np.std([get(w, "arousal") for w in windows]))
    if get(reference, "status") == "ok":
        ref = np.array([get(reference, k) for k in dims])
        out["emotion_change"] = float(np.linalg.norm(take - ref))
        out["arousal_change"] = float(take[0] - ref[0])
    if "!" in text:
        peaks = []
        for mark, idx, _ in sentences(text, words) if words else []:
            if mark == "!" and idx:
                start, end = words[idx[0]]["start"], words[idx[-1]]["end"]
                inside = [get(w, "arousal") for w in windows if start - 0.5 <= get(w, "start_s") <= end - 0.5]
                if inside:
                    peaks.append(max(inside))
        out["exclamation_arousal"] = min(peaks) if peaks else float(take[0])
    return out
