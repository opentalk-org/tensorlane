"""Scoring over immutable predictions. Model workers are never required here."""

import itertools
import math
import statistics
import subprocess
import unicodedata
from collections import Counter

from .arrays import read
from .normalization import normalized_tokens, word_errors


def distance(a, b):
    previous = list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        row = [i]
        for j, y in enumerate(b, 1):
            row.append(min(row[-1] + 1, previous[j] + 1, previous[j - 1] + (x != y)))
        previous = row
    return previous[-1]


def transcription(
    text: str, hypothesis: str, language: str
) -> tuple[int, int, int, int, int, int, bool, bool]:
    """Counts for corpus WER/CER, suffix deletion and excess trigram repetition."""
    # Fix the spoken reference before interpreting ambiguous ASR forms such as 8:05.
    target = normalized_tokens(text, language)
    if not target:
        raise ValueError("empty reference")
    heard = normalized_tokens(hypothesis, language, target)
    errors = word_errors(target, heard)
    insert = sum(word is None for _, word, _ in errors)
    delete = sum(index is None for index, _, _ in errors)
    sub = len(errors) - insert - delete
    expected, actual = "".join(target), "".join(heard)
    trailing = sum(at == len(heard) for _, _, at in errors)

    def triples(seq):
        return Counter(zip(seq, seq[1:], seq[2:]))

    duplicates = triples(heard) - triples(target)
    loop = len(heard) > len(target) and max(duplicates.values(), default=0) >= 2
    return (
        sub,
        insert,
        delete,
        len(target),
        distance(expected, actual),
        len(expected),
        trailing >= max(1, math.ceil(len(target) * 0.2)),
        loop,
    )


def cosine(a: list[float], b: list[float] | None) -> float | None:
    if not a or not b:
        return None
    scale = math.hypot(*a) * math.hypot(*b)
    if not scale or not math.isfinite(scale):
        raise ValueError("invalid speaker vector")
    return max(-1.0, min(1.0, math.fsum(x * y for x, y in zip(a, b, strict=True)) / scale))


def drift(vector: list[float], windows: bytes) -> float | None:
    scores = [cosine(vector, part.tolist()) for part in read(windows)]
    return 1 - min(scores) if scores else None


def consistency(vectors: list[list[float]]) -> float | None:
    """Minimum cosine across repetitions, absent when there is no pair."""
    return min((cosine(a, b) for a, b in itertools.combinations(vectors, 2)), default=None)


def speech_intervals(activity: list[float], hop: float, duration: float) -> tuple[float, float, float]:
    speech = pause = longest = 0.0
    for i, prob in enumerate(activity):
        dt = max(0.0, min(hop, duration - i * hop))
        if prob >= 0.5:
            if speech:
                longest = max(longest, pause)
            speech += dt
            pause = 0.0
        else:
            pause += dt
    return speech, max(0.0, 1.0 - speech / duration), longest


def timing(
    activity: list[float], hop: float, duration: float, words: int
) -> tuple[float, float, float, float]:
    return (*speech_intervals(activity, hop, duration), 60 * words / duration)


def pitch_stats(f0: list[float]) -> tuple[float | None, float | None]:
    voiced = sorted(x for x in f0 if x > 0)
    if not voiced:
        return None, None
    trim = len(voiced) // 10
    return statistics.median(voiced), 12 * math.log2(voiced[-1 - trim] / voiced[trim])


def event_peak(labels: list[str], peaks: list[float]) -> float | None:
    unwanted = {"Cough", "Sneeze", "Screaming", "Laughter", "Crying, sobbing", "Music"}
    return max((score for label, score in zip(labels, peaks, strict=True) if label in unwanted), default=None)


def phonemize(text: str, language: str) -> str:
    accent = {"en": "en-us", "pl": "pl"}[language]
    return subprocess.run(
        ["espeak", "-q", "--ipa=3", "-v", accent, "--stdin"],
        input=text,
        capture_output=True,
        check=True,
        text=True,
    ).stdout.strip()


def decode_phones(scores: bytes, blank: int, vocabulary: list[str]) -> str:
    """Greedy CTC collapse, independent of the reference pronunciation."""
    matrix = read(scores)
    if matrix.ndim != 2 or matrix.shape[1] != len(vocabulary) or not 0 <= blank < len(vocabulary):
        raise ValueError("inconsistent CTC labels")
    ids = (idx for idx, _ in itertools.groupby(matrix.argmax(axis=1).tolist()))
    return "".join(vocabulary[i] for i in ids if i != blank and not vocabulary[i].startswith("<"))


def ipa_distance(ipa: str, observed: str) -> tuple[int, int]:
    def phones(value):
        return "".join(
            x for x in unicodedata.normalize("NFC", value) if not x.isspace() and x not in "ˈˌ|\u200d"
        )

    a, b = phones(ipa), phones(observed)
    return distance(a, b), len(a)


def phonetic_distance(ipa: str, scores: bytes, blank: int, vocabulary: list[str]) -> tuple[int, int]:
    return ipa_distance(ipa, decode_phones(scores, blank, vocabulary))
