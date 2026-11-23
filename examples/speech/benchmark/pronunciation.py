"""Acoustic phoneme screening from stored CTC posteriors, independent of Parakeet's spelling decisions."""

from collections import Counter
from dataclasses import asdict, dataclass, field

import numpy as np

from .alignment import tokens
from .types import GeneratedAudio, PhonemePosteriors, Phonemes, ScoreRow

# A word of fewer than three phonemes is not evaluated: its sounds fit too many places in
# its window. It is no evidence for or against a take.
NOT_EVALUATED = "Shorter than three phonemes; not evaluated"


@dataclass
class PronunciationWord:
    index: int
    word: str
    start: float | None = None
    end: float | None = None
    expected: str | None = None
    detected: str | None = None
    score: float | None = None
    confidence: float | None = None
    transcript_error: bool = False
    reason: str | None = None


@dataclass
class PronunciationScore:
    status: str
    words: list[PronunciationWord] = field(default_factory=list)
    model: str | None = None
    revision: str | None = None


@dataclass
class PronunciationCalibration:
    lower: float | None
    words: int
    confidence: float = 0.65
    method: str = "Reference first percentile minus 0.5, capped at -2 log units per phone"


def acoustic_margin(log_probs, target, blank):
    """CTC Viterbi margin with free context at each end of a word window."""
    labels = [blank]
    for token in target:
        labels.extend([token, blank])
    relative = log_probs - log_probs.max(axis=1, keepdims=True)
    previous = np.full(len(labels), -np.inf)
    previous[0] = 0
    paths = []
    best = (-np.inf, 0, 0)
    for t, frame in enumerate(relative):
        stay = previous.copy()
        step = np.r_[-np.inf, previous[:-1]]
        skip = np.r_[-np.inf, -np.inf, previous[:-2]]
        for j in range(2, len(labels)):
            if labels[j] == blank or labels[j] == labels[j - 2]:
                skip[j] = -np.inf
        choices = np.stack([stay, step, skip])
        moves = choices.argmax(axis=0)
        current = choices.max(axis=0) + frame[labels]
        current[0] = 0
        paths.append(moves)
        for end in (len(labels) - 2, len(labels) - 1):
            if current[end] > best[0]:
                best = (current[end], t, end)
        previous = current
    value, t, state = best
    if not np.isfinite(value):
        return None
    end = t + 1
    while t >= 0 and state:
        state -= int(paths[t][state])
        t -= 1
    return float(value / len(target)), t + 1, end


def word_pairs(expected, actual):
    """Minimum-edit alignment retaining substitutions as well as exact matches."""
    costs = np.zeros((len(expected) + 1, len(actual) + 1), dtype=int)
    costs[:, 0], costs[0, :] = np.arange(len(expected) + 1), np.arange(len(actual) + 1)
    for i, left in enumerate(expected, 1):
        for j, right in enumerate(actual, 1):
            costs[i, j] = min(costs[i - 1, j - 1] + (left != right), costs[i - 1, j] + 1, costs[i, j - 1] + 1)
    i, j, pairs = len(expected), len(actual), {}
    while i or j:
        if i and j and costs[i, j] == costs[i - 1, j - 1] + (expected[i - 1] != actual[j - 1]):
            pairs[i - 1] = j - 1
            i, j = i - 1, j - 1
        elif i and costs[i, j] == costs[i - 1, j] + 1:
            pairs[i - 1] = None
            i -= 1
        else:
            j -= 1
    return pairs


def calibrate_pronunciation(scores: list[PronunciationScore]) -> PronunciationCalibration:
    values = [
        w["score"]
        for score in scores
        for word in (asdict(score) if not isinstance(score, dict) else score)["words"]
        for w in [word if isinstance(word, dict) else asdict(word)]
        if w["score"] is not None and not w["transcript_error"]
    ]
    return PronunciationCalibration(
        min(-2.0, float(np.percentile(values, 1)) - 0.5) if len(values) >= 30 else None, len(values)
    )


def pronunciation_findings(score, calibration):
    if score is None or calibration is None:
        return [], 0, 0
    score = score if isinstance(score, dict) else asdict(score)
    calibration = calibration if isinstance(calibration, dict) else asdict(calibration)
    findings, scored, unresolved = [], 0, 0
    for word in score["words"]:
        word = dict(word) if isinstance(word, dict) else asdict(word)
        if word["reason"] == NOT_EVALUATED:
            continue
        if word["score"] is None or calibration["lower"] is None:
            unresolved += 1
            continue
        scored += 1
        if word["score"] < calibration["lower"]:
            if word["confidence"] is not None and word["confidence"] >= calibration["confidence"]:
                findings.append(word)
            else:
                unresolved += 1
    return findings, scored, unresolved


def word_score(log_probs, variants, blank, vocabulary):
    candidates = []
    for variant in variants:
        if len(variant) >= 3:
            margin = acoustic_margin(log_probs, list(variant), blank)
            if margin is not None:
                candidates.append((margin, variant))
    if not candidates:
        return None
    (score, start, end), expected = max(candidates, key=lambda item: item[0][0])
    log_probs = log_probs[start:end]
    ids = log_probs.argmax(-1).tolist()
    decoded, confidence = [], []
    for i, token in enumerate(ids):
        if token != blank and (i == 0 or token != ids[i - 1]):
            decoded.append(token)
            end = i + 1
            while end < len(ids) and ids[end] == token:
                end += 1
            confidence.append(float(np.exp(log_probs[i:end, token].max())))
    if not decoded:
        return None
    return dict(
        score=score,
        expected=" ".join(vocabulary[i] for i in expected),
        detected=" ".join(vocabulary[i] for i in decoded),
        confidence=float(np.mean(confidence)),
    )


def _row(value):
    return value if isinstance(value, dict) else asdict(value)


def score_pronunciation(
    text: list[str],
    generated: list[GeneratedAudio],
    asr: list[ScoreRow],
    phoneme_posteriors: list[PhonemePosteriors],
    phonemes: list[Phonemes],
) -> list[PronunciationScore]:
    output = []
    for sentence, audio, transcript, posteriors, phones in zip(
        text, generated, asr, phoneme_posteriors, phonemes, strict=True
    ):
        audio, transcript, posteriors = _row(audio), _row(transcript), _row(posteriors)
        if transcript["status"] != "ok" or posteriors["status"] != "ok":
            output.append(PronunciationScore("not_applicable"))
            continue
        frames = np.load(posteriors["log_probs"]).astype(np.float32)
        index = {token: i for i, token in enumerate(posteriors["vocabulary"])}
        variants = {}
        for word in _row(phones)["words"]:
            ids = []
            for accent in word["variants"]:
                # eSpeak marks a palatalized sound the recognizer writes plain: Polish ɲʲ is its ɲ.
                phones_ = [p if p in index else p.removesuffix("ʲ") for p in accent.split()]
                if (
                    phones_
                    and all(p in index for p in phones_)
                    and tuple(index[p] for p in phones_) not in ids
                ):
                    ids.append(tuple(index[p] for p in phones_))
            variants[word["word"]] = ids
        expected, actual = tokens(sentence), transcript.get("words") or []
        pairs = word_pairs(expected, [w["word"] for w in actual])
        spans = Counter((w["start"], w["end"]) for w in actual)
        length, duration = len(frames), audio["duration_s"]
        words = []
        for i, word in enumerate(expected):
            result = PronunciationWord(i, word)
            j = pairs.get(i)
            if j is None:
                result.transcript_error, result.reason = True, "Missing word; no acoustic segment"
            else:
                heard = actual[j]
                result.transcript_error = word != heard["word"]
                result.start, result.end = heard["start"], heard["end"]
                start, end = (
                    max(0, int((result.start - 0.16) / duration * length)),
                    min(length, int((result.end + 0.16) / duration * length) + 1),
                )
                if spans[result.start, result.end] > 1:
                    result.reason = "Shared normalized-number timestamp"
                elif not variants[word]:
                    result.reason = "Expected phoneme outside model vocabulary"
                elif all(len(variant) < 3 for variant in variants[word]):
                    result.reason = NOT_EVALUATED
                elif end <= start:
                    result.reason = "Missing acoustic segment"
                else:
                    value = word_score(
                        frames[start:end], variants[word], posteriors["blank"], posteriors["vocabulary"]
                    )
                    if value:
                        for key, v in value.items():
                            setattr(result, key, v)
                    else:
                        result.reason = "Insufficient phoneme evidence"
            words.append(result)
        output.append(PronunciationScore("ok", words, posteriors["model"], posteriors["revision"]))
    return output
