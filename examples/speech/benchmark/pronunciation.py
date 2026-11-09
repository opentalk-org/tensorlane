"""Acoustic phoneme screening, independent of Parakeet's spelling decisions."""

from collections import Counter
from dataclasses import asdict, dataclass, field
from functools import lru_cache

import numpy as np

from .alignment import tokens
from .types import GeneratedAudio, ScoreRow

MODEL = "facebook/wav2vec2-xlsr-53-espeak-cv-ft"
REVISION = "2c733782da5604684829819a5eb744c193fe9398"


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
    model: str = MODEL
    revision: str = REVISION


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


class PronunciationModel:
    def __init__(self, config):
        import torch
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper
        from transformers import AutoModelForCTC, AutoProcessor

        self.torch, self.device = torch, config.get("device", "cpu")
        torch.set_num_threads(config.get("threads", 4))
        if config.get("espeak_library"):
            EspeakWrapper.set_library(config["espeak_library"])
        self.backends = {lang: EspeakBackend(lang, with_stress=False) for lang in ("en-us", "en-gb", "pl")}
        self.processor = AutoProcessor.from_pretrained(MODEL, revision=REVISION)
        self.model = AutoModelForCTC.from_pretrained(MODEL, revision=REVISION).to(self.device).eval()
        self.blank = self.model.config.pad_token_id
        self.vocab = self.processor.tokenizer.get_vocab()
        self.inverse = {v: k for k, v in self.vocab.items()}
        self.variants = lru_cache(maxsize=16384)(self._variants)

    def _variants(self, word, language):
        from phonemizer.separator import Separator

        variants = []
        for lang in ("en-us", "en-gb") if language == "en" else ("pl",):
            phones = (
                self.backends[lang]
                .phonemize([word], separator=Separator(phone=" ", word="|"), strip=True)[0]
                .replace("|", " ")
                .split()
            )
            if phones and all(p in self.vocab for p in phones):
                ids = tuple(self.vocab[p] for p in phones)
                if ids not in variants:
                    variants.append(ids)
        return variants

    def word_score(self, log_probs, variants):
        values = log_probs.numpy()
        candidates = []
        for variant in variants:
            if len(variant) >= 3:
                margin = acoustic_margin(values, variant, self.blank)
                if margin is not None:
                    candidates.append((margin, variant))
        if not candidates:
            return None
        (score, start, end), expected = max(candidates, key=lambda item: item[0][0])
        log_probs = log_probs[start:end]
        ids = log_probs.argmax(-1).tolist()
        decoded, confidence = [], []
        for i, token in enumerate(ids):
            if token != self.blank and (i == 0 or token != ids[i - 1]):
                decoded.append(token)
                end = i + 1
                while end < len(ids) and ids[end] == token:
                    end += 1
                confidence.append(float(log_probs[i:end, token].max().exp()))
        if not decoded:
            return None

        return dict(
            score=score,
            expected=" ".join(self.inverse[i] for i in expected),
            detected=" ".join(self.inverse[i] for i in decoded),
            confidence=float(np.mean(confidence)),
        )

    def batch(self, items):
        from .metrics import load_audio

        torch = self.torch
        audio = [load_audio(item["audio"], 16000)[0] for item in items]
        inputs = self.processor(
            audio, sampling_rate=16000, return_tensors="pt", padding=True, return_attention_mask=True
        ).to(self.device)
        with torch.inference_mode():
            logits = self.model(**inputs).logits.float().log_softmax(-1).cpu()
        results = []
        for item, signal, frames in zip(items, audio, logits, strict=True):
            expected, actual = tokens(item["text"]), item["words"]
            pairs = word_pairs(expected, [w["word"] for w in actual])
            spans = Counter((w["start"], w["end"]) for w in actual)
            length = int(self.model._get_feat_extract_output_lengths(len(signal)))
            frames, duration = frames[:length], len(signal) / 16000
            words = []
            for i, word in enumerate(expected):
                result = PronunciationWord(i, word)
                j = pairs.get(i)
                if j is None:
                    result.transcript_error, result.reason = True, "Missing word; no acoustic segment"
                else:
                    actual_word = actual[j]
                    result.transcript_error = word != actual_word["word"]
                    result.start, result.end = actual_word["start"], actual_word["end"]
                    variants = self.variants(word, item["language"])
                    start, end = (
                        max(0, int((result.start - 0.16) / duration * length)),
                        min(length, int((result.end + 0.16) / duration * length) + 1),
                    )
                    if spans[result.start, result.end] > 1:
                        result.reason = "Shared normalized-number timestamp"
                    elif not variants:
                        result.reason = "Expected phoneme outside model vocabulary"
                    elif end <= start:
                        result.reason = "Missing acoustic segment"
                    else:
                        value = self.word_score(frames[start:end], variants)
                        if value:
                            for key, v in value.items():
                                setattr(result, key, v)
                        else:
                            result.reason = "Insufficient phoneme evidence"
                words.append(asdict(result))
            results.append(dict(status="ok", words=words, model=MODEL, revision=REVISION))
        return results


class BatchPronunciation:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def __call__(
        self, text: list[str], language: list[str], generated: list[GeneratedAudio], asr: list[ScoreRow]
    ) -> list[PronunciationScore]:
        output = [PronunciationScore("not_applicable") for _ in text]
        items, positions = [], []
        for i, (t, lang, gen, transcript) in enumerate(zip(text, language, generated, asr, strict=True)):
            gen = gen if isinstance(gen, dict) else asdict(gen)
            transcript = transcript if isinstance(transcript, dict) else asdict(transcript)
            if gen["status"] != "ok" or transcript["status"] != "ok":
                continue
            items.append(
                dict(text=t, language=lang, audio=str(gen["audio"]), words=transcript.get("words") or [])
            )
            positions.append(i)
        if items:
            if self.model is None:
                self.model = PronunciationModel(self.config)
            values = self.model.batch(items)
            if len(values) != len(items):
                raise ValueError("Pronunciation batch returned the wrong number of rows")
            for i, value in zip(positions, values, strict=True):
                output[i] = PronunciationScore(
                    value["status"], [PronunciationWord(**w) for w in value["words"]]
                )
        return output


def pronunciation_config(config):
    return {k: config[k] for k in ("device", "threads", "espeak_library") if k in config}


def pronunciation_graph(table, config):
    import fieldgraph as fg

    table["pronunciation"] = fg.op(
        BatchPronunciation,
        name="acoustic_pronunciation",
        batch=fg.Batch(max_items=8),
        init=dict(config=config),
    )(table.text, table.language, table.generated, table.asr)
    return table.pronunciation
