"""Metrics computed from stored model outputs. No model runs here."""

import math
import re

import numpy as np

from .alignment import aligned_speech_duration, match_words, normalize_words, word_errors, word_marks
from .alignment import tokens as word_tokens
from .audio import load_audio
from .detectors import click_prominence
from .types import (
    AudioEvent,
    EventScores,
    GeneratedAudio,
    NisqaScores,
    Pause,
    Phonemes,
    ScoreRow,
    SignalTrack,
    SpeakerEmbeddings,
    Transcript,
    Window,
    Word,
    WordMark,
)


def normalize(text):
    return " ".join(re.findall(r"[^\W_]+", text.casefold(), flags=re.UNICODE))


def edit_distance(reference, hypothesis):
    previous = list(range(len(hypothesis) + 1))
    for i, left in enumerate(reference, 1):
        current = [i]
        for j, right in enumerate(hypothesis, 1):
            current.append(min(current[-1] + 1, previous[j] + 1, previous[j - 1] + (left != right)))
        previous = current
    return previous[-1]


def error_rates(reference, hypothesis):
    reference, hypothesis = normalize(reference), normalize(hypothesis)
    words, chars = reference.split(), list(reference.replace(" ", ""))
    count = len(word_errors(words, hypothesis.split()))
    char_errors = edit_distance(chars, list(hypothesis.replace(" ", "")))
    return dict(
        wer=count / len(words) if words else None, cer=char_errors / len(chars) if chars else None
    ), dict(
        word_errors=count,
        reference_words=len(words),
        char_errors=char_errors,
        reference_chars=len(chars),
    )


def moments(values):
    return (float(np.mean(values)), float(np.std(values))) if len(values) else (None, None)


def pause_metrics(reference, words):
    tokens = list(re.finditer(r"[^\W_]+", reference, re.UNICODE))
    expected = [match.group().casefold() for match in tokens]
    hypothesis = [normalize(word["word"]) for word in words]
    mapping = match_words(expected, hypothesis)
    pauses = {"dot": [], "comma": []}
    events = []
    for i in range(len(tokens) - 1):
        mark = reference[tokens[i].end() : tokens[i + 1].start()]
        kind = "dot" if "." in mark else "comma" if "," in mark else None
        if kind and i in mapping and i + 1 in mapping and mapping[i + 1] == mapping[i] + 1:
            duration = max(0.0, words[mapping[i + 1]]["start"] - words[mapping[i]]["end"])
            pauses[kind].append(duration)
            events.append(dict(kind=kind, after=expected[i], duration_s=duration))
    metrics = {}
    for kind, values in pauses.items():
        mean, std = moments(values)
        metrics[f"{kind}_duration_mean_s"] = mean
        metrics[f"{kind}_duration_std_s"] = std
    return metrics, events


def timestamp_words(tokens):
    text = "".join(token["token"] for token in tokens)
    spans, offset = [], 0
    for token in tokens:
        end = offset + len(token["token"])
        spans.append((offset, end, token))
        offset = end
    words = []
    for match in re.finditer(r"\S+", text, re.UNICODE):
        parts = [token for start, end, token in spans if start < match.end() and end > match.start()]
        words.append(
            dict(word=match.group().strip('.,!?;:…“”"'), start=parts[0]["start"], end=parts[-1]["end"])
        )
    return words


def _row(value):
    return value if isinstance(value, dict) else value.__dict__


def _score(metrics, **details):
    for name, value in metrics.items():
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"Nonfinite metric: {name}")
    return ScoreRow(status="ok", **metrics, **details)


SKIPPED = dict(status="skipped", reason="Generation failed")


def transcript_metrics(
    language: list[str],
    spoken_references: list[list[str]],
    generated: list[GeneratedAudio],
    transcript: list[Transcript],
    signal: list[SignalTrack],
    phonemes: list[Phonemes],
) -> list[ScoreRow]:
    output = []
    for lang, references, audio, heard, track, phones in zip(
        language, spoken_references, generated, transcript, signal, phonemes, strict=True
    ):
        audio, heard, track, phones = _row(audio), _row(heard), _row(track), _row(phones)
        if heard["status"] != "ok" or track["status"] != "ok":
            output.append(ScoreRow(**SKIPPED))
            continue
        spoken = timestamp_words([_row(token) for token in heard["tokens"]])
        words = normalize_words(spoken, references[0], lang)
        normalized = " ".join(w["word"] for w in words)
        reference = min(
            references,
            key=lambda text: error_rates(text, normalized)[0]["wer"] if normalize(text) else float("inf"),
        )
        metrics, counts = error_rates(reference, normalized)
        pause, events = pause_metrics(reference, words)
        metrics.update(pause)
        expected = word_tokens(reference)
        matched = match_words(expected, [w["word"] for w in words])
        counted = {_row(w)["word"]: len(_row(w)["variants"][0].split()) for w in phones["words"]}
        speech_s = aligned_speech_duration(
            [(_row(s)["start_s"], _row(s)["end_s"]) for s in track["speech"]],
            audio["duration_s"],
            [words[j] for j in matched.values()],
        )
        coverage = len(matched) / max(1, len(expected))
        metrics["phonemes_per_second"] = (
            sum(counted[expected[j]] for j in matched) / speech_s if speech_s and coverage >= 0.8 else None
        )
        errors = word_errors(expected, [w["word"] for w in words])
        output.append(
            _score(
                metrics,
                **counts,
                reference=reference,
                accepted_references=references,
                hypothesis=heard["text"],
                normalized_hypothesis=normalized,
                alignment_coverage=coverage,
                phoneme_count=sum(counted[word] for word in expected),
                speech_duration_s=speech_s,
                words=[Word(**w) for w in words] or None,
                word_marks=[WordMark(**m) for m in word_marks(errors, words, len(spoken))] or None,
                punctuation_events=[Pause(**e) for e in events] or None,
                pause_method="Parakeet TDT token timestamps grouped into words; exact matched neighbouring reference words only",
            )
        )
    return output


def acoustic_metrics(signal: list[SignalTrack], phonemes: list[Phonemes]) -> list[ScoreRow]:
    output = []
    for track, phones in zip(signal, phonemes, strict=True):
        track, phones = _row(track), _row(phones)
        if track["status"] != "ok":
            output.append(ScoreRow(**SKIPPED))
            continue
        f0 = np.array([np.nan if v is None else v for v in track["f0_hz"]])
        voiced, energy, metrics = np.isfinite(f0), np.array(track["energy_db"]), {}
        metrics["f0_mean_hz"], metrics["f0_std_hz"] = moments(f0[voiced])
        metrics["voiced_fraction"] = float(np.mean(voiced))
        metrics["unvoiced_fraction"] = 1 - metrics["voiced_fraction"]
        metrics["energy_mean_dbfs"], metrics["energy_std_dbfs"] = moments(energy)
        for label, mask in (("voiced", voiced), ("unvoiced", ~voiced)):
            values = energy[: len(mask)][mask[: len(energy)]]
            metrics[f"{label}_energy_mean_dbfs"], metrics[f"{label}_energy_std_dbfs"] = moments(values)
        speech_s = float(sum(_row(s)["end_s"] - _row(s)["start_s"] for s in track["speech"]))
        count = len([p for p in phones["sentence"].split() if p != "|"])
        metrics["phonemes_per_second"] = count / speech_s if speech_s else None
        output.append(
            _score(
                metrics,
                phonemes=phones["sentence"],
                phoneme_count=count,
                speech_duration_s=speech_s,
                f0_hop_s=track["hop_s"],
                f0_hz=track["f0_hz"] if voiced.any() else None,
                method="JDC F0 (StyleTTS2); eSpeak phones; speaking time = librosa split top_db=35",
            )
        )
    return output


def voice_similarity(speaker_embeddings: list[SpeakerEmbeddings]) -> list[ScoreRow]:
    output = []
    for value in speaker_embeddings:
        value = _row(value)
        if value["status"] != "ok":
            output.append(ScoreRow(**SKIPPED))
            continue
        method = "WeSpeaker ResNet34-LM; cosine; " + value["provider"]
        if value["reference"] is None:
            output.append(
                ScoreRow(
                    status="ok",
                    embedding=value["embedding"],
                    reference_similarity="not_applicable",
                    method=method,
                )
            )
            continue
        reference = np.array(value["reference"])

        def cosine(vector, reference=reference):
            return float(np.clip(np.array(vector) @ reference, -1.0, 1.0))

        windows = [Window(_row(w)["start_s"], cosine(_row(w)["embedding"])) for w in value["windows"]]
        output.append(
            _score(
                dict(
                    voice_similarity=cosine(value["embedding"]),
                    speaker_drift=1 - min(w.similarity for w in windows) if windows else None,
                ),
                embedding=value["embedding"],
                windows=windows or None,
                method=method,
            )
        )
    return output


def vocalizations(event_scores: list[EventScores]) -> list[ScoreRow]:
    output = []
    for value in event_scores:
        value = _row(value)
        if value["status"] != "ok":
            output.append(ScoreRow(**SKIPPED))
            continue
        windows = {}
        for event in value["events"]:
            windows.setdefault(_row(event)["start_s"], []).append(_row(event))
        events = [e for scores in windows.values() for e in sorted(scores, key=lambda e: e["score"])[-3:]]
        top = max(events, key=lambda e: e["score"])
        output.append(
            _score(
                dict(vocalization_score=top["score"]),
                vocalization_label=top["label"],
                audio_events=[AudioEvent(**e) for e in events],
                method="AST AudioSet; independent sigmoid scores; overlapping four-second windows",
            )
        )
    return output


def artifacts(generated: list[GeneratedAudio], nisqa: list[NisqaScores]) -> list[ScoreRow]:
    output = []
    for audio, value in zip(generated, nisqa, strict=True):
        audio, value = _row(audio), _row(value)
        if value["status"] != "ok":
            output.append(ScoreRow(**SKIPPED))
            continue
        output.append(
            _score(
                dict(
                    nisqa_mos=value["mos"],
                    nisqa_noisiness=value["noisiness"],
                    nisqa_discontinuity=value["discontinuity"],
                    nisqa_coloration=value["coloration"],
                    nisqa_loudness=value["loudness"],
                    click_prominence=click_prominence(*load_audio(audio["audio"], 48000)),
                ),
                method="NISQA DIM; 48 kHz; discontinuity/noisiness/coloration; local impulse prominence",
                artifact_checkpoint_sha256=value["checkpoint_sha256"],
            )
        )
    return output


def pesq_score(
    text: list[str], case_id: list[str], paired_audio: list[dict | None], generated: list[GeneratedAudio]
) -> list[ScoreRow]:
    output = []
    for reference, case, pairs, audio in zip(text, case_id, paired_audio, generated, strict=True):
        audio = _row(audio)
        paired = (pairs or {}).get(case)
        if audio["status"] != "ok":
            output.append(ScoreRow(**SKIPPED))
        elif not paired:
            output.append(ScoreRow(status="not_applicable", reason="No paired codec/aligned reference"))
        else:
            if paired["kind"] not in ("codec", "aligned") or paired["spoken_text"] != reference:
                raise ValueError("PESQ requires a codec/aligned reference with the same spoken text")
            samples, rate = load_audio(audio["audio"], 16000)
            expected, _ = load_audio(paired["path"], rate)
            if abs(len(expected) - len(samples)) / rate > 0.1:
                raise ValueError("PESQ reference length differs by more than 100ms")
            from pesq import pesq

            output.append(_score(dict(pesq=float(pesq(rate, expected, samples, "wb")))))
    return output
