"""Audio measurements; each model group is loaded once per Fieldgraph worker."""

import math
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

from .alignment import aligned_speech_duration, match_words, normalize_words
from .alignment import tokens as word_tokens
from .detectors import Artifacts, Vocalizations
from .voice import WeSpeaker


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
    word_errors = edit_distance(words, hypothesis.split())
    char_errors = edit_distance(chars, list(hypothesis.replace(" ", "")))
    return dict(
        wer=word_errors / len(words) if words else None, cer=char_errors / len(chars) if chars else None
    ), dict(
        word_errors=word_errors,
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
    from .alignment import match_words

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


def load_audio(path, rate=None):
    import soundfile as sf
    from scipy.signal import resample_poly

    audio, original_rate = sf.read(path, dtype="float32", always_2d=True)
    audio = audio.mean(axis=1)
    if not len(audio) or not np.isfinite(audio).all():
        raise ValueError("Audio is empty or contains nonfinite samples")
    if rate is not None and rate != original_rate:
        factor = math.gcd(rate, original_rate)
        audio = resample_poly(audio, rate // factor, original_rate // factor).astype(np.float32)
    return audio, rate or original_rate


def checked_audio(item, config):
    audio, rate = load_audio(item["audio"], 16000)
    if len(audio) / rate > config.get("max_audio_s", 90):
        raise ValueError("Audio exceeds max_audio_s")
    return audio, rate


def measurement_result(metrics, details):
    for name, value in metrics.items():
        if value is not None and not math.isfinite(value):
            raise ValueError(f"Nonfinite metric: {name}")
    return dict(status="ok", metrics=metrics, details=details)


def _parallel_scores(measurement, items, workers):
    def score(item):
        try:
            return measurement(item)
        except Exception as error:
            return dict(error=f"{type(error).__name__}: {error}")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(score, items))


class Acoustic:
    def __init__(self, config):
        self.config = config
        from threading import RLock

        self.phonemizer_lock = RLock()
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper

        if config.get("espeak_library"):
            EspeakWrapper.set_library(config["espeak_library"])
        self.phonemizers = {
            lang: EspeakBackend(lang, preserve_punctuation=False, with_stress=False)
            for lang in ("pl", "en-us")
        }

    def __call__(self, item):
        task = item["request"]
        audio, rate = checked_audio(item, self.config)
        reference = task.get("spoken_text", task["text"])
        metrics, details = {}, {}
        import librosa
        from phonemizer.separator import Separator

        hop, frame = 160, 1024
        f0, voiced, _ = librosa.pyin(
            audio,
            fmin=50,
            fmax=650,
            sr=rate,
            frame_length=frame,
            hop_length=hop,
            resolution=0.2,
            n_thresholds=20,
            fill_na=np.nan,
        )
        pitch = f0[np.isfinite(f0)]
        metrics["f0_mean_hz"], metrics["f0_std_hz"] = moments(pitch)
        metrics["voiced_fraction"] = float(np.mean(voiced))
        metrics["unvoiced_fraction"] = 1 - metrics["voiced_fraction"]
        rms = librosa.feature.rms(y=audio, frame_length=frame, hop_length=hop)[0]
        energy = 20 * np.log10(np.maximum(rms, 1e-6))
        metrics["energy_mean_dbfs"], metrics["energy_std_dbfs"] = moments(energy)
        for label, mask in (("voiced", voiced), ("unvoiced", ~voiced)):
            values = energy[: len(mask)][mask[: len(energy)]]
            metrics[f"{label}_energy_mean_dbfs"], metrics[f"{label}_energy_std_dbfs"] = moments(values)
        intervals = librosa.effects.split(audio, top_db=35, frame_length=frame, hop_length=hop)
        speech_s = float(sum(end - start for start, end in intervals) / rate)
        backend = self.phonemizers["en-us" if task["language"] == "en" else "pl"]
        with self.phonemizer_lock:
            phonemes = backend.phonemize(
                [reference], separator=Separator(phone=" ", word=" | ", syllable=""), strip=True
            )[0]
        count = len([p for p in phonemes.split() if p != "|"])
        metrics["phonemes_per_second"] = count / speech_s if speech_s else None
        details.update(
            phonemes=phonemes,
            phoneme_count=count,
            speech_duration_s=speech_s,
            f0_hop_s=0.01,
            f0_hz=[float(v) if np.isfinite(v) else None for v in f0],
            method="pYIN F0; eSpeak phones; speaking time = librosa split top_db=35",
        )
        return measurement_result(metrics, details)

    def batch(self, items):
        return _parallel_scores(self, items, self.config.get("threads", 4))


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


class ASR:
    def __init__(self, config):
        self.config = config
        self.device = config.get("device", "cpu")
        import torch
        from transformers import AutoProcessor, ParakeetForTDT

        self.processor = AutoProcessor.from_pretrained(config["asr_model"], revision=config["asr_revision"])
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper

        if config.get("espeak_library"):
            EspeakWrapper.set_library(config["espeak_library"])
        self.phonemizers = {
            lang: EspeakBackend(code, preserve_punctuation=False)
            for lang, code in [("pl", "pl"), ("en", "en-us")]
        }
        self.asr = (
            ParakeetForTDT.from_pretrained(
                config["asr_model"],
                revision=config["asr_revision"],
                dtype=torch.float16 if self.device == "cuda" else torch.float32,
            )
            .to(self.device)
            .eval()
        )

    def __call__(self, item):
        result = self.batch([item])[0]
        if result.get("error"):
            raise RuntimeError(result["error"])
        return result

    def batch(self, items):
        import torch

        outputs, audio, indices = [{} for _ in items], [], []
        for i, item in enumerate(items):
            try:
                samples, rate = checked_audio(item, self.config)
                audio.append(samples)
                indices.append(i)
            except Exception as error:
                outputs[i] = dict(error=f"{type(error).__name__}: {error}")
        if not indices:
            return outputs
        inputs = self.processor(audio, sampling_rate=16000, padding=True, return_tensors="pt")
        inputs = inputs.to(self.device, dtype=self.asr.dtype)
        with torch.inference_mode():
            result = self.asr.generate(**inputs, return_dict_in_generate=True, max_new_tokens=4096)
        transcripts, timestamps = self.processor.decode(
            result.sequences, durations=result.durations, skip_special_tokens=True
        )
        for i, hypothesis, tokens in zip(indices, transcripts, timestamps, strict=True):
            task = items[i]["request"]
            reference = task.get("spoken_text", task["text"])
            references = task.get("spoken_references", [reference])
            from phonemizer.separator import Separator

            reference = references[0]
            words = normalize_words(timestamp_words(tokens), reference, task["language"])
            normalized_hypothesis = " ".join(w["word"] for w in words)
            reference = min(
                references,
                key=lambda text: (
                    error_rates(text, normalized_hypothesis)[0]["wer"] if normalize(text) else float("inf")
                ),
            )
            metrics, counts = error_rates(reference, normalized_hypothesis)
            pause, events = pause_metrics(reference, words)
            metrics.update(pause)
            expected = word_tokens(reference)
            matched = match_words(expected, [w["word"] for w in words])
            phonemes = self.phonemizers[task["language"]].phonemize(
                expected, separator=Separator(phone=" ", word=" | ", syllable=""), strip=True
            )
            phone_counts = [len([p for p in v.split() if p != "|"]) for v in phonemes]
            speech_s = aligned_speech_duration(
                audio[indices.index(i)], 16000, [words[j] for j in matched.values()]
            )
            aligned_count = sum(phone_counts[j] for j in matched)
            metrics["phonemes_per_second"] = (
                aligned_count / speech_s if speech_s and len(matched) / max(1, len(expected)) >= 0.8 else None
            )
            outputs[i] = measurement_result(
                metrics,
                dict(
                    reference=reference,
                    accepted_references=references,
                    hypothesis=hypothesis,
                    normalized_hypothesis=normalized_hypothesis,
                    alignment_coverage=len(matched) / max(1, len(expected)),
                    phoneme_count=sum(phone_counts),
                    speech_duration_s=speech_s,
                    words=words,
                    errors=counts,
                    punctuation_events=events,
                    pause_method="Parakeet TDT token timestamps grouped into words; exact matched neighbouring reference words only",
                ),
            )
        return outputs


class VoiceSimilarity:
    def __init__(self, config):
        self.config = config
        self.encoder = WeSpeaker(config)
        self.reference_cache = {}

    def reference_embedding(self, path):
        if path not in self.reference_cache:
            self.reference_cache[path] = self.embedding(load_audio(path, 16000)[0])
        return self.reference_cache[path]

    def embedding(self, audio):
        return self.encoder.embedding(audio)

    def __call__(self, item):
        task = item["request"]
        audio, rate = checked_audio(item, self.config)
        metrics, details = {}, {}
        reference_path = task["speaker"].get("reference_audio")
        whole = self.embedding(audio)
        details["method"] = "WeSpeaker ResNet34-LM; cosine; " + self.encoder.provider
        if not reference_path:
            return dict(
                status="ok",
                metrics={},
                details=dict(
                    **details,
                    embedding=whole.tolist(),
                    reference_audio=None,
                    reference_similarity="not_applicable",
                ),
            )
        ref = self.reference_embedding(reference_path)
        metrics["voice_similarity"] = float(np.clip(whole @ ref, -1.0, 1.0))
        length, step = int(3 * rate), int(rate)
        starts = list(range(0, len(audio) - length + 1, step))
        vectors = self.encoder.embeddings([audio[start : start + length] for start in starts])
        windows = [
            dict(start_s=start / rate, similarity=float(np.clip(vector @ ref, -1.0, 1.0)))
            for start, vector in zip(starts, vectors, strict=True)
        ]
        metrics["speaker_drift"] = 1 - min(w["similarity"] for w in windows) if windows else None
        details.update(embedding=whole.tolist(), windows=windows, reference_audio=reference_path)
        return measurement_result(metrics, details)

    def batch(self, items):
        waves, metadata, results = [], [], [None] * len(items)
        for i, item in enumerate(items):
            try:
                audio, rate = checked_audio(item, self.config)
                ref_path = item["request"]["speaker"].get("reference_audio")
                ref = self.reference_embedding(ref_path) if ref_path else None
                start = len(waves)
                waves.append(audio)
                positions = list(range(0, len(audio) - 3 * rate + 1, rate))
                waves.extend(audio[p : p + 3 * rate] for p in positions)
                metadata.append((i, start, positions, ref))
            except Exception as error:
                results[i] = dict(error=f"{type(error).__name__}: {error}")
        vectors = self.encoder.embeddings(waves)
        for i, start, positions, ref in metadata:
            whole = vectors[start]
            windows = (
                [
                    dict(start_s=p / 16000, similarity=float(np.clip(vector @ ref, -1, 1)))
                    for p, vector in zip(
                        positions, vectors[start + 1 : start + 1 + len(positions)], strict=True
                    )
                ]
                if ref is not None
                else []
            )
            metrics = (
                dict(
                    voice_similarity=float(np.clip(whole @ ref, -1, 1)),
                    speaker_drift=1 - min(w["similarity"] for w in windows) if windows else None,
                )
                if ref is not None
                else {}
            )
            results[i] = measurement_result(
                metrics,
                dict(
                    embedding=whole.tolist(),
                    windows=windows,
                    reference_audio=items[i]["request"]["speaker"].get("reference_audio"),
                    method="WeSpeaker ResNet34-LM; cosine; " + self.encoder.provider,
                ),
            )
        return results


class UTMOS:
    def __init__(self, config):
        self.config = config
        self.device = config.get("device", "cpu")
        import torch

        torch.set_num_threads(config.get("threads", 4))
        import utmosv2

        self.mos = utmosv2.create_model(
            pretrained=True, device=self.device, checkpoint_path=config.get("utmos_checkpoint")
        )

    def __call__(self, item):
        task = item["request"]
        audio, rate = checked_audio(item, self.config)
        metrics, details = {}, {}
        import random

        import torch

        random.seed(task["seed"])
        np.random.seed(task["seed"])
        torch.manual_seed(task["seed"])
        with torch.inference_mode():
            score = self.mos.predict(
                data=torch.from_numpy(audio),
                sr=rate,
                device=self.device,
                num_repetitions=self.config.get("utmos_repetitions", 2),
                verbose=False,
            )
        metrics["utmosv2"] = float(torch.as_tensor(score).float().mean())
        return measurement_result(metrics, details)

    def batch(self, items):
        import random
        import tempfile

        import soundfile as sf
        import torch

        results = [None] * len(items)
        groups = {}
        for i, item in enumerate(items):
            groups.setdefault(item["request"]["seed"], []).append((i, item))
        for seed, group in groups.items():
            random.seed(seed)
            np.random.seed(seed)
            torch.manual_seed(seed)
            with tempfile.TemporaryDirectory(prefix="utmos-batch-") as directory:
                indices = {}
                for i, item in group:
                    try:
                        audio, rate = checked_audio(item, self.config)
                        name = f"{i:06d}.wav"
                        sf.write(Path(directory) / name, audio, rate, subtype="FLOAT")
                        indices[name] = i
                    except Exception as error:
                        results[i] = dict(error=f"{type(error).__name__}: {error}")
                if not indices:
                    continue
                with torch.inference_mode():
                    scores = self.mos.predict(
                        input_dir=directory,
                        device=self.device,
                        batch_size=min(2, len(indices)),
                        num_workers=min(self.config.get("threads", 4), (len(indices) + 1) // 2),
                        num_repetitions=self.config.get("utmos_repetitions", 2),
                        verbose=False,
                    )
                for row in scores:
                    results[indices[Path(row["file_path"]).name]] = measurement_result(
                        dict(utmosv2=float(row["predicted_mos"])), dict(method="UTMOSv2")
                    )
        return results


class PESQ:
    def __init__(self, config):
        self.config = config

    def __call__(self, item):
        task = item["request"]
        audio, rate = checked_audio(item, self.config)
        reference = task.get("spoken_text", task["text"])
        metrics, details = {}, {}
        paired = task["speaker"].get("paired_audio", {}).get(task["case_id"])
        if not paired:
            return dict(
                status="not_applicable",
                metrics={},
                details={"reason": "No paired codec/aligned reference"},
            )
        if paired["kind"] not in ("codec", "aligned") or paired["spoken_text"] != reference:
            raise ValueError("PESQ requires a codec/aligned reference with the same spoken text")
        ref, _ = load_audio(paired["path"], rate)
        if abs(len(ref) - len(audio)) / rate > 0.1:
            raise ValueError("PESQ reference length differs by more than 100ms")
        from pesq import pesq

        metrics["pesq"] = float(pesq(rate, ref, audio, "wb"))
        return measurement_result(metrics, details)


MEASUREMENTS = {
    "acoustic": Acoustic,
    "asr": ASR,
    "voice": VoiceSimilarity,
    "utmos": UTMOS,
    "pesq": PESQ,
    "events": Vocalizations,
    "artifacts": Artifacts,
}


def measurement_config(group, config):

    keys = {
        "acoustic": ("espeak_library",),
        "asr": ("device", "threads", "asr_model", "asr_revision", "espeak_library"),
        "voice": ("device", "threads", "speaker_model", "speaker_revision"),
        "utmos": ("device", "threads", "utmos_checkpoint", "utmos_repetitions"),
        "pesq": (),
        "events": ("device", "events_model", "events_revision"),
        "artifacts": ("device", "artifact_revision"),
    }[group]
    result = {key: config[key] for key in (*keys, "max_audio_s") if key in config}
    if group == "artifacts":
        result["device"] = "cpu"
    artifacts = {k: v for k, v in config.get("artifact_hashes", {}).items() if k in keys}
    if artifacts:
        result["artifact_hashes"] = artifacts
    return result
