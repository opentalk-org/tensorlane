"""Model nodes: each runs one model or external tool and returns its raw output.

Nothing here compares, thresholds or aggregates. The metrics computed from these
outputs live in `metrics.py`, `pronunciation.py` and `criteria.py`, so a change to a rule
reuses every stored prediction.
"""

import hashlib
import tempfile
from pathlib import Path

import numpy as np

from .alignment import tokens
from .audio import load_audio
from .detectors import NISQA_SHA, VOCAL_LABELS, nisqa_checkpoint
from .types import (
    AudioEvent,
    EventScores,
    GeneratedAudio,
    Interval,
    NisqaScores,
    PhonemePosteriors,
    Phonemes,
    ScoreRow,
    SignalTrack,
    SpeakerEmbeddings,
    Token,
    Transcript,
    WindowEmbedding,
    WordPhones,
)
from .voice import WeSpeaker

PHONEME_MODEL = "facebook/wav2vec2-xlsr-53-espeak-cv-ft"
PHONEME_REVISION = "2c733782da5604684829819a5eb744c193fe9398"


def generated_audio(generated, config, rate=16000):
    """(row index, samples) of the rows whose generation succeeded."""
    rows = []
    for i, item in enumerate(generated):
        item = item if isinstance(item, dict) else item.__dict__
        if item["status"] != "ok":
            continue
        samples, _ = load_audio(item["audio"], rate)
        if len(samples) / rate > config.get("max_audio_s", 90):
            raise ValueError("Audio exceeds max_audio_s")
        rows.append((i, samples))
    return rows


class Phonemize:
    def __init__(self, config: dict):
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper

        if config.get("espeak_library"):
            EspeakWrapper.set_library(config["espeak_library"])
        self.backends = {
            accent: EspeakBackend(accent, preserve_punctuation=False, with_stress=False)
            for accent in ("en-us", "en-gb", "pl")
        }

    def __call__(
        self, text: list[str], language: list[str], spoken_references: list[list[str]]
    ) -> list[Phonemes]:
        from phonemizer.separator import Separator

        separator = Separator(phone=" ", word=" | ", syllable="")
        output = []
        for sentence, lang, references in zip(text, language, spoken_references, strict=True):
            accents = ("en-us", "en-gb") if lang == "en" else ("pl",)
            words = sorted({w for value in (sentence, *references) for w in tokens(value)})
            variants = [
                [
                    " ".join(p for p in phones.split() if p != "|")
                    for phones in self.backends[accent].phonemize(words, separator=separator, strip=True)
                ]
                for accent in accents
            ]
            output.append(
                Phonemes(
                    sentence=self.backends[accents[0]].phonemize([sentence], separator=separator, strip=True)[
                        0
                    ],
                    words=[
                        WordPhones(word, [accent[i] for accent in variants]) for i, word in enumerate(words)
                    ],
                )
            )
        return output


class TrackSignal:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def __call__(self, generated: list[GeneratedAudio]) -> list[SignalTrack]:
        import librosa
        import torch

        from . import jdc

        output = [SignalTrack("skipped") for _ in generated]
        rows = generated_audio(generated, self.config, jdc.SAMPLE_RATE)
        if not rows:
            return output
        device = self.config.get("device", "cpu")
        if self.model is None:
            self.model = jdc.load(device)
        for i, samples in rows:
            if len(samples) <= jdc.N_FFT // 2:
                # The mel front end pads by half its FFT: a clip that short has no track.
                continue
            audio = torch.from_numpy(samples).to(device)
            with torch.inference_mode():
                f0 = self.model(jdc.log_mel(audio)[None, None])[0].cpu().numpy()
                frames = torch.nn.functional.pad(
                    audio[None], (jdc.WINDOW // 2, jdc.WINDOW // 2), mode="reflect"
                )[0].unfold(0, jdc.WINDOW, jdc.HOP)
                rms = frames.pow(2).mean(-1).sqrt().cpu().numpy()
            silent = np.max(np.abs(samples)) < 1e-5
            speech = (
                [] if silent else librosa.effects.split(samples, top_db=35, frame_length=1536, hop_length=240)
            )
            output[i] = SignalTrack(
                status="ok",
                hop_s=jdc.HOP / jdc.SAMPLE_RATE,
                f0_hz=[float(v) if v > jdc.F0_MIN else None for v in f0],
                energy_db=[float(v) for v in 20 * np.log10(np.maximum(rms[: len(f0)], 1e-6))],
                speech=[
                    Interval(float(start / jdc.SAMPLE_RATE), float(end / jdc.SAMPLE_RATE))
                    for start, end in speech
                ],
            )
        return output


class Transcribe:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        import torch
        from transformers import AutoProcessor, ParakeetForTDT

        config = self.config
        self.device = config.get("device", "cpu")
        self.processor = AutoProcessor.from_pretrained(config["asr_model"], revision=config["asr_revision"])
        self.model = (
            ParakeetForTDT.from_pretrained(
                config["asr_model"],
                revision=config["asr_revision"],
                dtype=torch.float16 if self.device == "cuda" else torch.float32,
            )
            .to(self.device)
            .eval()
        )

    def __call__(self, generated: list[GeneratedAudio]) -> list[Transcript]:
        import torch

        output = [Transcript("skipped") for _ in generated]
        rows = generated_audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.load()
        inputs = self.processor(
            [audio for _, audio in rows], sampling_rate=16000, padding=True, return_tensors="pt"
        )
        inputs = inputs.to(self.device, dtype=self.model.dtype)
        with torch.inference_mode():
            result = self.model.generate(**inputs, return_dict_in_generate=True, max_new_tokens=4096)
        transcripts, timestamps = self.processor.decode(
            result.sequences, durations=result.durations, skip_special_tokens=True
        )
        for (i, _), text, pieces in zip(rows, transcripts, timestamps, strict=True):
            output[i] = Transcript(
                "ok", text, [Token(t["token"], float(t["start"]), float(t["end"])) for t in pieces]
            )
        return output


class EmbedSpeaker:
    def __init__(self, config: dict):
        self.config, self.encoder, self.references = config, None, {}

    def __call__(
        self, generated: list[GeneratedAudio], reference_audio: list[Path | None]
    ) -> list[SpeakerEmbeddings]:
        output = [SpeakerEmbeddings("skipped") for _ in generated]
        rows = generated_audio(generated, self.config)
        if not rows:
            return output
        if self.encoder is None:
            self.encoder = WeSpeaker(self.config)
        rate, waves, spans = 16000, [], []
        for i, audio in rows:
            positions = list(range(0, len(audio) - 3 * rate + 1, rate))
            spans.append((i, len(waves), positions))
            waves.append(audio)
            waves.extend(audio[p : p + 3 * rate] for p in positions)
        vectors = self.encoder.embeddings(waves)
        for i, start, positions in spans:
            path = str(reference_audio[i]) if reference_audio[i] else None
            if path and path not in self.references:
                self.references[path] = self.encoder.embedding(load_audio(path, rate)[0])
            output[i] = SpeakerEmbeddings(
                "ok",
                embedding=vectors[start].tolist(),
                windows=[
                    WindowEmbedding(p / rate, vector.tolist())
                    for p, vector in zip(
                        positions, vectors[start + 1 : start + 1 + len(positions)], strict=True
                    )
                ],
                reference=self.references[path].tolist() if path else None,
                provider=self.encoder.provider,
            )
        return output


class PredictMos:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        import torch
        import utmosv2

        self.device = self.config.get("device", "cpu")
        # The loader processes fork from this one and inherit its thread pools: unlimited,
        # each of them spreads over every core and they slow each other down.
        import numba
        from threadpoolctl import threadpool_limits

        torch.set_num_threads(1)
        threadpool_limits(1)
        numba.set_num_threads(1)
        self.model = utmosv2.create_model(
            pretrained=True, device=self.device, checkpoint_path=self.config.get("utmos_checkpoint")
        )

    def __call__(self, generated: list[GeneratedAudio], seed: list[int]) -> list[ScoreRow]:
        import random

        import soundfile as sf
        import torch

        output = [ScoreRow(status="skipped", reason="Generation failed") for _ in generated]
        rows = generated_audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.load()
        groups = {}
        for i, audio in rows:
            groups.setdefault(seed[i], []).append((i, audio))
        for value, group in groups.items():
            random.seed(value)
            np.random.seed(value)
            torch.manual_seed(value)
            with tempfile.TemporaryDirectory(prefix="utmos-batch-") as directory:
                for i, audio in group:
                    sf.write(Path(directory) / f"{i:06d}.wav", audio, 16000, subtype="FLOAT")
                with torch.inference_mode():
                    scores = self.model.predict(
                        input_dir=directory,
                        device=self.device,
                        # The cost is each clip's spectrograms, computed in the loader
                        # processes, one batch per process: 16 short clips take 27 s with
                        # no loader, 10.5 s with 4 and 7.9 s with 8 (RTX 5090, 128 cores).
                        batch_size=2,
                        num_workers=min(16, (len(group) + 1) // 2),
                        num_repetitions=self.config.get("utmos_repetitions", 2),
                        verbose=False,
                    )
            for row in scores:
                output[int(Path(row["file_path"]).stem)] = ScoreRow(
                    status="ok", utmosv2=float(row["predicted_mos"]), method="UTMOSv2"
                )
        return output


class TagEvents:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        import torch
        from transformers import ASTFeatureExtractor, ASTForAudioClassification

        config = self.config
        self.device = config.get("device", "cpu")
        self.processor = ASTFeatureExtractor.from_pretrained(
            config["events_model"], revision=config["events_revision"]
        )
        self.model = (
            ASTForAudioClassification.from_pretrained(
                config["events_model"],
                revision=config["events_revision"],
                dtype=torch.float16 if self.device == "cuda" else torch.float32,
            )
            .to(self.device)
            .eval()
        )
        self.tags = [
            (int(i), label) for i, label in self.model.config.id2label.items() if label in VOCAL_LABELS
        ]
        if not self.tags:
            raise ValueError("Audio-event model does not contain the required vocalization classes")

    def __call__(self, generated: list[GeneratedAudio]) -> list[EventScores]:
        import torch

        output = [EventScores("skipped") for _ in generated]
        rows = generated_audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.load()
        rate, waves, owners, starts = 16000, [], [], []
        for i, audio in rows:
            if len(audio) < rate // 40:
                # Shorter than one 25 ms frame of the feature extractor: nothing to tag.
                continue
            positions = list(range(0, max(1, len(audio) - 4 * rate + 1), 2 * rate))
            last = max(0, len(audio) - 4 * rate)
            if positions[-1] != last:
                positions.append(last)
            for start in positions:
                waves.append(audio[start : start + 4 * rate])
                owners.append(i)
                starts.append(start / rate)
            output[i] = EventScores("ok", [])
        indices = [i for i, _ in self.tags]
        for start in range(0, len(waves), 16):
            batch = waves[start : start + 16]
            inputs = self.processor(batch, sampling_rate=rate, return_tensors="pt").to(
                self.device, dtype=self.model.dtype
            )
            with torch.inference_mode():
                scores = self.model(**inputs).logits[:, indices].sigmoid().float().cpu().numpy()
            for j, row in enumerate(scores):
                window = start + j
                output[owners[window]].events.extend(
                    AudioEvent(
                        label, starts[window], starts[window] + len(waves[window]) / rate, float(score)
                    )
                    for (_, label), score in zip(self.tags, row, strict=True)
                )
        return output


class PredictNisqa:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        import torch
        from torchmetrics.functional.audio.nisqa import _NISQADIM

        self.device = self.config.get("device", "cpu")
        checkpoint = torch.load(nisqa_checkpoint(), map_location="cpu", weights_only=True)
        self.args = checkpoint["args"]
        self.model = _NISQADIM(self.args)
        self.model.load_state_dict(checkpoint["model_state_dict"], strict=True)
        self.model = self.model.to(self.device).eval()

    def __call__(self, generated: list[GeneratedAudio]) -> list[NisqaScores]:
        import torch
        from torchmetrics.functional.audio.nisqa import _get_librosa_melspec, _segment_specs

        output = [NisqaScores("skipped") for _ in generated]
        rows = generated_audio(generated, self.config, 48000)
        if not rows:
            return output
        if self.model is None:
            self.load()
        tensors, lengths, measured = [], [], []
        for row, audio in rows:
            spec = _get_librosa_melspec(audio[None], 48000, self.args)
            try:
                tensor, length = _segment_specs(torch.from_numpy(spec), self.args)
            except RuntimeError as error:
                # A clip shorter than one NISQA segment has no score.
                if "too short" not in str(error):
                    raise
                continue
            tensors.append(tensor)
            lengths.append(int(length))
            measured.append(row)
        rows = measured
        for start in range(0, len(rows), 8):
            x = torch.cat(tensors[start : start + 8]).to(self.device)
            with torch.inference_mode():
                scores = self.model(x, torch.tensor(lengths[start : start + 8])).float().cpu().tolist()
            for i, values in zip(rows[start : start + 8], scores, strict=True):
                output[i] = NisqaScores("ok", *values, checkpoint_sha256=NISQA_SHA)
        return output


class RecognizePhonemes:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        import torch
        from transformers import AutoModelForCTC, AutoProcessor

        self.device = self.config.get("device", "cpu")
        torch.set_num_threads(self.config.get("threads", 4))
        self.processor = AutoProcessor.from_pretrained(PHONEME_MODEL, revision=PHONEME_REVISION)
        self.model = (
            AutoModelForCTC.from_pretrained(PHONEME_MODEL, revision=PHONEME_REVISION).to(self.device).eval()
        )
        vocabulary = self.processor.tokenizer.get_vocab()
        self.vocabulary = [token for token, _ in sorted(vocabulary.items(), key=lambda item: item[1])]

    def __call__(self, generated: list[GeneratedAudio]) -> list[PhonemePosteriors]:
        import torch

        output = [PhonemePosteriors("skipped") for _ in generated]
        rows = generated_audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.load()
        inputs = self.processor(
            [audio for _, audio in rows],
            sampling_rate=16000,
            return_tensors="pt",
            padding=True,
            return_attention_mask=True,
        ).to(self.device)
        with torch.inference_mode():
            logits = self.model(**inputs).logits.float().log_softmax(-1).cpu().numpy()
        directory = Path(tempfile.mkdtemp(prefix="tts-benchmark-phonemes-"))
        for (i, audio), frames in zip(rows, logits, strict=True):
            length = int(self.model._get_feat_extract_output_lengths(len(audio)))
            path = directory / f"{i:06d}.npy"
            np.save(path, frames[:length].astype(np.float16))
            output[i] = PhonemePosteriors(
                "ok",
                log_probs=path,
                blank=self.model.config.pad_token_id,
                vocabulary=self.vocabulary,
                model=PHONEME_MODEL,
                revision=PHONEME_REVISION,
            )
        return output


MODELS = {
    "phonemes": Phonemize,
    "signal": TrackSignal,
    "transcript": Transcribe,
    "speaker_embeddings": EmbedSpeaker,
    "utmos": PredictMos,
    "event_scores": TagEvents,
    "nisqa": PredictNisqa,
    "phoneme_posteriors": RecognizePhonemes,
}
CONFIG = {
    "phonemes": ("espeak_library",),
    "signal": ("device",),
    "transcript": ("device", "asr_model", "asr_revision"),
    "speaker_embeddings": ("device", "threads", "speaker_model", "speaker_revision"),
    "utmos": ("device", "threads", "utmos_checkpoint", "utmos_repetitions"),
    "event_scores": ("device", "events_model", "events_revision"),
    "nisqa": ("artifact_revision",),
    "phoneme_posteriors": ("device", "threads"),
}


def model_config(name, config):
    keys = CONFIG[name]
    result = {key: config[key] for key in (*keys, "max_audio_s") if key in config}
    hashes = {k: v for k, v in config.get("artifact_hashes", {}).items() if k in keys}
    if hashes:
        result["artifact_hashes"] = hashes
    return result


def model_name(name, config):
    digest = hashlib.sha256(repr(sorted(config.items())).encode()).hexdigest()[:10]
    return f"{name}_{digest}"
