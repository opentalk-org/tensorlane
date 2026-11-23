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
        import soundfile as sf

        from ..library.scoring.signal import SignalConfig
        from ..library.scoring.signal import TrackSignal as Node

        output = [SignalTrack("skipped") for _ in generated]
        rows = []
        for i, item in enumerate(generated):
            item = item if isinstance(item, dict) else item.__dict__
            if item["status"] != "ok":
                continue
            if sf.info(str(item["audio"])).duration > self.config.get("max_audio_s", 90):
                raise ValueError("Audio exceeds max_audio_s")
            rows.append((i, str(item["audio"])))
        if not rows:
            return output
        if self.model is None:
            self.model = Node(SignalConfig(device=self.config.get("device", "cpu")))
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status == "error":
                raise ValueError(result.error)
            if result.status == "ok":
                output[i] = SignalTrack(
                    status="ok",
                    hop_s=result.hop_s,
                    f0_hz=[None if v != v else v for v in result.f0_hz.tolist()],
                    energy_db=result.energy_db.tolist(),
                    speech=[Interval(float(start), float(end)) for start, end in result.speech],
                )
        return output


class Transcribe:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        from ..library.scoring.transcript import Transcribe as Node
        from ..library.scoring.transcript import TranscribeConfig

        config = self.config
        self.model = Node(
            TranscribeConfig(
                model=config["asr_model"], revision=config["asr_revision"], device=config.get("device", "cpu")
            )
        )

    def __call__(self, generated: list[GeneratedAudio]) -> list[Transcript]:
        import soundfile as sf

        output = [Transcript("skipped") for _ in generated]
        rows = []
        for i, item in enumerate(generated):
            item = item if isinstance(item, dict) else item.__dict__
            if item["status"] != "ok":
                continue
            if sf.info(str(item["audio"])).duration > self.config.get("max_audio_s", 90):
                raise ValueError("Audio exceeds max_audio_s")
            rows.append((i, str(item["audio"])))
        if not rows:
            return output
        if self.model is None:
            self.load()
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status != "ok":
                raise ValueError(result.error)
            output[i] = Transcript("ok", result.text, [Token(t.token, t.start, t.end) for t in result.tokens])
        return output


class EmbedSpeaker:
    def __init__(self, config: dict):
        self.config, self.encoder, self.references = config, None, {}

    def __call__(
        self, generated: list[GeneratedAudio], reference_audio: list[Path | None]
    ) -> list[SpeakerEmbeddings]:
        import soundfile as sf
        import torch

        from ..library.scoring.speaker import EmbedSpeaker as Node
        from ..library.scoring.speaker import SpeakerConfig
        from .voice import MODEL_ID, MODEL_REVISION

        output = [SpeakerEmbeddings("skipped") for _ in generated]
        rows = []
        for i, item in enumerate(generated):
            item = item if isinstance(item, dict) else item.__dict__
            if item["status"] != "ok":
                continue
            if sf.info(str(item["audio"])).duration > self.config.get("max_audio_s", 90):
                raise ValueError("Audio exceeds max_audio_s")
            rows.append((i, str(item["audio"])))
        if not rows:
            return output
        device = self.config.get("device", "cpu")
        if self.encoder is None:
            if self.config.get("speaker_model", MODEL_ID) != MODEL_ID:
                raise ValueError("Voice similarity uses WeSpeaker ResNet34-LM")
            torch.set_num_threads(self.config.get("threads", 4))
            self.encoder = Node(
                SpeakerConfig(device=device, revision=self.config.get("speaker_revision", MODEL_REVISION))
            )
        references = {str(reference_audio[i]) for i, _ in rows if reference_audio[i]} - self.references.keys()
        paths = [path for _, path in rows] + sorted(references)
        results = self.encoder(paths)
        for result in results:
            if result.status != "ok":
                raise ValueError(result.error)
        for path, result in zip(paths[len(rows) :], results[len(rows) :], strict=True):
            self.references[path] = result.embedding
        for (i, _), result in zip(rows, results, strict=False):
            path = str(reference_audio[i]) if reference_audio[i] else None
            output[i] = SpeakerEmbeddings(
                "ok",
                embedding=result.embedding.tolist(),
                windows=[
                    WindowEmbedding(float(start), vector.tolist())
                    for start, vector in zip(result.window_starts_s, result.windows, strict=True)
                ],
                reference=self.references[path].tolist() if path else None,
                provider="CUDAExecutionProvider" if device == "cuda" else "CPUExecutionProvider",
            )
        return output


class PredictMos:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        from ..library.scoring.mos import MosConfig
        from ..library.scoring.mos import PredictMos as Node

        options = {"device": self.config.get("device", "cpu")}
        if self.config.get("utmos_checkpoint"):
            options["checkpoint"] = str(self.config["utmos_checkpoint"])
        self.model = Node(MosConfig(repetitions=self.config.get("utmos_repetitions", 2), **options))

    def __call__(self, generated: list[GeneratedAudio], seed: list[int]) -> list[ScoreRow]:
        output = [ScoreRow(status="skipped", reason="Generation failed") for _ in generated]
        rows = generated_audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.load()
        scores = self.model([(audio, 16000) for _, audio in rows], [seed[i] for i, _ in rows])
        for (i, _), score in zip(rows, scores, strict=True):
            if score.status == "ok":
                output[i] = ScoreRow(status="ok", utmosv2=score.mos, method="UTMOSv2")
            else:
                output[i] = ScoreRow(status="error", error=score.error)
        return output


class TagEvents:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        from ..library.scoring.events import Events, EventsConfig

        self.model = Events(
            EventsConfig(
                device=self.config.get("device", "cpu"),
                model=self.config["events_model"],
                revision=self.config["events_revision"],
                labels=frozenset(VOCAL_LABELS),
            )
        )

    def __call__(self, generated: list[GeneratedAudio]) -> list[EventScores]:
        import soundfile as sf

        output = [EventScores("skipped") for _ in generated]
        rows = [(i, item if isinstance(item, dict) else item.__dict__) for i, item in enumerate(generated)]
        rows = [(i, str(item["audio"])) for i, item in rows if item["status"] == "ok"]
        if not rows:
            return output
        if any(sf.info(path).duration > self.config.get("max_audio_s", 90) for _, path in rows):
            raise ValueError("Audio exceeds max_audio_s")
        if self.model is None:
            self.load()
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status == "error":
                raise ValueError(result.error)
            if result.status == "ok":
                output[i] = EventScores(
                    "ok",
                    [
                        AudioEvent(label, float(start), float(end), float(score))
                        for start, end, row in zip(result.starts_s, result.ends_s, result.scores, strict=True)
                        for label, score in zip(result.labels, row, strict=True)
                    ],
                )
        return output


class PredictNisqa:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        from ..library.scoring.nisqa import Nisqa, NisqaConfig

        self.model = Nisqa(
            NisqaConfig(
                device=self.config.get("device", "cpu"),
                checkpoint_sha256=NISQA_SHA,
                cache=nisqa_checkpoint().parent,
            )
        )

    def __call__(self, generated: list[GeneratedAudio]) -> list[NisqaScores]:
        import soundfile as sf

        output = [NisqaScores("skipped") for _ in generated]
        rows = [(i, item if isinstance(item, dict) else item.__dict__) for i, item in enumerate(generated)]
        rows = [(i, str(item["audio"])) for i, item in rows if item["status"] == "ok"]
        if not rows:
            return output
        if any(sf.info(path).duration > self.config.get("max_audio_s", 90) for _, path in rows):
            raise ValueError("Audio exceeds max_audio_s")
        if self.model is None:
            self.load()
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status == "error":
                raise ValueError(result.error)
            if result.status == "ok":
                output[i] = NisqaScores(
                    "ok",
                    result.mos,
                    result.noisiness,
                    result.discontinuity,
                    result.coloration,
                    result.loudness,
                    checkpoint_sha256=NISQA_SHA,
                )
        return output


class RecognizePhonemes:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def load(self):
        import torch

        from ..library.scoring.phonemes import PhonemeConfig
        from ..library.scoring.phonemes import RecognizePhonemes as Node

        torch.set_num_threads(self.config.get("threads", 4))
        self.model = Node(
            PhonemeConfig(
                device=self.config.get("device", "cpu"), model=PHONEME_MODEL, revision=PHONEME_REVISION
            )
        )

    def __call__(self, generated: list[GeneratedAudio]) -> list[PhonemePosteriors]:
        import soundfile as sf

        output = [PhonemePosteriors("skipped") for _ in generated]
        rows = []
        for i, item in enumerate(generated):
            item = item if isinstance(item, dict) else item.__dict__
            if item["status"] != "ok":
                continue
            if sf.info(str(item["audio"])).duration > self.config.get("max_audio_s", 90):
                raise ValueError("Audio exceeds max_audio_s")
            rows.append((i, str(item["audio"])))
        if not rows:
            return output
        if self.model is None:
            self.load()
        directory = Path(tempfile.mkdtemp(prefix="tts-benchmark-phonemes-"))
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status != "ok":
                raise ValueError(result.error)
            path = directory / f"{i:06d}.npy"
            np.save(path, result.log_probs)
            output[i] = PhonemePosteriors(
                "ok",
                log_probs=path,
                blank=result.blank,
                vocabulary=result.vocabulary,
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
