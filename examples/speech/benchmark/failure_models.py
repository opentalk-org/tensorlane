"""Model nodes of the failure detectors: each runs one model on the takes and returns its raw output.

They run in their own env (`detector_env`), so their packages leave the keys of the other scoring
models alone. Nothing here thresholds or compares; `failures.py` turns these outputs into detector
values.
"""

from dataclasses import dataclass, replace
from pathlib import Path

from .types import AudioEvent, EventScores, GeneratedAudio, WindowEmbedding

# AudioSet labels of what listeners named in their notes: breathing, a synthetic or distorted
# voice, clicks, echo and room, noise, and other sounds behind the voice.
FAILURE_LABELS = (
    "Breathing",
    "Gasp",
    "Speech synthesizer",
    "Distortion",
    "Clicking",
    "Crackle",
    "Buzz",
    "Echo",
    "Reverberation",
    "Inside, small room",
    "Inside, large room or hall",
    "Noise",
    "White noise",
    "Pink noise",
    "Static",
    "Mains hum",
    "Hum",
    "Environmental noise",
    "Crowd",
    "Chatter",
    "Hubbub, speech noise, speech babble",
    "Music",
    "Silence",
)


@dataclass
class VoiceActivity:
    """Silero VAD speech probability per `hop_s` step."""

    status: str
    hop_s: float | None = None
    speech: list[float] | None = None


@dataclass
class EcapaEmbeddings:
    status: str
    embedding: list[float] | None = None
    windows: list[WindowEmbedding] | None = None
    reference: list[float] | None = None


@dataclass
class Emotion:
    """Arousal, dominance and valence, each about 0 (calm, submissive, negative) to 1, of the window
    starting at `start_s`."""

    start_s: float
    arousal: float
    dominance: float
    valence: float


@dataclass
class EmotionDimensions:
    """The take's emotion dimensions (audeering's wav2vec2 MSP-Podcast regressor) and per window; a take
    shorter than EMOTION_MIN_S is "too_short". Each take runs alone: padding a batch moves the values."""

    status: str
    arousal: float | None = None
    dominance: float | None = None
    valence: float | None = None
    windows: list[Emotion] | None = None


@dataclass
class SpeakerWindows:
    """WeSpeaker unit embeddings of windows `window_s` long every `step_s` over the take's speech-only
    audio (its VAD speech joined), compared with each other for a voice that changes in the take. A
    take with less speech than three windows' length is "too_short"."""

    status: str
    window_s: float | None = None
    step_s: float | None = None
    embeddings: list[list[float]] | None = None


def _audio(generated, config):
    """(row, path) of the takes whose generation succeeded."""
    import soundfile as sf

    rows = []
    for i, item in enumerate(generated):
        item = item if isinstance(item, dict) else item.__dict__
        if item["status"] != "ok":
            continue
        if sf.info(str(item["audio"])).duration > config.get("max_audio_s", 90):
            raise ValueError("Audio exceeds max_audio_s")
        rows.append((i, str(item["audio"])))
    return rows


class DetectVoice:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def __call__(self, generated: list[GeneratedAudio]) -> list[VoiceActivity]:
        from ..library.scoring.vad import HOP_S, DetectSpeech, VadConfig

        output = [VoiceActivity("skipped") for _ in generated]
        rows = _audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.model = DetectSpeech(VadConfig(device=self.config.get("device", "cpu")))
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status != "ok":
                raise ValueError(result.error)
            output[i] = VoiceActivity("ok", HOP_S, [round(float(v), 4) for v in result.speech])
        return output


class EmbedEcapa:
    def __init__(self, config: dict):
        self.config, self.model, self.references = config, None, {}

    def __call__(
        self, generated: list[GeneratedAudio], reference_audio: list[Path | None]
    ) -> list[EcapaEmbeddings]:
        from ..library.scoring.ecapa import SPEAKER
        from ..library.scoring.ecapa import EmbedEcapa as Node

        output = [EcapaEmbeddings("skipped") for _ in generated]
        rows = _audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.model = Node(replace(SPEAKER, device=self.config.get("device", "cpu")))
        references = sorted(
            {str(reference_audio[i]) for i, _ in rows if reference_audio[i]} - self.references.keys()
        )
        paths = [path for _, path in rows] + references
        results = self.model(paths)
        for result in results:
            if result.status != "ok":
                raise ValueError(result.error)
        for path, result in zip(references, results[len(rows) :], strict=True):
            self.references[path] = result.embedding.tolist()
        for (i, _), result in zip(rows, results, strict=False):
            output[i] = EcapaEmbeddings(
                "ok",
                result.embedding.tolist(),
                [
                    WindowEmbedding(float(s), v.tolist())
                    for s, v in zip(result.window_starts_s, result.windows, strict=True)
                ],
                self.references[str(reference_audio[i])] if reference_audio[i] else None,
            )
        return output


class TagFailureEvents:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def __call__(self, generated: list[GeneratedAudio]) -> list[EventScores]:
        from ..library.scoring.events import Events, EventsConfig

        output = [EventScores("skipped") for _ in generated]
        rows = _audio(generated, self.config)
        if not rows:
            return output
        if self.model is None:
            self.model = Events(
                EventsConfig(
                    device=self.config.get("device", "cpu"),
                    model=self.config["events_model"],
                    revision=self.config["events_revision"],
                    labels=frozenset(FAILURE_LABELS),
                )
            )
        for (i, _), result in zip(rows, self.model([path for _, path in rows]), strict=True):
            if result.status == "error":
                raise ValueError(result.error)
            if result.status == "ok":
                output[i] = EventScores(
                    "ok",
                    [
                        AudioEvent(label, float(start), float(end), round(float(score), 4))
                        for start, end, row in zip(result.starts_s, result.ends_s, result.scores, strict=True)
                        for label, score in zip(result.labels, row, strict=True)
                    ],
                )
        return output


EMOTION_MODEL = "audeering/wav2vec2-large-robust-12-ft-emotion-msp-dim"
EMOTION_REVISION = "6eba34a2485ea31cb03600241787c3a5edab8626"
EMOTION_WINDOW_S, EMOTION_STEP_S = 1.0, 0.5
EMOTION_MIN_S = 0.1


def _emotion_model(device: str):
    import torch
    from transformers import Wav2Vec2Model, Wav2Vec2PreTrainedModel

    class Head(torch.nn.Module):
        def __init__(self, config):
            super().__init__()
            self.dense = torch.nn.Linear(config.hidden_size, config.hidden_size)
            self.dropout = torch.nn.Dropout(config.final_dropout)
            self.out_proj = torch.nn.Linear(config.hidden_size, config.num_labels)

        def forward(self, x):
            return self.out_proj(self.dropout(torch.tanh(self.dense(self.dropout(x)))))

    class Regressor(Wav2Vec2PreTrainedModel):
        def __init__(self, config):
            super().__init__(config)
            self.wav2vec2 = Wav2Vec2Model(config)
            self.classifier = Head(config)
            self.post_init()

    model = Regressor.from_pretrained(EMOTION_MODEL, revision=EMOTION_REVISION)
    return model.to(device).eval()


class RateEmotion:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def __call__(self, generated: list[GeneratedAudio]) -> list[EmotionDimensions]:
        import torch

        from .audio import load_audio

        output = [EmotionDimensions("skipped") for _ in generated]
        rows = _audio(generated, self.config)
        if not rows:
            return output
        device = self.config.get("device", "cpu")
        if self.model is None:
            self.model = _emotion_model(device)
        for i, path in rows:
            audio = load_audio(path, 16000)[0]
            if len(audio) < EMOTION_MIN_S * 16000:
                output[i] = EmotionDimensions("too_short")
                continue
            audio = torch.from_numpy((audio - audio.mean()) / (audio.std() + 1e-7))[None].to(device)
            with torch.inference_mode():
                states = self.model.wav2vec2(audio)[0][0]
                hop_s = audio.shape[1] / 16000 / len(states)
                width, step = round(EMOTION_WINDOW_S / hop_s), round(EMOTION_STEP_S / hop_s)
                starts = list(range(0, max(len(states) - width, 0) + 1, step))
                pooled = torch.stack([states.mean(0)] + [states[a : a + width].mean(0) for a in starts])
                adv = self.model.classifier(pooled).double().cpu().numpy().round(4).tolist()
            output[i] = EmotionDimensions(
                "ok",
                *adv[0],
                [Emotion(round(a * hop_s, 3), *w) for a, w in zip(starts, adv[1:], strict=True)],
            )
        return output


# (least seconds of speech, window s, step s): 1 s windows below 4.5 s of speech; three windows' length
# is the least that holds a window on each side of a change and two non-overlapping windows on one.
SPEAKER_WINDOWS = ((4.5, 1.5, 0.75), (3.0, 1.0, 0.25))
SPEAKER_BATCH = 256


def speech_only(samples, vad):
    """The samples where the VAD hears speech, joined."""
    import numpy as np

    vad = vad if isinstance(vad, dict) else vad.__dict__
    voiced = np.repeat(np.asarray(vad["speech"]) > 0.5, int(round(vad["hop_s"] * 16000)))[: len(samples)]
    return samples[: len(voiced)][voiced]


class EmbedSpeakerWindows:
    def __init__(self, config: dict):
        self.config, self.model = config, None

    def __call__(self, generated: list[GeneratedAudio], vad: list[VoiceActivity]) -> list[SpeakerWindows]:
        import numpy as np
        import torch

        from ..library.scoring.speaker import EmbedSpeaker, SpeakerConfig
        from .audio import load_audio

        output = [SpeakerWindows("skipped") for _ in generated]
        rows = _audio(generated, self.config)
        device = self.config.get("device", "cpu")
        pieces = {}
        for i, path in rows:
            if (vad[i] if isinstance(vad[i], dict) else vad[i].__dict__)["status"] != "ok":
                output[i] = SpeakerWindows("no_vad")
                continue
            x = speech_only(load_audio(path, 16000)[0], vad[i])
            size = next(((w, s) for least, w, s in SPEAKER_WINDOWS if len(x) >= least * 16000), None)
            if size is None:
                output[i] = SpeakerWindows("too_short")
                continue
            n, step = int(size[0] * 16000), int(size[1] * 16000)
            output[i] = SpeakerWindows("ok", *size, [])
            pieces.setdefault(n, []).extend((i, x[a : a + n]) for a in range(0, len(x) - n + 1, step))
        if not pieces:
            return output
        if self.model is None:
            self.model = EmbedSpeaker(SpeakerConfig(device=device))
            self.model.load()
        with torch.inference_mode():
            for items in pieces.values():
                audio = torch.from_numpy(np.stack([x for _, x in items])).float().to(device)
                for at in range(0, len(items), SPEAKER_BATCH):
                    features = self.model.fbank(audio[at : at + SPEAKER_BATCH])
                    features = features - features.mean(1, keepdim=True)
                    vectors, _ = self.model.embed(
                        features.transpose(1, 2), [features.shape[1]] * len(features)
                    )
                    for (i, _), v in zip(
                        items[at : at + SPEAKER_BATCH], vectors.float().cpu().numpy(), strict=True
                    ):
                        output[i].embeddings.append(v.round(5).tolist())
        return output


MODELS = {
    "vad": DetectVoice,
    "ecapa": EmbedEcapa,
    "failure_events": TagFailureEvents,
    "emotion": RateEmotion,
    "speaker_windows": EmbedSpeakerWindows,
}
CONFIG = {
    "vad": ("device",),
    "ecapa": ("device",),
    "failure_events": ("device", "events_model", "events_revision"),
    "emotion": ("device",),
    "speaker_windows": ("device",),
}
