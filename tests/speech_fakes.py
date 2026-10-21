"""CPU stand-ins for the speech library's backends (network, GPU models, ffmpeg, torch).

Same names and signatures as `examples/speech/library`, deterministic, and every call
appends `<name> <n>` to the file named by FG_SPEECH_EC so tests count computations. Files
they produce go to FG_SPEECH_FILES.
"""

import hashlib
import os
from pathlib import Path
from typing import Iterable, Iterator

from library.types import (
    Audio,
    Checkpoint,
    Evaluation,
    LabeledVoice,
    Labels,
    Metric,
    Model,
    Part,
    Processed,
    Prosody,
    SearchHit,
    Transcript,
    Turn,
    Video,
    WikiArticle,
    Word,
    from_row,
)

RATE = 24_000


def _ec(name: str, n: int = 1) -> None:
    if os.environ.get("RANK", "0") != "0":  # DDP: count a call once, on rank 0
        return
    with open(os.environ["FG_SPEECH_EC"], "a") as f:
        f.write(f"{name} {n}\n")


def _file(tag: str) -> Path:
    data = hashlib.sha256(tag.encode()).hexdigest().encode()
    path = Path(os.environ["FG_SPEECH_FILES"]) / f"{hashlib.sha256(data).hexdigest()[:16]}.bin"
    path.write_bytes(data)
    return path


def _audio(tag: str, seconds: float) -> Audio:
    return Audio(_file(tag), RATE, 1, int(seconds * RATE))


def _digest(audio) -> str:
    return Path(from_row(Audio, audio).data).read_bytes()[:8].decode()


def _rows(stream: Iterable) -> list[dict]:
    return [dict(r) for r in stream]


# ── sources ─────────────────────────────────────────────────────────────────────


def search(query: str, snapshot: str) -> Iterator[SearchHit]:
    _ec("search")
    for i in range(2):
        yield SearchHit(f"ch-{query.replace(' ', '-')}-{i}")


def channel_videos(channel_id: str, snapshot: str) -> Iterator[Video]:
    _ec("channel_videos")
    for i in range(2):
        yield Video(f"{channel_id}-v{i}", channel_id, "long interview", "a podcast", 600.0, f"r-{snapshot}")


def youtube_audio(video_id: str, revision: str) -> Audio:
    _ec("youtube_audio")
    return _audio(f"yt:{video_id}:{revision}", 30.0)


def hf_rows(dataset: str, revision: str, split: str) -> Iterator[dict]:
    _ec("hf_rows")
    columns = {
        "org/xyz": ("audio", "text", "speaker_id", "emotion", "age", "gender"),
        "org/abc": ("recording", "transcription", "speaker", "emotion_label", None, "sex"),
        "org/another": ("audio", None, None, None, None, None),
    }[dataset]
    audio, text, speaker, emotion, age, gender = columns
    for i in range(3):
        row = {"id": f"{i}", audio: _audio(f"hf:{dataset}:{revision}:{i}", 8.0)}
        for col, value in (
            (text, f"sentence {i}"),
            (speaker, f"s{i % 2}"),
            (emotion, ["happy", "sad", "neutral"][i]),
            (age, "30s"),
            (gender, ["female", "male", "female"][i]),
        ):
            if col:
                row[col] = value
        yield row


def wikipedia(language: str, revision: str) -> Iterator[WikiArticle]:
    _ec("wikipedia")
    for i in range(4):
        yield WikiArticle(f"w{i}", f"<b>article</b> number {i}")


# ── audio ───────────────────────────────────────────────────────────────────────


def normalize(audio: Audio, sample_rate: int, channels: int) -> Audio:
    _ec("normalize")
    a = from_row(Audio, audio)
    return Audio(_file(f"norm:{_digest(a)}:{sample_rate}:{channels}"), sample_rate, channels, a.frames)


class Diarizer:
    def __init__(self, model: Model):
        self.model = model

    def __call__(self, audio: list[Audio]) -> list[list[Turn]]:
        _ec("Diarizer", len(audio))
        out = []
        for a in audio:
            seconds = from_row(Audio, a).duration
            out.append([Turn("A", 0.0, seconds / 2), Turn("B", seconds / 2, seconds)])
        return out


def cut(
    parent_id: str, audio: Audio, words: list[Word], turns: list[Turn], min_seconds: float, max_seconds: float
) -> Iterator[Part]:
    _ec("cut")
    for i, t in enumerate(turns):
        t = from_row(Turn, t)
        seconds = min(t.end - t.start, max_seconds)
        yield Part(
            f"{parent_id}:{i}",
            parent_id,
            f"{parent_id}:{t.speaker}",
            t.start,
            t.start + seconds,
            seconds,
            _audio(f"part:{_digest(audio)}:{i}", seconds),
        )


class Denoiser:
    def __init__(self, model: Model):
        self.model = model

    def __call__(self, audio: list[Audio]) -> list[Audio]:
        _ec("Denoiser", len(audio))
        return [_audio(f"clean:{_digest(a)}", from_row(Audio, a).duration) for a in audio]


def prosody(audio: Audio) -> Prosody:
    _ec("prosody")
    x = int(_digest(audio), 16) % 100 / 100
    return Prosody(7 + x, 0.1, 6.5, 7.5, 0.6, -20 - x, 3.0, 1.5, 0.3, 4.0, 0.2, 0.05)


# ── ASR, quality, prompts ───────────────────────────────────────────────────────


class Transcriber:
    def __init__(self, model: Model, language: str):
        self.model = model

    def __call__(self, audio: list[Audio]) -> list[Transcript]:
        _ec(f"Transcriber:{self.model.location}", len(audio))
        out = []
        for a in audio:
            words = ["hello", "there", _digest(a)]
            out.append(
                Transcript(
                    " ".join(words), [Word(w, i * 0.5, i * 0.5 + 0.4) for i, w in enumerate(words)], 0.9
                )
            )
        return out


def features(audio: list[Audio], model: Model) -> list:
    _ec("features", len(audio))
    return [_file(f"feat:{_digest(a)}") for a in audio]


class MOS:
    def __init__(self, model: Model):
        self.model = model

    def __call__(self, audio: list[Audio]) -> list[float]:
        _ec("MOS", len(audio))
        return [4.0 + int(_digest(a), 16) % 10 / 10 for a in audio]


class Classifier:
    def __init__(self, model: Checkpoint | Model):
        self.model = model

    def __call__(self, audio: list[Audio]) -> list[Labels]:
        _ec("Classifier", len(audio))
        return [Labels(["neutral"], [0.9]) for _ in audio]


class Processor:
    def __init__(self, model: Model, instruction: str, seed: int):
        self.model = model

    def __call__(
        self, hypotheses: list[list[str]], style: list[Labels], voice: list[Labels], language: str
    ) -> list[Processed]:
        _ec("Processor", len(hypotheses))
        out = []
        for h, s, v in zip(hypotheses, style, voice, strict=True):
            s, v = from_row(Labels, s), from_row(Labels, v)
            out.append(Processed(h[0], f"{s.labels[0]} style", f"{v.labels[0]} voice"))
        return out


# ── G2P ─────────────────────────────────────────────────────────────────────────


def espeak(text: str, language: str) -> list[str]:
    _ec("espeak")
    return [c for c in text if c.isalpha()]


class Phonemizer:
    def __init__(self, model: Checkpoint, language: str):
        self.model = from_row(Checkpoint, model)

    def __call__(self, text: list[str]) -> list[list[str]]:
        _ec("Phonemizer", len(text))
        return [[c for c in t if c.isalpha()] for t in text]


# ── trainers ────────────────────────────────────────────────────────────────────

EVERY = 2


def _fit(name: str, examples: Iterable, initial: Checkpoint, steps: int, validation: Iterable | None = None):
    """A toy trainer: one step per example over passes until `steps`; yields Metric and a
    Checkpoint every EVERY steps; returns the final Checkpoint. The weights are a digest of
    the rows trained on, so a model depends on its data."""
    _ec(f"{name}:call")
    initial = from_row(Checkpoint, initial)
    # Without optimizer state (a finetune from weights) training starts at step 0.
    step = initial.step if initial.state is not None else 0
    seen = hashlib.sha256(str(initial.model.location).encode())
    ids: set[str] = set()
    while step < steps:
        progressed = False
        for row in examples:
            row = dict(row)
            ids.add(str(row.get("id", row.get("_id"))))
            seen.update(str(row.get("id", "")).encode())
            step += 1
            progressed = True
            yield Metric(step, "loss", 1 / step)
            if step % EVERY == 0:
                if validation is not None:
                    yield Metric(step, "validation_rows", float(len(_rows(validation))))
                yield _checkpoint(initial, seen.hexdigest()[:16], step)
            if step >= steps:
                break
        if not progressed:
            break
    _ec(f"{name}:rows", len(ids))
    return _checkpoint(initial, seen.hexdigest()[:16], step)


def _checkpoint(initial: Checkpoint, weights: str, step: int) -> Checkpoint:
    model = Model(initial.model.backend, weights, None, initial.model.config)
    return Checkpoint(model, _file(f"state:{weights}:{step}"), step)


def train_voice(examples, initial_checkpoint: Checkpoint, learning_rate: float, steps: int, seed: int):
    return (yield from _fit("train_voice", examples, initial_checkpoint, steps))


def train_style(examples, initial_checkpoint: Checkpoint, learning_rate: float, steps: int, seed: int):
    return (yield from _fit("train_style", examples, initial_checkpoint, steps))


def train_supervised(examples, initial_checkpoint: Checkpoint, learning_rate: float, steps: int, seed: int):
    return (yield from _fit("train_supervised", examples, initial_checkpoint, steps))


def train_rl(examples, initial_checkpoint: Checkpoint, reward, learning_rate: float, steps: int, seed: int):
    return (yield from _fit("train_rl", examples, initial_checkpoint, steps))


def tts(examples, validation, initial_checkpoint: Checkpoint, learning_rate: float, steps: int, seed: int):
    return (yield from _fit("tts", examples, initial_checkpoint, steps, validation))


def asr(examples, validation, initial_checkpoint: Checkpoint, learning_rate: float, steps: int, seed: int):
    return (yield from _fit("asr", examples, initial_checkpoint, steps, validation))


def evaluate_tts(model: Checkpoint, examples) -> Evaluation:
    model = from_row(Checkpoint, model)
    n = len(_rows(examples))
    _ec("evaluate_tts")
    return Evaluation(
        [Metric(model.step, "mcd", 1 / (1 + model.step))], _file(f"tts-report:{model.step}:{n}")
    )


def evaluate_asr(model: Checkpoint, examples) -> Evaluation:
    model = from_row(Checkpoint, model)
    n = len(_rows(examples))
    _ec("evaluate_asr")
    wer = 1 / (1 + model.step)
    return Evaluation(
        [Metric(model.step, "wer", wer), Metric(model.step, "cer", wer / 2)], _file(f"asr:{model.step}:{n}")
    )


def export_asr(checkpoint: Checkpoint, format: str) -> Model:
    checkpoint = from_row(Checkpoint, checkpoint)
    _ec("export_asr")
    return Model(format, str(_file(f"export:{checkpoint.model.location}")))


PATCHES = {
    "sources": ["search", "channel_videos", "youtube_audio", "hf_rows", "wikipedia"],
    "audio": ["normalize", "Diarizer", "cut", "Denoiser", "prosody"],
    "asr": ["Transcriber", "features"],
    "quality": ["MOS", "Classifier", "train_voice", "train_style"],
    "prompts": ["Processor"],
    "g2p": ["espeak", "Phonemizer", "train_supervised", "train_rl"],
    "training": ["tts", "asr", "evaluate_tts", "evaluate_asr", "export_asr"],
}
