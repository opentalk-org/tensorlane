"""Shared wire schemas; these could also be independently published.

Domain types belong to this library, not to the framework that runs it. Ordinary frozen dataclasses: their
fields become columns. Path fields are files; a graph runtime stores them as blobs and hands
nodes local Paths again. A row read back from a table may arrive as a dict; `from_row`
rebuilds the dataclass.
"""
from dataclasses import dataclass, field, fields, is_dataclass
from pathlib import Path


@dataclass(frozen=True)
class Audio:
    data: Path
    sample_rate: int
    channels: int
    frames: int

    @property
    def duration(self) -> float:
        return self.frames / self.sample_rate


@dataclass(frozen=True)
class Model:
    backend: str
    location: str | Path
    revision: str | None = None
    config: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Checkpoint:
    model: Model
    state: Path | None = None       # optimizer/RNG/data-buffer state; None = start from weights
    step: int = 0


@dataclass(frozen=True)
class SearchHit:
    channel_id: str


@dataclass(frozen=True)
class Video:
    id: str
    channel_id: str
    title: str
    description: str
    duration: float
    revision: str


@dataclass(frozen=True)
class Recording:
    id: str
    source: str
    source_revision: str
    source_group: str
    audio: Audio
    supplied_text: str | None
    supplied_speaker: str | None
    extra: dict[str, str] = field(default_factory=dict)   # remaining source columns


@dataclass(frozen=True)
class Word:
    text: str
    start: float
    end: float


@dataclass(frozen=True)
class Transcript:
    text: str
    words: list[Word]
    confidence: float | None


@dataclass(frozen=True)
class Turn:
    speaker: str
    start: float
    end: float


@dataclass(frozen=True)
class Part:
    id: str
    parent_id: str
    speaker_id: str
    start: float
    end: float
    duration: float
    audio: Audio


@dataclass(frozen=True)
class Prosody:
    """Utterance-level F0, energy and spectral statistics (audio.prosody)."""
    f0_mean: float          # log2 Hz over voiced frames; 0 when nothing is voiced
    f0_std: float
    f0_low: float           # 10th percentile, log2 Hz
    f0_high: float          # 90th percentile, log2 Hz
    voiced_fraction: float
    energy_mean: float      # dB
    energy_std: float
    centroid_mean: float    # spectral centroid, kHz
    centroid_std: float
    rolloff_mean: float     # 85% rolloff, kHz
    flatness_mean: float
    zero_crossing_rate: float

    def vector(self) -> list[float]:
        return [getattr(self, f.name) for f in fields(self)]


@dataclass(frozen=True)
class LabeledVoice:
    """One labeled HF example for classifier training; unknown labels are None."""
    audio: Audio
    emotion: str | None
    speaker: str | None
    age: str | None
    gender: str | None


@dataclass(frozen=True)
class Labels:
    labels: list[str]
    probabilities: list[float]


@dataclass(frozen=True)
class Processed:
    transcript: str
    style_prompt: str
    voice_prompt: str


@dataclass(frozen=True)
class WikiArticle:
    id: str
    text: str


@dataclass(frozen=True)
class G2PExample:
    id: str
    text: str
    phonemes: list[str]


@dataclass(frozen=True)
class RLExample:
    id: str
    text: str
    audio: Audio


@dataclass(frozen=True)
class ASRExample:
    id: str
    audio: Audio
    text: str


@dataclass(frozen=True)
class TTSExample:
    id: str
    audio: Audio
    phonemes: list[str]
    speaker: str
    style_prompt: str
    voice_prompt: str


@dataclass(frozen=True)
class Metric:
    step: int
    name: str
    value: float


@dataclass(frozen=True)
class Evaluation:
    metrics: list[Metric]
    report: Path


@dataclass(frozen=True)
class Used:
    """Per-key totals of a quota (training.speaker_budget); its resume state."""
    seconds: dict[str, float]


def from_row(cls, value):
    """Rebuild a dataclass from a row/struct read back as a dict; pass instances through."""
    if value is None or isinstance(value, cls):
        return value
    if not is_dataclass(cls) or not isinstance(value, dict):
        raise TypeError(f"Cannot build {cls.__name__} from {type(value).__name__}")
    values = {f.name: value[f.name] for f in fields(cls) if f.name in value}
    if cls is Audio:
        values["data"] = Path(values["data"])
    if cls is Checkpoint:
        values["model"] = from_row(Model, values["model"])
        values["state"] = Path(values["state"]) if values.get("state") else None
    if cls is Transcript:
        values["words"] = [from_row(Word, w) for w in values["words"]]
    if isinstance(values.get("audio"), dict):
        values["audio"] = from_row(Audio, values["audio"])
    return cls(**values)
