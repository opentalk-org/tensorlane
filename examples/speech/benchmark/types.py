"""The callable benchmark interface and JSON result schema."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, NotRequired, TypeAlias, TypedDict, TypeVar

from numpy.typing import ArrayLike

Language: TypeAlias = Literal["pl", "en"]
Suite: TypeAlias = Literal["full", "smoke", "length"]
Group: TypeAlias = Literal["acoustic", "asr", "voice", "utmos", "pesq", "events", "artifacts"]
JSONValue: TypeAlias = None | bool | int | float | str | list["JSONValue"] | dict[str, "JSONValue"]


class PairedAudio(TypedDict):
    path: str
    spoken_text: str
    kind: Literal["codec", "aligned"]


@dataclass(frozen=True)
class Reference:
    id: str
    audio: str | Path
    text: str


@dataclass(frozen=True)
class Voice:
    id: str = "default"
    name: str | None = None
    languages: tuple[Language, ...] = ("pl", "en")
    reference_audio: str | Path | None = None
    reference_text: str | None = None
    kind: Literal["ordinary", "character"] = "ordinary"
    parameters: dict[str, JSONValue] = field(default_factory=dict)
    paired_audio: dict[str, PairedAudio] = field(default_factory=dict)
    references: tuple[Reference, ...] = ()


@dataclass(frozen=True)
class SynthesisRequest:
    text: str
    language: Language
    voice: Voice
    seed: int
    case_id: str
    style: str = "neutral"


@dataclass(frozen=True)
class Audio:
    samples: ArrayLike
    sample_rate: int


AudioOutput: TypeAlias = Audio | tuple[ArrayLike, int] | str | Path
ModelT = TypeVar("ModelT")
SynthFn: TypeAlias = Callable[[ModelT, SynthesisRequest], AudioOutput]


@dataclass(frozen=True)
class Adapter:
    """How the benchmark runs the rows of `mv_checkpoints` with one `name`. `synthesize`
    gets `spec`; a row with a `blob` gives a dict `spec` that file's path as "checkpoint".
    `env` is the locked uv environment synthesis runs in on a cluster, in `processes`
    worker processes, and `revision` names the published weights of a row without a `blob`."""

    synthesize: SynthFn
    spec: object = None
    env: str | None = None
    languages: tuple[Language, ...] = ("pl", "en")
    revision: str | None = None
    processes: int = 1


class GenerationLimitError(RuntimeError):
    """The model exhausted its output budget without reaching its stop condition."""


@dataclass(frozen=True)
class Evaluation:
    cluster: str | None = None
    groups: tuple[Group, ...] = ("acoustic", "asr", "voice", "utmos", "pesq", "events", "artifacts")
    device: Literal["cpu", "cuda"] = "cpu"
    threads: int = 4
    seed: int = 17
    asr_model: str = "nvidia/parakeet-tdt-0.6b-v3"
    asr_revision: str = "541d1f99c6b0c3cd0b11a95167540bb8edefd82b"
    events_model: str = "MIT/ast-finetuned-audioset-10-10-0.4593"
    events_revision: str = "f826b80d28226b62986cc218e5cec390b1096902"
    artifact_revision: str = "7ec4cf937514dd3f8860b21e66fabd8ca87a168572675ef8d979c4c4ad2e805c"
    speaker_model: str = "Wespeaker/wespeaker-voxceleb-resnet34-LM"
    speaker_revision: str = "f0c48c298fd835726c27956a5d617bad7115627e"
    utmos_checkpoint: str | None = None
    utmos_repetitions: int = 2
    espeak_library: str | None = None
    max_audio_s: float = 90
    worker_env: str | None = None


class Metrics(TypedDict):
    duration_s: float | None
    expressiveness: float | None
    utmosv2: float | None
    phonemes_per_second: float | None
    voice_similarity: float | None
    pesq: float | None
    f0_mean_hz: float | None
    f0_std_hz: float | None
    dot_duration_mean_s: float | None
    dot_duration_std_s: float | None
    comma_duration_mean_s: float | None
    comma_duration_std_s: float | None
    energy_mean_dbfs: float | None
    energy_std_dbfs: float | None
    voiced_fraction: float | None
    unvoiced_fraction: float | None
    voiced_energy_mean_dbfs: float | None
    voiced_energy_std_dbfs: float | None
    unvoiced_energy_mean_dbfs: float | None
    unvoiced_energy_std_dbfs: float | None
    wer: float | None
    cer: float | None
    speaker_drift: float | None
    clipping_ratio: float | None


class Review(TypedDict):
    wrong_speaker: bool | None
    tempo_changes: bool | None
    punctuation_ignored: bool | None
    intonation_ignored: bool | None
    hallucinated_vocalizations: bool | None
    inconsistent_generations: bool | None
    expressiveness: NotRequired[int | None]


class Measurement(TypedDict):
    status: Literal["ok", "error", "not_applicable", "skipped"]
    metrics: dict[str, float | None]
    details: dict[str, JSONValue]


class Sample(TypedDict):
    id: str
    model: str
    speaker: str
    speaker_kind: str
    case_id: str
    category: str
    language: Language
    text: str
    spoken_text: str
    spoken_references: list[str]
    text_length: int
    style: str
    expected_expression: str
    seed: int
    repeat: int
    status: Literal["ok", "error"]
    error: str | None
    audio: str
    sample_rate: int | None
    num_samples: int | None
    metrics: Metrics
    measurements: dict[str, Measurement]
    review: Review
    elapsed_s: float
    length_target: NotRequired[int]
    text_family: NotRequired[str]
    conditioning: NotRequired[dict[str, JSONValue]]
    reference_id: NotRequired[str]
    criteria: NotRequired[dict[str, JSONValue]]


class Stability(TypedDict):
    model: str
    speaker: str
    case_id: str
    generations: int
    duration_cv: float | None
    voice_similarity_mean: float | None
    voice_similarity_min: float | None


class GateIssue(TypedDict):
    id: str
    gate: str


class Statistic(TypedDict):
    mean: float
    std: float
    n: int


class Aggregate(TypedDict):
    language: Language
    speaker: str
    metrics: dict[str, Statistic | None]


class ModelSummary(TypedDict):
    status: Literal["pending", "pass", "disqualified"]
    failures: list[GateIssue]
    pending: list[GateIssue]
    measurement_errors: int
    quality_status: Literal["pending", "complete"]
    metric_coverage: dict[str, int]
    aggregates: list[Aggregate]
    automatic_status: NotRequired[Literal["pending", "pass", "disqualified"]]


class Run(TypedDict):
    framework: Literal["fieldgraph"]
    job_id: str
    store: str
    table: str
    suite: Suite
    languages: list[Language]
    models: list[str]
    model_specs: dict[str, dict[str, JSONValue]]
    speakers: list[dict[str, JSONValue]]
    repeats: int
    seed: int
    samples: int
    elapsed_s: float
    measurement_groups: list[Group]
    corpus: dict[str, JSONValue]
    evaluation: dict[str, JSONValue]
    length_design: NotRequired[dict[str, JSONValue]]
    source_jobs: NotRequired[list[str]]


class BenchmarkResult(TypedDict):
    run: Run
    models: dict[str, ModelSummary]
    samples: list[Sample]
    generation_stability: list[Stability]
    reference_metrics: NotRequired[dict[str, JSONValue]]
    voice_ranking: NotRequired[list[dict[str, JSONValue]]]
    calibration: NotRequired[dict[str, JSONValue]]


@dataclass
class GeneratedAudio:
    audio: Path
    status: str
    error: str | None
    elapsed_s: float
    sample_rate: int | None = None
    num_samples: int | None = None
    duration_s: float | None = None
    clipping_ratio: float | None = None
    energy_mean_dbfs: float | None = None
    energy_std_dbfs: float | None = None


@dataclass
class Word:
    """A normalized transcript word. `source` is the index of the transcript's first
    whitespace-separated word it comes from, `span` how many of them it covers."""

    word: str
    start: float
    end: float
    probability: float | None = None
    source: int | None = None
    span: int = 1


@dataclass
class WordMark:
    """A word error at one whitespace-separated word of the transcript (or, with `word`
    equal to their count, at its end). `expected` is None for a correct word, the
    reference words it replaces, or "" for a word the reference lacks; `missing` holds
    the reference words absent before it."""

    word: int
    expected: str | None
    missing: list[str]


@dataclass
class Token:
    token: str
    start: float
    end: float


@dataclass
class Transcript:
    status: str
    text: str | None = None
    tokens: list[Token] | None = None


@dataclass
class Interval:
    start_s: float
    end_s: float


@dataclass
class SignalTrack:
    """JDC pitch (None: unvoiced) and RMS energy per hop, and the non-silent intervals."""

    status: str
    hop_s: float | None = None
    f0_hz: list[float | None] | None = None
    energy_db: list[float] | None = None
    speech: list[Interval] | None = None


@dataclass
class WindowEmbedding:
    start_s: float
    embedding: list[float]


@dataclass
class SpeakerEmbeddings:
    status: str
    embedding: list[float] | None = None
    windows: list[WindowEmbedding] | None = None
    reference: list[float] | None = None
    provider: str | None = None


@dataclass
class AudioEvent:
    label: str
    start_s: float
    end_s: float
    score: float


@dataclass
class EventScores:
    status: str
    events: list[AudioEvent] | None = None


@dataclass
class NisqaScores:
    status: str
    mos: float | None = None
    noisiness: float | None = None
    discontinuity: float | None = None
    coloration: float | None = None
    loudness: float | None = None
    checkpoint_sha256: str | None = None


@dataclass
class PhonemePosteriors:
    """CTC log-probabilities, frames x vocabulary, as a float16 .npy file."""

    status: str
    log_probs: Path | None = None
    blank: int | None = None
    vocabulary: list[str] | None = None
    model: str | None = None
    revision: str | None = None


@dataclass
class WordPhones:
    """A word's phones per accent, space-separated; the first accent is the primary one."""

    word: str
    variants: list[str]


@dataclass
class Phonemes:
    sentence: str
    words: list[WordPhones]


@dataclass
class Window:
    start_s: float
    similarity: float


@dataclass
class Pause:
    kind: str
    after: str
    duration_s: float


@dataclass
class ScoreRow:
    status: str
    error: str | None = None
    reason: str | None = None
    duration_s: float | None = None
    expressiveness: float | None = None
    utmosv2: float | None = None
    phonemes_per_second: float | None = None
    voice_similarity: float | None = None
    pesq: float | None = None
    f0_mean_hz: float | None = None
    f0_std_hz: float | None = None
    dot_duration_mean_s: float | None = None
    dot_duration_std_s: float | None = None
    comma_duration_mean_s: float | None = None
    comma_duration_std_s: float | None = None
    energy_mean_dbfs: float | None = None
    energy_std_dbfs: float | None = None
    voiced_fraction: float | None = None
    unvoiced_fraction: float | None = None
    voiced_energy_mean_dbfs: float | None = None
    voiced_energy_std_dbfs: float | None = None
    unvoiced_energy_mean_dbfs: float | None = None
    unvoiced_energy_std_dbfs: float | None = None
    wer: float | None = None
    cer: float | None = None
    speaker_drift: float | None = None
    clipping_ratio: float | None = None
    vocalization_score: float | None = None
    vocalization_label: str | None = None
    audio_events: list[AudioEvent] | None = None
    nisqa_mos: float | None = None
    nisqa_noisiness: float | None = None
    nisqa_discontinuity: float | None = None
    nisqa_coloration: float | None = None
    nisqa_loudness: float | None = None
    click_prominence: float | None = None
    artifact_checkpoint_sha256: str | None = None
    normalized_hypothesis: str | None = None
    alignment_coverage: float | None = None
    hypothesis: str | None = None
    reference: str | None = None
    accepted_references: list[str] | None = None
    phonemes: str | None = None
    speech_duration_s: float | None = None
    f0_hop_s: float | None = None
    f0_hz: list[float | None] | None = None
    method: str | None = None
    pause_method: str | None = None
    reference_similarity: str | None = None
    phoneme_count: int | None = None
    word_errors: int | None = None
    char_errors: int | None = None
    reference_words: int | None = None
    reference_chars: int | None = None
    embedding: list[float] | None = None
    words: list[Word] | None = None
    word_marks: list[WordMark] | None = None
    windows: list[Window] | None = None
    punctuation_events: list[Pause] | None = None
