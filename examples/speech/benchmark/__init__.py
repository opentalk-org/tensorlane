"""TTS benchmarks with a callable synthesis adapter and Fieldgraph execution."""

from .render import render_benchmark
from .run import run_benchmark
from .types import (
    Audio,
    BenchmarkResult,
    Evaluation,
    GenerationLimitError,
    Reference,
    SynthesisRequest,
    Voice,
)
from .voices import load_voices

__all__ = [
    "Audio",
    "BenchmarkResult",
    "Evaluation",
    "GenerationLimitError",
    "Reference",
    "SynthesisRequest",
    "Voice",
    "render_benchmark",
    "run_benchmark",
    "load_voices",
]
