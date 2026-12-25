"""Scylla's Band: a duration and flow-matching model on LiteRT (CPU), about 131M parameters,
English, Spanish, Italian, French, German and Vietnamese (no Polish), Apache 2.0.

Fourteen fixed voices, no cloning. Loads LiteRT ``.tflite`` graphs directly from ``model_dir``
(with optional ``checkpoint`` override for ``vector_estimator.tflite`` via an in-memory session
factory — zero ``/tmp`` symlink directories and zero runtime downloads).

Note on batching: every LiteRT ``.tflite`` graph in a Scylla's Band bundle is compiled with
fixed static ``batch=1`` bucket signatures (verified in ``scyllasband.litert.LiteRTSession``
and ``scyllasband.engine.Engine``), so LiteRT signature runners cannot accept ``batch > 1``.
Each request runs with its own isolated ``seed`` (``numpy.random.default_rng``) and bounded
CPU ``threads`` so parallel Fieldgraph workers never oversubscribe cores.
"""

from __future__ import annotations

import threading
from pathlib import Path

from ....audio.wav import encode_wav_bytes

BUNDLE = "litert"
WEIGHTS_REL = "vector_estimator.tflite"
SUPPORTED_SAMPLERS = frozenset({"heun", "euler"})


def _build_litert_factory(bundle_dir: Path, checkpoint: Path | None, threads: int):
    from ai_edge_litert.interpreter import Interpreter
    from scyllasband.litert import LiteRTSession

    interpreters: dict[str, object] = {}
    lock = threading.Lock()

    def factory(name: str, spec):
        artifact = spec["artifacts"][BUNDLE]
        rel = str(artifact["path"])
        resolved = checkpoint if (checkpoint is not None and rel == WEIGHTS_REL) else (bundle_dir / rel)
        if not resolved.is_file():
            raise FileNotFoundError(f"Scylla's Band LiteRT graph {name!r} not found at {resolved}")
        key = str(resolved)
        with lock:
            if key not in interpreters:
                interpreters[key] = Interpreter(model_path=key, num_threads=threads)
        return LiteRTSession(
            interpreters[key],
            str(artifact.get("signature") or "serving_default"),
            list(spec["inputs"]),
        )

    return factory


class ScyllasBand:
    """Stateful Scylla's Band LiteRT op with zero-``/tmp`` loading and per-row seeding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        default_voice: str = "tuesday",
        steps: int | None = None,
        sampler: str | None = None,
        temperature: float = 1.0,
        speed: float = 1.0,
        threads: int = 1,
    ) -> None:
        if steps is not None and int(steps) <= 0:
            raise ValueError(f"Scylla's Band steps must be positive, got {steps!r}")
        if sampler is not None and sampler.lower() not in SUPPORTED_SAMPLERS:
            raise ValueError(
                f"Unsupported Scylla's Band sampler {sampler!r}; expected one of {sorted(SUPPORTED_SAMPLERS)}"
            )
        if float(temperature) < 0.0:
            raise ValueError(f"Scylla's Band temperature must be non-negative, got {temperature!r}")
        if float(speed) <= 0.0:
            raise ValueError(f"Scylla's Band speed must be positive, got {speed!r}")
        if int(threads) <= 0:
            raise ValueError(f"Scylla's Band threads must be positive, got {threads!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.default_voice = default_voice
        self.steps = int(steps) if steps is not None else None
        self.sampler = sampler.lower() if sampler is not None else None
        self.temperature = float(temperature)
        self.speed = float(speed)
        self.threads = int(threads)
        self._model = None

    def _load(self):
        if self._model is not None:
            return self._model
        from scyllasband.contract import validate_bundle_layout
        from scyllasband.engine import Engine
        from scyllasband.runtime import ScyllasBandRuntime

        bundle = self.model_dir / BUNDLE if (self.model_dir / BUNDLE).is_dir() else self.model_dir
        if not (bundle / "manifest.json").is_file():
            raise FileNotFoundError(f"Scylla's Band manifest.json not found in {bundle}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Scylla's Band checkpoint not found at {self.checkpoint}")
        if self.checkpoint is None:
            validate_bundle_layout(bundle)

        factory = _build_litert_factory(bundle, self.checkpoint, self.threads)
        engine = Engine(bundle, backend=BUNDLE, threads=self.threads, session_factory=factory)
        self._model = ScyllasBandRuntime(engine, bundle_dir=bundle, backend=BUNDLE)
        return self._model

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if len(text) > 1:
            raise NotImplementedError("Scylla LiteRT exposes only single-item inference")
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to ScyllasBand must have the same length")

        import scyllasband

        model = self._load()
        voice = voice_id[0] or self.default_voice
        request = scyllasband.SynthesisRequest(
            text[0],
            voice,
            language=model.resolve_language_for_voice(voice, language[0]),
            seed=int(seed[0]),
            steps=self.steps,
            sampler=self.sampler,
            temperature=self.temperature,
            speed=self.speed,
        )
        result = model.synthesize(request)
        return [encode_wav_bytes(result.audio, int(result.sample_rate))]
