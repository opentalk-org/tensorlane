"""Phonon 31M: Gradium's Pocket-TTS derivative on the compiled Rust `ptts` runtime (Apache 2.0).

Loads weights strictly from `model_dir` (and optional `checkpoint`) with zero runtime
downloads, enforces local voice and language validation (preventing `ptts` catalog
fetches), maps explicit `precision` to `ptts` `quant`, and caches `ptts.TTS` per language.
"""

from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes

WEIGHTS = "model.safetensors"
PhononPrecision = Literal["fp32", "int8", "int4"]
_QUANT_MAP: dict[str, str] = {
    "fp32": "f32",
    "int8": "q8_0",
    "int4": "q4_k",
}


class Phonon31M:
    """Stateful Phonon 31M op: offline local weights, validated voices/languages, explicit quant."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: PhononPrecision = "fp32",
        temperature: float = 0.3,
        default_voice: str = "default",
    ) -> None:
        if precision not in _QUANT_MAP:
            raise ValueError(f"Unsupported Phonon31M precision {precision!r}")
        if temperature < 0:
            raise ValueError(f"Phonon31M temperature must be non-negative, got {temperature!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: PhononPrecision = precision
        self.temperature = float(temperature)
        self.default_voice = default_voice
        self._load_dir: Path | None = None
        self._device: str | None = None
        self._quant: str | None = None
        self._models: dict[str, object] = {}
        self._tempdir: tempfile.TemporaryDirectory[str] | None = None

    def __del__(self) -> None:
        if self._tempdir is not None:
            self._tempdir.cleanup()

    def _init_runtime(self) -> None:
        import ptts

        if not self.model_dir.is_dir() or not (self.model_dir / "config.json").is_file():
            raise FileNotFoundError(f"Phonon31M model directory not found: {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Phonon31M checkpoint not found: {self.checkpoint}")

        quant = _QUANT_MAP[self.precision]
        available_quants = set(ptts.available_quants())
        if available_quants and quant not in available_quants:
            raise ValueError(
                f"Phonon31M quant {quant!r} (from precision={self.precision!r}) is not available; "
                f"supported: {sorted(available_quants)}"
            )

        self._device = "cuda" if "cuda" in ptts.available_devices() else "cpu"
        self._quant = quant

        load_dir = self.model_dir
        if self.checkpoint is not None:
            self._tempdir = tempfile.TemporaryDirectory(prefix="fg_phonon31m_")
            load_dir = Path(self._tempdir.name)
            for entry in self.model_dir.iterdir():
                target = self.checkpoint.resolve() if entry.name == WEIGHTS else entry.resolve()
                os.symlink(target, load_dir / entry.name)
            if not (load_dir / WEIGHTS).exists():
                os.symlink(self.checkpoint.resolve(), load_dir / WEIGHTS)
        self._load_dir = load_dir

    def _get_model(self, lang: str):
        if self._load_dir is None:
            self._init_runtime()
        lang_base = re.split(r"[-_]", lang.lower(), maxsplit=1)[0]
        if lang_base not in self._models:
            import ptts

            model = ptts.TTS(
                str(self._load_dir),
                device=self._device,
                quant=self._quant,
                lang=lang_base,
            )
            supported = [code.lower() for code in model.languages]
            if supported and lang_base not in supported:
                raise ValueError(f"Phonon31M checkpoint supports languages {supported}, not {lang!r}")
            self._models[lang_base] = model
        return self._models[lang_base]

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to Phonon31M must have equal length")
        if not text:
            return []
        if len(text) > 1:
            raise NotImplementedError("ptts exposes only single-item inference")

        model = self._get_model(language[0])
        chosen = voice_id[0] or self.default_voice
        if chosen != "default" and chosen not in model.voices:
            raise ValueError(f"Unknown local Phonon31M voice {chosen!r}")
        samples = model.synth(
            text[0],
            voice=None if chosen == "default" else chosen,
            seed=int(seed[0]),
            temperature=self.temperature,
        )
        return [encode_wav_bytes(samples, int(model.sample_rate))]
