"""sanoTTS Amy: a 1.46M-parameter pure-NumPy voice distilled from Piper's `en_US-amy-medium`,
22.05 kHz, English only (no Polish), GPL-3.0.

One fixed voice, no cloning. Loads weights strictly from local `model_dir` (and optional
`checkpoint`) with zero downloads, and runs true batched `(B, C, T)` NumPy inference
(length-sorted, padded, masked across duration, acoustic, and piperlite decoder stages) with
exact numerical parity to `sanotts.models`.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Literal

from ...audio.wav import encode_wav_bytes
from ...common.synthesis import Synthesis
from .sanotts_amy_network import (
    _acoustic_forward_batched,
    _decoder_forward_batched,
    _duration_forward_batched,
)

PACKAGE = "amy-en-1p46m"
SanoPrecision = Literal["fp32"]


def load_sanotts_synthesizer(
    model_dir: Path,
    package: str,
    index_name: str,
    weights_override: dict[str, object] | None,
):
    """Build a `sanotts.Synthesizer` from a local model directory without leaving temp dirs open."""
    import sanotts

    voice_dir = model_dir / package if (model_dir / package).is_dir() else model_dir
    if not voice_dir.is_dir():
        raise FileNotFoundError(f"sanoTTS voice directory not found: {voice_dir}")
    if weights_override is None:
        return sanotts.Synthesizer(voice_dir=voice_dir), None

    with tempfile.TemporaryDirectory() as tmpdir:
        folder = Path(tmpdir)
        for file in voice_dir.iterdir():
            if file.name != index_name:
                (folder / file.name).symlink_to(file)
        manifest = json.loads((voice_dir / index_name).read_text(encoding="utf-8")) | weights_override
        (folder / index_name).write_text(json.dumps(manifest), encoding="utf-8")
        # Synthesizer eagerly loads all tensors & phoneme tables into RAM during __init__.
        return sanotts.Synthesizer(voice_dir=folder), None


class SanoTTSAmy:
    """Stateful batched sanoTTS Amy CPU/NumPy op."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: SanoPrecision = "fp32",
        duration_length_scale: float | None = None,
    ) -> None:
        if precision != "fp32":
            raise ValueError(
                f"sanoTTS Amy is a pure-NumPy float32 CPU model and does not support precision {precision!r}; "
                "expected 'fp32'"
            )
        if duration_length_scale is not None and duration_length_scale <= 0.0:
            raise ValueError(f"duration_length_scale must be positive, got {duration_length_scale!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"sanoTTS checkpoint not found: {self.checkpoint}")
        self.precision: SanoPrecision = precision
        self.duration_length_scale = None if duration_length_scale is None else float(duration_length_scale)
        self._model = None

    def _load(self):
        if self._model is not None:
            return self._model
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"sanoTTS checkpoint not found: {self.checkpoint}")
        weights: dict[str, object] | None = (
            {
                "weights_file": str(self.checkpoint),
                "weights_size_bytes": -1,
                "weights_sha256": None,
            }
            if self.checkpoint is not None
            else None
        )
        self._model, _ = load_sanotts_synthesizer(self.model_dir, PACKAGE, "manifest.json", weights)
        return self._model

    def _phonemize_row(self, model, text: str):
        from sanotts import frontend

        if model.piperlite_g2p in ("lexicon", "indo"):
            from sanotts import piper_g2p

            try:
                ids, _ = piper_g2p.text_to_phoneme_ids(
                    text,
                    model.phoneme_table,
                    path="indo" if model.piperlite_g2p == "indo" else "lexicon",
                )
                return ids
            except piper_g2p.PiperG2PError as exc:
                if exc.kind != "language":
                    raise
                return frontend.text_to_phoneme_ids(text, model.phoneme_table)
        return frontend.text_to_phoneme_ids(text, model.phoneme_table)

    def __call__(
        self,
        text: list[str],
        language: list[str],
    ) -> list[bytes]:
        if len(text) != len(language):
            raise ValueError(f"Mismatched batch lengths: text={len(text)}, language={len(language)}")
        if not text:
            return []
        for lang in language:
            if lang != "en":
                raise ValueError(f"sanoTTS Amy speaks English only, not {lang!r}")

        model = self._load()
        scale = (
            self.duration_length_scale
            if self.duration_length_scale is not None
            else float(model.pack.duration_length_scale)
        )
        id_list = [self._phonemize_row(model, item_text) for item_text in text]

        # Sort by phoneme length to minimize padding waste across batched convolutions.
        ordered = sorted(range(len(text)), key=lambda i: int(id_list[i].shape[0]))
        sorted_ids = [id_list[i] for i in ordered]

        sorted_durs = _duration_forward_batched(
            model._duration_tensors,
            model._duration_config,
            sorted_ids,
            length_scale=scale,
        )
        latent, frame_lens = _acoustic_forward_batched(
            model._acoustic_tensors, model._acoustic_config, sorted_ids, sorted_durs
        )
        sorted_wavs = _decoder_forward_batched(
            model._decoder_tensors, model._decoder_config, latent, frame_lens
        )

        sample_rate = int(model.sample_rate)
        outputs: list[bytes | None] = [None] * len(text)
        for batch_idx, wav in enumerate(sorted_wavs):
            outputs[ordered[batch_idx]] = encode_wav_bytes(wav, sample_rate)
        return [out for out in outputs if out is not None]


class SanoTTSAmySynthesis(Synthesis):
    def __init__(self):
        super().__init__(SanoTTSAmy)

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
        )
