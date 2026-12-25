"""LongCat-AudioDiT 3.5B: Meituan's 3.83B flow-matching transformer over waveform latents,
Chinese and English, no Polish, MIT. Uses the LongCat-AudioDiT architecture without reference
cloning (speaks in its built-in voice distribution).
"""

from __future__ import annotations

from pathlib import Path

from ....common.runtime import GenerationLimitError, gpu_inference_guard
from .longcat_1b import (
    GuidanceMethod,
    LongCat1B,
    Precision,
    _validate_languages,
)


class LongCat3p5B(LongCat1B):
    """Stateful LongCat-AudioDiT 3.5B TTS op with batched ODE solving."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        tokenizer_dir: Path | None = None,
        precision: Precision = "bf16",
        steps: int = 16,
        cfg_strength: float = 4.0,
        guidance_method: GuidanceMethod = "cfg",
    ) -> None:
        super().__init__(
            model_dir=model_dir,
            checkpoint=checkpoint,
            tokenizer_dir=tokenizer_dir,
            precision=precision,
            steps=steps,
            cfg_strength=cfg_strength,
            guidance_method=guidance_method,
            max_cache_entries=0,
        )

    def __call__(
        self,
        text: list[str],
        language: list[str],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        _validate_languages(language, "LongCat3p5B")
        if self.model is None:
            self._load()
        assert self.model is not None and self.utils is not None and self._device is not None

        config = self.model.config
        rate, hop = int(config.sampling_rate), int(config.latent_hop)
        max_frames = int(config.max_wav_duration * rate // hop)
        utils = self.utils

        with gpu_inference_guard(self._device):
            norm_texts: list[str] = []
            total_frames: list[int] = []
            for item_text in text:
                norm_text = utils.normalize_text(item_text)
                seconds = utils.approx_duration_from_text(norm_text, max_duration=float("inf"))
                frames = int(seconds * rate // hop)
                if frames > max_frames:
                    raise GenerationLimitError("LongCat-AudioDiT 3.5B reached its generation limit")
                norm_texts.append(norm_text)
                total_frames.append(frames)

            return self._generate_batch(
                texts=norm_texts,
                total_frames=total_frames,
                seeds=seed,
                prompt_latents=None,
                prompt_frames=[0] * len(norm_texts),
            )
