"""MioTTS 0.6B: Aratako's 0.6B Qwen3 language model that writes MioCodec tokens, English and
Japanese, no Polish, Apache 2.0. Uses preset voice embeddings from `voices_dir` (or
`model_dir / "voices"`).
"""

from __future__ import annotations

from pathlib import Path

from ....common.runtime import Precision
from .miotts_01b import MioTTS01B

DEFAULT_VOICE = "default"


class MioTTS06B(MioTTS01B):
    """Stateful MioTTS 0.6B op with batched per-row-seeded LM + codec decode and preset voices."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_dir: Path | None = None,
        voices_dir: Path | None = None,
        precision: Precision = "bf16",
        temperature: float = 0.8,
        top_p: float = 1.0,
        max_new_tokens: int = 700,
        repetition_penalty: float = 1.0,
        default_voice: str = DEFAULT_VOICE,
        max_cache_entries: int = 64,
    ) -> None:
        if not default_voice or not default_voice.strip():
            raise ValueError("default_voice must be a non-empty string")
        super().__init__(
            model_dir=model_dir,
            checkpoint=checkpoint,
            codec_dir=codec_dir,
            voices_dir=voices_dir,
            precision=precision,
            temperature=temperature,
            top_p=top_p,
            max_new_tokens=max_new_tokens,
            repetition_penalty=repetition_penalty,
            max_cache_entries=max_cache_entries,
        )
        self.default_voice = default_voice

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(reference_audio) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"voice_id={len(voice_id)}, reference_audio={len(reference_audio)}, seed={len(seed)}"
            )
        resolved_voices: list[str | None] = [
            None if ref is not None else (v or self.default_voice)
            for v, ref in zip(voice_id, reference_audio, strict=True)
        ]
        return super().__call__(
            text=text,
            language=language,
            voice_id=resolved_voices,
            reference_audio=reference_audio,
            seed=seed,
        )
