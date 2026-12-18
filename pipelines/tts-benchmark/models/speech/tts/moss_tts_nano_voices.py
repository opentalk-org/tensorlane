# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [
#   "torch==2.11.0",
#   "torchaudio==2.11.0",
#   "transformers==4.57.1",
#   "sentencepiece>=0.1.99",
#   "numpy==2.5.4",
#   "scipy==1.18.1",
#   "einops==0.8.2",
#   "soundfile==0.14.0",
# ]
# [[tool.uv.index]]
# name = "pytorch-cpu"
# url = "https://download.pytorch.org/whl/cpu"
# explicit = true
# [tool.uv.sources]
# torch = { index = "pytorch-cpu" }
# torchaudio = { index = "pytorch-cpu" }
# ///
"""MOSS-TTS-Nano in its named voices: the 18 presets (6 Chinese, 5 English, 7 Japanese)
published as codec frames in `browser_poc_manifest.json`. `voice_id` selects a preset name
(e.g. `"Ava"`, `"Adam"`).
"""

from __future__ import annotations

import json
from pathlib import Path

from ...common.runtime import gpu_inference_guard
from ...common.synthesis import Synthesis
from .moss_tts_nano import (
    MossPrecision,
    MossTTSNano,
    _validate_languages,
)

VOICES_FILE = "browser_poc_manifest.json"
DEFAULT_VOICE = "Ava"


class MossTTSNanoVoices(MossTTSNano):
    """Stateful MOSS-TTS-Nano op using built-in preset voice codes loaded from `voices_manifest`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_dir: Path | None = None,
        voices_manifest: Path | None = None,
        precision: MossPrecision = "bf16",
        max_new_frames: int = 375,
        voice_clone_max_text_tokens: int = 75,
        text_temperature: float = 1.0,
        text_top_p: float = 1.0,
        text_top_k: int = 50,
        audio_temperature: float = 0.8,
        audio_top_p: float = 0.95,
        audio_top_k: int = 25,
        audio_repetition_penalty: float = 1.2,
        default_voice: str = DEFAULT_VOICE,
    ) -> None:
        if not default_voice or not default_voice.strip():
            raise ValueError("default_voice must be a non-empty string")
        super().__init__(
            model_dir=model_dir,
            checkpoint=checkpoint,
            codec_dir=codec_dir,
            precision=precision,
            max_new_frames=max_new_frames,
            voice_clone_max_text_tokens=voice_clone_max_text_tokens,
            text_temperature=text_temperature,
            text_top_p=text_top_p,
            text_top_k=text_top_k,
            audio_temperature=audio_temperature,
            audio_top_p=audio_top_p,
            audio_top_k=audio_top_k,
            audio_repetition_penalty=audio_repetition_penalty,
            max_cache_entries=0,
        )
        self.voices_manifest = None if voices_manifest is None else Path(voices_manifest)
        self.default_voice = default_voice
        self._voices: dict[str, object] | None = None

    def _load_voices(self) -> dict[str, object]:
        import torch

        if self._voices is not None:
            return self._voices
        manifest_path = (
            self.voices_manifest if self.voices_manifest is not None else self.model_dir / VOICES_FILE
        )
        if not manifest_path.is_file():
            raise FileNotFoundError(f"MOSS-TTS-Nano voices manifest not found: {manifest_path}")
        manifest = json.loads(manifest_path.read_text())
        self._voices = {
            voice["voice"]: torch.tensor(voice["prompt_audio_codes"], dtype=torch.long)
            for voice in manifest["builtin_voices"]
        }
        return self._voices

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"voice_id={len(voice_id)}, seed={len(seed)}"
            )
        if not text:
            return []
        _validate_languages(language)
        if self.model is None:
            self._load()

        voices = self._load_voices()
        model = self.model
        device = model.device
        with gpu_inference_guard(self._device):
            rows = []
            for i, (item_text, item_voice) in enumerate(zip(text, voice_id, strict=True)):
                name = item_voice or self.default_voice
                if name not in voices:
                    raise ValueError(f"MOSS-TTS-Nano has no voice named {name!r}")
                codes = voices[name].to(device)
                chunks = model._split_text_into_best_sentences(
                    self.tokenizer, item_text, self.voice_clone_max_text_tokens
                )
                chunks = chunks if len(chunks) > 1 else [item_text]
                for chunk in chunks:
                    rows.append(
                        (
                            i,
                            chunk,
                            *model.build_inference_input_ids(
                                chunk,
                                self.tokenizer,
                                "voice_clone",
                                None,
                                codes,
                                device,
                            ),
                        )
                    )
            return self._run_batch(rows, seed, len(text))


class MossTTSNanoVoicesSynthesis(Synthesis):
    def __init__(self):
        super().__init__(MossTTSNanoVoices)

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
            voice_id=voice_id,
            seed=seed,
        )
