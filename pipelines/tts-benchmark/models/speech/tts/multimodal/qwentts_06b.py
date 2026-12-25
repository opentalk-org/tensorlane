"""Qwen3-TTS 0.6B CustomVoice: Alibaba's codec language model with nine preset speakers,
0.6B parameters, 10 languages (Chinese, English, Japanese, Korean, German, French, Russian,
Portuguese, Spanish, Italian; no Polish), Apache 2.0.

Fixed voices via `voice_id`. Loads weights strictly from local `model_dir` (and optional
`speech_tokenizer_dir` / `checkpoint`) with `local_files_only=True`, casts weights on CPU
before moving to CUDA, and runs true batched left-padded Talker + CodePredictor decoding with
per-row `torch.Generator` seeds and batched speech-tokenizer decoding.
"""

from __future__ import annotations

from pathlib import Path

from ....common.runtime import gpu_inference_guard
from .qwen_generation import batched_generate_qwen3_tts
from .qwentts_17b import (
    LANGUAGES,
    QwenPrecision,
    load_qwen3_tts_local,
    validate_qwen_init_params,
)

DEFAULT_VOICE = "ryan"


class QwenTTS06B:
    """Stateful batched Qwen3-TTS 0.6B CustomVoice op."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        speech_tokenizer_dir: Path | None = None,
        precision: QwenPrecision = "bf16",
        do_sample: bool = True,
        top_k: int = 50,
        top_p: float = 1.0,
        temperature: float = 0.9,
        repetition_penalty: float = 1.05,
        max_new_tokens: int = 2048,
        non_streaming_mode: bool = True,
        default_voice: str = DEFAULT_VOICE,
    ) -> None:
        validate_qwen_init_params(
            precision,
            do_sample,
            top_k,
            top_p,
            temperature,
            repetition_penalty,
            max_new_tokens,
        )
        if not default_voice:
            raise ValueError("default_voice must be a non-empty speaker name")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.speech_tokenizer_dir = None if speech_tokenizer_dir is None else Path(speech_tokenizer_dir)
        self.precision: QwenPrecision = precision
        self.do_sample = bool(do_sample)
        self.top_k = int(top_k)
        self.top_p = float(top_p)
        self.temperature = float(temperature)
        self.repetition_penalty = float(repetition_penalty)
        self.max_new_tokens = int(max_new_tokens)
        self.non_streaming_mode = bool(non_streaming_mode)
        self.default_voice = default_voice

        self._device = None
        self._dtype = None
        self._model = None
        self._processor = None

    def _load(self) -> None:
        if self._model is not None:
            return
        self._model, self._processor, self._device, self._dtype = load_qwen3_tts_local(
            self.model_dir, self.checkpoint, self.speech_tokenizer_dir, self.precision
        )

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError(
                "Mismatched batch lengths: "
                f"text={len(text)}, language={len(language)}, voice_id={len(voice_id)}, seed={len(seed)}"
            )
        if not text:
            return []
        for item_lang in language:
            if item_lang not in LANGUAGES:
                raise ValueError(f"Qwen3-TTS does not support language {item_lang!r}")

        self._load()
        assert self._model is not None and self._processor is not None

        n = len(text)
        speakers: list[str | None] = [v or self.default_voice for v in voice_id]
        none_list: list[object | None] = [None] * n
        none_texts: list[str | None] = [None] * n

        with gpu_inference_guard(self._device):
            return batched_generate_qwen3_tts(
                self._model,
                self._processor,
                text,
                [LANGUAGES[lang] for lang in language],
                speakers,
                none_list,
                none_list,
                none_texts,
                seed,
                do_sample=self.do_sample,
                top_k=self.top_k,
                top_p=self.top_p,
                temperature=self.temperature,
                repetition_penalty=self.repetition_penalty,
                max_new_tokens=self.max_new_tokens,
                non_streaming_mode=self.non_streaming_mode,
                device=self._device,
                dtype=self._dtype,
                model_label="Qwen3-TTS 0.6B",
            )
