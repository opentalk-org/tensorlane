"""Qwen3-TTS 1.7B Base: Alibaba's codec language model, 1.7B parameters, 10 languages
(Chinese, English, Japanese, Korean, German, French, Russian, Portuguese, Spanish, Italian;
no Polish), Apache 2.0.

Clones the voice of a reference recording and its transcript, or uses a custom voice if
`reference_audio` is omitted. Loads weights strictly from local `model_dir` (and optional
`speech_tokenizer_dir` / `checkpoint`) with `local_files_only=True`, casts weights on CPU
before moving to CUDA, caches CPU-offloaded reference codes & speaker embeddings in `RefCache`,
and runs true batched left-padded Talker + CodePredictor decoding with per-row `torch.Generator`
seeds and batched speech-tokenizer decoding.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes
from ....common.runtime import (
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape
from .qwen_generation import batched_generate_qwen3_tts

LANGUAGES: dict[str, str] = {
    "en": "English",
    "zh": "Chinese",
    "ja": "Japanese",
    "ko": "Korean",
    "de": "German",
    "fr": "French",
    "ru": "Russian",
    "pt": "Portuguese",
    "es": "Spanish",
    "it": "Italian",
}
QwenPrecision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")


def validate_qwen_init_params(
    precision: str,
    do_sample: bool,
    top_k: int,
    top_p: float,
    temperature: float,
    repetition_penalty: float,
    max_new_tokens: int,
) -> None:
    if precision not in _SUPPORTED_PRECISIONS:
        raise ValueError(
            f"Qwen3-TTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
        )
    if top_k < 0:
        raise ValueError(f"top_k must be >= 0, got {top_k!r}")
    if not (0.0 < top_p <= 1.0):
        raise ValueError(f"top_p must be in (0, 1], got {top_p!r}")
    if do_sample and temperature <= 0.0:
        raise ValueError(f"temperature must be positive when do_sample=True, got {temperature!r}")
    if repetition_penalty <= 0.0:
        raise ValueError(f"repetition_penalty must be positive, got {repetition_penalty!r}")
    if max_new_tokens < 2:
        raise ValueError(f"max_new_tokens must be >= 2, got {max_new_tokens!r}")


def load_qwen3_tts_local(
    model_dir: Path,
    checkpoint: Path | None,
    speech_tokenizer_dir: Path | None,
    precision: QwenPrecision,
):
    """Load Qwen3-TTS model, processor, and speech tokenizer strictly from local directories."""
    from qwen_tts.core import (
        Qwen3TTSTokenizerV1Config,
        Qwen3TTSTokenizerV1Model,
        Qwen3TTSTokenizerV2Config,
        Qwen3TTSTokenizerV2Model,
    )
    from qwen_tts.core.models import (
        Qwen3TTSConfig,
        Qwen3TTSForConditionalGeneration,
        Qwen3TTSProcessor,
    )
    from qwen_tts.core.models.modeling_qwen3_tts import Qwen3TTSPreTrainedModel
    from qwen_tts.inference.qwen3_tts_tokenizer import Qwen3TTSTokenizer
    from transformers import AutoConfig, AutoFeatureExtractor, AutoModel, AutoProcessor

    if not model_dir.is_dir():
        raise FileNotFoundError(f"Qwen3-TTS model directory not found: {model_dir}")
    tok_dir = speech_tokenizer_dir if speech_tokenizer_dir is not None else model_dir / "speech_tokenizer"
    if not tok_dir.is_dir():
        raise FileNotFoundError(
            f"Qwen3-TTS speech_tokenizer directory not found at {tok_dir}; "
            "pass speech_tokenizer_dir explicitly"
        )

    device, dtype = resolve_device_dtype(precision)

    AutoConfig.register("qwen3_tts", Qwen3TTSConfig)
    AutoModel.register(Qwen3TTSConfig, Qwen3TTSForConditionalGeneration)
    AutoProcessor.register(Qwen3TTSConfig, Qwen3TTSProcessor)
    AutoConfig.register("qwen3_tts_tokenizer_25hz", Qwen3TTSTokenizerV1Config)
    AutoModel.register(Qwen3TTSTokenizerV1Config, Qwen3TTSTokenizerV1Model)
    AutoConfig.register("qwen3_tts_tokenizer_12hz", Qwen3TTSTokenizerV2Config)
    AutoModel.register(Qwen3TTSTokenizerV2Config, Qwen3TTSTokenizerV2Model)

    config = AutoConfig.from_pretrained(str(model_dir), local_files_only=True)
    # Load base weights on CPU directly in target dtype to avoid an fp32+bf16 VRAM spike.
    model = Qwen3TTSPreTrainedModel.from_pretrained.__func__(
        Qwen3TTSForConditionalGeneration,
        str(model_dir),
        config=config,
        dtype=dtype,
        local_files_only=True,
    )
    if checkpoint is not None:
        if not checkpoint.is_file():
            raise FileNotFoundError(f"Qwen3-TTS checkpoint not found: {checkpoint}")
        from safetensors.torch import load_file

        state = {
            k: v.to(dtype=dtype) if v.is_floating_point() else v
            for k, v in load_file(str(checkpoint)).items()
        }
        model.load_state_dict(state)

    speech_tokenizer = Qwen3TTSTokenizer()
    speech_tokenizer.feature_extractor = AutoFeatureExtractor.from_pretrained(
        str(tok_dir), local_files_only=True
    )
    speech_tokenizer.model = AutoModel.from_pretrained(str(tok_dir), dtype=dtype, local_files_only=True)
    speech_tokenizer.config = speech_tokenizer.model.config
    speech_tokenizer.model.to(dtype=dtype).to(device=device).eval()
    speech_tokenizer.device = device
    model.load_speech_tokenizer(speech_tokenizer)

    gen_cfg_path = model_dir / "generation_config.json"
    if gen_cfg_path.is_file():
        model.load_generate_config(json.loads(gen_cfg_path.read_text(encoding="utf-8")))
    else:
        model.load_generate_config({})

    processor = AutoProcessor.from_pretrained(str(model_dir), fix_mistral_regex=True, local_files_only=True)
    model.to(dtype=dtype).to(device=device).eval()
    return model, processor, device, dtype


class QwenTTS17B:
    """Stateful batched Qwen3-TTS 1.7B Base op with CPU-offloaded reference prompt cache."""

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
        max_cache_entries: int = 64,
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
        if max_cache_entries < 1:
            raise ValueError(f"max_cache_entries must be >= 1, got {max_cache_entries!r}")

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
        self.max_cache_entries = int(max_cache_entries)

        self._device = None
        self._dtype = None
        self._model = None
        self._processor = None
        self._ref_cache: RefCache[tuple[object, object]] = RefCache(max_entries=self.max_cache_entries)

    def _load(self) -> None:
        if self._model is not None:
            return
        self._model, self._processor, self._device, self._dtype = load_qwen3_tts_local(
            self.model_dir, self.checkpoint, self.speech_tokenizer_dir, self.precision
        )

    def _encode_refs(self, clips: list[bytes]):
        import torch
        from qwen_tts.core.models.modeling_qwen3_tts import mel_spectrogram

        model = self._model
        rate = int(model.speaker_encoder_sample_rate)
        if rate != 24000 or model.speaker_encoder is None:
            raise ValueError("Cloning requires a Qwen3 base checkpoint with the 24 kHz speaker encoder")

        def forward(group):
            import numpy as np

            samples = torch.from_numpy(np.stack(group))
            mels = mel_spectrogram(samples, 1024, 128, rate, 256, 1024, 0, rate // 2).transpose(1, 2)
            return (
                model.speaker_encoder(mels.to(device=self._device, dtype=self._dtype)).detach().cpu().unbind()
            )

        def misses(raw):
            samples = [decode_wav_bytes(item, rate=rate)[0] for item in raw]
            codes = model.speech_tokenizer.encode(samples, sr=rate).audio_codes
            speakers = by_shape(samples, lambda x: x.shape, forward)
            return [(c.detach().cpu(), v) for c, v in zip(codes, speakers, strict=True)]

        return self._ref_cache.get_many(clips, misses)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (
            len(text)
            == len(language)
            == len(voice_id)
            == len(reference_audio)
            == len(reference_text)
            == len(seed)
        ):
            raise ValueError(
                "Mismatched batch lengths: "
                f"text={len(text)}, language={len(language)}, voice_id={len(voice_id)}, "
                f"reference_audio={len(reference_audio)}, reference_text={len(reference_text)}, "
                f"seed={len(seed)}"
            )
        if not text:
            return []
        for item_lang in language:
            if item_lang not in LANGUAGES:
                raise ValueError(f"Qwen3-TTS does not support language {item_lang!r}")

        self._load()
        assert self._model is not None and self._processor is not None

        with gpu_inference_guard(self._device):
            ref_codes: list[object | None] = []
            ref_spk_embeds: list[object | None] = []
            clips = [item for item in reference_audio if item is not None]
            references = iter(self._encode_refs(clips) if clips else ())
            for item, transcript in zip(reference_audio, reference_text, strict=True):
                code, speaker = next(references) if item is not None else (None, None)
                ref_codes.append(code if transcript else None)
                ref_spk_embeds.append(speaker)

            return batched_generate_qwen3_tts(
                self._model,
                self._processor,
                text,
                [LANGUAGES[lang] for lang in language],
                voice_id,
                ref_codes,
                ref_spk_embeds,
                reference_text,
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
                model_label="Qwen3-TTS 1.7B",
            )
