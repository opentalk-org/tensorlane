"""Breeze TTS 2: BreezeBlue's 3.47B streaming model (a backbone and a depth decoder over
16 codebooks at 12.5 frames a second, 24 kHz), CUDA only. English and Chinese: no Polish.
BreezeBlue Research and Non-Commercial License (weights), Apache 2.0 (code). It clones the
voice of a reference recording and its transcript.
"""

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from .breeze_codes import (
    _collate_left_padded,
    _generate_codes_batched,
    _prepare_prompt_item,
)

_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
_MAX_REF_CACHE = 64


class BreezeTTS2:
    """Stateful Breeze TTS 2 op: loads weights once from `model_dir` and batches inference."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        instruction: str = "Speak clearly and naturally.",
        guidance_scale: float = 1.0,
        max_new_tokens: int = 1500,
        max_seq_len: int = 2048,
        repetition_penalty: float = 1.1,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Breeze TTS 2 does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.instruction = instruction
        self.guidance_scale = guidance_scale
        self.max_new_tokens = max_new_tokens
        self.max_seq_len = max_seq_len
        self.repetition_penalty = repetition_penalty
        self.compile_step = compile_step
        self._tokenizer = None
        self._model = None
        self._codec = None
        self._device = None
        self._dtype = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:
        import torch

        try:
            from breeze_infer.runtime import (
                BreezeForConditionalGeneration,
                update_generation_config_for_breeze,
            )
        except ModuleNotFoundError as error:
            if error.name not in {
                "breeze_infer",
                "breeze_infer.runtime",
                "models.breeze",
                "models.breeze_config",
            }:
                raise
            raise ImportError(
                "Breeze TTS 2 needs the official breeze-tts runtime in an isolated worker "
                "where models.breeze resolves to the upstream model."
            ) from error
        from qwen_tts import Qwen3TTSTokenizer
        from transformers import AutoTokenizer

        device, dtype = resolve_device_dtype(self.precision)
        config = BreezeForConditionalGeneration.config_class.from_pretrained(
            self.model_dir, local_files_only=True
        )
        config.text_encoder_config.preferred_attn_implementation = "sdpa"
        model = BreezeForConditionalGeneration.from_pretrained(
            self.model_dir,
            config=config,
            dtype=dtype,
            attn_implementation="sdpa",
            local_files_only=True,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            model.load_state_dict(load_file(str(self.checkpoint)))
        model = model.to(device=device, dtype=dtype).eval()
        update_generation_config_for_breeze(model)
        if self.compile_step:
            model.backbone_model = torch.compile(model.backbone_model, dynamic=True)
        codec = Qwen3TTSTokenizer.from_pretrained(
            str(self.model_dir / "audio_tokenizer"),
            device_map=str(device),
            dtype=dtype,
            local_files_only=True,
        )
        tokenizer = AutoTokenizer.from_pretrained(self.model_dir, local_files_only=True)
        self._device = device
        self._dtype = dtype
        self._tokenizer = tokenizer
        self._model = model
        self._codec = codec

    def _encode_reference(self, ref_bytes: bytes):
        import torch

        assert self._codec is not None
        samples, sample_rate = decode_wav_bytes(ref_bytes)
        encoded = self._codec.encode(samples, sr=sample_rate)
        codes = torch.as_tensor(encoded["audio_codes"][0], dtype=torch.int16)
        if codes.ndim != 2:
            raise ValueError(f"Expected 2D reference audio codes, got shape {tuple(codes.shape)}")
        return codes.cpu().contiguous()

    def __call__(
        self,
        text: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, reference_audio={len(reference_audio)}, "
                f"reference_text={len(reference_text)}, seed={len(seed)}"
            )
        if not text:
            return []
        if self._model is None:
            self._load()
        assert self._model is not None and self._codec is not None and self._tokenizer is not None

        import numpy as np

        n = len(text)
        outputs: list[bytes | None] = [None] * n
        with gpu_inference_guard(self._device):
            ref_codes_list = [
                self._ref_cache.get_or_compute(ref_bytes, self._encode_reference)
                for ref_bytes in reference_audio
            ]
            pos_items = [
                _prepare_prompt_item(
                    self._tokenizer,
                    ref_codes_list[i],
                    reference_text[i] or "",
                    text[i],
                    self.instruction,
                )
                for i in range(n)
            ]
            # Sort by prompt length; isolate prompts leaving fewer than max_new_tokens positions
            # so a long neighbor never shrinks a short prompt's generation budget.
            longest = self.max_seq_len - self.max_new_tokens
            ordered = sorted(range(n), key=lambda i: int(pos_items[i]["input_ids"].shape[1]))
            regular = [i for i in ordered if int(pos_items[i]["input_ids"].shape[1]) <= longest]
            oversized = [[i] for i in ordered if int(pos_items[i]["input_ids"].shape[1]) > longest]
            groups = ([regular] if regular else []) + oversized

            for group in groups:
                pos_batch = _collate_left_padded(self._tokenizer, [pos_items[i] for i in group], self._device)
                prompt_width = int(pos_batch["input_ids"].shape[1])
                if prompt_width >= self.max_seq_len:
                    raise ValueError(f"Prompt length {prompt_width} exceeds max_seq_len={self.max_seq_len}")
                neg_batch = None
                if self.guidance_scale != 1.0:
                    neg_items = [
                        _prepare_prompt_item(
                            self._tokenizer,
                            ref_codes_list[i],
                            reference_text[i] or "",
                            text[i],
                            None,
                        )
                        for i in group
                    ]
                    neg_batch = _collate_left_padded(self._tokenizer, neg_items, self._device)

                with autocast_ctx(self._device, self._dtype):
                    group_codes = _generate_codes_batched(
                        self._model,
                        pos_batch,
                        neg_batch,
                        [seed[i] for i in group],
                        max_new_tokens=min(self.max_new_tokens, self.max_seq_len - prompt_width),
                        guidance_scale=self.guidance_scale,
                        repetition_penalty=self.repetition_penalty,
                    )
                    decoded = self._codec.decode({"audio_codes": group_codes})
                wavs, sample_rate = (
                    (decoded[0], int(decoded[1]))
                    if isinstance(decoded, tuple) and len(decoded) == 2
                    else (
                        decoded,
                        int(getattr(self._codec, "output_sample_rate", 24000)),
                    )
                )
                for orig_idx, wav in zip(group, wavs, strict=True):
                    samples = np.asarray(
                        wav.detach().float().cpu().numpy() if hasattr(wav, "detach") else wav,
                        dtype=np.float32,
                    ).reshape(-1)
                    outputs[orig_idx] = encode_wav_bytes(samples, sample_rate)
        return [out for out in outputs if out is not None]
