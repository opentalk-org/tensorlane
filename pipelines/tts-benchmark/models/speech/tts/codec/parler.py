"""Parler-TTS Mini v1: Hugging Face's 878M text-described speech model over a 44.1 kHz DAC codec,
English only, Apache 2.0.

Generate all delayed audio codebooks in one masked batch. Decode each distinct
frame length together to keep padding out of the DAC convolution stack.
"""

from __future__ import annotations

import contextlib
import re
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import torch_override
from ..provider_batches import by_shape

DEFAULT_DESCRIPTION = (
    "A speaker delivers a neutral speech with a moderate speed and pitch. The recording is of very "
    "high quality, with the speaker's voice sounding clear and very close up."
)
ParlerPrecision = Literal["bf16", "fp16", "fp32"]


def _override_multinomial(sampler):
    import torch

    return torch_override(torch.multinomial, sampler)


class _CodesReady(Exception):
    """Stop the pinned composite generate method before its single-item DAC fallback."""


class _CodeGeneration:
    """Keep Parler's prompt, cache and generation setup, replacing its waveform stage."""

    def _sample(self, *args, **kwargs):
        sampled = super()._sample(*args, **kwargs)
        codes = self.decoder.apply_delay_pattern_mask(sampled, kwargs["decoder_delay_pattern_mask"])
        raise _CodesReady(codes)

    def generate_codes(self, **kwargs):
        try:
            self.generate(return_dict_in_generate=False, **kwargs)
        except _CodesReady as result:
            return result.args[0]
        raise RuntimeError("The installed Parler version bypassed the batched sampler")


def _decode_codes(model, delayed, rows, limit):
    import torch

    codebooks = int(model.decoder.num_codebooks)
    if delayed.ndim != 2 or delayed.shape[0] != rows * codebooks:
        raise RuntimeError("Unexpected Parler token batch")
    if delayed.shape[1] >= limit:
        raise GenerationLimitError("Parler-TTS reached its generation limit")
    frames = delayed.shape[1] - codebooks
    if frames <= 0:
        raise RuntimeError("Parler-TTS returned no frames")
    # Codebook j starts after BOS plus j delay slots. The other end
    # contains codebooks-1-j delay slots, independent of each row's EOS.
    device = delayed.device
    positions = 1 + torch.arange(codebooks, device=device)[:, None] + torch.arange(frames, device=device)
    aligned = delayed.view(rows, codebooks, -1).gather(2, positions.expand(rows, -1, -1))
    valid = (aligned < model.audio_encoder.config.codebook_size).all(dim=1)
    if not valid.any(dim=1).all():
        raise RuntimeError("Parler-TTS returned no audio")
    trimmed = [row[:, mask] for row, mask in zip(aligned, valid, strict=True)]

    def decode(group):
        batch = torch.stack(group)
        if model.use_4dim_audio_codes:
            batch = batch.unsqueeze(0)
        kwargs = {"audio_scales": [None] * len(group)} if model.use_audio_scales else {}
        waves = model.audio_encoder.decode(audio_codes=batch, **kwargs).audio_values
        return waves.squeeze(1).float().cpu().unbind()

    return by_shape(trimmed, lambda row: row.shape, decode)


class ParlerTTS:
    """Batched Parler-TTS with independent per-row sampling and grouped DAC inference."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: ParlerPrecision = "bf16",
        default_description: str = DEFAULT_DESCRIPTION,
        do_sample: bool = True,
        temperature: float = 1.0,
        max_length: int = 2580,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported Parler-TTS precision {precision!r}")
        if do_sample and temperature <= 0:
            raise ValueError(f"Parler-TTS temperature must be positive when sampling, got {temperature!r}")
        if max_length <= 0:
            raise ValueError(f"Parler-TTS max_length must be positive, got {max_length!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: ParlerPrecision = precision
        self.default_description = default_description
        self.do_sample = bool(do_sample)
        self.temperature = float(temperature)
        self.max_length = int(max_length)
        self._model = None
        self._tokenizer = None
        self._device = None
        self._dtype = None

    def _load(self):
        if self._model is not None:
            return self._model, self._tokenizer
        from parler_tts import ParlerTTSForConditionalGeneration
        from transformers import AutoTokenizer

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Parler-TTS model directory not found: {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Parler-TTS checkpoint not found: {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)

        # Load strictly offline and cast weights on CPU before moving to GPU.
        class BatchedParler(_CodeGeneration, ParlerTTSForConditionalGeneration):
            pass

        model = BatchedParler.from_pretrained(
            str(self.model_dir),
            torch_dtype=dtype,
            local_files_only=True,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state = {
                k: v.to(dtype=dtype) if v.is_floating_point() else v
                for k, v in load_file(str(self.checkpoint), device="cpu").items()
            }
            model.load_state_dict(state)
        model.to(dtype=dtype)
        self._model = model.to(device=device).eval()
        self._tokenizer = AutoTokenizer.from_pretrained(
            str(self.model_dir),
            padding_side="left",
            local_files_only=True,
        )
        self._device = device
        self._dtype = dtype
        return self._model, self._tokenizer

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to Parler-TTS must have equal length")
        if not text:
            return []
        for lang in language:
            base = re.split(r"[-_]", lang.lower(), maxsplit=1)[0]
            if base != "en":
                raise ValueError(f"Parler-TTS speaks English only, not {lang!r}")

        model, tokenizer = self._load()
        order = sorted(range(len(text)), key=lambda at: len(text[at]))
        sorted_texts = [text[at] for at in order]
        sorted_descs = [voice_id[at] or self.default_description for at in order]
        sorted_seeds = [int(seed[at]) for at in order]

        descriptions = tokenizer(sorted_descs, return_tensors="pt", padding=True)
        prompts = tokenizer(sorted_texts, return_tensors="pt", padding=True)
        codebooks = int(model.decoder.num_codebooks)

        sampling_ctx = (
            _override_multinomial(_sampler(sorted_seeds, codebooks, self.max_length, model.device))
            if self.do_sample
            else contextlib.nullcontext()
        )

        sample_rate = int(model.config.sampling_rate)
        outputs: list[bytes] = [b""] * len(text)
        with gpu_inference_guard(self._device), sampling_ctx:
            delayed = model.generate_codes(
                input_ids=descriptions.input_ids.to(model.device),
                attention_mask=descriptions.attention_mask.to(model.device),
                prompt_input_ids=prompts.input_ids.to(model.device),
                prompt_attention_mask=prompts.attention_mask.to(model.device),
                do_sample=self.do_sample,
                temperature=self.temperature,
                max_length=self.max_length,
            )
            waves = _decode_codes(model, delayed, len(text), self.max_length)
        for orig_idx, wave in zip(order, waves, strict=True):
            outputs[orig_idx] = encode_wav_bytes(wave, sample_rate)
        return outputs


def _sampler(seeds: list[int], codebooks: int, steps: int, device):
    """`torch.multinomial` replacement giving each row its own deterministic RNG stream."""
    import torch

    uniform = torch.cat(
        [
            torch.rand(
                (codebooks, steps),
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(s),
            ).clamp_(1e-7, 1.0 - 1e-7)
            for s in seeds
        ]
    )
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        if num_samples != 1:
            raise ValueError(f"Expected num_samples=1 in Parler-TTS sampling, got {num_samples}")
        cumulative = probabilities.float().double().cumsum(dim=-1)
        total = cumulative[:, -1:].clamp(min=1e-12)
        target = uniform[:, next(step), None] * total
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial
