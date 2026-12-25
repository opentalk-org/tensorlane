"""VoxCPM2: OpenBMB's 2B tokenizer-free diffusion-autoregressive model, 30 languages (Polish
and English included, no language tag), Apache 2.0. It clones the voice of a reference
recording, and continues from it when the reference has a transcript.

Runs length-sorted batched diffusion-AR decode with per-row deterministic `torch.Generator`
noise, optional CUDA-graph step capture, zero `/tmp` I/O (in-memory AudioVAE reference
encoding), bounded CPU-offloaded reference cache, and OOM-safe CUDA cleanup.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape
from .voxcpm_decode import _decode_audio_batch, _patches

# The tries of a take draw from seeds this far apart.
TRY_SEED = 1_000_003

VoxCPMPrecision = Literal["bf16", "fp16", "fp32"]


class VoxCPM:
    """Stateful VoxCPM2 op with batched diffusion-AR decode and CPU-offloaded reference cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: VoxCPMPrecision = "bf16",
        cfg_value: float = 2.0,
        inference_timesteps: int = 10,
        max_len: int = 4096,
        min_len: int = 2,
        retry_badcase_ratio_threshold: float = 6.0,
        max_retries: int = 3,
        use_cuda_graph: bool = False,
        max_reference_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported VoxCPM2 precision {precision!r}")
        if cfg_value <= 0.0:
            raise ValueError(f"cfg_value must be positive, got {cfg_value!r}")
        if inference_timesteps <= 0:
            raise ValueError(f"inference_timesteps must be positive, got {inference_timesteps!r}")
        if max_len <= 0:
            raise ValueError(f"max_len must be positive, got {max_len!r}")
        if min_len < 0:
            raise ValueError(f"min_len must be non-negative, got {min_len!r}")
        if retry_badcase_ratio_threshold <= 0.0:
            raise ValueError(
                f"retry_badcase_ratio_threshold must be positive, got {retry_badcase_ratio_threshold!r}"
            )
        if max_retries <= 0:
            raise ValueError(f"max_retries must be positive, got {max_retries!r}")
        if max_reference_cache <= 0:
            raise ValueError(f"max_reference_cache must be positive, got {max_reference_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: VoxCPMPrecision = precision
        self.cfg_value = float(cfg_value)
        self.inference_timesteps = int(inference_timesteps)
        self.max_len = int(max_len)
        self.min_len = int(min_len)
        self.retry_badcase_ratio_threshold = float(retry_badcase_ratio_threshold)
        self.max_retries = int(max_retries)
        self.use_cuda_graph = bool(use_cuda_graph)
        self.max_reference_cache = int(max_reference_cache)

        self._model = None
        self._device = None
        self._dtype = None
        self._references: RefCache[object] = RefCache(max_entries=self.max_reference_cache)

    def _load(self):
        if self._model is not None:
            return self._model
        import torch
        from voxcpm import VoxCPM as _VoxCPM

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"VoxCPM2 model directory not found at {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"VoxCPM2 checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        model = _VoxCPM.from_pretrained(
            str(self.model_dir),
            load_denoiser=False,
            local_files_only=True,
            device=str(device),
            optimize=False,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state = load_file(str(self.checkpoint), device="cpu")
            state = {
                k: (
                    v.to(dtype=torch.float32 if k.startswith("audio_vae.") else dtype)
                    if v.is_floating_point()
                    else v
                )
                for k, v in state.items()
            }
            model.tts_model.load_state_dict(state, strict=False)
        for name, submodule in model.tts_model.named_children():
            if name == "audio_vae":
                submodule.to(device=device, dtype=torch.float32)
            else:
                submodule.to(device=device, dtype=dtype)
        model.tts_model.eval().requires_grad_(False)
        self._device = device
        self._dtype = dtype
        self._model = model
        return model

    def _encode_references(self, core, references: list[bytes], padding_mode: str):
        """Encode reference WAV bytes into AudioVAE latent patches strictly in memory (zero `/tmp`)."""
        import torch

        def compute(raw: bytes):
            encode_sr = int(core._encode_sample_rate)
            samples, _ = decode_wav_bytes(raw, rate=encode_sr)
            audio = torch.from_numpy(samples).float().unsqueeze(0)
            patch_len = int(core.patch_size) * int(core.chunk_size)
            rem = audio.size(1) % patch_len
            if rem != 0:
                padding_size = patch_len - rem
                pad = (padding_size, 0) if padding_mode == "left" else (0, padding_size)
                audio = torch.nn.functional.pad(audio, pad)
            return audio

        def encode(inputs):
            samples = torch.cat(inputs, dim=0).to(core.device)
            feat = core.audio_vae.encode(samples, int(core._encode_sample_rate)).detach().cpu()
            return (
                feat.reshape(len(inputs), core.audio_vae.latent_dim, -1, core.patch_size)
                .permute(0, 2, 3, 1)
                .contiguous()
                .unbind()
            )

        def misses(clips):
            return by_shape([compute(data) for data in clips], lambda wav: wav.shape, encode)

        return self._references.get_many(references, misses, salt=padding_mode)

    def _build_prompt(self, core, text: str, right, left, reference_text: str | None):
        import torch

        continued = reference_text is not None and bool(reference_text.strip())
        words = core.text_tokenizer((reference_text or "") + text if continued else text)
        parts = [
            [core.ref_audio_start_token],
            right,
            [core.ref_audio_end_token],
            [*words, core.audio_start_token],
        ]
        if continued:
            parts.append(left)
        empty = torch.zeros(1, core.patch_size, core.audio_vae.latent_dim)
        tokens = torch.cat(
            [
                torch.tensor(part) if isinstance(part, list) else torch.zeros(len(part), dtype=torch.long)
                for part in parts
            ]
        )
        patches = torch.cat(
            [empty.expand(len(part), -1, -1) if isinstance(part, list) else part for part in parts]
        )
        spoken = torch.cat([torch.full((len(part),), not isinstance(part, list)) for part in parts])
        context = parts[-1][-3:] if continued else patches[:0]
        return tokens, patches, ~spoken, spoken, context

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("All batched inputs to VoxCPM2 must have the same length")
        for lang in language:
            if not isinstance(lang, str) or not lang.strip():
                raise ValueError(f"VoxCPM2 requires a non-empty language tag, got {lang!r}")

        import torch

        core = self._load().tts_model
        device = core.base_lm.norm.weight.device
        prompts = []
        limits: list[tuple[float, int]] = []

        with gpu_inference_guard(self._device):
            right = self._encode_references(core, reference_audio, "right")
            positions = [i for i, value in enumerate(reference_text) if value and value.strip()]
            left = dict(
                zip(
                    positions,
                    self._encode_references(core, [reference_audio[i] for i in positions], "left"),
                    strict=True,
                )
            )
            for i, (item_text, ref_text) in enumerate(zip(text, reference_text, strict=True)):
                cleaned = re.sub(r"\s+", " ", item_text)
                if not cleaned.strip():
                    raise ValueError("target text must be a non-empty string")
                prompts.append(self._build_prompt(core, cleaned, right[i], left.get(i), ref_text))
                n_toks = len(core.text_tokenizer(cleaned))
                soft_limit = n_toks * self.retry_badcase_ratio_threshold
                hard_limit = min(int(soft_limit + 10), self.max_len)
                limits.append((soft_limit, hard_limit))

            # Sort by text length so padded KV caches and step counts stay tight.
            order = sorted(range(len(text)), key=lambda at: len(text[at]))
            patches: dict[int, object] = {}
            for attempt in range(self.max_retries):
                again = [at for at in order if at not in patches or len(patches[at]) >= limits[at][0]]
                if not again:
                    break
                made = _patches(
                    core,
                    [prompts[at] for at in again],
                    [
                        torch.Generator(device).manual_seed((int(seed[at]) + TRY_SEED * attempt) & 0xFFFFFFFF)
                        for at in again
                    ],
                    [limits[at][1] for at in again],
                    cfg_value=self.cfg_value,
                    inference_timesteps=self.inference_timesteps,
                    min_len=self.min_len,
                    use_cuda_graph=self.use_cuda_graph,
                )
                patches.update(zip(again, made, strict=True))

            sample_rate = int(core.sample_rate)
            for at in range(len(text)):
                if len(patches[at]) >= limits[at][1]:
                    raise GenerationLimitError("VoxCPM2 reached its generation limit")
            decoded = _decode_audio_batch(
                core,
                [prompts[at][4] for at in range(len(text))],
                [patches[at] for at in range(len(text))],
            )
            outputs: list[bytes] = []
            for samples in decoded:
                if not samples.size:
                    raise RuntimeError("VoxCPM2 returned no audio")
                outputs.append(encode_wav_bytes(samples, sample_rate))
        return outputs
