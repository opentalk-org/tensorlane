"""LongCat-AudioDiT 1B: Meituan's 1.42B flow-matching transformer over waveform latents, with
a UMT5 text encoder, Chinese and English, no Polish, MIT. It clones the voice of a reference
recording whose transcript it reads before the text.
"""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
    row_rng,
)
from ..inference import exact_groups, ordered

Precision = Literal["bf16", "fp16", "fp32"]
GuidanceMethod = Literal["cfg", "apg"]
_SUPPORTED_PRECISIONS: tuple[Precision, ...] = ("bf16", "fp16", "fp32")
_SUPPORTED_GUIDANCE: tuple[GuidanceMethod, ...] = ("cfg", "apg")
_SUPPORTED_LANGUAGES = ("en", "zh")


def _validate_languages(language: list[str], model_name: str) -> None:
    for lang in language:
        norm = lang.split("-")[0].lower()
        if norm not in _SUPPORTED_LANGUAGES:
            raise ValueError(f"{model_name} only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")


def _apg_step(
    pred_cond,
    pred_uncond,
    guidance_scale: float,
    valid_mask,
    momentum_state: list[object | None],
    momentum: float = -0.3,
    eta: float = 0.5,
):
    """Per-row Adaptive Projected Guidance over valid non-prompt latent frames."""
    import torch

    mask_f = valid_mask.unsqueeze(-1).to(torch.float64)
    diff = (pred_cond.double() - pred_uncond.double()) * mask_f
    prev = momentum_state[0]
    if prev is not None:
        diff = diff + momentum * prev
    momentum_state[0] = diff

    ref = pred_cond.double() * mask_f
    ref_norm = ref.pow(2).sum(dim=(-1, -2), keepdim=True).sqrt().clamp_min(1e-12)
    ref_unit = ref / ref_norm
    diff_parallel = (diff * ref_unit).sum(dim=(-1, -2), keepdim=True) * ref_unit
    diff_orthogonal = diff - diff_parallel
    updated = ref + guidance_scale * (diff_orthogonal + eta * diff_parallel)
    return (updated * mask_f).to(pred_cond.dtype)


class LongCat1B:
    """Stateful LongCat-AudioDiT 1B voice-cloning op with batched ODE solving and CPU prompt cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        tokenizer_dir: Path | None = None,
        precision: Precision = "bf16",
        steps: int = 16,
        cfg_strength: float = 4.0,
        guidance_method: GuidanceMethod = "cfg",
        max_cache_entries: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"LongCat1B does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if steps < 2:
            raise ValueError(f"steps must be >= 2, got {steps}")
        if cfg_strength < 0:
            raise ValueError(f"cfg_strength must be >= 0, got {cfg_strength}")
        if guidance_method not in _SUPPORTED_GUIDANCE:
            raise ValueError(f"guidance_method must be one of {_SUPPORTED_GUIDANCE}, got {guidance_method!r}")
        if max_cache_entries < 0:
            raise ValueError(f"max_cache_entries must be >= 0, got {max_cache_entries}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.tokenizer_dir = None if tokenizer_dir is None else Path(tokenizer_dir)
        self.precision: Precision = precision
        self.steps = steps
        self.cfg_strength = cfg_strength
        self.guidance_method: GuidanceMethod = guidance_method
        self.max_cache_entries = max_cache_entries

        self._device = None
        self._dtype = None
        self.model = None
        self.tokenizer = None
        self.utils = None
        self._prompt_cache: RefCache[tuple[object, int]] = RefCache(max_entries=max_cache_entries)

    def _load(self) -> None:
        import utils
        from audiodit import AudioDiTModel
        from transformers import AutoTokenizer

        device, dtype = resolve_device_dtype(self.precision)
        # Load and cast all weights (including VAE) to `dtype` on CPU before moving to CUDA.
        model = AudioDiTModel.from_pretrained(
            str(self.model_dir),
            torch_dtype=dtype,
            local_files_only=True,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state_dict = load_file(str(self.checkpoint), device="cpu")
            model.load_state_dict(state_dict)
            del state_dict
        model = model.to(dtype=dtype).to(device).eval()

        tok_path = self.tokenizer_dir if self.tokenizer_dir is not None else self.model_dir
        if not tok_path.exists():
            raise FileNotFoundError(
                f"LongCat tokenizer directory not found at {tok_path}; pass `tokenizer_dir`"
            )
        tokenizer = AutoTokenizer.from_pretrained(str(tok_path), local_files_only=True)

        self._device = device
        self._dtype = dtype
        self.model = model
        self.tokenizer = tokenizer
        self.utils = utils

    def _encode_prompts(self, refs: list[bytes]) -> list[tuple[object, int]]:
        import torch

        rate = self.model.config.sampling_rate
        clips = [torch.from_numpy(decode_wav_bytes(raw, rate=rate)[0].copy()) for raw in refs]
        dtype = next(self.model.vae.encoder.parameters()).dtype
        outputs = [None] * len(clips)
        for indices in exact_groups(len(clip) for clip in clips):
            batch = torch.stack([clips[i] for i in indices]).unsqueeze(1).to(device=self._device, dtype=dtype)
            with autocast_ctx(self._device, self._dtype), row_rng(0, self._device):
                latent, prompt_frames = self.model.encode_prompt_audio(batch)
            if latent.ndim != 3 or latent.shape[0] != len(indices):
                raise RuntimeError("LongCat VAE must return a latent per prompt")
            for pos, idx in enumerate(indices):
                outputs[idx] = (latent[pos].detach().cpu(), int(prompt_frames))
        return outputs

    def _generate_batch(
        self,
        texts: list[str],
        total_frames: list[int],
        seeds: list[int],
        prompt_latents: list[object] | None,
        prompt_frames: list[int],
    ) -> list[bytes]:
        import torch
        from audiodit.modeling_audiodit import lens_to_mask

        assert (
            self.model is not None
            and self.tokenizer is not None
            and self._device is not None
            and self._dtype is not None
        )
        model = self.model
        device = self._device
        dtype = self._dtype
        config = model.config
        rate, hop = int(config.sampling_rate), int(config.latent_hop)
        latent_dim = int(config.latent_dim)
        repa_layer = config.repa_dit_layer
        transformer_dtype = next(model.transformer.parameters()).dtype
        vae_dtype = next(model.vae.decoder.parameters()).dtype

        order = sorted(range(len(texts)), key=lambda idx: total_frames[idx])
        ordered_texts = [texts[idx] for idx in order]
        ordered_total = [total_frames[idx] for idx in order]
        ordered_prompt_frames = [prompt_frames[idx] for idx in order]
        ordered_seeds = [seeds[idx] for idx in order]
        batch_size = len(order)
        max_dur = max(ordered_total)

        inputs = self.tokenizer(ordered_texts, padding="longest", return_tensors="pt")
        input_ids = inputs.input_ids.to(device)
        attention_mask = inputs.attention_mask.to(device)
        with autocast_ctx(device, dtype):
            text_condition = model.encode_text(input_ids, attention_mask).to(transformer_dtype)
        text_condition_len = attention_mask.sum(dim=1).to(device)
        text_mask = lens_to_mask(text_condition_len, length=text_condition.shape[1])
        neg_text = torch.zeros_like(text_condition)

        duration_tensor = torch.tensor(ordered_total, device=device, dtype=torch.long)
        mask = lens_to_mask(duration_tensor, length=max_dur)

        latent_cond = torch.zeros(batch_size, max_dur, latent_dim, device=device, dtype=transformer_dtype)
        if prompt_latents is not None:
            for b, idx in enumerate(order):
                p_len = ordered_prompt_frames[b]
                if p_len > 0:
                    latent_cond[b, :p_len] = prompt_latents[idx].to(device=device, dtype=transformer_dtype)
        empty_latent_cond = torch.zeros_like(latent_cond)

        prompt_lens_t = torch.tensor(ordered_prompt_frames, device=device, dtype=torch.long)
        prompt_mask = lens_to_mask(prompt_lens_t, length=max_dur)
        prompt_mask_3d = prompt_mask.unsqueeze(-1)
        gen_mask = mask & ~prompt_mask

        # Per-row deterministic initial noise independent of batch composition.
        y = torch.zeros(batch_size, max_dur, latent_dim, device=device, dtype=torch.float32)
        for b, (dur, row_seed) in enumerate(zip(ordered_total, ordered_seeds, strict=True)):
            gen = torch.Generator(device=device).manual_seed(row_seed)
            y[b, :dur] = torch.randn((dur, latent_dim), device=device, dtype=torch.float32, generator=gen)
        prompt_noise = y.clone()
        latent_cond_f32 = latent_cond.float()

        time_grid = torch.linspace(0.0, 1.0, self.steps, device=device)
        apg_state: list[object | None] = [None]

        with autocast_ctx(device, dtype):
            for step_idx in range(self.steps - 1):
                t_curr = time_grid[step_idx]
                dt = time_grid[step_idx + 1] - t_curr

                x_cond_f32 = torch.where(
                    prompt_mask_3d,
                    prompt_noise * (1.0 - t_curr) + latent_cond_f32 * t_curr,
                    y,
                )
                x_cond = x_cond_f32.to(transformer_dtype)
                pred = model.transformer(
                    x=x_cond,
                    text=text_condition,
                    text_len=text_condition_len,
                    time=t_curr.to(transformer_dtype),
                    mask=mask,
                    cond_mask=text_mask,
                    return_ith_layer=repa_layer,
                    latent_cond=latent_cond,
                )["last_hidden_state"].float()

                if self.cfg_strength < 1e-5:
                    vel = pred
                else:
                    x_uncond = x_cond.masked_fill(prompt_mask_3d, 0.0)
                    null_pred = model.transformer(
                        x=x_uncond,
                        text=neg_text,
                        text_len=text_condition_len,
                        time=t_curr.to(transformer_dtype),
                        mask=mask,
                        cond_mask=text_mask,
                        return_ith_layer=repa_layer,
                        latent_cond=empty_latent_cond,
                    )["last_hidden_state"].float()

                    if self.guidance_method == "cfg":
                        vel = pred + (pred - null_pred) * self.cfg_strength
                    else:
                        denom = (1.0 - t_curr).clamp_min(1e-6)
                        pred_sample = x_cond_f32 + (1.0 - t_curr) * pred
                        null_sample = x_cond_f32 + (1.0 - t_curr) * null_pred
                        guided = _apg_step(
                            pred_sample,
                            null_sample,
                            self.cfg_strength,
                            gen_mask,
                            apg_state,
                        )
                        vel = torch.where(
                            gen_mask.unsqueeze(-1),
                            (guided - x_cond_f32) / denom,
                            torch.zeros_like(pred),
                        )

                y = y + vel * dt

        # Bucket by equal generated frame length so VAE convolutions never see zero-padded tails.
        gen_lengths = [tot - pf for tot, pf in zip(ordered_total, ordered_prompt_frames, strict=True)]
        buckets: dict[int, list[int]] = defaultdict(list)
        for b, gl in enumerate(gen_lengths):
            buckets[gl].append(b)

        outputs: list[bytes | None] = [None] * batch_size
        with autocast_ctx(device, dtype):
            for gl, bucket in buckets.items():
                gen_latents = (
                    torch.stack(
                        [
                            y[
                                b,
                                ordered_prompt_frames[b] : ordered_prompt_frames[b] + gl,
                            ]
                            for b in bucket
                        ]
                    )
                    .permute(0, 2, 1)
                    .to(vae_dtype)
                )
                waveforms = model.vae.decode(gen_latents).squeeze(1).float().cpu().numpy()
                for local_idx, b in enumerate(bucket):
                    outputs[order[b]] = encode_wav_bytes(waveforms[local_idx, : gl * hop], rate)

        return ordered(outputs)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import numpy as np

        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        _validate_languages(language, "LongCat1B")
        if self.model is None:
            self._load()
        assert self.model is not None and self.utils is not None and self._device is not None

        config = self.model.config
        rate, hop = int(config.sampling_rate), int(config.latent_hop)
        max_frames = int(config.max_wav_duration * rate // hop)
        utils = self.utils

        with gpu_inference_guard(self._device):
            full_texts: list[str] = []
            total_frames: list[int] = []
            prompt_latents: list[object] = []
            prompt_frames_list: list[int] = []

            prompts = self._prompt_cache.get_many(reference_audio, self._encode_prompts)
            for item_text, (latent_cpu, p_frames), ref_text in zip(
                text, prompts, reference_text, strict=True
            ):
                norm_text = utils.normalize_text(item_text)
                seconds = utils.approx_duration_from_text(norm_text, max_duration=float("inf"))
                prompt_text = utils.normalize_text(ref_text or "")
                full_text = f"{prompt_text} {norm_text}" if prompt_text else norm_text
                if prompt_text:
                    estimate = utils.approx_duration_from_text(
                        prompt_text, max_duration=config.max_wav_duration
                    )
                    if estimate > 0:
                        seconds *= float(np.clip(p_frames * hop / rate / estimate, 1.0, 1.5))
                frames = int(seconds * rate // hop) + p_frames
                if frames > max_frames:
                    raise GenerationLimitError("LongCat-AudioDiT reached its generation limit")
                full_texts.append(full_text)
                total_frames.append(frames)
                prompt_latents.append(latent_cpu)
                prompt_frames_list.append(p_frames)

            return self._generate_batch(
                texts=full_texts,
                total_frames=total_frames,
                seeds=seed,
                prompt_latents=prompt_latents,
                prompt_frames=prompt_frames_list,
            )
