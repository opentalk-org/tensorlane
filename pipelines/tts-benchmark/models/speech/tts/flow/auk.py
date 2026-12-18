"""AuK: Tencent's 1.53B flow-matching model for speech generation and editing, instructed
through a frozen Qwen2.5-Omni-3B encoder, 24 kHz. Its cards name Chinese and English only:
no Polish. MIT code and weights, Qwen Research (non-commercial) encoder. It clones the
voice of a reference recording; the transcript sets the estimated duration of the take.
"""

import math
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)

_MAX_REF_CACHE = 64
_FLASH_T_GRID = [0.0, 0.07612049579620361, 0.2928932309150696, 0.6173166036605835, 1.0]
_FALLBACK_SEC_PER_BYTE = 0.08
AukPrecision = Literal["bf16", "fp16", "fp32"]
_VALID_PRECISIONS = ("bf16", "fp16", "fp32")


def _load_checkpoint_strict(model, checkpoint: Path) -> None:
    from safetensors.torch import load_file

    state = load_file(str(checkpoint), device="cpu")
    if any(key.startswith("text_encoder.") for key in state):
        model.load_state_dict(state, strict=True)
        return
    transformer_state = {
        key.removeprefix("transformer."): value
        for key, value in state.items()
        if key.startswith("transformer.")
    }
    extra = {key: value for key, value in state.items() if not key.startswith("transformer.")}
    for name in ("layer_weights", "layer_scale"):
        if name in extra:
            getattr(model, name).data.copy_(extra.pop(name))
    if extra:
        raise ValueError(f"Unexpected keys in checkpoint {checkpoint}: {sorted(extra)[:10]}")
    model.transformer.load_state_dict(transformer_state, strict=True)


class Auk:
    """Stateful batched AuK op: loads weights on CPU, casts once, caches VAE reference latents
    on CPU, and runs batched Qwen2.5-Omni conditioning + batched DiT flow-matching ODE steps."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: AukPrecision = "bf16",
        text_encoder_dir: Path | None = None,
        nfe: int = 32,
        cfg_strength: float = 2.0,
        sway_sampling_coef: float | None = -1.0,
        max_gen_seconds: float = 60.0,
    ) -> None:
        if precision not in _VALID_PRECISIONS:
            raise ValueError(f"Unsupported precision {precision!r}")
        if max_gen_seconds <= 0.5:
            raise ValueError(f"max_gen_seconds must be > 0.5, got {max_gen_seconds}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.text_encoder_dir = (
            Path(text_encoder_dir) if text_encoder_dir is not None else self.model_dir / "qwen"
        )
        self.nfe = nfe
        self.cfg_strength = cfg_strength
        self.sway_sampling_coef = sway_sampling_coef
        self.max_gen_seconds = max_gen_seconds
        self._engine = None
        self._device = None
        self._dtype = None
        self._ref_cache: RefCache[tuple[object, int, float, object]] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:
        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"AuK model_dir not found locally: {self.model_dir}")
        if not self.text_encoder_dir.is_dir():
            raise FileNotFoundError(f"AuK text_encoder_dir not found locally: {self.text_encoder_dir}")
        import torch
        from auk.infer.infer_auk import AukInfer

        device, target_dtype = resolve_device_dtype(self.precision)
        self._device = device
        self._dtype = target_dtype
        (weights,) = self.model_dir.glob("auk_*.safetensors")
        # Load on CPU first, cast linear weights once, then transfer to GPU (zero VRAM ping-pong).
        engine = AukInfer(
            str(self.model_dir / "config.yaml"),
            str(weights),
            device="cpu",
            dtype=self.precision if target_dtype != torch.float32 else "fp32",
            qwen_path=str(self.text_encoder_dir),
        )
        if self.checkpoint is not None:
            _load_checkpoint_strict(engine.model, self.checkpoint)
        if target_dtype != torch.float32:
            for module in engine.model.transformer.modules():
                if isinstance(module, torch.nn.Linear):
                    module.to(target_dtype)
        engine.vae_model = engine.vae_model.to(device).eval()
        engine.model = engine.model.to(device).eval()
        engine.device = str(device)
        self._engine = engine

    def _encode_references(self, references):
        """One VAE pass over distinct references with independent posterior sampling."""
        import torch
        from torch.nn.utils.rnn import pad_sequence

        engine = self._engine
        vae = engine.vae_model
        rate = engine.target_sample_rate
        qwen_sr = int(getattr(engine.model.text_processor.feature_extractor, "sampling_rate", 16000))
        waves = [torch.from_numpy(decode_wav_bytes(raw, rate=rate)[0].copy()) for raw in references]
        counts = [len(w) // vae.hop_size for w in waves]
        if min(counts) < 1:
            raise ValueError("Reference audio is too short for AuK VAE encoding")
        padded = pad_sequence(waves, batch_first=True).to(next(vae.parameters()))
        mean, log_std = vae.audio_encoder(padded[:, None]).chunk(2, 1)
        # Match the checkpoint's encoding_and_normalization with a fresh RNG for each reference.
        results = []
        for i, size in enumerate(counts):
            size = min(size, mean.shape[-1])
            mu = mean[i, :, :size]
            noise = torch.randn(
                mu.shape,
                device=mu.device,
                dtype=mu.dtype,
                generator=torch.Generator(mu.device).manual_seed(0),
            )
            latent = (mu + noise * log_std[i, :, :size].exp()).T.float()
            latent = (latent - vae.global_mean.float()) / vae.global_log_std.float().sqrt()
            if latent.numel() != size * mean.shape[1]:
                raise ValueError("Unexpected AuK posterior shape")
            qwen_audio, _ = decode_wav_bytes(references[i], rate=qwen_sr)
            results.append((latent.reshape(size, -1).cpu(), size, len(waves[i]) / rate, qwen_audio))
        return results

    def _estimate_gen_seconds(self, item_text: str, ref_text: str | None, ref_seconds: float) -> float:
        spoken_bytes = max(1, len(item_text.encode()))
        written_bytes = len((ref_text or "").strip().encode())
        if written_bytes > 0:
            est = ref_seconds * spoken_bytes / written_bytes
        else:
            est = spoken_bytes * _FALLBACK_SEC_PER_BYTE
        return max(0.5, min(est, self.max_gen_seconds))

    def __call__(
        self,
        text: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if self._engine is None:
            self._load()
        assert self._engine is not None

        import torch
        from auk.model.utils import lens_to_mask
        from torch.nn.utils.rnn import pad_sequence
        from torchdiffeq import odeint

        engine = self._engine
        model = engine.model
        device = self._device
        n = len(text)
        outputs: list[bytes | None] = [None] * n

        nfe = 4 if engine.is_flash else self.nfe
        cfg_strength = 0.0 if engine.is_flash else self.cfg_strength
        sway_coef = None if engine.is_flash else self.sway_sampling_coef
        t_grid = _FLASH_T_GRID if engine.is_flash else None

        with gpu_inference_guard(device):
            # Prepare cached reference latents + target durations and sort by total latent length.
            prepared = []
            refs = self._ref_cache.get_many(reference_audio, self._encode_references)
            for idx, (ref_latent_cpu, ref_len, ref_seconds, qwen_audio) in enumerate(refs):
                gen_s = self._estimate_gen_seconds(text[idx], reference_text[idx], ref_seconds)
                gen_len = max(
                    1,
                    math.ceil(gen_s * engine.target_sample_rate / engine.downsample_rate),
                )
                prepared.append((idx, ref_latent_cpu, ref_len, gen_len, qwen_audio))
            prepared.sort(key=lambda item: item[2] + item[3])

            batch = len(prepared)
            param_dtype = next(model.parameters()).dtype
            ref_latents = pad_sequence(
                [item[1].to(device=device, dtype=param_dtype) for item in prepared],
                batch_first=True,
                padding_value=0.0,
            )
            ref_lens = torch.tensor([item[2] for item in prepared], dtype=torch.long, device=device)
            target_lens = torch.tensor([item[3] for item in prepared], dtype=torch.long, device=device)
            ref_mask = lens_to_mask(ref_lens, length=ref_latents.shape[1])
            target_mask = lens_to_mask(target_lens) if batch > 1 else None

            messages_batch = [
                [
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "text",
                                "text": f"Say the following with the same voice: '{text[item[0]]}'",
                            },
                            {"type": "audio", "audio": "reference.wav"},
                        ],
                    }
                ]
                for item in prepared
            ]
            processor = model.text_processor
            formatted = processor.apply_chat_template(
                messages_batch, tokenize=False, add_generation_prompt=True
            )
            # Pass cached 16 kHz numpy waveforms directly to Qwen2_5OmniProcessor (zero temp files).
            cond_inputs = processor(
                text=formatted,
                audio=[item[4] for item in prepared],
                padding=True,
                return_tensors="pt",
            )

            y0 = pad_sequence(
                [
                    torch.randn(
                        item[3],
                        model.num_channels,
                        generator=torch.Generator(device).manual_seed(seed[item[0]]),
                        device=device,
                        dtype=ref_latents.dtype,
                    )
                    for item in prepared
                ],
                batch_first=True,
                padding_value=0.0,
            )
            if t_grid is not None:
                t_steps = torch.tensor(t_grid, device=device, dtype=torch.float32)
            else:
                t_steps = torch.linspace(0, 1, nfe + 1, device=device, dtype=torch.float32)
                if sway_coef is not None:
                    t_steps = t_steps + sway_coef * (torch.cos(torch.pi / 2 * t_steps) - 1 + t_steps)

            try:
                with autocast_ctx(device, self._dtype):
                    text_embeds, context_mask = model.encode_text(cond_inputs, device)

                    def ode_fn(t, x):
                        if cfg_strength < 1e-5:
                            return model.transformer(
                                x=x,
                                text=text_embeds,
                                time=t,
                                mask=target_mask,
                                c_mask=context_mask,
                                ref=ref_latents,
                                ref_mask=ref_mask,
                                drop_audio_cond=False,
                                drop_text=False,
                                cache=True,
                            )
                        pred_cfg = model.transformer(
                            x=x,
                            text=text_embeds,
                            time=t,
                            mask=target_mask,
                            c_mask=context_mask,
                            ref=ref_latents,
                            ref_mask=ref_mask,
                            cfg_infer=True,
                            cache=True,
                        )
                        v_cond, v_uncond = torch.chunk(pred_cfg, 2, dim=0)
                        return v_cond + (v_cond - v_uncond) * cfg_strength

                    trajectory = odeint(ode_fn, y0, t_steps, **model.odeint_kwargs)
            finally:
                model.transformer.clear_cache()

            vae = engine.vae_model
            latent = vae.denormalize(trajectory[-1]).transpose(1, 2).to(next(vae.parameters()))
            if target_mask is not None:
                latent = latent.masked_fill(~target_mask[:, None], 0)
            if not torch.isfinite(latent).all():
                raise RuntimeError("AuK generated latent contains NaN/Inf")
            waves = vae.inference_from_latents(latent)
            if waves.shape != (batch, 1, latent.shape[-1] * vae.hop_size):
                raise ValueError("Unexpected AuK waveform shape")
            if not torch.isfinite(waves).all():
                raise RuntimeError("AuK generated audio contains NaN/Inf")
            for wave, (idx, _, _, length, _) in zip(waves[:, 0].float().cpu(), prepared, strict=True):
                outputs[idx] = encode_wav_bytes(wave[: length * vae.hop_size], int(engine.target_sample_rate))

        return [out for out in outputs if out is not None]
