"""SupraTTS 0.1 Beta: a 29.6M Glow-TTS with a stochastic duration predictor and a 13.9M
HiFi-GAN vocoder (43.5M together), built on Coqui TTS, 22.05 kHz, English only (no Polish),
MIT. It has one fixed LJSpeech voice and does not clone.

Runs true length-sorted batched Glow-TTS + HiFi-GAN inference with per-row deterministic
latent noise, exact unpadded audio slicing, explicit precision support, and zero runtime
downloads.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import complete

WEIGHTS = "model.pth"
SupraTTSPrecision = Literal["bf16", "fp16", "fp32"]


class SupraTTS:
    """Stateful batched SupraTTS 0.1 Beta op (Glow-TTS + HiFi-GAN)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: SupraTTSPrecision = "bf16",
        inference_noise_scale: float = 0.333,
        noise_scale_dp: float = 0.8,
        length_scale: float = 1.0,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported SupraTTS precision {precision!r}")
        if inference_noise_scale < 0.0:
            raise ValueError(f"inference_noise_scale must be non-negative, got {inference_noise_scale!r}")
        if noise_scale_dp < 0.0:
            raise ValueError(f"noise_scale_dp must be non-negative, got {noise_scale_dp!r}")
        if length_scale <= 0.0:
            raise ValueError(f"length_scale must be positive, got {length_scale!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: SupraTTSPrecision = precision
        self.inference_noise_scale = float(inference_noise_scale)
        self.noise_scale_dp = float(noise_scale_dp)
        self.length_scale = float(length_scale)

        self._tokenizer = None
        self._model = None
        self._vocoder = None
        self._sample_rate: int = 22050
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        if self._model is not None:
            return
        from TTS.config import load_config
        from TTS.tts.configs.glow_tts_config import GlowTTSConfig
        from TTS.tts.utils.text.tokenizer import TTSTokenizer
        from TTS.utils.audio import AudioProcessor
        from TTS.vocoder.models import setup_model

        config_path = self.model_dir / "config.json"
        ckpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        vocoder_config_path = self.model_dir / "vocoder_config.json"
        vocoder_ckpt_path = self.model_dir / "vocoder.pth"
        for required in (
            config_path,
            ckpt_path,
            vocoder_config_path,
            vocoder_ckpt_path,
        ):
            if not required.is_file():
                raise FileNotFoundError(f"SupraTTS asset not found at {required}")

        device, dtype = resolve_device_dtype(self.precision)
        from infer_v2 import FlareGlowTTS

        config = GlowTTSConfig()
        config.load_json(str(config_path))
        # The published empty `model_args` hides `num_chars` from Coqui TTS 0.27.
        config.model_args = None
        processor = AudioProcessor(**config.audio)
        tokenizer, config = TTSTokenizer.init_from_config(config)
        model = FlareGlowTTS(config, processor, tokenizer=tokenizer)
        model.load_checkpoint(config, str(ckpt_path), eval=True)

        vocoder_config = load_config(str(vocoder_config_path))
        vocoder = setup_model(vocoder_config)
        vocoder.load_checkpoint(vocoder_config, str(vocoder_ckpt_path), eval=True)

        self._device = device
        self._dtype = dtype
        self._tokenizer = tokenizer
        self._model = model.to(device).eval().requires_grad_(False)
        self._vocoder = vocoder.to(device).eval().requires_grad_(False)
        self._sample_rate = int(processor.sample_rate)

    def _forward_batch(self, token_seqs: list[list[int]], seeds: list[int]):
        """True batched Glow-TTS + HiFi-GAN forward pass with per-row latent RNG."""
        import torch
        from TTS.tts.utils.helpers import generate_path, sequence_mask

        assert self._model is not None and self._vocoder is not None and self._device is not None
        model = self._model
        vocoder = self._vocoder
        device = self._device
        batch_size = len(token_seqs)

        x_lengths = torch.tensor([len(seq) for seq in token_seqs], device=device, dtype=torch.long)
        max_t = int(x_lengths.max().item())
        x = torch.zeros((batch_size, max_t), device=device, dtype=torch.long)
        for i, seq in enumerate(token_seqs):
            x[i, : len(seq)] = torch.tensor(seq, device=device, dtype=torch.long)

        with autocast_ctx(device, self._dtype):
            o_mean, o_log_scale, _, x_mask = model.encoder(x, x_lengths, g=None)
            x_dp = model.encoder.duration_predictor.cache

        gens = [torch.Generator(device=device).manual_seed(int(s) & 0xFFFFFFFF) for s in seeds]

        # Run batched StochasticDurationPredictor in FP32 with per-row deterministic noise
        # drawn at each row's exact token length (100% batch-invariant).
        x_mask_f = x_mask.float()
        sdp = model.sdp
        h_dp = sdp.pre(x_dp.float())
        h_dp = sdp.convs(h_dp, x_mask_f)
        h_dp = sdp.proj(h_dp) * x_mask_f
        z_sdp = torch.zeros((batch_size, 2, max_t), device=device, dtype=torch.float32)
        if self.noise_scale_dp > 0.0:
            for i, seq in enumerate(token_seqs):
                t_len = len(seq)
                z_sdp[i, :, :t_len] = (
                    torch.randn(
                        (2, t_len),
                        generator=gens[i],
                        device=device,
                        dtype=torch.float32,
                    )
                    * self.noise_scale_dp
                )
        flows = list(reversed(sdp.flows))
        flows = flows[:-2] + [flows[-1]]
        for flow in flows:
            z_sdp = flow(z_sdp, x_mask_f, g=h_dp, reverse=True)
        logw = z_sdp[:, :1, :]

        w = torch.exp(logw) * x_mask_f * self.length_scale
        w_ceil = torch.clamp_min(torch.ceil(w), 1.0) * x_mask_f
        y_lengths = torch.clamp_min(torch.sum(w_ceil, [1, 2]), model.num_squeeze).long()
        y_lengths = (y_lengths // model.num_squeeze) * model.num_squeeze
        y_lengths_list = y_lengths.tolist()
        max_f = max(y_lengths_list)
        y_mask = sequence_mask(y_lengths, max_f).unsqueeze(1).to(o_mean.dtype)
        attn_mask = x_mask.unsqueeze(-1) * y_mask.unsqueeze(2)
        attn = generate_path(w_ceil.squeeze(1), attn_mask.squeeze(1))

        attn_t = attn.transpose(1, 2).float()
        y_mean = torch.matmul(attn_t, o_mean.float().transpose(1, 2)).transpose(1, 2)
        y_log_scale = torch.matmul(attn_t, o_log_scale.float().transpose(1, 2)).transpose(1, 2)

        # Draw per-row latent noise at each row's exact frame length so channels c >= 1 never
        # shift with batch padding `max_f`.
        n_channels = y_mean.shape[1]
        eps = torch.zeros_like(y_mean, dtype=torch.float32)
        if self.inference_noise_scale > 0.0:
            for i, y_len in enumerate(y_lengths_list):
                eps[i, :, :y_len] = torch.randn(
                    (n_channels, int(y_len)),
                    generator=gens[i],
                    device=device,
                    dtype=torch.float32,
                )
        z = (y_mean + torch.exp(y_log_scale) * eps * self.inference_noise_scale) * y_mask.float()

        with autocast_ctx(device, self._dtype):
            mel, _ = model.decoder(z, y_mask.float(), g=None, reverse=True)
        wav = vocoder.inference(mel.float()).squeeze(1)
        return wav.detach().float().cpu().numpy(), y_lengths_list, max_f

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to SupraTTS must have the same length")
        for lang in language:
            if lang.lower() != "en":
                raise ValueError(f"SupraTTS speaks English only, not {lang!r}")
        for voice in voice_id:
            if voice is not None:
                raise ValueError(
                    f"SupraTTS has one fixed voice and does not support voice_id={voice!r}; pass None"
                )

        self._load()
        assert self._tokenizer is not None

        token_seqs = [self._tokenizer.text_to_ids(item_text) for item_text in text]
        for idx, seq in enumerate(token_seqs):
            if not seq:
                raise ValueError(f"SupraTTS received empty/non-tokenizable text at row {idx}")

        order = sorted(range(len(token_seqs)), key=lambda i: len(token_seqs[i]))
        sorted_seqs = [token_seqs[i] for i in order]
        sorted_seeds = [seed[i] for i in order]

        results: list[bytes | None] = [None] * len(text)
        with gpu_inference_guard(self._device):
            wav_batch, y_lengths, max_f = self._forward_batch(sorted_seqs, sorted_seeds)
            total_samples = wav_batch.shape[-1]
            for pos, orig_idx in enumerate(order):
                n_samples = round(total_samples * (y_lengths[pos] / max_f))
                n_samples = max(1, min(n_samples, total_samples))
                results[orig_idx] = encode_wav_bytes(wav_batch[pos, :n_samples], self._sample_rate)

        return complete(results)
