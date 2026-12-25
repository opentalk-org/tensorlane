"""Vaniq-Edge: an 8.91M compressed VITS with its waveform decoder built in, English only,
no Polish, MIT. It does not clone: the weights hold one fixed voice.

Runs true length-sorted batched VITS inference (`enc_p` -> `dp` -> `flow` -> `dec`)
with per-row deterministic latent noise, exact unpadded audio slicing, explicit precision
support, and zero `/tmp` symlinks or runtime downloads.
"""

from __future__ import annotations

import contextlib
import io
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
VaniqPrecision = Literal["bf16", "fp16", "fp32"]


class Vaniq:
    """Stateful batched Vaniq-Edge VITS op loaded directly from `model_dir`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: VaniqPrecision = "bf16",
        length_scale: float = 1.0,
        noise_scale: float = 0.333,
        noise_scale_w: float = 0.8,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported Vaniq-Edge precision {precision!r}")
        if length_scale <= 0.0:
            raise ValueError(f"length_scale must be positive, got {length_scale!r}")
        if noise_scale < 0.0:
            raise ValueError(f"noise_scale must be non-negative, got {noise_scale!r}")
        if noise_scale_w < 0.0:
            raise ValueError(f"noise_scale_w must be non-negative, got {noise_scale_w!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: VaniqPrecision = precision
        self.length_scale = float(length_scale)
        self.noise_scale = float(noise_scale)
        self.noise_scale_w = float(noise_scale_w)

        self._tts = None
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        if self._tts is not None:
            return
        import torch
        from inference import VaniqTTS

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Vaniq-Edge model directory not found at {self.model_dir}")
        config_path = self.model_dir / "config.json"
        if not config_path.is_file():
            raise FileNotFoundError(f"Vaniq-Edge config not found at {config_path}")
        ckpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not ckpt_path.is_file():
            raise FileNotFoundError(f"Vaniq-Edge checkpoint not found at {ckpt_path}")

        device, dtype = resolve_device_dtype(self.precision)
        # Passing an existing local directory guarantees `VaniqTTS` never invokes `snapshot_download`.
        # When overriding `checkpoint`, initialize `VaniqTTS` on CPU so `model_dir/model.pth` is
        # never loaded onto GPU before replacing with `self.checkpoint`.
        if self.checkpoint is not None:
            tts = VaniqTTS(str(self.model_dir), device="cpu")
            hps = tts.hps
            fresh = type(tts.model)(
                len(tts.symbols),
                hps.data.filter_length // 2 + 1,
                hps.train.segment_size // hps.data.hop_length,
                **hps.model,
            )
            saved = torch.load(str(self.checkpoint), map_location="cpu", weights_only=True)
            saved_state = saved.get("model", saved)
            fresh.load_state_dict(saved_state, strict=True)
            with contextlib.redirect_stdout(io.StringIO()):
                fresh.dec.remove_weight_norm()
                for flow in fresh.flow.flows:
                    if getattr(flow, "enc", None) is not None and hasattr(flow.enc, "remove_weight_norm"):
                        flow.enc.remove_weight_norm()
            tts.model = fresh.to(device).eval().requires_grad_(False)
            tts.device = str(device)
            tts.device_obj = device
        else:
            tts = VaniqTTS(str(self.model_dir), device=str(device))
            tts.model.eval().requires_grad_(False)

        self._tts = tts
        self._device = device
        self._dtype = dtype

    def _forward_batch(self, token_seqs: list[list[int]], seeds: list[int]):
        """True batched VITS `SynthesizerTrn.infer` with per-row latent RNG."""
        import torch

        assert self._tts is not None and self._device is not None
        tts = self._tts
        net = tts.model
        commons = tts.commons
        device = self._device
        batch_size = len(token_seqs)

        x_lengths = torch.tensor([len(seq) for seq in token_seqs], device=device, dtype=torch.long)
        max_t = int(x_lengths.max().item())
        x = torch.zeros((batch_size, max_t), device=device, dtype=torch.long)
        for i, seq in enumerate(token_seqs):
            x[i, : len(seq)] = torch.tensor(seq, device=device, dtype=torch.long)

        with autocast_ctx(device, self._dtype):
            enc_x, m_p, logs_p, x_mask = net.enc_p(x, x_lengths)

        gens = [torch.Generator(device=device).manual_seed(int(s) & 0xFFFFFFFF) for s in seeds]

        x_mask_f = x_mask.float()
        if net.use_sdp:
            # Run batched StochasticDurationPredictor in FP32 with per-row deterministic noise
            # drawn at each row's exact token length (100% batch-invariant).
            sdp = net.dp
            h_dp = sdp.pre(enc_x.float())
            h_dp = sdp.convs(h_dp, x_mask_f)
            h_dp = sdp.proj(h_dp) * x_mask_f
            z_sdp = torch.zeros((batch_size, 2, max_t), device=device, dtype=torch.float32)
            if self.noise_scale_w > 0.0:
                for i, seq in enumerate(token_seqs):
                    t_len = len(seq)
                    z_sdp[i, :, :t_len] = (
                        torch.randn(
                            (2, t_len),
                            generator=gens[i],
                            device=device,
                            dtype=torch.float32,
                        )
                        * self.noise_scale_w
                    )
            flows = list(reversed(sdp.flows))
            flows = flows[:-2] + [flows[-1]]
            for flow in flows:
                z_sdp = flow(z_sdp, x_mask_f, g=h_dp, reverse=True)
            logw = z_sdp[:, :1, :]
        else:
            logw = net.dp(enc_x.float(), x_mask_f, g=None)

        w = torch.exp(logw) * x_mask_f * self.length_scale
        w_ceil = torch.ceil(w)
        y_lengths = torch.clamp_min(torch.sum(w_ceil, [1, 2]), 1.0).long()
        y_lengths_list = y_lengths.tolist()
        max_f = max(y_lengths_list)
        y_mask = torch.unsqueeze(commons.sequence_mask(y_lengths, max_f), 1).to(x_mask.dtype)
        attn_mask = torch.unsqueeze(x_mask, 2) * torch.unsqueeze(y_mask, -1)
        attn = commons.generate_path(w_ceil, attn_mask)

        attn_sq = attn.squeeze(1).float()
        m_p_aln = torch.matmul(attn_sq, m_p.float().transpose(1, 2)).transpose(1, 2)
        logs_p_aln = torch.matmul(attn_sq, logs_p.float().transpose(1, 2)).transpose(1, 2)

        # Draw per-row latent noise at each row's exact frame length so channels c >= 1 never
        # shift with batch padding `max_f`.
        n_channels = m_p_aln.shape[1]
        eps = torch.zeros_like(m_p_aln, dtype=torch.float32)
        if self.noise_scale > 0.0:
            for i, y_len in enumerate(y_lengths_list):
                eps[i, :, :y_len] = torch.randn(
                    (n_channels, int(y_len)),
                    generator=gens[i],
                    device=device,
                    dtype=torch.float32,
                )
        z_p = m_p_aln + eps * torch.exp(logs_p_aln) * self.noise_scale

        with autocast_ctx(device, self._dtype):
            z = net.flow(z_p, y_mask.float(), g=None, reverse=True)
        wav = net.dec((z * y_mask).float(), g=None).squeeze(1)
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
            raise ValueError("All batched inputs to Vaniq-Edge must have the same length")
        for lang in language:
            if lang.lower() != "en":
                raise ValueError(f"Vaniq-Edge speaks English only, not {lang!r}")
        for voice in voice_id:
            if voice is not None:
                raise ValueError(
                    f"Vaniq-Edge has one fixed voice and does not support voice_id={voice!r}; pass None"
                )

        self._load()
        assert self._tts is not None
        tts = self._tts

        token_seqs: list[list[int]] = []
        for idx, item_text in enumerate(text):
            clean_text = tts._normalize_text(item_text)
            stn_tst = tts.text_to_sequence(clean_text, ["english_cleaners2"])
            seq = tts.commons.intersperse(stn_tst, 0)
            if not seq:
                raise ValueError(f"Vaniq-Edge received empty/non-tokenizable text at row {idx}")
            token_seqs.append(seq)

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
                results[orig_idx] = encode_wav_bytes(wav_batch[pos, :n_samples], int(tts.sample_rate))

        return complete(results)
