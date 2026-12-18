"""AuroraTTS-100K: a 95.6K-parameter non-autoregressive model that drives a harmonic and
noise DSP synthesizer at 22.05 kHz. English only (no Polish), Apache 2.0. It has one fixed
voice (LJSpeech) and does not clone.
"""

from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)

_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")


class AuroraTTS:
    """Stateful AuroraTTS-100K op: loads weights once from `model_dir` and batches inference."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "fp32",
        speed: float = 1.0,
        pitch_shift: float = 0.0,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"AuroraTTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if speed <= 0:
            raise ValueError(f"speed must be positive, got {speed}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.speed = speed
        self.pitch_shift = pitch_shift
        self._model = None
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        from transformers import AutoModel

        device, dtype = resolve_device_dtype(self.precision)
        model = AutoModel.from_pretrained(
            str(self.model_dir), trust_remote_code=True, local_files_only=True
        ).eval()
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            model.load_state_dict(load_file(str(self.checkpoint)))
        # Cast on CPU before moving to GPU to avoid holding an fp32 copy in VRAM; keep DSP in fp32
        # so harmonic phase accumulation (`cumsum`) never overflows in fp16/bf16.
        import torch

        model = model.to(dtype=dtype).to(device=device)
        model.net.dsp.to(dtype=torch.float32)
        self._device = device
        self._dtype = dtype
        self._model = model

    def __call__(
        self,
        text: list[str],
        language: list[str],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, seed={len(seed)}"
            )
        if not text:
            return []
        for item_lang in language:
            if item_lang.split("-")[0].lower() != "en":
                raise ValueError(f"AuroraTTS only supports English, got {item_lang!r}")
        if self._model is None:
            self._load()
        assert self._model is not None

        import torch

        device = self._device
        net = self._model.net
        cfg = net.cfg
        n = len(text)
        token_lists = [self._model.tokenize(item_text)[0].tolist() for item_text in text]
        # Sort by token length to minimize padding waste, then restore original order.
        ordered = sorted(range(n), key=lambda i: len(token_lists[i]))
        max_tok_len = max(len(token_lists[i]) for i in ordered)
        ids = torch.zeros((n, max_tok_len), dtype=torch.long, device=device)
        lens_cpu = torch.tensor([len(token_lists[i]) for i in ordered], dtype=torch.long)
        for batch_idx, orig_idx in enumerate(ordered):
            toks = token_lists[orig_idx]
            ids[batch_idx, : len(toks)] = torch.tensor(toks, dtype=torch.long, device=device)

        outputs: list[bytes | None] = [None] * n
        with gpu_inference_guard(device):
            self._model._ensure_buffers()
            with autocast_ctx(device, self._dtype):
                x, mask, logd, pit = net.encode(ids, lens_cpu)
                tok_valid = (ids != 0).float()
                dur = ((logd.float().exp() - 1.0) / self.speed).round().clamp(min=1.0) * tok_valid
                x = x + net.pit_emb(pit.unsqueeze(1).to(x.dtype)) * mask
                frame_lens = dur.sum(dim=1).long().clamp(min=2)
                t_max = int(frame_lens.max().item())
                fmask = (torch.arange(t_max, device=device)[None, None, :] < frame_lens[:, None, None]).to(
                    x.dtype
                )
                h = net.decode(x, dur, mask, t_max, fmask)
                f0n, vuv, log_ah, log_an = net.heads(h)

            f0n, vuv, log_ah, log_an = (
                f0n.float(),
                vuv.float(),
                log_ah.float(),
                log_an.float(),
            )
            f0 = torch.exp(f0n * cfg.f0_std + cfg.f0_mean + self.pitch_shift).clamp(60.0, 600.0)
            voiced = (torch.sigmoid(vuv) > 0.5).float() * fmask[:, 0, :].float()
            max_samples = (t_max - 1) * cfg.hop
            noise = torch.zeros((n, max_samples), device=device, dtype=torch.float32)
            sample_counts: list[int] = []
            for batch_idx, orig_idx in enumerate(ordered):
                row_samples = int(frame_lens[batch_idx].item() - 1) * cfg.hop
                sample_counts.append(row_samples)
                gen = torch.Generator(device=device).manual_seed(seed[orig_idx])
                noise[batch_idx, :row_samples] = torch.randn(
                    row_samples, generator=gen, device=device, dtype=torch.float32
                )
            wavs = net.dsp(f0, voiced, log_ah, log_an, noise=noise).clamp(-1.0, 1.0)
            wavs_cpu = wavs.float().cpu().numpy()
            sample_rate = int(cfg.sr)
            for batch_idx, orig_idx in enumerate(ordered):
                outputs[orig_idx] = encode_wav_bytes(
                    wavs_cpu[batch_idx, : sample_counts[batch_idx]], sample_rate
                )
        return [out for out in outputs if out is not None]
