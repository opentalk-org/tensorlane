# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [ "scipy",
#   "kokoro==0.9.4",
#   "misaki[en]==0.9.4",
#   "spacy==3.8.11",
#   "torch==2.11.0",
#   "transformers==5.18.0",
#   "en-core-web-sm @ https://github.com/explosion/spacy-models/releases/download/en_core_web_sm-3.8.0/en_core_web_sm-3.8.0-py3-none-any.whl",
#   "numpy==2.5.4",
#   "soundfile==0.14.0",
# ]
# [[tool.uv.index]]
# name = "pytorch-cpu"
# url = "https://download.pytorch.org/whl/cpu"
# explicit = true
# [tool.uv.sources]
# torch = { index = "pytorch-cpu" }
# ///
"""Kokoro: hexgrad's 82M-parameter StyleTTS 2 style model, Apache 2.0.

Speaks fixed voices (default `af_heart`) without voice cloning. Loads weights and
voice tensors strictly from `model_dir` (and optional `checkpoint`) with zero
runtime downloads. Mixed-length batches use masked AdaIN and row-specific excitation streams.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

from ...audio.wav import encode_wav_bytes
from ...common.batching import packs
from ...common.runtime import (
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ...common.synthesis import Synthesis
from .inference import chunk_seeds

WEIGHTS = "kokoro-v1_0.pth"
SAMPLE_RATE = 24000
HOP_LENGTH = 600
DEFAULT_VOICE = "af_heart"
LANG_CODES: dict[str, str] = {
    "en": "a",
    "en-us": "a",
    "en-gb": "b",
    "es": "e",
    "fr": "f",
    "hi": "h",
    "it": "i",
    "ja": "j",
    "pt": "p",
    "zh": "z",
}
KokoroPrecision = Literal["bf16", "fp16", "fp32"]


class Kokoro:
    """Stateful batched Kokoro TTS op: loads weights once per worker, zero HF downloads."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: KokoroPrecision = "fp16",
        speed: float = 1.0,
        default_voice: str = DEFAULT_VOICE,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported Kokoro precision {precision!r}")
        if speed <= 0:
            raise ValueError(f"Kokoro speed must be positive, got {speed!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: KokoroPrecision = precision
        self.speed = float(speed)
        self.default_voice = default_voice
        self._model = None
        self._device = None
        self._dtype = None
        self._pipelines: dict[str, object] = {}
        self._voices: dict[str, object] = {}

    def _load(self) -> None:
        import torch
        from kokoro import KModel

        config_path = self.model_dir / "config.json"
        weights_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not config_path.is_file():
            raise FileNotFoundError(f"Kokoro config not found at {config_path}")
        if not weights_path.is_file():
            raise FileNotFoundError(f"Kokoro weights not found at {weights_path}")

        device, dtype = resolve_device_dtype(self.precision)
        # Keep model weights in FP32 so ISTFTNet STFT/AdaIN stays numerically stable;
        # `self._dtype` controls autocast on BERT, duration predictor, F0/N, and text encoder.
        with torch.random.fork_rng(devices=[]):
            model = KModel(repo_id="local", config=str(config_path), model=str(weights_path))
        self._device = device
        self._dtype = dtype
        self._model = model.to(device=device).eval()

    def _pipeline(self, lang_code: str):
        if lang_code not in self._pipelines:
            from kokoro import KPipeline

            self._pipelines[lang_code] = KPipeline(lang_code=lang_code, repo_id="local", model=False)
        return self._pipelines[lang_code]

    def _voice_pack(self, voice_name: str):
        if Path(voice_name).name != voice_name or "," in voice_name:
            raise ValueError(
                f"Unsafe or blended Kokoro voices ({voice_name!r}) are not supported; pass a single voice name"
            )
        if voice_name not in self._voices:
            import torch

            voice_path = self.model_dir / "voices" / f"{voice_name}.pt"
            if not voice_path.is_file():
                raise FileNotFoundError(f"Kokoro voice tensor not found at {voice_path}")
            self._voices[voice_name] = torch.load(voice_path, weights_only=True, map_location=self._device)
        return self._voices[voice_name]

    def _phonemize(self, text: str, lang_code: str) -> list[str]:
        pipe = self._pipeline(lang_code)
        chunks: list[str] = []
        for segment in re.split(r"\n+", text.strip()):
            if not segment.strip():
                continue
            if lang_code in "ab":
                _, tokens = pipe.g2p(segment)
                for _, ps, _ in pipe.en_tokenize(tokens):
                    if ps:
                        chunks.append(ps[:510])
            else:
                ps, _ = pipe.g2p(segment)
                if ps:
                    for start in range(0, len(ps), 510):
                        piece = ps[start : start + 510]
                        if piece:
                            chunks.append(piece)
        return chunks

    def _forward_batch(self, items: list[tuple[str, str]], seeds: list[int]):
        """True batched forward pass over `(phonemes, voice_name)` chunks."""
        import torch
        import torch.nn.utils.rnn as rnn_utils

        from .kokoro_decoder import decode, prosody

        assert self._model is not None and self._device is not None and self._dtype is not None
        model = self._model
        device = self._device
        vocab = model.vocab
        batch_size = len(items)

        seqs = [[0, *(vocab[p] for p in ps if p in vocab), 0] for ps, _ in items]
        lengths = torch.tensor([len(s) for s in seqs], device=device, dtype=torch.long)
        max_t = int(lengths.max().item())
        input_ids = torch.zeros((batch_size, max_t), device=device, dtype=torch.long)
        for i, seq in enumerate(seqs):
            input_ids[i, : len(seq)] = torch.tensor(seq, device=device, dtype=torch.long)

        ref_s = torch.stack(
            [self._voice_pack(voice)[min(len(ps), 510) - 1].squeeze(0) for ps, voice in items],
            dim=0,
        )
        text_mask = torch.arange(max_t, device=device).unsqueeze(0) >= lengths.unsqueeze(1)
        s_style = ref_s[:, 128:]

        with autocast_ctx(device, self._dtype):
            bert_dur = model.bert(input_ids, attention_mask=(~text_mask).int())
            d_en = model.bert_encoder(bert_dur).transpose(-1, -2)
            d = model.predictor.text_encoder(d_en, s_style, lengths, text_mask)
            # Pack before BiLSTM so trailing padding never leaks into backward hidden states.
            packed = rnn_utils.pack_padded_sequence(d, lengths.cpu(), batch_first=True, enforce_sorted=False)
            x_packed, _ = model.predictor.lstm(packed)
            x, _ = rnn_utils.pad_packed_sequence(x_packed, batch_first=True, total_length=max_t)
            duration = torch.sigmoid(model.predictor.duration_proj(x)).sum(dim=-1) / self.speed

        pred_dur = torch.round(duration.float()).clamp(min=1).long().masked_fill(text_mask, 0)
        frame_lens = pred_dur.sum(dim=1)
        max_f = int(frame_lens.max().item())
        positions = torch.arange(max_f, device=device).expand(batch_size, -1).contiguous()
        aligned = torch.searchsorted(pred_dur.cumsum(-1), positions, right=True)
        valid = positions < frame_lens[:, None]

        def expand(hidden):
            indices = aligned.clamp_max(max_t - 1)[:, None].expand(-1, hidden.size(1), -1)
            return hidden.float().gather(-1, indices) * valid[:, None]

        en = expand(d.transpose(1, 2))
        f0, n = prosody(model.predictor, en, frame_lens, s_style)
        with autocast_ctx(device, self._dtype):
            text = model.text_encoder(input_ids, lengths, text_mask)
        audio = decode(
            model.decoder,
            expand(text),
            f0,
            n,
            ref_s[:, :128].float(),
            frame_lens,
            seeds,
        )
        return audio, frame_lens.tolist()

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
            raise ValueError("All batched inputs to Kokoro must have the same length")

        import numpy as np

        if self._model is None:
            self._load()

        # Collect all phonemized chunks across the batch, then length-sort for minimal padding.
        flat_chunks: list[tuple[int, int, str, str]] = []
        row_chunk_counts: list[int] = []
        for row_idx, (row_text, row_lang, row_voice) in enumerate(zip(text, language, voice_id, strict=True)):
            lang_key = row_lang.lower()
            if lang_key not in LANG_CODES:
                raise ValueError(f"Kokoro does not support language {row_lang!r}")
            voice = row_voice or self.default_voice
            pieces = self._phonemize(row_text, LANG_CODES[lang_key])
            if not pieces:
                raise ValueError(f"No Kokoro phonemes for request {row_idx}")
            row_chunk_counts.append(len(pieces))
            for chunk_idx, ps in enumerate(pieces):
                flat_chunks.append((row_idx, chunk_idx, ps, voice))

        row_parts: list[list[np.ndarray | None]] = [[None] * count for count in row_chunk_counts]
        streams = chunk_seeds(seed, [owner for owner, *_ in flat_chunks])
        with gpu_inference_guard(self._device):
            for order in packs([len(chunk[2]) for chunk in flat_chunks], max_rows=32, budget=2400):
                items = [(flat_chunks[i][2], flat_chunks[i][3]) for i in order]
                audio, lengths = self._forward_batch(items, [streams[i] for i in order])
                audio_cpu = audio.detach().float().cpu().numpy()
                for samples, length, orig_idx in zip(audio_cpu, lengths, order, strict=True):
                    row_idx, chunk_idx, _, _ = flat_chunks[orig_idx]
                    row_parts[row_idx][chunk_idx] = samples[: length * HOP_LENGTH]

        outputs: list[bytes] = []
        for parts in row_parts:
            if any(part is None or not part.size for part in parts):
                raise ValueError("Kokoro omitted a chunk")
            outputs.append(encode_wav_bytes(np.concatenate(parts), SAMPLE_RATE))
        return outputs


class KokoroSynthesis(Synthesis):
    def __init__(self):
        super().__init__(Kokoro)

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
            voice_id=voice_id,
            seed=seed,
        )
