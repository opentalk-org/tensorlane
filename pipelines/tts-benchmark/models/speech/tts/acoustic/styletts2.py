"""StyleTTS 2 (LibriTTS): a ~148M style-diffusion model with a HiFi-GAN / iSTFTNet decoder,
24 kHz, English only (no Polish), MIT. Clones the voice of a reference recording (no transcript
used).

Loads weights and config strictly from ``model_dir`` (and optional ``checkpoint`` /
``plbert_config_path``) without importing ``styletts2.tts`` (which triggers runtime NLTK
and ``cached_path`` downloads), drops training discriminators to keep VRAM lean,
caches CPU-offloaded reference style vectors in ``RefCache`` without ``/tmp`` files, and runs
true length-sorted batched inference (packed BiLSTM, batched ADPM2 style diffusion with
per-row ``torch.Generator`` noise, and FP32 decoder).
"""

from __future__ import annotations

import math
import re
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import excitation_noise, styles_for_references

WEIGHTS_REL = "Models/LibriTTS/epochs_2nd_00020.pth"
CONFIG_REL = "Models/LibriTTS/config.yml"
SAMPLE_RATE = 24000
SINGLE_INFERENCE_MAX_LEN = 420
MEL_MEAN = -4.0
MEL_STD = 4.0
TAIL_SAMPLES = 50
INFERENCE_PARTS = (
    "bert",
    "bert_encoder",
    "predictor",
    "decoder",
    "text_encoder",
    "diffusion",
    "style_encoder",
    "predictor_encoder",
)
LOW_PREC_PARTS = frozenset(
    {
        "bert",
        "bert_encoder",
        "diffusion",
        "text_encoder",
        "style_encoder",
        "predictor_encoder",
    }
)
StyleTTS2Precision = Literal["bf16", "fp16", "fp32"]


def _strip_module_prefix(state_dict: dict) -> dict:
    return {k.removeprefix("module."): v for k, v in state_dict.items()}


def _segment_text(text: str, max_len: int = SINGLE_INFERENCE_MAX_LEN) -> list[str]:
    stripped = text.strip().replace('"', "")
    if len(stripped) <= max_len:
        return [stripped] if stripped else []
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", stripped) if s.strip()]
    chunks: list[str] = []
    cur = ""
    for sent in sentences:
        if len(sent) > max_len:
            if cur:
                chunks.append(cur)
                cur = ""
            for word in sent.split():
                cand = f"{cur} {word}".strip() if cur else word
                if len(cand) > max_len and cur:
                    chunks.append(cur)
                    cur = word
                else:
                    cur = cand
        else:
            cand = f"{cur} {sent}".strip() if cur else sent
            if len(cand) > max_len and cur:
                chunks.append(cur)
                cur = sent
            else:
                cur = cand
    if cur:
        chunks.append(cur)
    return chunks or [stripped]


def _tokenize_phonemes(phonemized: str) -> str:
    """Split punctuation off words without triggering NLTK punkt downloads."""
    return " ".join(re.findall(r"\w+|[^\w\s]", phonemized))


def _infer_albert_config(bert_state: dict, plbert_config_path: Path | None):
    import yaml
    from transformers import AlbertConfig

    if plbert_config_path is not None and plbert_config_path.is_file():
        cfg = yaml.safe_load(plbert_config_path.read_text(encoding="utf-8"))
        return AlbertConfig(**cfg["model_params"])

    word_emb = bert_state["embeddings.word_embeddings.weight"]
    pos_emb = bert_state["embeddings.position_embeddings.weight"]
    hidden_proj = bert_state["encoder.embedding_hidden_mapping_in.weight"]
    ffn_w = bert_state["encoder.albert_layer_groups.0.albert_layers.0.ffn.weight"]
    return AlbertConfig(
        vocab_size=int(word_emb.shape[0]),
        embedding_size=int(word_emb.shape[1]),
        max_position_embeddings=int(pos_emb.shape[0]),
        hidden_size=int(hidden_proj.shape[0]),
        intermediate_size=int(ffn_w.shape[0]),
        num_hidden_layers=12,
        num_attention_heads=12,
        num_hidden_groups=1,
        inner_group_num=1,
        dropout=0.1,
    )


class StyleTTS2:
    """Stateful batched StyleTTS 2 (LibriTTS) op loaded strictly from ``model_dir``."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: StyleTTS2Precision = "bf16",
        plbert_config_path: Path | None = None,
        alpha: float = 0.3,
        beta: float = 0.7,
        diffusion_steps: int = 5,
        embedding_scale: float = 1.0,
        max_style_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported StyleTTS2 precision {precision!r}")
        if not (0.0 <= float(alpha) <= 1.0):
            raise ValueError(f"StyleTTS2 alpha must be in [0, 1], got {alpha!r}")
        if not (0.0 <= float(beta) <= 1.0):
            raise ValueError(f"StyleTTS2 beta must be in [0, 1], got {beta!r}")
        if int(diffusion_steps) < 2:
            raise ValueError(f"StyleTTS2 diffusion_steps must be >= 2, got {diffusion_steps!r}")
        if float(embedding_scale) < 0.0:
            raise ValueError(f"StyleTTS2 embedding_scale must be non-negative, got {embedding_scale!r}")
        if int(max_style_cache) <= 0:
            raise ValueError(f"StyleTTS2 max_style_cache must be positive, got {max_style_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: StyleTTS2Precision = precision
        self.plbert_config_path = Path(plbert_config_path) if plbert_config_path is not None else None
        self.alpha = float(alpha)
        self.beta = float(beta)
        self.diffusion_steps = int(diffusion_steps)
        self.embedding_scale = float(embedding_scale)

        self._parts: dict[str, object] | None = None
        self._device = None
        self._dtype = None
        self._to_mel = None
        self._phonemizer = None
        self._text_cleaner = None
        self._sigma_schedule = None
        self._styles: RefCache = RefCache(max_entries=int(max_style_cache))

    def _load(self) -> None:
        if self._parts is not None:
            return
        import torch
        import torchaudio
        import yaml
        from styletts2 import models, utils
        from styletts2.Modules.diffusion.sampler import KarrasSchedule
        from styletts2.phoneme import GruutPhonemizer
        from styletts2.text_utils import TextCleaner
        from styletts2.Utils.PLBERT.util import CustomAlbert

        config_path = self.model_dir / CONFIG_REL
        if not config_path.is_file():
            config_path = self.model_dir / "config.yml"
        if not config_path.is_file():
            raise FileNotFoundError(f"StyleTTS 2 config.yml not found in {self.model_dir}")

        weights_path = self.checkpoint or (self.model_dir / WEIGHTS_REL)
        if not weights_path.is_file():
            weights_path = self.model_dir / "epochs_2nd_00020.pth"
        if not weights_path.is_file():
            raise FileNotFoundError(f"StyleTTS 2 weights not found at {weights_path}")

        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        model_params = utils.recursive_munch(config["model_params"])
        saved = torch.load(str(weights_path), map_location="cpu", weights_only=True)
        raw_net = saved["net"]
        bert_state = _strip_module_prefix(raw_net["bert"])

        plbert_cfg_path = self.plbert_config_path
        if plbert_cfg_path is None:
            candidate = self.model_dir / "plbert_config.yml"
            if candidate.is_file():
                plbert_cfg_path = candidate
        bert = CustomAlbert(_infer_albert_config(bert_state, plbert_cfg_path))

        built = models.build_model(model_params, None, None, bert)
        device, dtype = resolve_device_dtype(self.precision)

        # Keep only the 8 inference modules; cast safe encoder/BERT/diffusion weights to target
        # dtype on CPU before GPU transfer (keeping predictor & decoder in float32 for stability).
        parts: dict[str, object] = {}
        for name in INFERENCE_PARTS:
            module = built[name]
            state = _strip_module_prefix(raw_net[name])
            module.load_state_dict(state, strict=False)
            target_dtype = dtype if name in LOW_PREC_PARTS else torch.float32
            module.to(dtype=target_dtype).to(device=device).eval()
            for param in module.parameters():
                param.requires_grad_(False)
            parts[name] = module

        self._parts = parts
        self._device = device
        self._dtype = dtype
        self._to_mel = torchaudio.transforms.MelSpectrogram(
            n_mels=80, n_fft=2048, win_length=1200, hop_length=300
        )
        self._phonemizer = GruutPhonemizer()
        self._text_cleaner = TextCleaner()
        self._sigma_schedule = KarrasSchedule(sigma_min=0.0001, sigma_max=3.0, rho=9.0)

    def _sample_style_diffusion_batch(self, bert_dur, ref_s, generators: list):
        """Batched ADPM2 style diffusion with per-row ``torch.Generator`` noise."""
        import torch

        assert self._parts is not None and self._sigma_schedule is not None and self._device is not None
        device = self._device
        denoise_fn = self._parts["diffusion"].diffusion.denoise_fn
        sigmas = self._sigma_schedule(self.diffusion_steps, device)

        def _per_row_randn():
            return torch.stack(
                [torch.randn((1, 256), generator=g, device=device, dtype=torch.float32) for g in generators],
                dim=0,
            )

        x = sigmas[0] * _per_row_randn()
        for step_i in range(self.diffusion_steps - 1):
            sigma = float(sigmas[step_i].item())
            sigma_next = float(sigmas[step_i + 1].item())
            sigma_up = math.sqrt(sigma_next**2 * (sigma**2 - sigma_next**2) / sigma**2)
            sigma_down = math.sqrt(sigma_next**2 - sigma_up**2)
            sigma_mid = 0.5 * (sigma + sigma_down)

            with autocast_ctx(device, self._dtype):
                denoised = denoise_fn(
                    x,
                    sigma=sigma,
                    embedding=bert_dur,
                    embedding_scale=self.embedding_scale,
                    features=ref_s,
                ).float()
            d = (x - denoised) / sigma
            x_mid = x + d * (sigma_mid - sigma)
            with autocast_ctx(device, self._dtype):
                denoised_mid = denoise_fn(
                    x_mid,
                    sigma=sigma_mid,
                    embedding=bert_dur,
                    embedding_scale=self.embedding_scale,
                    features=ref_s,
                ).float()
            d_mid = (x_mid - denoised_mid) / sigma_mid
            x = x + d_mid * (sigma_down - sigma)
            if sigma_up > 0.0:
                x = x + _per_row_randn() * sigma_up
        return x.squeeze(1)

    def _forward_batch(self, token_seqs: list[list[int]], ref_styles: list, seeds: list[int]) -> list:
        """True batched StyleTTS 2 forward pass (packed BiLSTM, length-bucketed diffusion/decoder)."""
        import torch
        import torch.nn.utils.rnn as rnn_utils

        assert self._parts is not None and self._device is not None and self._dtype is not None
        device = self._device
        bsz = len(token_seqs)
        seq_lens = [len(seq) for seq in token_seqs]
        lengths = torch.tensor(seq_lens, device=device, dtype=torch.long)
        max_t = max(seq_lens)

        tokens = torch.zeros((bsz, max_t), device=device, dtype=torch.long)
        for i, seq in enumerate(token_seqs):
            tokens[i, : len(seq)] = torch.tensor(seq, device=device, dtype=torch.long)
        text_mask = torch.arange(max_t, device=device).unsqueeze(0) >= lengths.unsqueeze(1)
        ref_s = torch.cat(ref_styles, dim=0).float()

        with autocast_ctx(device, self._dtype):
            t_en = self._parts["text_encoder"](tokens, lengths, text_mask)
            bert_dur = self._parts["bert"](tokens, attention_mask=(~text_mask).int())
            bert_dur = bert_dur.masked_fill(text_mask.unsqueeze(-1), 0.0)
            d_en = self._parts["bert_encoder"](bert_dur).transpose(-1, -2)

        # Bucket equal token lengths for style diffusion so padding tokens never affect attention.
        tok_buckets: dict[int, list[int]] = {}
        for i, tok_len in enumerate(seq_lens):
            tok_buckets.setdefault(tok_len, []).append(i)

        s_pred = torch.empty((bsz, 256), device=device, dtype=torch.float32)
        generators = [torch.Generator(device=device).manual_seed(int(seed)) for seed in seeds]
        for tok_len, indices in tok_buckets.items():
            idx_t = torch.tensor(indices, device=device, dtype=torch.long)
            b_gens = [generators[i] for i in indices]
            b_bert = bert_dur.index_select(0, idx_t)[:, :tok_len, :].to(dtype=self._dtype)
            b_ref = ref_s.index_select(0, idx_t).to(dtype=self._dtype)
            s_pred[idx_t] = self._sample_style_diffusion_batch(b_bert, b_ref, b_gens)

        ref = self.alpha * s_pred[:, :128] + (1.0 - self.alpha) * ref_s[:, :128]
        s = self.beta * s_pred[:, 128:] + (1.0 - self.beta) * ref_s[:, 128:]

        predictor = self._parts["predictor"]
        d = predictor.text_encoder(d_en.float(), s, lengths, text_mask)
        # Pack before BiLSTM so trailing padding never leaks into backward hidden states.
        packed = rnn_utils.pack_padded_sequence(d, lengths.cpu(), batch_first=True, enforce_sorted=False)
        x_packed, _ = predictor.lstm(packed)
        x_lstm, _ = rnn_utils.pad_packed_sequence(x_packed, batch_first=True, total_length=max_t)
        duration = torch.sigmoid(predictor.duration_proj(x_lstm)).sum(dim=-1)

        pred_dur = torch.round(duration.float()).clamp(min=1).long().masked_fill(text_mask, 0)
        frame_lens = pred_dur.sum(dim=1).tolist()

        # Bucket equal frame lengths before F0Ntrain and decoder so unpacked BiLSTM / InstanceNorm1d
        # never see zero-padded frames.
        frame_buckets: dict[int, list[int]] = {}
        for i, f_len in enumerate(frame_lens):
            frame_buckets.setdefault(int(f_len), []).append(i)

        wav_out: list = [None] * bsz
        for f_len in sorted(frame_buckets, reverse=True):
            indices = frame_buckets[f_len]
            b_n = len(indices)
            idx_t = torch.tensor(indices, device=device, dtype=torch.long)
            b_max_t = max(seq_lens[i] for i in indices)
            pred_aln = torch.zeros((b_n, b_max_t, f_len), device=device, dtype=torch.float32)
            for b_pos, orig_i in enumerate(indices):
                t_len = seq_lens[orig_i]
                rep_idx = torch.repeat_interleave(
                    torch.arange(t_len, device=device), pred_dur[orig_i, :t_len]
                )
                pred_aln[b_pos, rep_idx, torch.arange(f_len, device=device)] = 1.0

            b_d = d.index_select(0, idx_t)[:, :b_max_t, :].float()
            b_t_en = t_en.index_select(0, idx_t)[:, :, :b_max_t].float()
            b_s = s.index_select(0, idx_t).float()
            b_ref = ref.index_select(0, idx_t).float()

            en = b_d.transpose(-1, -2) @ pred_aln
            asr = b_t_en @ pred_aln
            f0_pred, n_pred = predictor.F0Ntrain(en, b_s)
            with excitation_noise([generators[i] for i in indices]):
                audio = self._parts["decoder"](asr, f0_pred.float(), n_pred.float(), b_ref)
            audio_cpu = audio.squeeze(1).detach().float().cpu().numpy()
            for b_pos, orig_i in enumerate(indices):
                wav = audio_cpu[b_pos]
                wav_out[orig_i] = wav[:-TAIL_SAMPLES] if wav.size > TAIL_SAMPLES else wav
        return wav_out

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to StyleTTS2 must have the same length")
        for lang in language:
            if lang.lower() != "en":
                raise ValueError(f"StyleTTS 2 (LibriTTS) speaks English only, not {lang!r}")

        import numpy as np

        self._load()
        assert self._device is not None and self._phonemizer is not None and self._text_cleaner is not None

        # Split long inputs and phonemize into flat chunks across the batch.
        flat_chunks: list[tuple[int, int, list[int], int]] = []
        row_chunk_counts: list[int] = []
        for row_idx, (item_text, item_seed) in enumerate(zip(text, seed, strict=True)):
            pieces = _segment_text(item_text)
            row_chunk_counts.append(len(pieces))
            for chunk_idx, piece in enumerate(pieces):
                phonemes = self._phonemizer.phonemize(piece)
                tokens = [0, *self._text_cleaner(_tokenize_phonemes(phonemes))]
                flat_chunks.append((row_idx, chunk_idx, tokens, int(item_seed) + chunk_idx))

        if not flat_chunks:
            raise ValueError("StyleTTS 2 received empty text batch")

        order = sorted(range(len(flat_chunks)), key=lambda i: len(flat_chunks[i][2]))
        row_parts: list[list[np.ndarray | None]] = [[None] * c for c in row_chunk_counts]

        with gpu_inference_guard(self._device):
            row_styles = styles_for_references(
                self._styles,
                reference_audio,
                SAMPLE_RATE,
                self._to_mel,
                MEL_MEAN,
                MEL_STD,
                self._parts["style_encoder"],
                self._parts["predictor_encoder"],
                self._device,
                self._dtype,
            )
            sorted_tokens = [flat_chunks[i][2] for i in order]
            sorted_styles = [row_styles[flat_chunks[i][0]] for i in order]
            sorted_seeds = [flat_chunks[i][3] for i in order]

            sorted_wavs = self._forward_batch(sorted_tokens, sorted_styles, sorted_seeds)
            for sorted_pos, orig_idx in enumerate(order):
                row_idx, chunk_idx, _, _ = flat_chunks[orig_idx]
                row_parts[row_idx][chunk_idx] = sorted_wavs[sorted_pos]

        outputs: list[bytes] = []
        for parts in row_parts:
            valid = [p for p in parts if p is not None and p.size]
            samples = np.concatenate(valid) if valid else np.empty(0, dtype=np.float32)
            outputs.append(encode_wav_bytes(samples, SAMPLE_RATE))
        return outputs
