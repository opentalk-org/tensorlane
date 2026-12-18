"""ZipVoice: k2-fsa's 123M flow-matching Zipformer model with a Vocos vocoder, Chinese and
English, no Polish, Apache 2.0. Clones the voice of a reference recording and requires its
transcript.

Loads ZipVoice and Vocos weights strictly from local `model_dir` / `vocoder_dir` (zero
runtime downloads, zero `/tmp` I/O), casts ZipVoice weights on CPU before moving to CUDA,
caches reference acoustic features in memory via `RefCache`, and runs true batched
flow-matching ODE integration + batched Vocos decoding over length-sorted chunks with
per-row `torch.Generator` noise.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)

TARGET_RMS = 0.1
FEAT_SCALE = 0.1
CROSS_FADE_S = 0.1
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
_CHUNK_SEED_STRIDE = 1_000_003
ZipVoicePrecision = Literal["bf16", "fp16", "fp32"]


def _normalize_language(lang: str) -> str:
    code = lang.strip().lower().replace("_", "-").split("-")[0]
    if code not in _SUPPORTED_LANGUAGES:
        raise ValueError(f"ZipVoice supports only English ('en') and Chinese ('zh'), got language={lang!r}")
    return code


def _cross_fade(left, right, fade_samples: int):
    import numpy as np

    if fade_samples <= 0 or len(left) < fade_samples or len(right) < fade_samples:
        return np.concatenate([left, right])
    fade_out = np.linspace(1.0, 0.0, fade_samples, dtype=np.float32)
    fade_in = np.linspace(0.0, 1.0, fade_samples, dtype=np.float32)
    overlap = left[-fade_samples:] * fade_out + right[:fade_samples] * fade_in
    return np.concatenate([left[:-fade_samples], overlap, right[fade_samples:]])


class ZipVoice:
    """Stateful ZipVoice flow-matching + Vocos op with true batched inference and `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: ZipVoicePrecision = "bf16",
        vocoder_dir: Path | None = None,
        num_step: int = 16,
        guidance_scale: float = 1.0,
        speed: float = 1.0,
        t_shift: float = 0.5,
        max_reference_cache: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"ZipVoice does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if num_step < 1:
            raise ValueError(f"ZipVoice `num_step` must be >= 1, got {num_step!r}")
        if guidance_scale < 0.0:
            raise ValueError(f"ZipVoice `guidance_scale` must be >= 0, got {guidance_scale!r}")
        if speed <= 0.0:
            raise ValueError(f"ZipVoice `speed` must be positive, got {speed!r}")
        if t_shift <= 0.0:
            raise ValueError(f"ZipVoice `t_shift` must be positive, got {t_shift!r}")
        if max_reference_cache < 1:
            raise ValueError(f"ZipVoice `max_reference_cache` must be >= 1, got {max_reference_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: ZipVoicePrecision = precision
        self.vocoder_dir = Path(vocoder_dir) if vocoder_dir is not None else self.model_dir / "vocoder"
        self.num_step = int(num_step)
        self.guidance_scale = float(guidance_scale)
        self.speed = float(speed)
        self.t_shift = float(t_shift)
        self.max_reference_cache = int(max_reference_cache)

        self._model = None
        self._vocoder = None
        self._tokenizer = None
        self._feature_extractor = None
        self._device = None
        self._dtype = None
        self._sample_rate: int = 24000
        self._ref_cache: RefCache[tuple[object, float, float]] = RefCache(
            max_entries=self.max_reference_cache
        )

    def _load(self) -> None:
        import safetensors.torch
        import torch
        from vocos import Vocos
        from zipvoice.models.zipvoice import ZipVoice as _ZipVoice
        from zipvoice.tokenizer.tokenizer import EmiliaTokenizer
        from zipvoice.utils.feature import VocosFbank

        sub = self.model_dir / "zipvoice" if (self.model_dir / "zipvoice").is_dir() else self.model_dir
        config_path = sub / "model.json"
        tokens_path = sub / "tokens.txt"
        weights_path = self.checkpoint or (sub / "model.safetensors")
        if not config_path.is_file():
            raise FileNotFoundError(f"ZipVoice config not found at {config_path}")
        if not tokens_path.is_file():
            raise FileNotFoundError(f"ZipVoice tokens file not found at {tokens_path}")
        if not weights_path.is_file():
            raise FileNotFoundError(f"ZipVoice weights not found at {weights_path}")

        voc_config = self.vocoder_dir / "config.yaml"
        voc_weights = self.vocoder_dir / "pytorch_model.bin"
        if not voc_config.is_file() or not voc_weights.is_file():
            raise FileNotFoundError(
                f"ZipVoice vocoder files not found at {self.vocoder_dir}; pass `vocoder_dir`"
            )

        device, dtype = resolve_device_dtype(self.precision)
        config = json.loads(config_path.read_text(encoding="utf-8"))
        tokenizer = EmiliaTokenizer(token_file=str(tokens_path))

        # Load and cast ZipVoice weights on CPU before moving to CUDA (avoids fp32+bf16 spike).
        model = _ZipVoice(
            **config["model"],
            vocab_size=tokenizer.vocab_size,
            pad_id=tokenizer.pad_id,
        )
        safetensors.torch.load_model(model, str(weights_path))
        model.to(dtype=dtype)
        model.to(device=device).eval()

        # Load Vocos strictly locally (zero HuggingFace network calls); keep float32 for ISTFT.
        vocoder = Vocos.from_hparams(str(voc_config))
        voc_sd = torch.load(str(voc_weights), weights_only=True, map_location="cpu")
        vocoder.load_state_dict(voc_sd)
        vocoder.to(device=device).eval()

        self._model = model
        self._vocoder = vocoder
        self._tokenizer = tokenizer
        self._feature_extractor = VocosFbank()
        self._device = device
        self._dtype = dtype
        self._sample_rate = int(config["feature"]["sampling_rate"])

    def _reference_features(self, ref_bytes: bytes):
        """Return `(prompt_features_cpu [T_ref, C], prompt_rms, prompt_duration_s)`."""
        assert self._feature_extractor is not None

        def compute(data: bytes):
            import torch
            from zipvoice.utils.infer import remove_silence, rms_norm

            samples, _ = decode_wav_bytes(data, rate=self._sample_rate)
            prompt_wav = torch.from_numpy(samples.copy()).unsqueeze(0)
            prompt_wav = remove_silence(prompt_wav, self._sample_rate, only_edge=False, trail_sil=200)
            prompt_wav, prompt_rms = rms_norm(prompt_wav, TARGET_RMS)
            prompt_duration = float(prompt_wav.shape[-1] / self._sample_rate)
            feats = self._feature_extractor.extract(prompt_wav, sampling_rate=self._sample_rate) * FEAT_SCALE
            return feats.float().cpu(), float(prompt_rms), prompt_duration

        return self._ref_cache.get_or_compute(ref_bytes, compute)

    def _sample_batch(
        self,
        tokens: list[list[int]],
        prompt_tokens: list[list[int]],
        prompt_feats: list,
        seeds: list[int],
    ):
        """True batched ZipVoice flow-matching ODE + batched Vocos decode."""
        import torch
        from zipvoice.utils.common import make_pad_mask

        assert (
            self._model is not None
            and self._vocoder is not None
            and self._device is not None
            and self._dtype is not None
        )
        model = self._model
        vocoder = self._vocoder
        device, dtype = self._device, self._dtype
        batch_size = len(tokens)
        prompt_lens = [int(feat.shape[0]) for feat in prompt_feats]
        max_prompt_len = max(prompt_lens)
        feat_dim = int(prompt_feats[0].shape[-1])

        padded_prompt = torch.zeros(batch_size, max_prompt_len, feat_dim, device=device, dtype=dtype)
        for i, (feat_cpu, p_len) in enumerate(zip(prompt_feats, prompt_lens, strict=True)):
            padded_prompt[i, :p_len] = feat_cpu.to(device=device, dtype=dtype)
        prompt_lens_t = torch.tensor(prompt_lens, dtype=torch.long, device=device)

        with autocast_ctx(device, dtype):
            text_condition, padding_mask = model.forward_text_inference_ratio_duration(
                tokens=tokens,
                prompt_tokens=prompt_tokens,
                prompt_features_lens=prompt_lens_t,
                speed=self.speed,
            )
            num_frames = int(text_condition.shape[1])
            speech_condition = torch.nn.functional.pad(padded_prompt, (0, 0, 0, num_frames - max_prompt_len))
            speech_cond_mask = make_pad_mask(prompt_lens_t, num_frames)
            speech_condition = torch.where(
                speech_cond_mask.unsqueeze(-1),
                torch.zeros_like(speech_condition),
                speech_condition,
            )

            # Per-row deterministic noise so each row is invariant to batch size and neighbors.
            total_lens = (~padding_mask).sum(dim=-1).tolist()
            x0 = torch.zeros(batch_size, num_frames, feat_dim, device=device, dtype=torch.float32)
            for i, (t_len, row_seed) in enumerate(zip(total_lens, seeds, strict=True)):
                gen = torch.Generator(device=device).manual_seed(int(row_seed))
                x0[i, :t_len] = torch.randn(
                    t_len, feat_dim, generator=gen, device=device, dtype=torch.float32
                )

            x1 = model.solver.sample(
                x=x0.to(dtype=dtype),
                text_condition=text_condition,
                speech_condition=speech_condition,
                padding_mask=padding_mask,
                num_step=self.num_step,
                guidance_scale=self.guidance_scale,
                t_shift=self.t_shift,
            )

        # Bucket equal generated lengths before Vocos decode so zero log-mel padding never bleeds.
        buckets: dict[int, list[tuple[int, torch.Tensor]]] = {}
        for i, (t_len, p_len) in enumerate(zip(total_lens, prompt_lens, strict=True)):
            g_len = int(t_len) - p_len
            if g_len <= 0:
                raise RuntimeError(f"ZipVoice predicted non-positive generated frame length ({g_len})")
            feat = x1[i, p_len : p_len + g_len].float().transpose(0, 1) / FEAT_SCALE
            buckets.setdefault(g_len, []).append((i, feat))

        wavs: list[object | None] = [None] * batch_size
        for group in buckets.values():
            batch_feats = torch.stack([feat for _, feat in group], dim=0)
            wav_batch = vocoder.decode(batch_feats).squeeze(1).clamp(-1.0, 1.0).float().cpu().numpy()
            for batch_i, (orig_i, _) in enumerate(group):
                wavs[orig_i] = wav_batch[batch_i].copy()
        return wavs

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            _normalize_language(lang)
        if self._model is None:
            self._load()
        assert self._model is not None and self._tokenizer is not None and self._device is not None

        from zipvoice.utils.infer import add_punctuation, chunk_tokens_punctuation

        n = len(text)
        row_chunks: list[list[object | None]] = []
        jobs: list[tuple[int, int, list[int], list[int], object, float, float, int]] = []

        with gpu_inference_guard(self._device):
            for row_idx in range(n):
                ref_text = reference_text[row_idx]
                if not ref_text or not ref_text.strip():
                    raise ValueError("ZipVoice requires a non-empty `reference_text`")
                prompt_feats_cpu, prompt_rms, prompt_dur = self._reference_features(reference_audio[row_idx])
                norm_text = add_punctuation(text[row_idx])
                norm_prompt = add_punctuation(ref_text.strip())

                tokens_str = self._tokenizer.texts_to_tokens([norm_text])[0]
                prompt_tokens_str = self._tokenizer.texts_to_tokens([norm_prompt])[0]
                prompt_token_ids = self._tokenizer.tokens_to_token_ids([prompt_tokens_str])[0]

                token_dur = prompt_dur / max(len(prompt_tokens_str) * self.speed, 1e-6)
                max_tokens = max(1, int(max(1.0, 25.0 - prompt_dur) / max(token_dur, 1e-6)))
                chunked_str = chunk_tokens_punctuation(tokens_str, max_tokens=max_tokens)
                chunked_ids = [ids for ids in self._tokenizer.tokens_to_token_ids(chunked_str) if ids]
                if not chunked_ids:
                    chunked_ids = self._tokenizer.tokens_to_token_ids([tokens_str])

                row_chunks.append([None] * len(chunked_ids))
                for chunk_idx, tok_ids in enumerate(chunked_ids):
                    est_dur = prompt_dur + len(tok_ids) * token_dur
                    chunk_seed = int(seed[row_idx]) + chunk_idx * _CHUNK_SEED_STRIDE
                    jobs.append(
                        (
                            row_idx,
                            chunk_idx,
                            tok_ids,
                            prompt_token_ids,
                            prompt_feats_cpu,
                            prompt_rms,
                            est_dur,
                            chunk_seed,
                        )
                    )

            # Sort jobs by estimated total duration to minimize padding waste.
            jobs.sort(key=lambda item: item[6])
            wavs = self._sample_batch(
                tokens=[job[2] for job in jobs],
                prompt_tokens=[job[3] for job in jobs],
                prompt_feats=[job[4] for job in jobs],
                seeds=[job[7] for job in jobs],
            )
            for job, wav in zip(jobs, wavs, strict=True):
                row_idx, chunk_idx, _tok, _ptok, _pf, prompt_rms, _est, _s = job
                if prompt_rms < TARGET_RMS and prompt_rms > 1e-8:
                    wav = wav * (prompt_rms / TARGET_RMS)
                row_chunks[row_idx][chunk_idx] = wav

        fade_samples = int(CROSS_FADE_S * self._sample_rate)
        outputs: list[bytes] = []
        for parts in row_chunks:
            audio = parts[0]
            assert audio is not None
            for part in parts[1:]:
                assert part is not None
                audio = _cross_fade(audio, part, fade_samples)
            if len(audio) == 0:
                raise RuntimeError("ZipVoice returned no audio")
            outputs.append(encode_wav_bytes(audio, self._sample_rate))
        return outputs
