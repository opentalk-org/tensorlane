"""F5-TTS v1 Base: SWivid's 330M flow-matching model with the Vocos vocoder, 24 kHz, Chinese
and English, CC-BY-NC 4.0. Clones the voice of a reference recording and its transcript.

Loads weights strictly from local `model_dir` / `vocoder_dir` (zero runtime downloads), caches
reference mel-spectrograms in memory via `RefCache` (zero `/tmp` round-trips), and runs true
batched DiT Euler ODE integration + batched Vocos decoding with length-sorted chunks and
per-row `torch.Generator` noise.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape


def _decode_mels(vocoder, mels, hop_length):
    """Vocos mixes adjacent frames, so padding may change the end of a shorter row."""
    import torch

    def decode(group):
        frames = group[0].shape[-1]
        if frames <= 0:
            raise ValueError("F5-TTS needs generated frames after the reference")
        wave = vocoder.decode(torch.stack(group)).float().cpu().numpy()
        return wave[:, : frames * hop_length]

    return by_shape(mels, lambda mel: tuple(mel.shape), decode)


WEIGHTS = "F5TTS_v1_Base/model_1250000.safetensors"
TARGET_RMS = 0.1
CROSS_FADE_S = 0.15
MAX_REF_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
_CHUNK_SEED_STRIDE = 1_000_003
F5Precision = Literal["bf16", "fp16", "fp32"]


def _normalize_language(lang: str) -> str:
    code = lang.strip().lower().replace("_", "-").split("-")[0]
    if code not in _SUPPORTED_LANGUAGES:
        raise ValueError(f"F5-TTS supports only English ('en') and Chinese ('zh'), got language={lang!r}")
    return code


def _normalize_ref_text(ref_text: str | None) -> str:
    transcript = (ref_text or "").strip()
    if transcript and transcript.isupper():
        transcript = transcript[0] + transcript[1:].lower()
    if transcript and not transcript.endswith((". ", "。", "!", "?", "！", "？")):
        transcript += " " if transcript.endswith(".") else ". "
    elif transcript and not transcript.endswith(" "):
        transcript += " "
    return transcript


def _cross_fade(left, right, fade_samples: int):
    import numpy as np

    if fade_samples <= 0 or len(left) < fade_samples or len(right) < fade_samples:
        return np.concatenate([left, right])
    fade_out = np.linspace(1.0, 0.0, fade_samples, dtype=np.float32)
    fade_in = np.linspace(0.0, 1.0, fade_samples, dtype=np.float32)
    overlap = left[-fade_samples:] * fade_out + right[:fade_samples] * fade_in
    return np.concatenate([left[:-fade_samples], overlap, right[fade_samples:]])


class F5TTS:
    """Stateful F5-TTS v1 Base op: batched flow-matching DiT + batched Vocos vocoder."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: F5Precision = "bf16",
        vocoder_dir: Path | None = None,
        vocab_file: Path | None = None,
        nfe_step: int = 32,
        cfg_strength: float = 2.0,
        sway_sampling_coef: float = -1.0,
        speed: float = 1.0,
        max_duration: int = 4096,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"F5-TTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if nfe_step < 1:
            raise ValueError(f"F5-TTS `nfe_step` must be >= 1, got {nfe_step!r}")
        if cfg_strength < 0.0:
            raise ValueError(f"F5-TTS `cfg_strength` must be >= 0, got {cfg_strength!r}")
        if speed <= 0.0:
            raise ValueError(f"F5-TTS `speed` must be positive, got {speed!r}")
        if max_duration < 64:
            raise ValueError(f"F5-TTS `max_duration` must be >= 64, got {max_duration!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: F5Precision = precision
        self.vocoder_dir = Path(vocoder_dir) if vocoder_dir is not None else self.model_dir / "vocoder"
        self.vocab_file = Path(vocab_file) if vocab_file is not None else None
        self.nfe_step = int(nfe_step)
        self.cfg_strength = float(cfg_strength)
        self.sway_sampling_coef = float(sway_sampling_coef)
        self.speed = float(speed)
        self.max_duration = int(max_duration)
        self._model = None
        self._device = None
        self._dtype = None
        self._sample_rate: int = 24000
        self._hop_length: int = 256
        self._ref_cache: RefCache[tuple[object, int, float]] = RefCache(max_entries=MAX_REF_CACHE)

    def _load(self) -> None:
        from f5_tts.api import F5TTS as F5TTSModel

        ckpt = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not ckpt.is_file():
            raise FileNotFoundError(f"F5-TTS checkpoint not found at {ckpt}")
        if not self.vocoder_dir.is_dir():
            raise FileNotFoundError(f"F5-TTS vocoder directory not found at {self.vocoder_dir}")
        if self.vocab_file is not None and not self.vocab_file.is_file():
            raise FileNotFoundError(f"F5-TTS vocab file not found at {self.vocab_file}")

        device, dtype = resolve_device_dtype(self.precision)
        # Load on CPU first and cast DiT weights before moving to CUDA (avoids fp32+bf16 spike).
        model = F5TTSModel(
            model="F5TTS_v1_Base",
            ckpt_file=str(ckpt),
            vocab_file=str(self.vocab_file) if self.vocab_file is not None else "",
            vocoder_local_path=str(self.vocoder_dir),
            device="cpu",
        )
        model.ema_model.transformer.to(dtype=dtype)
        model.ema_model.to(device=device).eval()
        model.vocoder.to(device=device).eval()
        model.device = str(device)
        self._device = device
        self._dtype = dtype
        self._sample_rate = int(model.target_sample_rate)
        self._hop_length = int(getattr(model.ema_model.mel_spec, "hop_length", 256))
        self._model = model

    def _reference_mels(self, references):
        """Center-padded Vocos STFT with the correct reflected right edge for each clip."""
        import numpy as np
        import torch

        mel_spec = self._model.ema_model.mel_spec
        half_fft = int(getattr(mel_spec, "n_fft", 1024)) // 2
        windows, sizes, levels = [], [], []
        for data in references:
            samples, _ = decode_wav_bytes(data, rate=self._sample_rate)
            if len(samples) <= half_fft:
                raise ValueError("Reference audio too short for the F5-TTS spectrogram")
            rms = float(np.sqrt(np.mean(np.square(samples, dtype=np.float64))))
            if 1e-8 < rms < TARGET_RMS:
                samples = samples * (TARGET_RMS / rms)
            levels.append(rms)
            sizes.append(len(samples) // self._hop_length + 1)
            windows.append(torch.from_numpy(np.pad(samples, (0, half_fft), mode="reflect")))

        audio = torch.nn.utils.rnn.pad_sequence(windows, batch_first=True).to(self._device)
        mels = mel_spec(audio).transpose(1, 2).float()
        if mels.shape[0] != len(references) or mels.shape[1] < max(sizes):
            raise ValueError("Unexpected F5-TTS mel shape")
        return [
            (mel[:count].to("cpu", copy=True), count, level)
            for mel, count, level in zip(mels, sizes, levels, strict=True)
        ]

    def _sample_batch(
        self,
        ref_mels: list,
        ref_frames: list[int],
        durations: list[int],
        texts: list[str],
        seeds: list[int],
    ):
        """True batched DiT Euler ODE integration + batched Vocos decode."""
        import torch
        from f5_tts.model.utils import (
            convert_char_to_pinyin,
            lens_to_mask,
            list_str_to_idx,
            list_str_to_tensor,
        )

        assert self._model is not None and self._device is not None and self._dtype is not None
        ema = self._model.ema_model
        vocoder = self._model.vocoder
        device, dtype = self._device, self._dtype
        batch_size = len(texts)
        if any(total <= ref for total, ref in zip(durations, ref_frames, strict=True)):
            raise ValueError("F5-TTS duration budget exhausted by reference")
        max_dur = max(durations)
        n_mel = int(ema.num_channels)

        pinyin_texts = convert_char_to_pinyin(texts)
        if ema.vocab_char_map is not None:
            text_ids = list_str_to_idx(pinyin_texts, ema.vocab_char_map).to(device)
        else:
            text_ids = list_str_to_tensor(pinyin_texts).to(device)

        step_cond = torch.zeros(batch_size, max_dur, n_mel, device=device, dtype=dtype)
        for i, (mel_cpu, r_len) in enumerate(zip(ref_mels, ref_frames, strict=True)):
            step_cond[i, :r_len] = mel_cpu.to(device=device, dtype=dtype)

        dur_t = torch.tensor(durations, dtype=torch.long, device=device)
        mask = lens_to_mask(dur_t, length=max_dur)

        # Per-row deterministic noise so each row is invariant to batch size and neighbors.
        x = torch.zeros(batch_size, max_dur, n_mel, device=device, dtype=torch.float32)
        for i, (dur, row_seed) in enumerate(zip(durations, seeds, strict=True)):
            gen = torch.Generator(device=device).manual_seed(int(row_seed))
            x[i, :dur] = torch.randn(dur, n_mel, generator=gen, device=device, dtype=torch.float32)

        t = torch.linspace(0.0, 1.0, self.nfe_step + 1, device=device, dtype=torch.float32)
        t = t + self.sway_sampling_coef * (torch.cos(torch.pi * 0.5 * t) - 1.0 + t)

        try:
            for step in range(self.nfe_step):
                t_curr = t[step].to(dtype=dtype)
                dt = t[step + 1] - t[step]
                with autocast_ctx(device, dtype):
                    pred = ema.transformer(
                        x=x.to(dtype=dtype),
                        cond=step_cond,
                        text=text_ids,
                        time=t_curr,
                        mask=mask,
                        drop_audio_cond=False,
                        drop_text=False,
                        cache=True,
                    )
                    if self.cfg_strength >= 1e-5:
                        null_pred = ema.transformer(
                            x=x.to(dtype=dtype),
                            cond=step_cond,
                            text=text_ids,
                            time=t_curr,
                            mask=mask,
                            drop_audio_cond=True,
                            drop_text=True,
                            cache=True,
                        )
                        velocity = pred.float() + (pred.float() - null_pred.float()) * self.cfg_strength
                    else:
                        velocity = pred.float()
                x = x + dt * velocity
        finally:
            if hasattr(ema.transformer, "clear_cache"):
                ema.transformer.clear_cache()

        generated = [
            row[start:stop].transpose(0, 1) for row, start, stop in zip(x, ref_frames, durations, strict=True)
        ]
        return _decode_mels(vocoder, generated, self._hop_length)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        from f5_tts.infer.utils_infer import chunk_text

        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            _normalize_language(lang)
        if self._model is None:
            self._load()
        assert self._model is not None and self._device is not None

        row_chunks: list[list[object | None]] = []
        jobs: list[tuple[int, int, object, int, float, str, int, int]] = []

        with gpu_inference_guard(self._device):
            refs = self._ref_cache.get_many(reference_audio, self._reference_mels)
            for row_idx, (ref_mel_cpu, ref_frames, ref_rms) in enumerate(refs):
                if ref_frames >= self.max_duration:
                    raise ValueError(
                        f"F5-TTS reference audio length ({ref_frames} frames) must be smaller "
                        f"than max_duration ({self.max_duration})"
                    )
                transcript = _normalize_ref_text(reference_text[row_idx])
                ref_bytes_len = len(transcript.encode("utf-8"))
                ref_dur_s = ref_frames * self._hop_length / self._sample_rate
                if ref_bytes_len > 0 and ref_dur_s > 0.1:
                    max_chars = max(
                        60,
                        min(
                            200,
                            int(ref_bytes_len / ref_dur_s * max(1.0, 22.0 - ref_dur_s)),
                        ),
                    )
                else:
                    max_chars = 135
                pieces = [p for p in chunk_text(text[row_idx], max_chars=max_chars) if p.strip()]
                if not pieces:
                    pieces = [text[row_idx]]
                row_chunks.append([None] * len(pieces))
                for chunk_idx, piece in enumerate(pieces):
                    gen_bytes_len = max(len(piece.encode("utf-8")), 1)
                    local_speed = 0.3 if gen_bytes_len < 10 and self.speed == 1.0 else self.speed
                    if ref_bytes_len > 0:
                        gen_frames = int(ref_frames / ref_bytes_len * gen_bytes_len / local_speed)
                    else:
                        gen_frames = int(gen_bytes_len * 10 / local_speed)
                    total_dur = min(self.max_duration, ref_frames + max(gen_frames, 1))
                    full_text = f"{transcript}{piece}"
                    chunk_seed = int(seed[row_idx]) + chunk_idx * _CHUNK_SEED_STRIDE
                    jobs.append(
                        (
                            row_idx,
                            chunk_idx,
                            ref_mel_cpu,
                            ref_frames,
                            ref_rms,
                            full_text,
                            total_dur,
                            chunk_seed,
                        )
                    )

            # Sort jobs by total duration to minimize padding waste in DiT + Vocos.
            jobs.sort(key=lambda item: item[6])
            wavs = self._sample_batch(
                ref_mels=[job[2] for job in jobs],
                ref_frames=[job[3] for job in jobs],
                durations=[job[6] for job in jobs],
                texts=[job[5] for job in jobs],
                seeds=[job[7] for job in jobs],
            )
            for job, wav in zip(jobs, wavs, strict=True):
                row_idx, chunk_idx, _mel, _rf, ref_rms, _txt, _dur, _s = job
                if ref_rms < TARGET_RMS and ref_rms > 1e-8:
                    wav = wav * (ref_rms / TARGET_RMS)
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
                raise RuntimeError("F5-TTS returned no audio")
            outputs.append(encode_wav_bytes(audio, self._sample_rate))
        return outputs
