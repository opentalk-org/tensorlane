"""WavTTS: a 0.67B flow-matching DiT on the F5-TTS code base that generates raw 16 kHz
waveforms directly, Chinese and English, no Polish, MIT code and CC-BY-NC 4.0 weights.
Clones the voice of a reference recording and requires its transcript.

Loads weights strictly from `model_dir` / `checkpoint` on CPU and casts DiT weights to
`precision` before moving to CUDA (zero fp32+bf16 spike), caches reference waveforms in
memory via `RefCache`, and runs true batched DiT Euler ODE integration over length-sorted
chunks with per-row `torch.Generator` noise.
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

WEIGHTS = "model_1200000.pt"
TARGET_RMS = 0.1
CROSS_FADE_S = 0.15
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
_SUPPORTED_MAPPINGS = ("power", "sway_sampling", "uniform")
_CHUNK_SEED_STRIDE = 1_000_003
WavTTSPrecision = Literal["bf16", "fp16", "fp32"]
TimestepMapping = Literal["power", "sway_sampling", "uniform"]


def _normalize_language(lang: str) -> str:
    code = lang.strip().lower().replace("_", "-").split("-")[0]
    if code not in _SUPPORTED_LANGUAGES:
        raise ValueError(f"WavTTS supports only English ('en') and Chinese ('zh'), got language={lang!r}")
    return code


def _normalize_ref_text(ref_text: str | None) -> str:
    if not ref_text or not ref_text.strip():
        raise ValueError("WavTTS requires a non-empty `reference_text`")
    transcript = ref_text.strip()
    if transcript.isupper():
        transcript = transcript[0] + transcript[1:].lower()
    if not transcript.endswith((". ", "。")):
        transcript += " " if transcript.endswith(".") else ". "
    if len(transcript[-1].encode("utf-8")) == 1 and not transcript.endswith(" "):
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


class WavTTS:
    """Stateful WavTTS flow-matching DiT op with batched ODE integration and CPU `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: WavTTSPrecision = "bf16",
        nfe_step: int = 50,
        cfg_strength: float = 3.0,
        speed: float = 1.0,
        timestep_mapping: TimestepMapping = "power",
        timestep_power: float = 2.0,
        sway_sampling_coef: float = -1.0,
        shift: float = 3.0,
        max_duration: int = 4096,
        max_reference_cache: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"WavTTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if nfe_step < 1:
            raise ValueError(f"WavTTS `nfe_step` must be >= 1, got {nfe_step!r}")
        if cfg_strength < 0.0:
            raise ValueError(f"WavTTS `cfg_strength` must be >= 0, got {cfg_strength!r}")
        if speed <= 0.0:
            raise ValueError(f"WavTTS `speed` must be positive, got {speed!r}")
        if timestep_mapping not in _SUPPORTED_MAPPINGS:
            raise ValueError(
                f"WavTTS `timestep_mapping` must be one of {_SUPPORTED_MAPPINGS}, got {timestep_mapping!r}"
            )
        if timestep_power <= 0.0:
            raise ValueError(f"WavTTS `timestep_power` must be positive, got {timestep_power!r}")
        if shift <= 0.0:
            raise ValueError(f"WavTTS `shift` must be positive, got {shift!r}")
        if max_duration < 64:
            raise ValueError(f"WavTTS `max_duration` must be >= 64, got {max_duration!r}")
        if max_reference_cache < 1:
            raise ValueError(f"WavTTS `max_reference_cache` must be >= 1, got {max_reference_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: WavTTSPrecision = precision
        self.nfe_step = int(nfe_step)
        self.cfg_strength = float(cfg_strength)
        self.speed = float(speed)
        self.timestep_mapping: TimestepMapping = timestep_mapping
        self.timestep_power = float(timestep_power)
        self.sway_sampling_coef = float(sway_sampling_coef)
        self.shift = float(shift)
        self.max_duration = int(max_duration)
        self.max_reference_cache = int(max_reference_cache)

        self._model = None
        self._device = None
        self._dtype = None
        self._sample_rate: int = 16000
        self._frame_len: int = 160
        self._ref_cache: RefCache[tuple[object, int, float]] = RefCache(max_entries=self.max_reference_cache)

    def _load(self) -> None:
        import wavtts
        from hydra.utils import get_class
        from omegaconf import OmegaConf
        from wavtts.infer import utils_infer

        weights = self.checkpoint
        if weights is None:
            weights = self.model_dir if self.model_dir.is_file() else (self.model_dir / WEIGHTS)
        if not weights.is_file():
            raise FileNotFoundError(f"WavTTS checkpoint not found at {weights}")

        device, dtype = resolve_device_dtype(self.precision)
        config = OmegaConf.load(str(Path(wavtts.__file__).parent / "configs/WavTTS.yaml")).model
        # Load on CPU and cast DiT weights before moving to CUDA (avoids fp32+bf16 VRAM spike).
        model = utils_infer.load_model(
            get_class(f"wavtts.model.{config.backbone}"),
            config.arch,
            str(weights),
            device="cpu",
            cfm_kwargs=config.cfm,
            waveform_kwargs=config.waveform,
        )
        model.transformer.to(dtype=dtype)
        model.to(device=device).eval()

        self._device = device
        self._dtype = dtype
        self._sample_rate = int(getattr(model, "target_sample_rate", 16000))
        self._frame_len = int(getattr(model, "wav_frame_len", getattr(model, "num_channels", 160)))
        self._model = model

    def _reference_wav(self, ref_bytes: bytes):
        """Return `(ref_wav_cpu [ref_samples], ref_samples, ref_rms)` cached by SHA-256."""
        assert self._model is not None

        def compute(data: bytes):
            import numpy as np
            import torch

            samples, _ = decode_wav_bytes(data, rate=self._sample_rate)
            rms = float(np.sqrt(np.mean(np.square(samples, dtype=np.float64))))
            if rms < TARGET_RMS and rms > 1e-8:
                samples = samples * (TARGET_RMS / rms)
            ref_len = len(samples)
            aligned = max((ref_len // self._frame_len) * self._frame_len, self._frame_len)
            if aligned > ref_len:
                samples = np.pad(samples, (0, aligned - ref_len), mode="constant")
            else:
                samples = samples[:aligned]
            return torch.from_numpy(samples.copy()), aligned, rms

        return self._ref_cache.get_or_compute(ref_bytes, compute)

    def _build_timesteps(self, device):
        import torch
        from wavtts.model.utils import get_epss_timesteps

        if self.timestep_mapping == "sway_sampling":
            t = get_epss_timesteps(self.nfe_step, device=device, dtype=torch.float32)
            t = t + self.sway_sampling_coef * (torch.cos(torch.pi * 0.5 * t) - 1.0 + t)
        elif self.timestep_mapping == "power":
            t = torch.linspace(0.0, 1.0, self.nfe_step + 1, device=device, dtype=torch.float32)
            t = t.pow(self.timestep_power)
        else:
            t = torch.linspace(0.0, 1.0, self.nfe_step + 1, device=device, dtype=torch.float32)

        if self.shift != 1.0:
            t = t / (t + self.shift * (1.0 - t))
        return t

    def _sample_batch(
        self,
        ref_wavs: list,
        ref_lens: list[int],
        durations: list[int],
        texts: list[str],
        seeds: list[int],
    ):
        """True batched DiT Euler ODE integration over raw waveforms."""
        import torch
        from wavtts.model.utils import (
            convert_char_to_pinyin,
            lens_to_mask,
            list_str_to_idx,
            list_str_to_tensor,
        )

        assert self._model is not None and self._device is not None and self._dtype is not None
        model = self._model
        device, dtype = self._device, self._dtype
        batch_size = len(texts)
        latents_scale = float(getattr(model, "latents_scale", 1.0))
        prediction = str(getattr(model, "prediction", "flow"))
        t_eps = float(getattr(model, "t_eps", 1e-4))
        max_limit = self.max_duration * self._frame_len

        pinyin_texts = convert_char_to_pinyin(texts)
        if model.vocab_char_map is not None:
            text_ids = list_str_to_idx(pinyin_texts, model.vocab_char_map).to(device)
        else:
            text_ids = list_str_to_tensor(pinyin_texts).to(device)

        frame_len = self._frame_len
        text_lens = (text_ids != -1).sum(dim=-1).tolist()
        clamped_durs: list[int] = []
        for dur, t_len, r_len in zip(durations, text_lens, ref_lens, strict=True):
            min_samples = max((int(t_len) + 1) * frame_len, r_len + frame_len)
            aligned = ((max(dur, min_samples) + frame_len - 1) // frame_len) * frame_len
            clamped_durs.append(min(max_limit, aligned))
        max_dur = max(clamped_durs)

        step_cond = torch.zeros(batch_size, max_dur, device=device, dtype=dtype)
        for i, (wav_cpu, r_len) in enumerate(zip(ref_wavs, ref_lens, strict=True)):
            step_cond[i, :r_len] = wav_cpu.to(device=device, dtype=dtype) * latents_scale

        dur_t = torch.tensor(clamped_durs, dtype=torch.long, device=device)
        # Every duration is frame-aligned so DiT._wav_to_tokens folds `mask` cleanly to frame tokens.
        mask = lens_to_mask(dur_t, length=max_dur) if batch_size > 1 else None

        # Per-row deterministic noise so each row is invariant to batch size and neighbors.
        x = torch.zeros(batch_size, max_dur, device=device, dtype=torch.float32)
        for i, (dur, row_seed) in enumerate(zip(clamped_durs, seeds, strict=True)):
            gen = torch.Generator(device=device).manual_seed(int(row_seed))
            x[i, :dur] = torch.randn(dur, generator=gen, device=device, dtype=torch.float32)

        t = self._build_timesteps(device)

        def to_velocity(pred_tensor, x_state, t_val):
            pred_f32 = pred_tensor.float()
            if prediction == "flow":
                return pred_f32
            denom = (1.0 - t_val).clamp_min(t_eps)
            return (pred_f32 - x_state) / denom

        try:
            for step in range(self.nfe_step):
                t_val = t[step]
                t_curr = t_val.to(dtype=dtype)
                dt = t[step + 1] - t_val
                with autocast_ctx(device, dtype):
                    if self.cfg_strength < 1e-5:
                        pred, *_ = model.transformer(
                            x=x.to(dtype=dtype),
                            cond=step_cond,
                            text=text_ids,
                            time=t_curr,
                            mask=mask,
                            drop_audio_cond=False,
                            drop_text=False,
                            cache=True,
                        )
                        velocity = to_velocity(pred, x, t_val)
                    else:
                        pred_cfg, *_ = model.transformer(
                            x=x.to(dtype=dtype),
                            cond=step_cond,
                            text=text_ids,
                            time=t_curr,
                            mask=mask,
                            cfg_infer=True,
                            cache=True,
                        )
                        pred, null_pred = torch.chunk(pred_cfg, 2, dim=0)
                        v_cond = to_velocity(pred, x, t_val)
                        v_uncond = to_velocity(null_pred, x, t_val)
                        velocity = v_cond + (v_cond - v_uncond) * self.cfg_strength
                x = x + dt * velocity
                if mask is not None:
                    x = torch.where(mask, x, torch.zeros_like(x))
        finally:
            if hasattr(model.transformer, "clear_cache"):
                model.transformer.clear_cache()

        out = (x / latents_scale).float().cpu().numpy()
        return [
            out[i, r_len:dur].copy()
            for i, (r_len, dur) in enumerate(zip(ref_lens, clamped_durs, strict=True))
        ]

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
        from wavtts.infer.utils_infer import chunk_text

        for lang in language:
            _normalize_language(lang)
        if self._model is None:
            self._load()
        assert self._model is not None and self._device is not None

        n = len(text)
        row_chunks: list[list[object | None]] = []
        jobs: list[tuple[int, int, object, int, float, str, int, int]] = []

        with gpu_inference_guard(self._device):
            for row_idx in range(n):
                transcript = _normalize_ref_text(reference_text[row_idx])
                ref_wav_cpu, ref_len, ref_rms = self._reference_wav(reference_audio[row_idx])
                ref_dur_s = ref_len / self._sample_rate
                ref_bytes_len = max(len(transcript.encode("utf-8")), 1)
                room = ref_bytes_len / max(ref_dur_s, 0.1) * max(1.0, 22.0 - ref_dur_s)
                max_chars = max(1, int(room * self.speed))
                pieces = [p for p in chunk_text(text[row_idx], max_chars=max_chars) if p.strip()]
                if not pieces:
                    pieces = [text[row_idx]]
                row_chunks.append([None] * len(pieces))

                for chunk_idx, piece in enumerate(pieces):
                    gen_bytes_len = max(len(piece.encode("utf-8")), 1)
                    local_speed = 0.3 if gen_bytes_len < 10 else self.speed
                    raw_gen = max(
                        self._frame_len,
                        int(ref_len / ref_bytes_len * gen_bytes_len / local_speed),
                    )
                    gen_samples = ((raw_gen + self._frame_len - 1) // self._frame_len) * self._frame_len
                    total_dur = min(
                        self.max_duration * self._frame_len,
                        ref_len + gen_samples,
                    )
                    full_text = f"{transcript}{piece}"
                    chunk_seed = int(seed[row_idx]) + chunk_idx * _CHUNK_SEED_STRIDE
                    jobs.append(
                        (
                            row_idx,
                            chunk_idx,
                            ref_wav_cpu,
                            ref_len,
                            ref_rms,
                            full_text,
                            total_dur,
                            chunk_seed,
                        )
                    )

            # Sort jobs by total waveform duration to minimize padding waste in DiT.
            jobs.sort(key=lambda item: item[6])
            wavs = self._sample_batch(
                ref_wavs=[job[2] for job in jobs],
                ref_lens=[job[3] for job in jobs],
                durations=[job[6] for job in jobs],
                texts=[job[5] for job in jobs],
                seeds=[job[7] for job in jobs],
            )
            for job, wav in zip(jobs, wavs, strict=True):
                row_idx, chunk_idx, _ref, _rlen, ref_rms, _txt, _dur, _s = job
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
                raise RuntimeError("WavTTS returned no audio")
            outputs.append(encode_wav_bytes(audio, self._sample_rate))
        return outputs
