"""OpenVoice v2: MyShell's ~100M tone colour converter over MeloTTS speech (MIT).

MeloTTS supplies float waveforms for the full input batch. Only cloning
rows pass through the tone converter before WAV encoding.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes, resample
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..acoustic.melotts import MeloTTS
from ..inference import row_noise

WEIGHTS = "converter/checkpoint.pth"
LANG_CODES = {"en": "EN"}
OpenVoicePrecision = Literal["bf16", "fp16", "fp32"]


class OpenVoice:
    """Stateful batched OpenVoice v2 op: offline MeloTTS + batched ToneColorConverter."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: OpenVoicePrecision = "fp32",
        base_model_dir: Path | None = None,
        bert_dir: Path | None = None,
        speed: float = 1.0,
        # Default 0.0 for strict batch-size invariance in batched SynthesizerTrn.infer.
        sdp_ratio: float = 0.0,
        noise_scale: float = 0.0,
        noise_scale_w: float = 0.0,
        tau: float = 0.3,
        default_voice: str = "EN-Default",
        max_tone_cache: int = 64,
    ) -> None:
        if tau < 0:
            raise ValueError(f"OpenVoice tau must be non-negative, got {tau!r}")
        if max_tone_cache <= 0:
            raise ValueError(f"OpenVoice max_tone_cache must be positive, got {max_tone_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: OpenVoicePrecision = precision
        base = Path(base_model_dir) if base_model_dir is not None else self.model_dir / "melotts_en"
        self._base_tts = MeloTTS(
            model_dir=base,
            bert_dir=bert_dir if bert_dir is not None else base / "bert",
            precision=precision,
            speed=speed,
            sdp_ratio=sdp_ratio,
            noise_scale=noise_scale,
            noise_scale_w=noise_scale_w,
            default_voice=default_voice,
        )
        self.tau = float(tau)
        self._converter = None
        self._device = None
        self._dtype = None
        self._src_tones: dict[str, object] = {}
        self._tone_cache: RefCache[object] = RefCache(max_entries=max_tone_cache)

    def _load(self) -> None:
        import torch
        from openvoice.api import ToneColorConverter

        conv_cfg = self.model_dir / "converter" / "config.json"
        conv_ckpt = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not conv_cfg.is_file():
            raise FileNotFoundError(f"OpenVoice converter config not found: {conv_cfg}")
        if not conv_ckpt.is_file():
            raise FileNotFoundError(f"OpenVoice converter checkpoint not found: {conv_ckpt}")

        device, dtype = resolve_device_dtype(self.precision)
        converter = ToneColorConverter(str(conv_cfg), device=str(device), enable_watermark=False)
        ckpt_dict = torch.load(str(conv_ckpt), map_location="cpu", weights_only=True)
        converter.model.load_state_dict(ckpt_dict["model"], strict=False)
        converter.model.eval()

        self._device = device
        self._dtype = dtype
        self._converter = converter

    def _source_tone(self, speaker: str):
        import torch

        cached = self._src_tones.get(speaker)
        if cached is not None:
            return cached
        ses_path = self.model_dir / "base_speakers" / "ses" / f"{speaker.lower()}.pth"
        if not ses_path.is_file():
            raise FileNotFoundError(f"OpenVoice base speaker tone not found: {ses_path}")
        tone = torch.load(str(ses_path), map_location=self._device, weights_only=True)
        self._src_tones[speaker] = tone
        return tone

    def _batch_target_tones(self, ref_list: list[bytes]) -> list[object]:
        """Deduplicate and batch uncached `ref_enc` calls by exact spectrogram length."""
        import torch
        from openvoice.mel_processing import spectrogram_torch

        assert self._converter is not None and self._device is not None
        hps = self._converter.hps
        sr = int(hps.data.sampling_rate)

        def encode(missing):
            buckets = {}
            for index, raw in enumerate(missing):
                samples, _ = decode_wav_bytes(raw, rate=sr)
                waveform = torch.from_numpy(samples).float().unsqueeze(0).to(self._device)
                spec = spectrogram_torch(
                    waveform,
                    hps.data.filter_length,
                    sr,
                    hps.data.hop_length,
                    hps.data.win_length,
                    center=False,
                ).squeeze(0)
                buckets.setdefault(spec.shape[-1], []).append((index, spec))

            # The reference GRU has no padding mask.
            out = [None] * len(missing)
            for bucket in buckets.values():
                specs = torch.stack([spec for _, spec in bucket])
                with autocast_ctx(self._device, self._dtype):
                    tones = self._converter.model.ref_enc(specs.transpose(1, 2))
                for (index, _), tone in zip(bucket, tones.float().cpu(), strict=True):
                    out[index] = tone[None, :, None]
            return out

        return [tone.to(self._device) for tone in self._tone_cache.get_many(ref_list, encode)]

    def _convert_batch(
        self,
        base_wavs: list[object],
        base_sr: int,
        voice_names: list[str],
        reference_audio: list[bytes | None],
        seed: list[int],
    ):
        """Run one length-sorted batched `SynthesizerTrn.voice_conversion` over cloning rows."""
        import torch
        from openvoice.mel_processing import spectrogram_torch

        assert self._converter is not None and self._device is not None
        hps = self._converter.hps
        conv_sr = int(hps.data.sampling_rate)
        conv_hop = int(hps.data.hop_length)

        conv_indices = [i for i, ref in enumerate(reference_audio) if ref is not None]
        if not conv_indices:
            return {}

        tgt_tone_tensors = self._batch_target_tones([reference_audio[idx] for idx in conv_indices])
        specs = []
        src_tones = []
        tgt_tones = []
        for idx, tgt_se_t in zip(conv_indices, tgt_tone_tensors, strict=True):
            wav = resample(base_wavs[idx], base_sr, conv_sr)
            y = torch.from_numpy(wav).float().unsqueeze(0).to(self._device)
            spec = spectrogram_torch(
                y,
                hps.data.filter_length,
                conv_sr,
                conv_hop,
                hps.data.win_length,
                center=False,
            )
            specs.append(spec.squeeze(0))
            src_tones.append(self._source_tone(voice_names[idx]).squeeze(0))
            tgt_tones.append(tgt_se_t.squeeze(0))

        order = sorted(range(len(conv_indices)), key=lambda i: int(specs[i].shape[-1]))
        b_conv = len(order)
        n_bins = int(specs[0].shape[0])
        max_frames = max(int(specs[i].shape[-1]) for i in order)

        spec_batch = torch.zeros((b_conv, n_bins, max_frames), dtype=torch.float32, device=self._device)
        spec_lengths = torch.zeros(b_conv, dtype=torch.long, device=self._device)
        for pos, i in enumerate(order):
            n_frames = int(specs[i].shape[-1])
            spec_batch[pos, :, :n_frames] = specs[i]
            spec_lengths[pos] = n_frames

        src_se = torch.stack([src_tones[i] for i in order], dim=0)
        tgt_se = torch.stack([tgt_tones[i] for i in order], dim=0)

        streams = [seed[conv_indices[i]] ^ 0x7B4FEDCF for i in order]
        with row_noise(streams, self._device), autocast_ctx(self._device, self._dtype):
            converted, _, _ = self._converter.model.voice_conversion(
                spec_batch, spec_lengths, sid_src=src_se, sid_tgt=tgt_se, tau=self.tau
            )

        conv_np = converted.squeeze(1).detach().float().cpu().numpy()
        lengths_list = spec_lengths.tolist()
        return {
            conv_indices[order[pos]]: conv_np[pos, : int(lengths_list[pos]) * conv_hop]
            for pos in range(b_conv)
        }

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to OpenVoice must have equal length")
        if not text:
            return []

        for lang in language:
            base = re.split(r"[-_]", lang.lower(), maxsplit=1)[0]
            if base not in LANG_CODES:
                raise ValueError(f"OpenVoice supports {sorted(LANG_CODES)}, not {lang!r}")

        voice_names = [v or self._base_tts.default_voice for v in voice_id]
        base_wavs, base_sr = self._base_tts.synthesize(text, language, voice_names, seed)
        if all(ref is None for ref in reference_audio):
            return [encode_wav_bytes(wav, base_sr) for wav in base_wavs]

        if self._converter is None:
            self._load()
        conv_sr = int(self._converter.hps.data.sampling_rate)
        with gpu_inference_guard(self._device):
            converted_map = self._convert_batch(base_wavs, base_sr, voice_names, reference_audio, seed)

        outputs: list[bytes] = []
        for idx in range(len(text)):
            if idx in converted_map:
                outputs.append(encode_wav_bytes(converted_map[idx], conv_sr))
            else:
                outputs.append(encode_wav_bytes(base_wavs[idx], base_sr))
        return outputs
