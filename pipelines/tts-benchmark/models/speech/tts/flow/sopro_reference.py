"""Sopro reference preparation and shape-batched speaker and semantic features."""

from __future__ import annotations

from ....audio.wav import decode_wav_bytes
from ..provider_batches import by_shape


def _encode_references(model, device, cache, clips):
    import torch
    import torchaudio
    from sopro import audio as audio_ops
    from sopro.model import Reference

    rate = model.sample_rate

    def prepare(raw):
        samples, sr = decode_wav_bytes(raw)
        wav = audio_ops.to_mono_resampled(torch.from_numpy(samples), sr, rate)
        wav = audio_ops.crop_on_pause(wav.to(device), float(model.generation.ref_seconds), rate)
        return audio_ops.normalize_reference(wav.unsqueeze(0), rate)

    def forward(group):
        wav = torch.cat([item[0] for item in group])
        speaker_input = torchaudio.functional.resample(
            wav, rate, int(model.config.speaker_encoder.sample_rate)
        )
        spk = model.speaker_encoder(speaker_input)
        condition = model.model.build_condition(
            *(spk[k].to(dtype=model.model.dtype) for k in ("id_emb", "style_emb", "style_ctrl"))
        )
        tokens = model.semantic_encoder.encode(wav)
        mel = (model.vocoder.mel(wav) - model.mel_mean) / model.mel_std
        return [
            Reference(c, t, m, float(item[1]))
            for c, t, m, item in zip(
                condition.cpu().split(1),
                tokens.cpu().split(1),
                mel.cpu().split(1),
                group,
                strict=True,
            )
        ]

    def misses(raw):
        return by_shape([prepare(clip) for clip in raw], lambda item: item[0].shape, forward)

    return [ref.to(device) for ref in cache.get_many(clips, misses)]
