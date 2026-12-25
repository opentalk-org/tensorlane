"""Chatterbox multi-utterance conditioning, S3Gen flow and HiFT synthesis."""

from ....audio.wav import decode_wav_bytes


def _watermark_spectra(encoder, spectra, magmask):
    """Run Perth's residual stack jointly while preserving each clip's right edge."""
    import torch

    sizes = torch.tensor([spec.shape[-1] for spec in spectra], device=spectra[0].device)
    batch = torch.nn.utils.rnn.pad_sequence([s.T for s in spectra], batch_first=True).transpose(1, 2)
    valid = torch.arange(batch.shape[-1], device=batch.device) < sizes[:, None]
    subband = batch[:, : encoder.subband]
    residual = subband
    for layer in encoder.layers:
        # Bias from padded positions must never feed back into the next convolution.
        residual = layer(residual).masked_fill(~valid[:, None], 0)
    subband.add_(residual * magmask(batch)[:, None])
    return [row[:, : spec.shape[-1]] for row, spec in zip(batch, spectra, strict=True)]


def _watermark_batch(watermarker, waves, sample_rate):
    """Per-clip DSP keeps the STFT boundary reflection. The neural encoder sees the entire batch."""
    import torch
    from librosa import resample
    from perth.perth_net.perth_net_implicit.model import magmask

    net = watermarker.perth_net
    rate = net.hp.sample_rate
    with torch.autocast(device_type=net.device.type, enabled=False):
        spectra, phases = [], []
        for wave in waves:
            if rate != sample_rate:
                wave = resample(wave, orig_sr=sample_rate, target_sr=rate)
            magnitude, phase = net.ap.signal_to_magphase(torch.as_tensor(wave, device=net.device))
            spectra.append(magnitude)
            phases.append(phase)
        marked = _watermark_spectra(net.encoder, spectra, magmask)
        result = []
        for magnitude, phase in zip(marked, phases, strict=True):
            wave = net.ap.magphase_to_signal(magnitude, phase).float().cpu().numpy()
            if rate != sample_rate:
                wave = resample(wave, orig_sr=rate, target_sr=sample_rate)
            result.append(wave)
        return result


def enroll(model, references, exaggeration):
    """Use a six second enrollment window per clip, cycling shorter utterances."""
    import numpy as np
    import torch
    from chatterbox.models.t3.modules.cond_enc import T3Cond
    from chatterbox.mtl_tts import Conditionals

    windows = []
    for data in references:
        audio, rate = decode_wav_bytes(data, rate=int(model.sr))
        if len(audio) < rate // 3 or not audio.any():
            raise ValueError("Chatterbox needs at least 1/3 second of nonempty speech")
        audio = np.resize(audio, 6 * rate)
        if hasattr(model, "norm_loudness"):
            audio = model.norm_loudness(audio, rate)
        windows.append(audio)
    wave = torch.from_numpy(np.stack(windows)).to(model.device)
    s3 = model.s3gen
    with torch.autocast(device_type=wave.device.type, enabled=False):
        import torchaudio

        features = s3.embed_ref(wave, model.sr)
        low = torchaudio.functional.resample(wave, int(model.sr), 16000)
        features["prompt_token_len"].fill_(features["prompt_token"].shape[1])
        prompt = None
        if width := model.t3.hp.speech_cond_prompt_len:
            prompt, _ = s3.tokenizer(low, max_len=width)
        speaker = torch.as_tensor(model.ve.embeds_from_wavs(list(low.cpu().numpy()), sample_rate=16000))
    if len(speaker) != len(references):
        raise ValueError("Voice encoder dropped a row")
    output = []
    for row in range(len(references)):
        cond = T3Cond(
            speaker_emb=speaker[row : row + 1].cpu(),
            cond_prompt_speech_tokens=prompt[row : row + 1].cpu() if prompt is not None else None,
            emotion_adv=torch.full((1, 1, 1), exaggeration),
        )
        features_row = {k: v[row : row + 1].cpu() if v is not None else None for k, v in features.items()}
        output.append(Conditionals(cond, features_row))
    return output


def conditions(t3, voices):
    """Run the T3 perceiver once for each conditioning context width."""
    import torch
    from chatterbox.models.t3.modules.cond_enc import T3Cond

    groups = {}
    for i, voice in enumerate(voices):
        prompt = voice.t3.cond_prompt_speech_tokens
        groups.setdefault(None if prompt is None else prompt.shape[-1], []).append(i)
    result = [None] * len(voices)
    for width, ids in groups.items():

        def gather(key, ids=ids):
            return torch.cat([getattr(voices[i].t3, key) for i in ids])

        cond = T3Cond(
            speaker_emb=gather("speaker_emb"),
            cond_prompt_speech_tokens=gather("cond_prompt_speech_tokens") if width else None,
            emotion_adv=gather("emotion_adv"),
        )
        encoded = t3.prepare_conditioning(cond)
        for i, state in zip(ids, encoded, strict=True):
            result[i] = state
    return result


def _excitation(vocoder, mels, lengths, generators):
    """Batched harmonic source with a per-row noise stream, independent of padding width."""
    import torch

    f0 = vocoder.f0_predictor(mels)
    f0 = vocoder.f0_upsamp(f0[:, None])
    source = vocoder.m_source
    osc = source.l_sin_gen
    bands = osc.harmonic_num + 1
    multiples = torch.arange(1, bands + 1, device=f0.device)
    freq = f0.float() * multiples[None, :, None] / osc.sampling_rate
    angle = 2 * torch.pi * freq.cumsum(-1).remainder(1)
    phases, noise = [], []
    for n, gen in zip(lengths, generators, strict=True):
        phases.append(torch.rand(bands, 1, device=f0.device, generator=gen) * (2 * torch.pi) - torch.pi)
        noise.append(torch.randn(n, bands, device=f0.device, generator=gen))
    phase = torch.stack(phases)
    phase[:, 0] = 0
    random = torch.nn.utils.rnn.pad_sequence(noise, batch_first=True).transpose(1, 2)
    voiced = (f0 > osc.voiced_threshold).float()
    waves = torch.sin(angle + phase) * osc.sine_amp * voiced
    waves += random * (voiced * osc.noise_std + (1 - voiced) * osc.sine_amp / 3)
    return source.l_tanh(source.l_linear(waves.transpose(1, 2))).transpose(1, 2)


def synthesize(model, voices, tokens, seeds, turbo_steps=None):
    """Batch compatible reference widths. Bucket by reference context, never by generated length."""
    import torch
    from chatterbox.models.s3gen.const import S3GEN_SIL

    groups = {}
    for i, voice in enumerate(voices):
        groups.setdefault(voice.gen["prompt_feat"].shape[1], []).append(i)
    out = [None] * len(tokens)
    gen = model.s3gen
    device = gen.device
    for context, ids in groups.items():
        rows = []
        for i in ids:
            row = tokens[i].to(device)
            row = row[(row >= 0) & (row < gen.flow.vocab_size)]
            if not row.numel():
                raise RuntimeError("Chatterbox emitted no speech")
            if turbo_steps is not None:
                row = torch.nn.functional.pad(row, (0, 3), value=S3GEN_SIL)
            rows.append(row)
        counts = list(map(len, rows))
        generators = [torch.Generator(device).manual_seed(seeds[i]) for i in ids]
        # Include the prompt in the initial noise tensor to replace all global random draws.
        initial = [
            torch.randn(context + n * 2, 80, generator=g, device=device, dtype=gen.dtype)
            for n, g in zip(counts, generators, strict=True)
        ]
        noise = torch.nn.utils.rnn.pad_sequence(initial, batch_first=True).transpose(1, 2)
        ref = {
            k: None if v is None else torch.cat([voices[i].gen[k] for i in ids]).to(device)
            for k, v in voices[ids[0]].gen.items()
        }
        mels, _ = gen.flow.inference(
            token=torch.nn.utils.rnn.pad_sequence(rows, batch_first=True),
            token_len=torch.tensor(counts, device=device),
            finalize=True,
            noised_mels=noise,
            n_timesteps=turbo_steps or 10,
            meanflow=gen.meanflow,
            **ref,
        )
        valid = torch.arange(mels.shape[-1], device=device) < 2 * torch.tensor(counts, device=device)[:, None]
        mels = mels.to(gen.dtype) * valid[:, None]
        samples = [n * (model.sr // 25) for n in counts]
        excitation = _excitation(gen.mel2wav, mels, samples, generators)
        waves = gen.mel2wav.decode(x=mels, s=excitation)
        fade = gen.trim_fade[: waves.shape[-1]]
        waves[:, : len(fade)] *= fade
        for i, n, wave in zip(ids, counts, waves.cpu().float().numpy(), strict=True):
            stop = (n if turbo_steps else max(1, n - 1)) * (model.sr // 25)
            out[i] = wave[:stop]
    return _watermark_batch(model.watermarker, out, model.sr)
