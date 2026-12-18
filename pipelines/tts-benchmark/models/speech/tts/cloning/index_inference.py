from __future__ import annotations

import os
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

from ....audio.wav import decode_wav_bytes
from ....common.runtime import (
    autocast_ctx,
)
from ..inference import exact_groups

SAMPLE_RATE = 22050


@contextmanager
def hub_cache_kept():
    """The package sets `HF_HUB_CACHE` on import; preserve the caller's environment variable."""
    cache_val = os.environ.get("HF_HUB_CACHE")
    try:
        yield
    finally:
        if cache_val is None:
            os.environ.pop("HF_HUB_CACHE", None)
        else:
            os.environ["HF_HUB_CACHE"] = cache_val


def _move_voice(voice: SimpleNamespace, device) -> SimpleNamespace:
    return SimpleNamespace(
        speaker=voice.speaker.to(device),
        emotion=voice.emotion.to(device),
        vector=voice.vector.to(device),
        conditioning=voice.conditioning.to(device),
        style=voice.style.to(device),
        prompt=voice.prompt.to(device),
        mel=voice.mel.to(device),
    )


def _load_local_aux(
    model_dir: Path,
    w2v_bert_dir: Path | None,
    campplus_path: Path | None,
    bigvgan_dir: Path | None,
    device,
    dtype,
):
    """Load w2v-bert-2.0, CAMPPlus, and BigVGAN strictly from local disk (`local_files_only=True`).

    `semantic_model` (w2v-bert-2.0, ~600M params) is only needed on `RefCache` misses, so it is
    cast to `dtype` on CPU and kept CPU-offloaded when idle.
    """
    import torch
    from transformers import SeamlessM4TFeatureExtractor, Wav2Vec2BertModel

    with hub_cache_kept():
        from indextts.s2mel.modules.bigvgan import bigvgan
        from indextts.s2mel.modules.campplus.DTDNN import CAMPPlus

    w2v_dir = Path(w2v_bert_dir) if w2v_bert_dir is not None else model_dir / "hf_cache" / "w2v-bert-2.0"
    camp_file = (
        Path(campplus_path)
        if campplus_path is not None
        else model_dir / "hf_cache" / "campplus_cn_common.bin"
    )
    bv_dir = Path(bigvgan_dir) if bigvgan_dir is not None else model_dir / "hf_cache" / "bigvgan"

    if not w2v_dir.is_dir():
        raise FileNotFoundError(f"Local w2v-bert-2.0 directory not found: {w2v_dir}")
    if not camp_file.is_file():
        raise FileNotFoundError(f"Local CAMPPlus weights not found: {camp_file}")
    if not bv_dir.is_dir():
        raise FileNotFoundError(f"Local BigVGAN directory not found: {bv_dir}")

    extract_features = SeamlessM4TFeatureExtractor.from_pretrained(str(w2v_dir), local_files_only=True)
    # Cast to target dtype on CPU and keep offloaded until a RefCache miss needs it.
    semantic_model = (
        Wav2Vec2BertModel.from_pretrained(str(w2v_dir), local_files_only=True).to(dtype=dtype).eval()
    )

    campplus_model = CAMPPlus(feat_dim=80, embedding_size=192)
    campplus_model.load_state_dict(torch.load(str(camp_file), map_location="cpu"))
    campplus_model = campplus_model.to(device).eval()

    bigvgan_model = bigvgan.BigVGAN.from_pretrained(str(bv_dir), use_cuda_kernel=False, local_files_only=True)
    bigvgan_model = bigvgan_model.to(device)
    bigvgan_model.remove_weight_norm()
    bigvgan_model.eval()
    return extract_features, semantic_model, campplus_model, bigvgan_model


def _voices(engine, refs, *, v25):
    """Batch uncached references by waveform shape for the unmasked CAMPPlus encoder."""
    import torch

    if not all(refs):
        raise ValueError("IndexTTS requires non-empty reference_audio")
    model, device, dtype = engine._model, engine._device, engine._dtype

    def compute(missing):
        import torchaudio

        waveforms = []
        for raw in missing:
            samples, rate = decode_wav_bytes(raw)
            audio = torch.from_numpy(samples[: 15 * rate])
            waveforms.append(
                tuple(
                    torchaudio.functional.resample(audio, rate, target) if rate != target else audio
                    for target in (16000, SAMPLE_RATE)
                )
            )
        result = [None] * len(missing)
        for group in exact_groups((len(x), len(y)) for x, y in waveforms):
            size = len(group)
            clips = [waveforms[i][0] for i in group]
            speaker = _extract_semantic_emb(model, [x.numpy() for x in clips], device, dtype)
            mel = model.mel_fn(torch.stack([waveforms[i][1] for i in group]).to(device).float())
            banks = torch.stack(
                [
                    torchaudio.compliance.kaldi.fbank(
                        clip[None], num_mel_bins=80, dither=0, sample_frequency=16000
                    )
                    for clip in clips
                ]
            ).to(device)
            style = model.campplus_model(banks - banks.mean(dim=1, keepdim=True))
            lengths = torch.full((size,), mel.size(-1), dtype=torch.long, device=device)
            frames = torch.full((size,), speaker.size(1), dtype=torch.long, device=device)
            codes = speaker.to(dtype=dtype) if v25 else model.semantic_codec.quantize(speaker)[1]
            with autocast_ctx(device, dtype):
                prompt = model.s2mel.models["length_regulator"](
                    codes, ylens=lengths, n_quantizers=3, f0=None
                )[0]
                vector = model.gpt.merge_emovec(speaker, speaker, frames, frames, alpha=1.0)
                if v25:
                    conditioning = model.gpt.spk_emb_proj(style.to(dtype=dtype))
                    if conditioning.ndim == 2:
                        conditioning = conditioning.unsqueeze(1)
                else:
                    conditioning = model.gpt.get_conditioning(speaker.transpose(1, 2), frames)
            fields = {
                "speaker": speaker,
                "emotion": speaker,
                "vector": vector,
                "conditioning": conditioning,
                "style": style,
                "prompt": prompt,
                "mel": mel,
            }
            for name, value in fields.items():
                if value.shape[0] != size:
                    raise RuntimeError(f"IndexTTS {name} lost reference batch dimension")
            for pos, index in enumerate(group):
                result[index] = SimpleNamespace(
                    **{name: value[pos : pos + 1].detach().cpu() for name, value in fields.items()}
                )
        return result

    cached = engine._voice_cache.get_many(refs, compute)
    return [_move_voice(item, device) for item in cached]


def _extract_semantic_emb(model, audio_16k, device, dtype):
    """Extract w2v-bert-2.0 layer-17 features, moving `semantic_model` back to CPU when done."""
    inputs = model.extract_features(audio_16k, sampling_rate=16000, return_tensors="pt")
    input_features = inputs["input_features"].to(device=device, dtype=dtype)
    attention_mask = inputs["attention_mask"].to(device=device)
    model.semantic_model.to(device)
    try:
        with autocast_ctx(device, dtype):
            vq_emb = model.semantic_model(
                input_features=input_features,
                attention_mask=attention_mask,
                output_hidden_states=True,
            )
        feat = vq_emb.hidden_states[17].float()
    finally:
        if device.type == "cuda":
            model.semantic_model.to("cpu")
    return (feat - model.semantic_mean) / model.semantic_std


def _make_mel_fn(cfg):
    with hub_cache_kept():
        from indextts.s2mel.modules.audio import mel_spectrogram

    spect = cfg.s2mel["preprocess_params"]["spect_params"]
    fmax_raw = spect.get("fmax", "None")
    mel_fn_args = {
        "n_fft": spect["n_fft"],
        "win_size": spect["win_length"],
        "hop_size": spect["hop_length"],
        "num_mels": spect["n_mels"],
        "sampling_rate": cfg.s2mel["preprocess_params"]["sr"],
        "fmin": spect.get("fmin", 0),
        "fmax": None if fmax_raw in ("None", None) else 8000,
        "center": False,
    }
    hop_size = int(spect["hop_length"])
    return (lambda x: mel_spectrogram(x, **mel_fn_args)), hop_size


def _insert_interval_silence(wavs: list, sampling_rate: int = SAMPLE_RATE, interval_ms: int = 200):
    import torch

    if len(wavs) <= 1 or interval_ms <= 0:
        return wavs
    silence = torch.zeros(wavs[0].size(0), int(sampling_rate * interval_ms / 1000.0))
    parts: list = []
    for idx, wav in enumerate(wavs):
        parts.append(wav)
        if idx < len(wavs) - 1:
            parts.append(silence)
    return parts


def _batched_gpt_generate(
    gpt,
    latents,
    texts,
    seeds: list[int],
    *,
    device,
    dtype,
    max_mel_tokens: int,
    top_p: float,
    top_k: int,
    temperature: float,
    num_beams: int,
    repetition_penalty: float,
    langs=None,
) -> list:
    """Run batched `UnifiedVoice` GPT generation with per-row `torch.Generator` float32 sampling."""
    import torch

    from ..inference import torch_override

    decoder = gpt.inference_model
    generators = [torch.Generator(device=device).manual_seed(int(s)) for s in seeds]

    def draw(probabilities, num_samples, *args, **kwargs):
        probs = probabilities.float()
        probs = torch.nan_to_num(probs, nan=0.0, posinf=0.0, neginf=0.0).clamp(min=0.0)
        row_sums = probs.sum(dim=-1, keepdim=True)
        probs = torch.where(
            row_sums > 0.0,
            probs / row_sums.clamp(min=1e-12),
            torch.full_like(probs, 1.0 / probs.shape[-1]),
        )
        return torch.stack(
            [
                torch.multinomial(row, num_samples, *args, generator=gen, **kwargs)
                for row, gen in zip(probs, generators, strict=True)
            ]
        )

    with torch_override(torch.multinomial, draw), autocast_ctx(device, dtype):
        if langs is not None:
            input_ids, embeds, mask = gpt.prepare_gpt_inputs(latents, texts, langs)
        else:
            input_ids, embeds, mask = gpt.prepare_gpt_inputs(latents, texts)
        decoder.store_mel_emb(embeds)
        codes = decoder.generate(
            input_ids,
            bos_token_id=gpt.start_mel_token,
            pad_token_id=gpt.stop_mel_token,
            eos_token_id=gpt.stop_mel_token,
            attention_mask=mask,
            max_length=input_ids.shape[1] + max_mel_tokens,
            num_return_sequences=1,
            do_sample=True,
            length_penalty=0.0,
            top_p=top_p,
            top_k=top_k,
            temperature=temperature,
            num_beams=num_beams,
            repetition_penalty=repetition_penalty,
        )[:, input_ids.shape[1] :]

    rows = []
    for row in codes:
        stops = (row == gpt.stop_mel_token).nonzero()
        rows.append(row[: int(stops[0])] if len(stops) else None)
    return rows


def _regulate_lengths_batched(length_regulator, contents: list, ylens: list[int], device, dtype) -> list:
    """Run `length_regulator` batched per `(in_len, out_len)` bucket to avoid GroupNorm padding drift."""
    import torch

    buckets: dict[tuple[int, int], list[int]] = {}
    for idx, (content, ylen) in enumerate(zip(contents, ylens, strict=True)):
        buckets.setdefault((int(content.shape[1]), int(ylen)), []).append(idx)

    results: list = [None] * len(contents)
    with autocast_ctx(device, dtype):
        for (_in_len, out_len), indices in buckets.items():
            batch_content = torch.cat([contents[i] for i in indices], dim=0).to(dtype=dtype)
            batch_ylens = torch.full((len(indices),), out_len, dtype=torch.long, device=device)
            regulated = length_regulator(batch_content, ylens=batch_ylens, n_quantizers=3, f0=None)[0]
            for pos, orig_idx in enumerate(indices):
                results[orig_idx] = regulated[pos : pos + 1]
    return results


def _cfm_batch(
    cfm,
    conditions: list,
    ref_mels: list,
    styles: list,
    seeds: list[int],
    *,
    cfm_steps: int,
    inference_cfg_rate: float,
    device,
    dtype,
):
    """True batched DiT Euler solver with per-row `prompt_lens` and per-row `torch.Generator` noise."""
    import torch

    batch_size = len(conditions)
    total_lens = [int(cond.size(1)) for cond in conditions]
    prompt_lens = [int(mel.size(-1)) for mel in ref_mels]
    max_t = max(total_lens)
    cond_dim = int(conditions[0].size(-1))
    in_channels = int(cfm.in_channels)

    mu = torch.zeros((batch_size, max_t, cond_dim), dtype=dtype, device=device)
    prompt_x = torch.zeros((batch_size, in_channels, max_t), dtype=dtype, device=device)
    z = torch.zeros((batch_size, in_channels, max_t), dtype=torch.float32, device=device)

    for b in range(batch_size):
        t_len = total_lens[b]
        p_len = prompt_lens[b]
        mu[b, :t_len] = conditions[b][0].to(dtype=dtype)
        prompt_x[b, :, :p_len] = ref_mels[b][0].to(dtype=dtype)
        gen = torch.Generator(device=device).manual_seed(int(seeds[b]))
        z[b, :, :t_len] = torch.randn((in_channels, t_len), generator=gen, device=device, dtype=torch.float32)

    style = torch.cat(styles, dim=0).to(dtype=dtype)
    x_lens = torch.tensor(total_lens, dtype=torch.long, device=device)
    prompt_lens_t = torch.tensor(prompt_lens, dtype=torch.long, device=device)
    prompt_mask = torch.arange(max_t, device=device)[None, None, :] < prompt_lens_t[:, None, None]

    skip_mask = prompt_mask | (torch.arange(max_t, device=device)[None, None, :] >= x_lens[:, None, None])
    cfm.estimator.setup_caches(
        max_batch_size=batch_size * (2 if inference_cfg_rate > 0 else 1),
        max_seq_length=max(8192, max_t),
    )
    x = z.masked_fill(skip_mask, 0.0)
    if getattr(cfm, "zero_prompt_speech_token", False):
        mu = mu.masked_fill(prompt_mask.transpose(1, 2), 0.0)

    t_span = torch.linspace(0.0, 1.0, cfm_steps + 1, device=device, dtype=torch.float32)
    t = t_span[0]

    # Hoist loop-invariant CFG tensors out of the Euler integration loop.
    if inference_cfg_rate > 0:
        stacked_x_lens = torch.cat([x_lens, x_lens], dim=0)
        stacked_prompt_x = torch.cat([prompt_x, torch.zeros_like(prompt_x)], dim=0)
        stacked_style = torch.cat([style, torch.zeros_like(style)], dim=0)
        stacked_mu = torch.cat([mu, torch.zeros_like(mu)], dim=0)

    with autocast_ctx(device, dtype):
        for step in range(1, len(t_span)):
            dt = t_span[step] - t_span[step - 1]
            x_cur = x.to(dtype=dtype)
            if inference_cfg_rate > 0:
                stacked_x = torch.cat([x_cur, x_cur], dim=0)
                stacked_t = t.expand(2 * batch_size)
                stacked_dphi_dt = cfm.estimator(
                    stacked_x,
                    stacked_prompt_x,
                    stacked_x_lens,
                    stacked_t,
                    stacked_style,
                    stacked_mu,
                )
                dphi_dt, cfg_dphi_dt = stacked_dphi_dt.chunk(2, dim=0)
                dphi_dt = (1.0 + inference_cfg_rate) * dphi_dt - inference_cfg_rate * cfg_dphi_dt
            else:
                dphi_dt = cfm.estimator(x_cur, prompt_x, x_lens, t.expand(batch_size), style, mu)

            x = (x + dt * dphi_dt.float()).masked_fill(skip_mask, 0.0)
            t = t + dt
    return x, prompt_lens, total_lens


def _bigvgan_batch(bigvgan_model, mels, prompt_lens: list[int], total_lens: list[int], hop_size: int) -> list:
    """Run BigVGAN batched per equal-length mel bucket so zero-padding never bleeds energy."""
    import torch

    buckets: dict[int, list[int]] = {}
    for b, (p_len, t_len) in enumerate(zip(prompt_lens, total_lens, strict=True)):
        gen_len = t_len - p_len
        if gen_len <= 0:
            raise RuntimeError(f"BigVGAN received empty mel segment (gen_len={gen_len})")
        buckets.setdefault(gen_len, []).append(b)

    results: list = [None] * len(prompt_lens)
    for gen_len, indices in buckets.items():
        batch_mels = torch.stack([mels[b, :, prompt_lens[b] : total_lens[b]].float() for b in indices], dim=0)
        wav_batch = bigvgan_model(batch_mels).float()
        clamped = torch.clamp(32767.0 * wav_batch, -32767.0, 32767.0).cpu()
        target_samples = gen_len * hop_size
        for pos, orig_idx in enumerate(indices):
            results[orig_idx] = clamped[pos, :, :target_samples]
    return results
