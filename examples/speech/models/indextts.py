"""IndexTTS-2: bilibili's 1.5B autoregressive model with emotion control at 22.05 kHz,
Chinese and English (no Polish), bilibili Model License, clones the voice of a reference
recording (no transcript used).

Status: run on CUDA (float16), English: the 136 takes in 508 s beside another job on the
GPU, 14 GB of GPU memory, 0.3% word error rate on them. `infer` takes one text; the adapter
decodes the segments of 4 takes together. The package fetches its auxiliary models (w2v-BERT,
MaskGCT codec, CAM++, BigVGAN) itself, at no pinned revision.
"""

from contextlib import contextmanager
from functools import cache
from types import SimpleNamespace

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "IndexTeam/IndexTTS-2"
MODEL_REVISION = "740dcaff396282ffb241903d150ac011cd4b1ede"
WEIGHTS = "gpt.pth"
SAMPLE_RATE = 22050
# Segments the GPT decodes together: 8 are 15% faster per take and hold 21 to 27 GB.
ROWS = 4
# Steps of the search between two returns of unused GPU memory.
TIDY = 32
# Text tokens of a segment, as `infer` splits a text.
SEGMENT = 120


@cache
def load_indextts(model_id, revision, checkpoint):
    with hub_cache_kept():
        from indextts.infer_v2 import IndexTTS2

    return index_model(IndexTTS2, model_id, revision, checkpoint, use_fp16=True)


@contextmanager
def hub_cache_kept():
    """The package sets `HF_HUB_CACHE` to `./checkpoints/hf_cache` when it is imported: the
    Hub client reads its cache directory first (in its `constants` module, which
    `import huggingface_hub` alone does not load), and the variable is put back."""
    import os

    from huggingface_hub import constants  # noqa: F401

    cache = os.environ.get("HF_HUB_CACHE")
    try:
        yield
    finally:
        if cache is None:
            os.environ.pop("HF_HUB_CACHE", None)
        else:
            os.environ["HF_HUB_CACHE"] = cache


def index_model(runtime, model_id, revision, checkpoint, **precision):
    import os
    import tempfile

    import torch
    from huggingface_hub import snapshot_download
    from omegaconf import OmegaConf

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    config = f"{path}/config.yaml"
    if checkpoint is not None:
        settings = OmegaConf.load(config)
        # The package joins this name to the model directory; an absolute path stays itself.
        settings.gpt_checkpoint = os.path.abspath(checkpoint)
        config = os.path.join(tempfile.mkdtemp(), "config.yaml")
        OmegaConf.save(settings, config)
    return runtime(cfg_path=config, model_dir=path, device=device, use_cuda_kernel=False, **precision)


def batch_indextts(spec, requests):
    """One audio per request, or the exception that take failed with. `infer` takes one
    text and decodes its segments one after another; here the GPT decodes the segments of
    several takes together, each from its take's seed, and the takes' segments are joined
    as `infer` joins them."""
    model = load_indextts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    import torch

    settings = dict(
        top_p=0.8, top_k=30, temperature=0.8, num_beams=3, repetition_penalty=10.0, max_mel_tokens=1500
    )
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs, segments = [None] * len(requests), []
    for at, request in enumerate(requests):
        try:
            voice = _voice(model, str(request.voice.reference_audio))
            parts = model.tokenizer.split_segments(model.tokenizer.tokenize(request.text), SEGMENT)
            outputs[at] = [None] * len(parts)
            for part, tokens in enumerate(parts):
                segments.append((at, part, voice, model.tokenizer.convert_tokens_to_ids(tokens)))
        except Exception as error:
            outputs[at] = _failure(error)
    # Segments of similar length run together: a group decodes until its longest one ends.
    segments.sort(key=lambda segment: len(segment[3]))
    for group in (segments[at : at + ROWS] for at in range(0, len(segments), ROWS)):
        try:
            codes = _codes(
                model,
                [voice for _, _, voice, _ in group],
                [tokens for _, _, _, tokens in group],
                [requests[at].seed for at, _, _, _ in group],
                **settings,
            )
        except Exception as error:
            for at, _, _, _ in group:
                outputs[at] = _failure(error)
            continue
        for (at, part, voice, tokens), row in zip(group, codes, strict=True):
            if not isinstance(outputs[at], list):
                continue
            try:
                if row is None:
                    outputs[at] = take("IndexTTS-2", (), SAMPLE_RATE, capped=True)
                else:
                    outputs[at][part] = _audio(model, voice, tokens, row, requests[at].seed)
            except Exception as error:
                outputs[at] = _failure(error)
    for at, parts in enumerate(outputs):
        if isinstance(parts, list):
            audio = torch.cat(model.insert_interval_silence(parts, sampling_rate=SAMPLE_RATE), dim=1)
            outputs[at] = take("IndexTTS-2", audio.numpy().reshape(-1) / 32768, SAMPLE_RATE)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


@cache
def _voice(model, path):
    """What `infer` makes of a reference recording, which it keeps for one recording at a
    time: the speaker's and the emotion's features, the GPT's conditioning and emotion
    vector, and the decoder's style, prompt and mel."""
    import torch
    import torchaudio

    with torch.no_grad():
        audio, rate = model._load_and_cut_audio(path, 15)
        audio_16k = torchaudio.transforms.Resample(rate, 16000)(audio)
        speaker = _features(model, audio_16k)
        _, codes = model.semantic_codec.quantize(speaker)
        mel = model.mel_fn(torchaudio.transforms.Resample(rate, 22050)(audio).to(model.device).float())
        bank = torchaudio.compliance.kaldi.fbank(
            audio_16k.to(model.device), num_mel_bins=80, dither=0, sample_frequency=16000
        )
        style = model.campplus_model((bank - bank.mean(dim=0, keepdim=True)).unsqueeze(0))
        lengths = torch.LongTensor([mel.size(2)]).to(model.device)
        prompt = model.s2mel.models["length_regulator"](codes, ylens=lengths, n_quantizers=3, f0=None)[0]
        emotion = _features(model, model._load_and_cut_audio(path, 15, sr=16000)[0])
        frames = torch.tensor([speaker.shape[-1]], device=model.device)
        emotion_frames = torch.tensor([emotion.shape[-1]], device=model.device)
        with torch.amp.autocast(
            model.device.split(":")[0], enabled=model.dtype is not None, dtype=model.dtype
        ):
            vector = model.gpt.merge_emovec(speaker, emotion, frames, emotion_frames, alpha=1.0)
            conditioning = model.gpt.get_conditioning(speaker.transpose(1, 2), frames)
    return SimpleNamespace(
        speaker=speaker,
        emotion=emotion,
        vector=vector,
        conditioning=conditioning,
        style=style,
        prompt=prompt,
        mel=mel,
    )


def _features(model, audio_16k):
    inputs = model.extract_features(audio_16k, sampling_rate=16000, return_tensors="pt")
    return model.get_emb(inputs["input_features"].to(model.device), inputs["attention_mask"].to(model.device))


def _codes(model, voices, tokens, seeds, max_mel_tokens, **sampling):
    """`UnifiedVoice.inference_speech` for several segments, whose texts it pads on the
    left and masks: per segment its mel codes, or None when it reached `max_mel_tokens`
    without the stop token. Each segment samples its beams from the generator of its own
    seed, where the search draws all rows from one stream."""
    import torch
    from indextts.gpt import transformers_generation_utils as search
    from transformers import LogitsProcessorList

    gpt, device = model.gpt, model.device
    decoder = gpt.inference_model
    generators = [torch.Generator(device).manual_seed(seed) for seed in seeds]

    class Draws:
        """The `torch` that the package's beam search sees: its one `multinomial` call
        draws each row's candidates with that row's generator."""

        def __getattr__(self, name):
            return getattr(torch, name)

        def multinomial(self, probabilities, num_samples):
            return torch.stack(
                [
                    torch.multinomial(row, num_samples=num_samples, generator=generator)
                    for row, generator in zip(probabilities, generators, strict=True)
                ]
            )

    def tidy(input_ids, scores):
        """The search's cache grows by a position per step, in blocks the allocator keeps
        and cannot use again: a group of 8 holds 27 GB for the 13 GB in use unless the
        unused blocks go back to the device now and then."""
        if device != "cpu" and input_ids.shape[1] % TIDY == 0:
            torch.cuda.empty_cache()
        return scores

    width = max(len(row) for row in tokens)
    texts = torch.tensor(
        [row + [gpt.stop_text_token] * (width - len(row)) for row in tokens], dtype=torch.int32, device=device
    )
    search.torch = Draws()
    try:
        with (
            torch.no_grad(),
            torch.amp.autocast(device.split(":")[0], enabled=model.dtype is not None, dtype=model.dtype),
        ):
            zeros = torch.zeros(len(tokens), dtype=torch.long, device=device)
            latents = torch.cat([voice.conditioning + voice.vector.unsqueeze(1) for voice in voices])
            latents = torch.cat(
                [latents, gpt.speed_emb(zeros + 1).unsqueeze(1), gpt.speed_emb(zeros).unsqueeze(1)], dim=1
            )
            input_ids, embeds, mask = gpt.prepare_gpt_inputs(latents, texts)
            decoder.store_mel_emb(embeds)
            codes = decoder.generate(
                input_ids,
                bos_token_id=gpt.start_mel_token,
                pad_token_id=gpt.stop_mel_token,
                eos_token_id=gpt.stop_mel_token,
                attention_mask=mask,
                max_length=input_ids.shape[1] + max_mel_tokens,
                logits_processor=LogitsProcessorList([tidy]),
                num_return_sequences=1,
                do_sample=True,
                length_penalty=0.0,
                **sampling,
            )[:, input_ids.shape[1] :]
    finally:
        search.torch = torch
    rows = []
    for row in codes:
        stops = (row == gpt.stop_mel_token).nonzero()
        rows.append(row[: int(stops[0])] if len(stops) else None)
    return rows


def _audio(model, voice, tokens, codes, seed):
    """The audio of one segment's mel codes, as `infer` makes it: the GPT's latents for the
    codes, the flow decoder's 25 steps from the take's seed, then the vocoder."""
    import torch

    device = model.device
    with torch.no_grad():
        texts = torch.tensor([tokens], dtype=torch.int32, device=device)
        codes = codes.unsqueeze(0)
        with torch.amp.autocast(device.split(":")[0], enabled=model.dtype is not None, dtype=model.dtype):
            latent = model.gpt(
                voice.conditioning,
                texts,
                torch.tensor([texts.shape[-1]], device=device),
                codes,
                torch.tensor([codes.shape[-1]], device=device),
                voice.emotion,
                cond_mel_lengths=torch.tensor([voice.speaker.shape[-1]], device=device),
                emo_cond_mel_lengths=torch.tensor([voice.emotion.shape[-1]], device=device),
                emo_vec=voice.vector,
                use_speed=torch.zeros(1, dtype=torch.long, device=device),
            )
        content = model.semantic_codec.quantizer.vq2emb(codes.unsqueeze(1)).transpose(1, 2)
        content = content + model.s2mel.models["gpt_layer"](latent)
        lengths = (torch.tensor([codes.shape[-1]], device=device) * 1.72).long()
        condition = model.s2mel.models["length_regulator"](content, ylens=lengths, n_quantizers=3, f0=None)[0]
        condition = torch.cat([voice.prompt, condition], dim=1)
        seed_torch(seed)
        mel = model.s2mel.models["cfm"].inference(
            condition,
            torch.LongTensor([condition.size(1)]).to(device),
            voice.mel,
            voice.style,
            None,
            25,
            inference_cfg_rate=0.7,
        )
        audio = model.bigvgan(mel[:, :, voice.mel.size(-1) :].float()).squeeze().unsqueeze(0)
        return torch.clamp(32767 * audio, -32767.0, 32767.0).cpu()


def index_takes(name, model, spec, requests, language):
    import warnings

    settings = dict(
        top_p=0.8, top_k=30, temperature=0.8, num_beams=3, repetition_penalty=10.0, max_mel_tokens=1500
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            sample_rate, samples = model.infer(
                spk_audio_prompt=str(request.voice.reference_audio),
                text=request.text,
                output_path=None,
                **language(request),
                **settings,
            )
        # `infer` says that a segment stopped at `max_mel_tokens` only in this warning.
        capped = any("max_mel_tokens" in str(warning.message) for warning in raised)
        return take(name, samples.reshape(-1) / 32768, sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_indextts(spec, request):
    (audio,) = batch_indextts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_indextts.batch = batch_indextts
