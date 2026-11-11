"""MOSS-TTS-Nano: OpenMOSS's 0.1B autoregressive model over a 48 kHz stereo codec, 20 languages
(Polish and English included), Apache 2.0, clones the voice of a reference recording (no
transcript used); without a reference it speaks in a voice of its own.

Status: run against the weights on CUDA (bfloat16). Takes generate as one padded batch: 0.6 s
per take in batches of 16, where one take alone takes 4 s. Sentences transcribe at 6% word
error rate in English and 24% in Polish, the same through the model's own `inference`.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "OpenMOSS-Team/MOSS-TTS-Nano"
MODEL_REVISION = "44502f80dbf9743528fa921cc544d662c685ebec"
WEIGHTS = "pytorch_model.bin"
CODEC_ID = "OpenMOSS-Team/MOSS-Audio-Tokenizer-Nano"
CODEC_REVISION = "6aa02b01e445cc585582cf0ba480bc3ea6c8dd68"


@cache
def load_moss_tts_nano(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from transformers import AutoModelForCausalLM

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = AutoModelForCausalLM.from_pretrained(
        snapshot_download(model_id, revision=revision), trust_remote_code=True
    )
    if checkpoint is not None:
        model.load_state_dict(torch.load(checkpoint, map_location="cpu", weights_only=True))
    model.config.audio_tokenizer_pretrained_name_or_path = snapshot_download(
        CODEC_ID, revision=CODEC_REVISION
    )
    model.to(device=device, dtype=torch.bfloat16 if device == "cuda" else torch.float32)
    model._set_attention_implementation("sdpa")
    return model.eval()


@cache
def _reference(model_id, revision, checkpoint, path):
    """The codec frames of a reference recording."""
    model = load_moss_tts_nano(model_id, revision, checkpoint)
    codec = model._load_audio_tokenizer(device=model.device)
    waveform, sample_rate = model._load_reference_audio(
        path,
        model._resolve_audio_tokenizer_sample_rate(codec),
        model._resolve_audio_tokenizer_channels(codec),
    )
    encoded = model._call_audio_encode(codec, waveform.to(model.device), sample_rate)
    return model._normalize_audio_codes(encoded).to(model.device)


def batch_moss_tts_nano(spec, requests):
    """One audio per request, or the exception that take failed with. The takes generate as
    one padded batch, as `inference` batches the chunks of one long text: a frame takes
    33 ms for one row and 53 ms for 28. Each take samples from its own seed's stream. A
    batch that fails runs its takes one by one."""
    from unittest.mock import patch

    import torch

    key = spec["model_id"], spec["revision"], checkpoint_file(spec)
    model = load_moss_tts_nano(*key)
    settings = dict(
        max_new_frames=375,
        voice_clone_max_text_tokens=75,
        text_temperature=1.0,
        text_top_p=1.0,
        text_top_k=50,
        audio_temperature=0.8,
        audio_top_p=0.95,
        audio_top_k=25,
        audio_repetition_penalty=1.2,
    )
    settings.update(spec.get("inference", {}))
    chunk_tokens = settings.pop("voice_clone_max_text_tokens")
    device, channels = model.device, model.config.n_vq
    tokenizer = model._load_text_tokenizer()
    codec = model._load_audio_tokenizer(device=device)
    sample_rate = model._resolve_audio_tokenizer_sample_rate(codec)
    outputs, rows = [None] * len(requests), []
    for i, request in enumerate(requests):
        try:
            reference = request.voice.reference_audio
            if reference is None:
                chunks, mode, codes = [request.text], "continuation", None
            else:
                chunks = model._split_text_into_best_sentences(tokenizer, request.text, chunk_tokens)
                chunks = chunks if len(chunks) > 1 else [request.text]
                mode, codes = "voice_clone", _reference(*key, str(reference))
            rows += [
                (i, chunk, *model.build_inference_input_ids(chunk, tokenizer, mode, None, codes, device))
                for chunk in chunks
            ]
        except Exception as error:
            outputs[i] = error
    if not rows:
        return outputs
    chunks_of = {}
    for at, row in enumerate(rows):
        chunks_of.setdefault(row[0], []).append(at)
    try:
        prompts, mask = model._left_pad_inference_batch(
            [row[2] for row in rows], [row[3] for row in rows], device
        )
        sampler = _sampler(
            [(requests[i].seed, len(mine)) for i, mine in chunks_of.items()],
            settings["max_new_frames"] * (channels + 1),
            device,
        )
        with (
            patch.object(torch, "multinomial", sampler),
            patch.object(model, "_apply_repetition_penalty", _repetition_penalty),
        ):
            generated = model.generate(prompts, mask, do_sample=True, **settings).audio_token_ids
        frames = [model._trim_generated_audio_token_ids(row, channels) for row in generated]
        # One row at a time, as `inference` decodes: 28 rows decoded together take 9 GB.
        waveforms = {
            at: model._decode_audio_token_ids_to_waveform(
                audio_tokenizer=codec,
                audio_token_ids=row,
                target_sample_rate=sample_rate,
                effective_nq=channels,
                resolved_device=device,
            )[0].cpu()
            for at, row in enumerate(frames)
            if len(row)
        }
    except Exception as error:
        if len(requests) > 1:
            return [batch_moss_tts_nano(spec, [request])[0] for request in requests]
        return [error if output is None else output for output in outputs]
    for i, mine in chunks_of.items():
        if all(at in waveforms for at in mine):
            samples = model._concat_voice_clone_waveform_chunks(
                [waveforms[at] for at in mine], [rows[at][1] for at in mine], sample_rate
            )
            samples = samples.float().mean(dim=0).cpu().numpy()
        else:
            samples = []
        capped = any(len(frames[at]) >= settings["max_new_frames"] for at in mine)
        outputs[i] = take("MOSS-TTS-Nano", samples, sample_rate, capped=capped)
    return outputs


def _sampler(takes, steps, device):
    """`torch.multinomial` for a batch whose rows each draw from their own stream: `takes`
    is each take's seed and number of rows, and a take's draws do not depend on its batch."""
    import torch

    uniform = torch.cat(
        [
            torch.rand(
                (rows, steps),
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(seed),
            )
            for seed, rows in takes
        ]
    )
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        cumulative = probabilities.double().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:]
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def _repetition_penalty(logits, previous_token_ids, repetition_penalty):
    """The model's `_apply_repetition_penalty` for all rows at once: its loop over the rows
    takes 4 ms a row for every frame, more than the frame itself from 8 rows on."""
    import torch

    if repetition_penalty == 1.0 or previous_token_ids is None:
        return logits
    rows, vocabulary = logits.shape
    # A finished row's history holds the padding id, which is no token of the vocabulary.
    seen = torch.zeros((rows, vocabulary + 1), dtype=torch.bool, device=logits.device)
    history = previous_token_ids.reshape(rows, -1)
    seen.scatter_(1, history.where((history >= 0) & (history < vocabulary), vocabulary), True)
    penalized = torch.where(logits < 0, logits * repetition_penalty, logits / repetition_penalty)
    return torch.where(seen[:, :vocabulary], penalized, logits)


def synthesize_moss_tts_nano(spec, request):
    (audio,) = batch_moss_tts_nano(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_moss_tts_nano.batch = batch_moss_tts_nano
