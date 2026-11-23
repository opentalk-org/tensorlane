"""MOSS-TTS-Nano in its named voices: the 18 presets (6 Chinese, 5 English, 7 Japanese) that
OpenMOSS publishes as codec frames of their prompt clips, in the manifest of the model's ONNX
export. A take names one as `voice.parameters["voice"]` ("Ava"), and the model clones those
frames as it clones a reference recording's. The model, its settings and the batched
generation are those of `moss_tts_nano.py`.

The frames fit these weights: the pinned codec encodes the clips of Ava, Adam and Bella
(`assets/audio/en_2.wav`, `en_4.wav`, `en_3.wav` of OpenMOSS/MOSS-TTS-Nano, which the PyTorch
runtime gives those names) to exactly the manifest's frames. The clip of Trump is published
only as its frames.

Status: run against the weights on CUDA (bfloat16), English: Ava, Adam and Trump, 102 takes
in batches of 16 in 74 s, 11 s of it the first batch, 0.7 s per take after it. Word error
rate 6%, as when cloning a recording; Ava speaks at 196 Hz and Adam at 120 Hz, as their clips.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.moss_tts_nano import (
    MODEL_ID,
    MODEL_REVISION,
    _repetition_penalty,
    _sampler,
    load_moss_tts_nano,
)
from examples.speech.models.takes import take

__all__ = ["MODEL_ID", "MODEL_REVISION", "batch_moss_tts_nano_voices", "synthesize_moss_tts_nano_voices"]

VOICES_ID = "OpenMOSS-Team/MOSS-TTS-Nano-100M-ONNX"
VOICES_REVISION = "f52645cb467506d8e18e746ddd59482685b74e58"
VOICES = "browser_poc_manifest.json"


@cache
def _voices():
    """Per voice's name the codec frames of its prompt clip, [frames, 16]."""
    import json
    from pathlib import Path

    import torch
    from huggingface_hub import hf_hub_download

    manifest = json.loads(Path(hf_hub_download(VOICES_ID, VOICES, revision=VOICES_REVISION)).read_text())
    return {
        voice["voice"]: torch.tensor(voice["prompt_audio_codes"], dtype=torch.long)
        for voice in manifest["builtin_voices"]
    }


def batch_moss_tts_nano_voices(spec, requests):
    """One audio per request, or the exception that take failed with: `batch_moss_tts_nano`
    with the voice's published frames in place of a reference recording's."""
    from unittest.mock import patch

    import torch

    model = load_moss_tts_nano(spec["model_id"], spec["revision"], checkpoint_file(spec))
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
    voices = _voices()
    outputs, rows = [None] * len(requests), []
    for i, request in enumerate(requests):
        try:
            name = request.voice.parameters.get("voice")
            if name not in voices:
                raise ValueError(f"MOSS-TTS-Nano has no voice named {name!r}")
            codes = voices[name].to(device)
            chunks = model._split_text_into_best_sentences(tokenizer, request.text, chunk_tokens)
            chunks = chunks if len(chunks) > 1 else [request.text]
            rows += [
                (
                    i,
                    chunk,
                    *model.build_inference_input_ids(chunk, tokenizer, "voice_clone", None, codes, device),
                )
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
            return [batch_moss_tts_nano_voices(spec, [request])[0] for request in requests]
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


def synthesize_moss_tts_nano_voices(spec, request):
    (audio,) = batch_moss_tts_nano_voices(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_moss_tts_nano_voices.batch = batch_moss_tts_nano_voices
