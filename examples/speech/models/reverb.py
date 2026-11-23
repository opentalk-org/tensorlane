"""Reverb-TTS: Software Mansion's 297M masked-diffusion model pruned from OmniVoice and
retrained on seven languages (Polish and English included), Apache 2.0 code and CC-BY-NC
weights. It clones the voice of a reference recording and its transcript; its 16 preset
voices are reference codes it ships, named by `voice.parameters["voice"]`.

Status: written against reverb-tts 1.0.0, not yet run on CUDA.
"""

from functools import cache

from examples.speech.models.takes import take

MODEL_ID = "software-mansion/Reverb-TTS"
MODEL_REVISION = "72be799c8fb6d56a206d260b425c48bf3bd5943d"
# The full-precision weights, as the model's own benchmarks ran; loaded in bfloat16 on CUDA.
VARIANT = "fp32"
FILES = [f"model/safetensors/{VARIANT}/*", "model/tokenizer*", "model/chat_template.jinja", "voices/*"]


@cache
def load_reverb(model_id, revision):
    from huggingface_hub import snapshot_download
    from reverb_tts import TTS

    return TTS.from_pretrained(
        snapshot_download(model_id, revision=revision, allow_patterns=FILES), variant=VARIANT
    )


@cache
def voice_of(tts, reference_audio, reference_text, language, preset):
    """The reference's codec codes and prepared transcript, encoded once per recording."""
    if preset is not None:
        return tts.preset_voice(preset)
    return tts.voice(reference_audio, reference_text, language)


def batch_reverb(spec, requests):
    """One audio per request, or the exception that take failed with. The package's
    `generate` batches a list of texts but seeds each by its place in the list; here every
    take's pieces get the take's own seed (consecutive ones for the pieces of a long text, as
    the package does) and run through the package's sampler together, in batches of similar
    lengths up to its 8192 target frames. Each row draws its noise from its own generator."""
    import torch

    with torch.inference_mode():
        return _batch(spec, requests)


def _batch(spec, requests):
    from collections import defaultdict
    from dataclasses import replace

    from reverb_tts import tts as package
    from reverb_tts.audio import trim_silence
    from reverb_tts.sampler import Prompt
    from reverb_tts.text import estimate_frames, prepare_text, split_text

    tts = load_reverb(spec["model_id"], spec["revision"])
    config = replace(tts.sampler, **spec.get("inference", {}))
    requests = list(requests)
    outputs, prompts, owners = [None] * len(requests), [], []
    for at, request in enumerate(requests):
        try:
            voice = request.voice
            speaker = voice_of(
                tts,
                None if voice.reference_audio is None else str(voice.reference_audio),
                voice.reference_text,
                request.language,
                voice.parameters.get("voice") if voice.reference_audio is None else None,
            )
            words = prepare_text(request.text, request.language)
            frames = speaker.pace_frames
            parts = split_text(
                words,
                speaker.text,
                frames,
                int(package.LONGEST * package.FRAME_RATE),
                int(package.PIECE * package.FRAME_RATE),
            )
            for piece, part in enumerate(parts):
                ids = tts.tokenizer(
                    package._prompt(part, speaker.text, request.language), return_tensors="pt"
                )
                length = max(1, estimate_frames(part, speaker.text, frames))
                prompts.append(Prompt(ids.input_ids[0], speaker.codes, length, request.seed + piece))
                owners.append(at)
        except Exception as error:
            outputs[at] = _failure(error)
    try:
        codes = tts._sample(prompts, config)
    except Exception as error:
        codes = [_failure(error)] * len(prompts)
    pieces, rate = defaultdict(list), tts.sample_rate
    for at, made in zip(owners, codes, strict=True):
        if outputs[at] is not None:
            continue
        if isinstance(made, Exception):
            outputs[at] = made
            continue
        try:
            audio = tts.codec.decode(made[None].to(tts.device)).audio_values[0, 0].float().cpu().numpy()
            audio = audio[: max(len(audio) - int(package.END_CUT * rate), 0)]
            pieces[at].append(trim_silence(audio, rate))
        except Exception as error:
            outputs[at] = _failure(error)
    import numpy as np

    for at, output in enumerate(outputs):
        if output is None:
            outputs[at] = take("Reverb", np.concatenate(pieces[at] or [np.zeros(0)]), rate)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def synthesize_reverb(spec, request):
    (audio,) = batch_reverb(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_reverb.batch = batch_reverb
