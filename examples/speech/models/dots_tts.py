"""dots.tts (soar): rednote-hilab's 2B continuous autoregressive model (an LLM with a
flow-matching head over a 48 kHz audio VAE), 24 languages (Polish and English included),
Apache 2.0. It clones the voice of a reference recording, with its transcript (continuation)
or without (speaker embedding only).

Status: run on CUDA (bfloat16, upstream's compiled `optimize` path), Polish and English.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "rednote-hilab/dots.tts-soar"
MODEL_REVISION = "2f9b3e18d70d670d4c701da2dc55ded5755815ce"
WEIGHTS = "model.safetensors"


@cache
def load_dots_tts(model_id, revision, checkpoint):
    """The runtime and the package's `seed_everything`. On CUDA the runtime compiles its
    steps (upstream's `optimize`) when a take first reaches them: its warmup, which compiles
    all of them before the first take, takes 6 minutes."""
    import torch
    from dots_tts.runtime import DotsTtsRuntime
    from dots_tts.utils.util import seed_everything

    cuda = torch.cuda.is_available()
    runtime = DotsTtsRuntime.from_pretrained(
        model_id,
        revision=revision,
        precision="bfloat16" if cuda else "float32",
        optimize=cuda,
        warmup_on_optimize=False,
    )
    if checkpoint is not None:
        runtime.model._load_artifact_module(runtime.model.core, checkpoint)
    return runtime, seed_everything


@cache
def prompt_patches(runtime, reference_audio):
    """The patches a transcribed reference takes of `max_generate_length`."""
    return runtime._estimate_prompt_audio_patch_count(
        prompt_audio=runtime._load_prompt_audio(reference_audio), prompt_text="transcript"
    )


def batch_dots_tts(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes one
    text per call, so the takes run in a loop."""
    runtime, seed_everything = load_dots_tts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(num_steps=10, guidance_scale=1.2, speaker_scale=1.5)
    settings.update(spec.get("inference", {}))
    rate = runtime.sample_rate
    patch = runtime.model.config.patch_size * runtime.model.hop_size

    def generate(request):
        seed_everything(request.seed)
        voice = request.voice
        reference = None if voice.reference_audio is None else str(voice.reference_audio)
        samples = runtime.generate(
            text=request.text,
            prompt_audio_path=reference,
            prompt_text=voice.reference_text,
            language=request.language,
            **settings,
        )["audio"]
        samples = samples.float().cpu().numpy().reshape(-1)
        # `max_generate_length` patches hold a transcribed prompt and the take.
        prompt = prompt_patches(runtime, reference) if reference and voice.reference_text else 0
        capped = samples.size / patch + prompt >= runtime.max_generate_length - 1
        return take("dots.tts", samples, rate, capped=capped)

    return each(requests, generate)


def synthesize_dots_tts(spec, request):
    (audio,) = batch_dots_tts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_dots_tts.batch = batch_dots_tts
