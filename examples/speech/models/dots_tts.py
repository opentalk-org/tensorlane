"""dots.tts (soar): rednote-hilab's 2B continuous autoregressive model (an LLM with a
flow-matching head over a 48 kHz audio VAE), 24 languages (Polish and English included),
Apache 2.0. It clones the voice of a reference recording, with its transcript (continuation)
or without (speaker embedding only).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "rednote-hilab/dots.tts-soar"
MODEL_REVISION = "2f9b3e18d70d670d4c701da2dc55ded5755815ce"
WEIGHTS = "model.safetensors"


@cache
def load_dots_tts(model_id, revision, checkpoint):
    """The runtime and the package's `seed_everything`."""
    import torch
    from dots_tts.runtime import DotsTtsRuntime
    from dots_tts.utils.util import seed_everything

    precision = "bfloat16" if torch.cuda.is_available() else "float32"
    runtime = DotsTtsRuntime.from_pretrained(model_id, revision=revision, precision=precision)
    if checkpoint is not None:
        runtime.model._load_artifact_module(runtime.model.core, checkpoint)
    return runtime, seed_everything


def batch_dots_tts(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes one
    text per call, so the takes run in a loop."""
    import soundfile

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
        # `max_generate_length` patches hold a transcribed prompt (the runtime trims its
        # silence, this count does not) and the take.
        prompt_s = soundfile.info(reference).duration if reference and voice.reference_text else 0
        patches = samples.size / patch + prompt_s * rate / patch
        return take("dots.tts", samples, rate, capped=patches >= runtime.max_generate_length - 1)

    return each(requests, generate)


def synthesize_dots_tts(spec, request):
    (audio,) = batch_dots_tts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_dots_tts.batch = batch_dots_tts
