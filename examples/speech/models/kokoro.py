"""Kokoro: hexgrad's 82M-parameter StyleTTS 2 style model, Apache 2.0. English, Spanish,
French, Hindi, Italian, Japanese, Portuguese and Mandarin; no Polish. It does not clone
voices: `voice.parameters["voice"]` names one of its fixed voices (`af_heart`, ...).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "hexgrad/Kokoro-82M"
MODEL_REVISION = "f3ff3571791e39611d31c381e3a41a3af07b4987"
WEIGHTS = "kokoro-v1_0.pth"
SAMPLE_RATE = 24000
LANGUAGES = {"en": "a"}


@cache
def load_kokoro(model_id, revision, checkpoint):
    """The model, and per language its pipeline; a checkpoint is a file like `kokoro-v1_0.pth`."""
    import torch
    from huggingface_hub import hf_hub_download
    from kokoro import KModel, KPipeline

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = KModel(
        repo_id=model_id,
        config=hf_hub_download(model_id, "config.json", revision=revision),
        model=checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision),
    )
    model = model.to(device).eval()
    return cache(lambda language: KPipeline(lang_code=language, repo_id=model_id, model=model))


@cache
def voice_kokoro(model_id, revision, voice):
    from huggingface_hub import hf_hub_download

    return hf_hub_download(model_id, f"voices/{voice}.pt", revision=revision)


def batch_kokoro(spec, requests):
    """One audio per request, or the exception that take failed with. A pipeline call speaks
    one text, so the takes run in a loop."""
    pipelines = load_kokoro(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(speed=1)
    settings.update(spec.get("inference", {}))

    def generate(request):
        import numpy as np

        pipeline = pipelines(LANGUAGES.get(request.language, request.language))
        voice = voice_kokoro(
            spec["model_id"], spec["revision"], request.voice.parameters.get("voice", "af_heart")
        )
        seed_torch(request.seed)
        # English text is split at 510 phonemes and every part is spoken: there is no cap to reach.
        parts = [part.audio.numpy() for part in pipeline(request.text, voice=voice, **settings)]
        return take("Kokoro", np.concatenate(parts) if parts else [], SAMPLE_RATE)

    return each(requests, generate)


def synthesize_kokoro(spec, request):
    (audio,) = batch_kokoro(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kokoro.batch = batch_kokoro
