"""Kokoro: hexgrad's 82M-parameter StyleTTS 2 style model, Apache 2.0. Its 54 voices are for
English (American and British), Spanish, French, Hindi, Italian, Japanese, Brazilian Portuguese
and Mandarin; it has no Polish voice and no Polish language code (`p` is Portuguese). The
adapter speaks English: the package cuts a text of another language at 510 phonemes without
saying so.

It does not clone voices: a reference recording and its transcript are not used.
`voice.parameters["voice"]` names one of its fixed voices; a take without it is spoken by
`af_heart`, the voice of the model card's example and the only one its voice list grades A.

Status: run on CUDA (RTX 5090), English: 0.11 s per take after an 11 s first take, 2.3 GB of GPU
memory, 5.1% word error rate on the 136 takes, all of it numbers and dates.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "hexgrad/Kokoro-82M"
MODEL_REVISION = "f3ff3571791e39611d31c381e3a41a3af07b4987"
WEIGHTS = "kokoro-v1_0.pth"
SAMPLE_RATE = 24000
LANGUAGE = "a"  # American English
VOICE = "af_heart"


@cache
def load_kokoro(model_id, revision, checkpoint):
    """The model in its American English pipeline; a checkpoint is a file like `kokoro-v1_0.pth`."""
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
    return KPipeline(lang_code=LANGUAGE, repo_id=model_id, model=model)


@cache
def voice_kokoro(model_id, revision, voice):
    from huggingface_hub import hf_hub_download

    return hf_hub_download(model_id, f"voices/{voice}.pt", revision=revision)


def batch_kokoro(spec, requests):
    """One audio per request, or the exception that take failed with. A pipeline call speaks
    one text, so the takes run in a loop."""
    pipeline = load_kokoro(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(speed=1)
    settings.update(spec.get("inference", {}))

    def generate(request):
        import numpy as np

        if request.language != "en":
            raise ValueError(f"Kokoro speaks English here, not {request.language!r}")
        voice = voice_kokoro(spec["model_id"], spec["revision"], request.voice.parameters.get("voice", VOICE))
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
