"""Pocket TTS: Kyutai's published 100M English model, CC BY 4.0. It clones the voice of a
reference recording and takes no transcript. Polish: no. The weights are gated on Hugging
Face: the worker needs a token of an account that accepted their terms.

Status: written from the package's API, not run against weights.
"""

from functools import cache

from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "kyutai/pocket-tts"
# The package's `english` config pins the weights to this revision.
MODEL_REVISION = "7f364c05d1be3faf2b234cdbe4cbb68a026d4218"
CODE_COMMIT = "1df6b3da17cb43eff8c4c4e077f785520492adff"
REFERENCE_SECONDS = 10


@cache
def load_pocket_base(temperature, device):
    import sys

    sys.path.insert(0, checkout("kyutai-labs/pocket-tts", CODE_COMMIT))
    from pocket_tts import TTSModel

    return TTSModel.load_model(language="english", temp=temperature).to(device)


@cache
def _prompt(temperature, device, path):
    import librosa
    import torch

    model = load_pocket_base(temperature, device)
    audio, _ = librosa.load(path, sr=model.sample_rate, mono=True, duration=REFERENCE_SECONDS)
    return model.get_state_for_audio_prompt(torch.from_numpy(audio)[None])


def batch_pocket_base(spec, requests):
    """One audio per request, or the exception that take failed with. The model generates
    one text at a time, so the takes run in a loop."""
    import torch

    settings = dict(temperature=0.3)
    settings.update(spec.get("inference", {}))
    device = spec.get("device", "cuda" if torch.cuda.is_available() else "cpu")
    model = load_pocket_base(settings["temperature"], device)

    def generate(request):
        if request.language != "en":
            raise ValueError("Pocket TTS base speaks English only")
        if request.voice.reference_audio is None:
            raise ValueError("Pocket TTS base needs a reference recording")
        prompt = _prompt(settings["temperature"], device, str(request.voice.reference_audio))
        seed_torch(request.seed)
        with torch.no_grad():
            audio = model.generate_audio(prompt, request.text)
        return take("Pocket TTS base", audio.detach().float().cpu().numpy(), model.sample_rate)

    return each(requests, generate)


def synthesize_pocket_base(spec, request):
    (audio,) = batch_pocket_base(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_pocket_base.batch = batch_pocket_base
