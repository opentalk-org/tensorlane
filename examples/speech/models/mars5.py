"""MARS5-TTS: CAMB.AI's 1.2B English model (an autoregressive codec LM and a diffusion
refiner over Encodec codes), no Polish, AGPL-3.0. It clones the voice of a reference
recording, with its transcript (deep clone) or without (shallow clone).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Camb-ai/mars5-tts"
MODEL_REVISION = "010cda8c524b55ccaabb34ac3711a16ad8830d03"
WEIGHTS = "mars5_ar.safetensors"


@cache
def load_mars5(model_id, revision, checkpoint):
    """The model and its `InferenceConfig` class: the weights repository holds the inference code."""
    import sys

    import torch
    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision, allow_patterns=["*.py", "*.safetensors"])
    sys.path.insert(0, path)
    from inference import InferenceConfig, Mars5TTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = Mars5TTS.from_pretrained(model_id, revision=revision, device=device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.codeclm.load_state_dict(load_file(checkpoint))
    return model, InferenceConfig


def batch_mars5(spec, requests):
    """One audio per request, or the exception that take failed with. `tts` generates one
    utterance per call, so the takes run in a loop."""
    model, config = load_mars5(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.7, top_k=200, top_p=0.2, freq_penalty=3, presence_penalty=0.4)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        transcript = request.voice.reference_text
        # `tts` hides how many of its 2000 AR tokens a take used: the cap cannot be observed.
        _, wav = model.tts(
            request.text,
            _reference(str(request.voice.reference_audio), model.sr),
            transcript,
            cfg=config(**{"deep_clone": transcript is not None, **settings}),
        )
        return take("MARS5", wav.cpu().numpy(), model.sr)

    return each(requests, generate)


@cache
def _reference(path, sample_rate):
    import librosa
    import torch

    samples, _ = librosa.load(path, sr=sample_rate, mono=True)
    return torch.from_numpy(samples)


def synthesize_mars5(spec, request):
    (audio,) = batch_mars5(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_mars5.batch = batch_mars5
