"""KittenTTS 2: KittenML's 1.7B speech language model over S3 codec tokens (ternary weights),
16 languages by voice (Polish and English included), Stellon Labs Community License. It
clones the voice of a reference recording with its transcript; without a recording,
`voice.parameters["voice"]` names one of its 115 built-in voices.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "KittenML/kitten-tts-2"
MODEL_REVISION = "c93cb7c271baa51d9ae8204d5277988906f235a2"
WEIGHTS = "lm/model-ternary.safetensors"
FILES = ["config.json", "lm/*.json", "lm/*.txt", WEIGHTS, "voices/*", "speaker/*"]
VOICES = {"en": "Bruno", "pl": "PolishNewsAnchor"}


@cache
def load_kittentts2(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from kittenml import KittenTTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = KittenTTS(snapshot_download(model_id, revision=revision, allow_patterns=FILES), device=device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.model.load_state_dict(load_file(checkpoint))
    return model


def batch_kittentts2(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` speaks one
    text per call, so the takes run in a loop."""
    model = load_kittentts2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(preset="stable", max_new_tokens=1000)
    settings.update(spec.get("inference", {}))

    def generate(request):
        reference = request.voice.reference_audio
        if reference is None:
            speaker = dict(voice=request.voice.parameters.get("voice", VOICES[request.language]))
        else:
            speaker = dict(reference=str(reference), reference_text=request.voice.reference_text)
        # `max_new_tokens` is a budget per text chunk and `generate` returns the joined,
        # silence-trimmed chunks: a take that reached it cannot be told apart.
        samples = model.generate(
            request.text,
            normalize=request.language == "en",
            advanced={"seed": request.seed},
            **speaker,
            **settings,
        )
        return take("KittenTTS 2", samples, model.sample_rate)

    return each(requests, generate)


def synthesize_kittentts2(spec, request):
    (audio,) = batch_kittentts2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kittentts2.batch = batch_kittentts2
