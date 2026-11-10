"""Sopro V2 Turbo: a 120M semantic language model with a flow-matching mel head and a Vocos
vocoder, 24 kHz, English, Portuguese, French and German (no Polish), Apache 2.0. It clones the
voice of a reference recording (no transcript used) and has no voice of its own.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "samuel-vitorino/sopro-v2-turbo"
MODEL_REVISION = "c12d0dc7c4a33b3cb6ea3d11ceb70bc60c7c6312"
WEIGHTS = "model.safetensors"


@cache
def load_sopro(model_id, revision, checkpoint):
    import torch
    from sopro import SoproTTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = SoproTTS.from_pretrained(model_id, device=device, revision=revision)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.model.load_state_dict(load_file(checkpoint))
    return model


def batch_sopro(spec, requests):
    """One audio per request, or the exception that take failed with. Sopro synthesizes one
    text per call, so the takes run in a loop."""
    import math

    model = load_sopro(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_p=0.9, top_k=25, steps=2, max_seconds=30.0, min_seconds=0.4)
    settings.update(spec.get("inference", {}))
    limit = math.ceil(settings["max_seconds"] * model.sample_rate / model.semantic_encoder.token_samples)

    def generate(request):
        seed_torch(request.seed)
        tokens = [0]
        wav = model.synthesize(
            request.text,
            ref_audio_path=request.voice.reference_audio,
            lang=request.language,
            on_tokens=tokens.append,
            **settings,
        )
        # max_seconds caps each segment of the text; the token count shows it only for a text of one segment.
        one_segment = len(" ".join(request.text.split())) <= model.generation.max_segment_chars
        return take("Sopro", wav.cpu().numpy(), model.sample_rate, capped=one_segment and tokens[-1] >= limit)

    return each(requests, generate)


def synthesize_sopro(spec, request):
    (audio,) = batch_sopro(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_sopro.batch = batch_sopro
