"""Sopro V2 Turbo: a 120M semantic language model with a flow-matching mel head and a Vocos
vocoder, 24 kHz, English, Portuguese, French and German (no Polish), Apache 2.0. It clones the
voice of a reference recording (no transcript used) and has no voice of its own.

Status: run against the weights on CUDA, English: 0.4 s per take after a 5 s first take,
0.9% word error rate on 34 takes.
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
    from unittest.mock import patch

    model = load_sopro(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_p=0.9, top_k=25, steps=2, max_seconds=30.0, min_seconds=0.4)
    settings.update(spec.get("inference", {}))
    limit = model._steps(settings["max_seconds"])
    synthesize_segment = model._synthesize_segment

    def generate(request):
        # `max_seconds` caps each segment of a text, and `synthesize` joins their audio.
        segments = []

        def counted(*arguments, **options):
            wav, tokens = synthesize_segment(*arguments, **options)
            segments.append(tokens.shape[-1])
            return wav, tokens

        seed_torch(request.seed)
        with patch.object(model, "_synthesize_segment", counted):
            wav = model.synthesize(
                request.text, ref_audio_path=request.voice.reference_audio, lang=request.language, **settings
            )
        capped = any(tokens >= limit for tokens in segments)
        return take("Sopro", wav.cpu().numpy(), model.sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_sopro(spec, request):
    (audio,) = batch_sopro(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_sopro.batch = batch_sopro
