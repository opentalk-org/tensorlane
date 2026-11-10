"""LongCat-AudioDiT 3.5B: Meituan's 3.83B flow-matching transformer over waveform latents,
Chinese and English, no Polish, MIT. It clones the voice of a reference recording whose
transcript it reads before the text. The code is that of LongCat-AudioDiT 1B; only the
weights differ.

Status: written from the published API, not run against weights.
"""

from examples.speech.models.longcat_1b import batch_longcat_1b, load_longcat_1b

MODEL_ID = "meituan-longcat/LongCat-AudioDiT-3.5B"
MODEL_REVISION = "5d3e6dc007872d756c3a69b44951598d7d9bdf6d"
WEIGHTS = "model.safetensors"


def load_longcat_3p5b(model_id, revision, checkpoint):
    return load_longcat_1b(model_id, revision, checkpoint)


def batch_longcat_3p5b(spec, requests):
    """One audio per request, or the exception that take failed with."""
    return batch_longcat_1b(spec, requests)


def synthesize_longcat_3p5b(spec, request):
    (audio,) = batch_longcat_3p5b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_longcat_3p5b.batch = batch_longcat_3p5b
