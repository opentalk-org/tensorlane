"""Inflect-Nano v2: a 3.96M compressed VITS with its 24 kHz decoder built in, English only
(no Polish), Apache 2.0. It does not clone and has no voice to choose: it speaks with its
one fixed voice.

Status: run on CUDA (RTX 5090): 0.16 s per take after a 3 s first call, 0.7 GB of GPU memory,
6.1% word error rate on its 34 built-in takes, the numbers and dates texts.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.inflect_micro import inflect_model, inflect_takes

MODEL_ID = "owensong/Inflect-Nano-v2"
MODEL_REVISION = "71d70b00c8d9f9c3ca145e024b3351d327d98c51"
WEIGHTS = "model.pth"


@cache
def load_inflect_nano(model_id, revision, checkpoint):
    return inflect_model(model_id, revision, checkpoint)


def batch_inflect_nano(spec, requests):
    """One audio per request, or the exception that take failed with. Inflect synthesizes
    one text per call, so the takes run in a loop."""
    model = load_inflect_nano(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return inflect_takes("Inflect-Nano v2", model, spec, requests)


def synthesize_inflect_nano(spec, request):
    (audio,) = batch_inflect_nano(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_inflect_nano.batch = batch_inflect_nano
