"""Inflect-Micro v2: a 9.36M compressed VITS with its 24 kHz decoder built in, English only
(no Polish), Apache 2.0. It does not clone and has no voice to choose: it speaks with its
one fixed voice.

Status: run on CUDA (RTX 5090): 0.16 s per take after a 7 s first call, 0.9 GB of GPU memory,
4.5% word error rate on its 34 built-in takes, most of it the numbers and dates texts.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "owensong/Inflect-Micro-v2"
MODEL_REVISION = "9d862840734dcc53afb5d27ef468459daad020fa"
WEIGHTS = "model.pth"


@cache
def load_inflect_micro(model_id, revision, checkpoint):
    return inflect_model(model_id, revision, checkpoint)


def inflect_model(model_id, revision, checkpoint):
    """The model repository holds its own runtime (`inference.py`, `runtime/`), the same
    code in both sizes; the weights are the repository's `config.json` and `model.pth`."""
    import os
    import sys
    import tempfile

    import torch
    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision, allow_patterns=["*.py", "config.json", WEIGHTS])
    sys.path[:0] = [path, f"{path}/runtime"]
    from inference import InflectTTS

    weights = path
    if checkpoint is not None:
        weights = tempfile.mkdtemp()
        os.symlink(f"{path}/config.json", f"{weights}/config.json")
        os.symlink(os.path.abspath(checkpoint), f"{weights}/{WEIGHTS}")
    return InflectTTS(weights, device="cuda" if torch.cuda.is_available() else "cpu")


def batch_inflect_micro(spec, requests):
    """One audio per request, or the exception that take failed with. Inflect synthesizes
    one text per call, so the takes run in a loop."""
    model = load_inflect_micro(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return inflect_takes("Inflect-Micro v2", model, spec, requests)


def inflect_takes(name, model, spec, requests):
    settings = dict(speed=1.0, variation=0.667)
    settings.update(spec.get("inference", {}))

    def generate(request):
        # `synthesize` cuts a chunk of text at 4000 frames without saying so: the cap cannot be observed.
        sample_rate, samples = model.synthesize(request.text, seed=request.seed, **settings)
        return take(name, samples, sample_rate)

    return each(requests, generate)


def synthesize_inflect_micro(spec, request):
    (audio,) = batch_inflect_micro(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_inflect_micro.batch = batch_inflect_micro
