"""Vaniq-Edge: an 8.91M compressed VITS with its waveform decoder built in, English only,
no Polish, MIT. It does not clone: the weights hold one fixed voice.

Status: run on CUDA (RTX 5090): 0.1 s to 0.2 s per take after a 7 s first call, 1.4 GB of GPU
memory, 5.5% word error rate on its 34 built-in takes, the numbers and dates texts.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Abiray/Vaniq-Edge"
MODEL_REVISION = "b44ba2107983b7bc0704ffe52f4a3c3ef2a7ca86"
WEIGHTS = "model.pth"
FILES = [
    "inference.py",
    "config.json",
    WEIGHTS,
    "vits_core/*.py",
    "vits_core/text/*",
    "vits_core/monotonic_align/*",
]


@cache
def load_vaniq(model_id, revision, checkpoint):
    import os
    import sys
    import tempfile

    import torch
    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    if checkpoint is not None:
        # VaniqTTS reads `model.pth` of its directory before it folds the weight norms.
        published, path = path, tempfile.mkdtemp()
        for name in os.listdir(published):
            os.symlink(checkpoint if name == WEIGHTS else f"{published}/{name}", f"{path}/{name}")
    sys.path.insert(0, path)
    from inference import VaniqTTS

    return VaniqTTS(path, device="cuda" if torch.cuda.is_available() else "cpu")


def batch_vaniq(spec, requests):
    """One audio per request, or the exception that take failed with. `synthesize` takes
    one text per call, so the takes run in a loop."""
    model = load_vaniq(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(length_scale=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        sample_rate, samples = model.synthesize(request.text, **settings)
        # VITS predicts every duration: there is no generation cap to reach.
        return take("Vaniq-Edge", samples, sample_rate)

    return each(requests, generate)


def synthesize_vaniq(spec, request):
    (audio,) = batch_vaniq(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_vaniq.batch = batch_vaniq
