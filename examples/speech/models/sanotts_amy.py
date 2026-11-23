"""sanoTTS Amy: a 1.46M-parameter numpy voice distilled from Piper's `en_US-amy-medium`,
22.05 kHz, English only (no Polish), GPL-3.0. One fixed voice, no cloning.

Status: run on a CPU (the benchmark node's): 1.2 s per take, about 6 times real time, 5.5% word
error rate on its 34 built-in takes, the numbers and dates texts.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "ampixa/sanoTTS"
MODEL_REVISION = "4a8194aa1dd958033ee449b3ad30c37e536b216e"
PACKAGE = "amy-en-1p46m"
WEIGHTS = "weights.fp16.bin"


def synthesizer(model_id, revision, package, index, weights):
    """`sanotts.Synthesizer` over one voice package of the published revision. A package's
    index file names its weights file with its size and hash; `weights` are the index
    entries that put a checkpoint in its place, None for the published weights."""
    import json
    import tempfile
    from pathlib import Path

    import sanotts
    from huggingface_hub import snapshot_download

    path = Path(snapshot_download(model_id, revision=revision, allow_patterns=f"{package}/*"), package)
    if weights is not None:
        folder = Path(tempfile.mkdtemp())
        for file in path.iterdir():
            if file.name != index:
                (folder / file.name).symlink_to(file)
        (folder / index).write_text(json.dumps(json.loads((path / index).read_text()) | weights))
        path = folder
    return sanotts.Synthesizer(voice_dir=path)


@cache
def load_sanotts_amy(model_id, revision, checkpoint):
    weights = {"weights_file": checkpoint, "weights_size_bytes": -1, "weights_sha256": None}
    return synthesizer(model_id, revision, PACKAGE, "manifest.json", None if checkpoint is None else weights)


def batch_sanotts_amy(spec, requests):
    """One audio per request, or the exception that take failed with. sanoTTS renders one
    text per call, so the takes run in a loop. Amy's graph draws no noise, so a take does
    not depend on its seed, and its length is the predicted durations: there is no cap."""
    model = load_sanotts_amy(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(duration_length_scale=None)
    settings.update(spec.get("inference", {}))

    def generate(request):
        result = model.synthesize(request.text, **settings)
        return take("sanoTTS Amy", result.audio, result.sample_rate)

    return each(requests, generate)


def synthesize_sanotts_amy(spec, request):
    (audio,) = batch_sanotts_amy(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_sanotts_amy.batch = batch_sanotts_amy
