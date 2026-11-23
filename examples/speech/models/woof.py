"""Underdog Woof: a 38.2M English model (23.0M speech model + 15.3M decoder) that runs on
numpy alone, no Polish, Underdog Non-Commercial 1.0. It does not clone: its two fixed
voices, `juno` and `mira`, are chosen with `voice.parameters["voice"]`.

Status: run against the weights on the CPU: 3.5 times real time, 5.4% word error rate on 16 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "ConwayResearch/Underdog-Woof"
MODEL_REVISION = "be702960539777fc3f698e54335276a8391b00f9"
WEIGHTS = "woof_int8.npz"
THREADS = 8


@cache
def load_woof(model_id, revision, checkpoint):
    import sys

    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision, allow_patterns=["underdog_woof/*", WEIGHTS])
    sys.path.insert(0, path)
    from underdog_woof import VOICES, Woof

    weights = f"{path}/{WEIGHTS}" if checkpoint is None else checkpoint
    return {voice: Woof(weights=weights, voice=voice) for voice in VOICES}


def batch_woof(spec, requests):
    """One audio per request, or the exception that take failed with. Woof generates one
    text per call, in numpy code that draws from one generator of its module and keeps the
    decoder's state in the model, so the takes run in a loop."""
    from threadpoolctl import threadpool_limits

    voices = load_woof(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temp=0.5, eos=0.9, retries=3)
    settings.update(spec.get("inference", {}))

    def generate(request):
        model = voices[request.voice.parameters.get("voice", "juno")]
        vars(model).update(settings)
        # Woof redraws a piece that reached its frame cap and keeps the best: the cap cannot be observed.
        return take("Woof", model(request.text, seed=request.seed), model.sr)

    # numpy's BLAS takes up to 64 threads; Woof's small products are 1.5 to 2 times faster on 8.
    with threadpool_limits(THREADS):
        return each(requests, generate)


def synthesize_woof(spec, request):
    (audio,) = batch_woof(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_woof.batch = batch_woof
