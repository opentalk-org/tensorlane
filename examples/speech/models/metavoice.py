"""MetaVoice-1B: MetaVoice's 1.2B English model (two GPT stages over Encodec tokens, then
multi-band diffusion), no Polish, Apache 2.0. It clones the voice of a reference recording
of at least 30 s (no transcript used) and needs a GPU.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "metavoiceio/metavoice-1B-v0.1"
MODEL_REVISION = "d7237c5cb970da187623738f2957b338f3b0889a"
WEIGHTS = "first_stage.pt"


@cache
def load_metavoice(model_id, revision, checkpoint):
    import os
    import tempfile
    from functools import partial

    # Any other value leaves on the telemetry that sends each text and reference path to PostHog.
    os.environ["ANONYMIZED_TELEMETRY"] = ""
    from fam.llm import fast_inference

    # `TTS` picks the device itself (CUDA when there is one) and downloads the model unpinned.
    fast_inference.snapshot_download = partial(fast_inference.snapshot_download, revision=revision)
    return fast_inference.TTS(model_id, output_dir=tempfile.mkdtemp(), first_stage_path=checkpoint)


def batch_metavoice(spec, requests):
    """One audio per request, or the exception that take failed with. `synthesise` generates
    one utterance per call, so the takes run in a loop."""
    import os

    import soundfile

    model = load_metavoice(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(top_p=0.95, guidance_scale=3.0, temperature=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        # `synthesise` hides the first stage's tokens: a take that filled its context cannot be observed.
        path = model.synthesise(request.text, str(request.voice.reference_audio), **settings)
        samples, sample_rate = soundfile.read(path, dtype="float32")
        os.remove(path)
        return take("MetaVoice", samples, sample_rate)

    return each(requests, generate)


def synthesize_metavoice(spec, request):
    (audio,) = batch_metavoice(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_metavoice.batch = batch_metavoice
