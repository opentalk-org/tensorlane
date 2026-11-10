"""Phonon 40m: the larger Phonon, 50.5M parameters (40.2M flow LM + Mimi), CC BY-NC 4.0,
gated. This is its English checkpoint; French, German, Spanish and Portuguese are sibling
repositories (`gradium/phonon-40m-<language>`), no Polish. No local cloning: preset voices.

Status: written from the published API, not run against weights.
"""

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.phonon_31m import load_phonon_31m, phonon_takes

MODEL_ID = "gradium/phonon-40m-en"
MODEL_REVISION = "bc7e8ae7e543a7a3e4604753e42fbda76ddf0781"


def load_phonon_40m(model_id, revision, checkpoint):
    return load_phonon_31m(model_id, revision, checkpoint)


def batch_phonon_40m(spec, requests):
    return phonon_takes(
        load_phonon_40m(spec["model_id"], spec["revision"], checkpoint_file(spec)), spec, requests
    )


def synthesize_phonon_40m(spec, request):
    (audio,) = batch_phonon_40m(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_phonon_40m.batch = batch_phonon_40m
