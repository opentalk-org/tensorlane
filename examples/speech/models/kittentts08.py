"""KittenTTS Nano 0.8: KittenML's 15M-parameter ONNX model, English only (no Polish), Apache
2.0. It does not clone voices: `voice.parameters["voice"]` names one of its eight fixed
voices (Bella, Jasper, Luna, Bruno, Rosie, Hugo, Kiki, Leo). It runs on the CPU, with the
code of `kittentts.py` and the 0.8 release of the `kittentts` package.

Status: run against the weights on the CPU: 1.2 s per take, 5.1% word error rate on 102 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.kittentts import kitten_onnx, kitten_takes

MODEL_ID = "KittenML/kitten-tts-nano-0.8"
MODEL_REVISION = "e73cfb095bd949c786ccdcf3b8ab04eb36c47442"
WEIGHTS = "kitten_tts_nano_v0_8.onnx"


@cache
def load_kittentts08(model_id, revision, checkpoint):
    return kitten_onnx(model_id, revision, checkpoint, WEIGHTS)


def batch_kittentts08(spec, requests):
    model = load_kittentts08(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return kitten_takes(
        "KittenTTS Nano 0.8", model, "Jasper", dict(speed=1.0, clean_text=False), spec, requests
    )


def synthesize_kittentts08(spec, request):
    (audio,) = batch_kittentts08(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kittentts08.batch = batch_kittentts08
