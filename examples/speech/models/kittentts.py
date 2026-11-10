"""KittenTTS Nano 0.1: KittenML's 15M-parameter ONNX model (developer preview), English only
(no Polish), Apache 2.0. It does not clone voices: `voice.parameters["voice"]` names one of
its eight fixed voices (`expr-voice-2-m` ... `expr-voice-5-f`). It runs on the CPU.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "KittenML/kitten-tts-nano-0.1"
MODEL_REVISION = "7d99aae46867223af52d5ea16d076d8839ce1a2e"
WEIGHTS = "kitten_tts_nano_v0_1.onnx"
SAMPLE_RATE = 24000


def kitten_onnx(model_id, revision, checkpoint, weights):
    """The `kittentts` ONNX model of one revision; a checkpoint is the ONNX file itself."""
    import json

    from huggingface_hub import hf_hub_download
    from kittentts.onnx_model import KittenTTS_1_Onnx

    with open(hf_hub_download(model_id, "config.json", revision=revision)) as file:
        config = json.load(file)
    return KittenTTS_1_Onnx(
        model_path=checkpoint or hf_hub_download(model_id, weights, revision=revision),
        voices_path=hf_hub_download(model_id, config["voices"], revision=revision),
        **{key: config[key] for key in ("speed_priors", "voice_aliases") if key in config},
    )


def kitten_takes(name, model, voice, defaults, spec, requests):
    """One audio per request, or the exception that take failed with. The model takes one
    text per call, so the takes run in a loop. The ONNX graph has no seed input and no
    length setting: `request.seed` does not drive a take, and no cap can be observed."""
    settings = dict(defaults)
    settings.update(spec.get("inference", {}))

    def generate(request):
        samples = model.generate(request.text, voice=request.voice.parameters.get("voice", voice), **settings)
        return take(name, samples, SAMPLE_RATE)

    return each(requests, generate)


@cache
def load_kittentts(model_id, revision, checkpoint):
    return kitten_onnx(model_id, revision, checkpoint, WEIGHTS)


def batch_kittentts(spec, requests):
    model = load_kittentts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return kitten_takes("KittenTTS Nano 0.1", model, "expr-voice-2-m", dict(speed=1.0), spec, requests)


def synthesize_kittentts(spec, request):
    (audio,) = batch_kittentts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kittentts.batch = batch_kittentts
