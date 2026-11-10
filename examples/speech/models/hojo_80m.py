"""Hojo-TTS-Light 80M: HojoAI's 167M ONNX model (89.4M language model, 20.3M codec encoder,
45.0M decoder, 12.0M speaker encoder) at 24 kHz, Chinese and English (no Polish), Apache 2.0,
clones the voice of a reference recording and its transcript.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.hojo_40m import hojo_model, hojo_takes

MODEL_ID = "HojoAI/Hojo-TTS-Light"
MODEL_REVISION = "d9c02af95496b6363b44944326d71491ab8905b0"
WEIGHTS = "Hojo-TTS-Light-llm.onnx"


@cache
def load_hojo_80m(model_id, revision, checkpoint):
    return hojo_model("Hojo-TTS-Light-80M", model_id, revision, checkpoint)


def batch_hojo_80m(spec, requests):
    """One audio per request, or the exception that take failed with. The runtime generates
    one utterance per call, so the takes run in a loop."""
    model = load_hojo_80m(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return hojo_takes(
        "Hojo-TTS-Light 80M",
        model,
        spec,
        requests,
        lambda request: dict(
            prompt_speech=str(request.voice.reference_audio), prompt_text=request.voice.reference_text
        ),
    )


def synthesize_hojo_80m(spec, request):
    (audio,) = batch_hojo_80m(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_hojo_80m.batch = batch_hojo_80m
