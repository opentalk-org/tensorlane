"""Supertonic 3: Supertone's 99M flow-matching model as four ONNX graphs, run on the CPU by
ONNX Runtime, 44.1 kHz, 31 languages (Polish and English included), MIT code and OpenRAIL-M
weights. It has ten fixed voices, M1-M5 and F1-F5 (`voice.parameters["voice"]`), and does not clone.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "Supertone/supertonic-3"
MODEL_REVISION = "3cadd1ee6394adea1bd021217a0e650ede09a323"
WEIGHTS = "onnx/vector_estimator.onnx"


@cache
def load_supertonic(model_id, revision, checkpoint):
    from huggingface_hub import snapshot_download
    from supertonic import TTS

    path = snapshot_download(model_id, revision=revision, allow_patterns=["onnx/*", "voice_styles/*"])
    model = TTS(model="supertonic-3", model_dir=path, auto_download=False)
    if checkpoint is not None:
        import onnxruntime

        model.model.vector_est_ort = onnxruntime.InferenceSession(
            checkpoint, providers=["CPUExecutionProvider"]
        )
    return model


def batch_supertonic(spec, requests):
    """One audio per request, or the exception that take failed with. The engine's batched
    call draws the noise of every row from numpy's one global generator, so the takes run in a
    loop, each with its own seed."""
    import numpy as np

    model = load_supertonic(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(total_steps=8, speed=1.05)
    settings.update(spec.get("inference", {}))

    def generate(request):
        np.random.seed(request.seed)
        style = model.get_voice_style(request.voice.parameters.get("voice", "M1"))
        samples, _ = model.synthesize(request.text, voice_style=style, lang=request.language, **settings)
        # A duration predictor sets the length: there is no generation cap to reach.
        return take("Supertonic", samples, model.sample_rate)

    return each(requests, generate)


def synthesize_supertonic(spec, request):
    (audio,) = batch_supertonic(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_supertonic.batch = batch_supertonic
