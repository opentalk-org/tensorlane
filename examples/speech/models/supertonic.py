"""Supertonic 3: Supertone's 99M flow-matching model as four ONNX graphs, run on the CPU by
ONNX Runtime, 44.1 kHz, 31 languages (Polish and English included), MIT code and OpenRAIL-M
weights. It has ten fixed voices, M1-M5 and F1-F5 (`voice.parameters["voice"]`), and does not clone.

Status: run on CPU with the voices M1, F1 and M2 in English and Polish: 204 takes in calls of
16 in 246 s (1.25 s per take), none failed; word error rate 5.3% in English and 6.1% in Polish.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "Supertone/supertonic-3"
MODEL_REVISION = "3cadd1ee6394adea1bd021217a0e650ede09a323"
WEIGHTS = "onnx/vector_estimator.onnx"
# Takes generated side by side.
ROWS = 16


@cache
def load_supertonic(model_id, revision, checkpoint):
    """The model, one thread per call of a graph, and the noise stream of the take a thread runs."""
    import threading

    import numpy as np
    from huggingface_hub import snapshot_download
    from supertonic import TTS

    path = snapshot_download(model_id, revision=revision, allow_patterns=["onnx/*", "voice_styles/*"])
    model = TTS(
        model="supertonic-3",
        model_dir=path,
        auto_download=False,
        intra_op_num_threads=1,
        inter_op_num_threads=1,
    )
    if checkpoint is not None:
        import onnxruntime

        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = options.inter_op_num_threads = 1
        model.model.vector_est_ort = onnxruntime.InferenceSession(
            checkpoint, sess_options=options, providers=["CPUExecutionProvider"]
        )
    streams = threading.local()
    drawn = model.model.sample_noisy_latent

    def noise(duration):
        # The engine draws from numpy's one global generator: here each take draws from its own.
        latent, mask = drawn(duration)
        return streams.take.randn(*latent.shape).astype(np.float32) * mask, mask

    model.model.sample_noisy_latent = noise
    return model, streams


def batch_supertonic(spec, requests):
    """One audio per request, or the exception that take failed with. The takes of a call run
    side by side, each on one thread with the noise of its own seed: a graph gains little
    from more threads (a 7 s take needs 3.0 s on one thread, 1.9 s on four)."""
    from concurrent.futures import ThreadPoolExecutor

    import numpy as np

    model, streams = load_supertonic(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(total_steps=8, speed=1.05)
    settings.update(spec.get("inference", {}))

    def generate(request):
        try:
            streams.take = np.random.RandomState(request.seed)
            style = model.get_voice_style(request.voice.parameters.get("voice", "M1"))
            # The package writes “ and ” as ", and refuses a text with the opening mark of Polish.
            text = request.text.replace("„", '"')
            samples, _ = model.synthesize(text, voice_style=style, lang=request.language, **settings)
        except Exception as error:
            return error
        # A duration predictor sets the length: there is no generation cap to reach.
        return take("Supertonic", samples, model.sample_rate)

    with ThreadPoolExecutor(ROWS) as pool:
        return list(pool.map(generate, requests))


def synthesize_supertonic(spec, request):
    (audio,) = batch_supertonic(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_supertonic.batch = batch_supertonic
