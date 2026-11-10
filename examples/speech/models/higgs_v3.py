"""Higgs Audio v3 TTS: Boson AI's 4B Qwen3-based model with its codec at 24 kHz, 100 languages
(Polish and English included), Boson research licence (non-commercial), clones the voice of
a reference recording and its transcript. Run through mlx-audio's port on MLX's CUDA backend.

Status: written from the published API, not run against weights; Boson publishes a server
(SGLang-Omni) for NVIDIA GPUs, and mlx-audio documents its port for Apple Silicon only.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "bosonai/higgs-audio-v3-tts-4b"
MODEL_REVISION = "239f63fb7b02b1aa085f98d9efae5e35cc5523e8"
WEIGHTS = "model.safetensors"


@cache
def load_higgs_v3(model_id, revision, checkpoint):
    import os

    os.environ["MLX_USE_CUDA_GRAPHS"] = "0"
    import mlx.core as mx
    from huggingface_hub import snapshot_download
    from mlx_audio.tts.utils import load

    mx.set_default_device(mx.gpu)
    model = load(snapshot_download(model_id, revision=revision))
    if checkpoint is not None:
        model.load_weights(list(model.sanitize(mx.load(checkpoint)).items()))
    return model


def batch_higgs_v3(spec, requests):
    """One audio per request, or the exception that take failed with. `batch_generate` draws
    every row from one random stream seeded once, so the takes run in a loop, each from its seed."""
    import numpy as np

    model = load_higgs_v3(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_k=50, max_new_tokens=1024)
    settings.update(spec.get("inference", {}))

    def generate(request):
        reference = request.voice.reference_audio
        result = next(
            model.generate(
                request.text,
                ref_audio=None if reference is None else str(reference),
                ref_text=None if reference is None else request.voice.reference_text,
                seed=request.seed,
                **settings,
            )
        )
        capped = result.token_count >= settings["max_new_tokens"]
        return take("Higgs Audio v3", np.asarray(result.audio), result.sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_higgs_v3(spec, request):
    (audio,) = batch_higgs_v3(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_higgs_v3.batch = batch_higgs_v3
