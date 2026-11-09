"""Audio8's published MLX checkpoint on MLX's CUDA backend."""

from functools import cache

MODEL_ID = "mlx-community/Audio8-TTS-Preview-0.6b-bf16"
MODEL_REVISION = "e59b26ec0ad753ea5441a6439424e305ccc93800"


@cache
def load_audio8(model_id, revision):
    import os

    os.environ["MLX_USE_CUDA_GRAPHS"] = "0"
    import mlx.core as mx
    from huggingface_hub import snapshot_download
    from mlx_audio.tts.utils import load

    mx.set_default_device(mx.gpu)
    mx.set_cache_limit(512 * 1024**2)
    mx.set_memory_limit(8 * 1024**3)
    path = snapshot_download(model_id, revision=revision)
    return load(path)


def synthesize_audio8(spec, request):
    import numpy as np

    from examples.speech.benchmark.types import Audio, GenerationLimitError

    model = load_audio8(spec["model_id"], spec["revision"])
    settings = dict(temperature=0.7, top_p=0.9, top_k=50, max_tokens=1024)
    settings.update(spec.get("inference", {}))
    results = list(
        model.generate(
            text=request.text,
            ref_audio=str(request.voice.reference_audio) if request.voice.reference_audio else None,
            ref_text=request.voice.reference_text,
            seed=request.seed,
            **settings,
        )
    )
    if not results:
        raise RuntimeError("Audio8 returned no audio")
    if any(r.token_count >= settings["max_tokens"] for r in results):
        raise GenerationLimitError("Audio8 reached its audio-token limit")
    if len({r.sample_rate for r in results}) != 1:
        raise ValueError("Audio8 returned inconsistent sample rates")
    samples = np.concatenate([np.asarray(r.audio, dtype=np.float32).reshape(-1) for r in results])
    return Audio(samples, results[0].sample_rate)
