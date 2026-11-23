"""Higgs Audio v3 TTS: Boson AI's 4B Qwen3-based model with its codec at 24 kHz, 100 languages
(Polish and English included), Boson research licence (non-commercial), clones the voice of
a reference recording and its transcript. Run through mlx-audio's port on MLX's CUDA backend.

Status: run on CUDA through MLX: 0.9 s per take in padded batches of 4 after a 24 s first
batch, within 16 GB of GPU memory; 0% word error rate on 13 English takes and 8% on 19 Polish ones.
Boson publishes a server (SGLang-Omni) for NVIDIA GPUs, and mlx-audio documents its port for
Apple Silicon only.
"""

from contextlib import contextmanager
from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "bosonai/higgs-audio-v3-tts-4b"
MODEL_REVISION = "239f63fb7b02b1aa085f98d9efae5e35cc5523e8"
WEIGHTS = "model.safetensors"
# Takes decoded together: 16 long texts need more than the 16 GB the model may use beside scoring.
ROWS = 4


@cache
def load_higgs_v3(model_id, revision, checkpoint):
    import os

    os.environ["MLX_USE_CUDA_GRAPHS"] = "0"
    import mlx.core as mx
    from huggingface_hub import snapshot_download
    from mlx_audio.tts.utils import load

    mx.set_default_device(mx.gpu)
    mx.set_cache_limit(512 * 1024**2)
    # Scoring models share the GPU: without a limit MLX grows to 28 GB on the benchmark.
    mx.set_memory_limit(16 * 1024**3)
    model = load(snapshot_download(model_id, revision=revision))
    if checkpoint is not None:
        model.load_weights(list(model.sanitize(mx.load(checkpoint)).items()))
    # `batch_generate` encodes the reference recording of every row at every call.
    model.encode_reference_audio = cache(model.encode_reference_audio)
    return model


def batch_higgs_v3(spec, requests):
    """One audio per request, or the exception that take failed with. The takes decode in
    padded batches of `ROWS`, each sampling from its own seed's stream; half-precision arithmetic
    over a padded batch still makes a take's exact audio vary with the batch it ran in."""
    import numpy as np

    model = load_higgs_v3(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_k=50, max_new_tokens=1024)
    settings.update(spec.get("inference", {}))

    def generate(group):
        references = [request.voice.reference_audio for request in group]
        with _seeded(model, [request.seed for request in group]):
            results = list(
                model.batch_generate(
                    [request.text for request in group],
                    ref_audios=[None if reference is None else str(reference) for reference in references],
                    ref_texts=[
                        None if reference is None else request.voice.reference_text
                        for request, reference in zip(group, references, strict=True)
                    ],
                    **settings,
                )
            )
        return [
            take(
                "Higgs Audio v3",
                np.asarray(result.audio),
                result.sample_rate,
                capped=result.token_count >= settings["max_new_tokens"],
            )
            for result in sorted(results, key=lambda result: result.sequence_idx)
        ]

    def run(group):
        try:
            return generate(group)
        except Exception as error:
            if "cuda" in str(error).lower():
                # The device failed, not the take: every later call in this process fails too.
                raise
            # A batch fails as a whole: its takes run again one by one, and each keeps its own failure.
            return [error] if len(group) == 1 else [audio for request in group for audio in run([request])]

    requests = list(requests)
    return [audio for at in range(0, len(requests), ROWS) for audio in run(requests[at : at + ROWS])]


@contextmanager
def _seeded(model, seeds):
    """`batch_generate` draws every row from one random stream: within this block each row
    draws from the stream of its own seed, as `generate(seed=...)` does for one take."""
    import mlx.core as mx
    from mlx_audio.tts.models.higgs_audio_v3 import generation
    from mlx_audio.tts.models.higgs_audio_v3 import model as upstream

    streams = [mx.random.key(seed) for seed in seeds]
    step = model._step_batch_sampler
    rows = {}

    def step_rows(logits, states, **sampling):
        if not rows:
            rows.update({id(state): row for row, state in enumerate(states)})

        def sample(logits, *, temperature, top_p, top_k):
            if temperature <= 1e-5 or top_k == 1:
                return mx.argmax(logits, axis=-1).astype(mx.int32)
            logits = generation._apply_top_p(generation._apply_top_k(logits / temperature, top_k), top_p)
            sampled = []
            for at, state in enumerate(states):
                row = rows[id(state)]
                streams[row], key = mx.random.split(streams[row])
                sampled.append(mx.random.categorical(logits[at], axis=-1, key=key))
            return mx.stack(sampled).astype(mx.int32)

        upstream.sample_batch = sample
        return step(logits, states, **sampling)

    sample_batch = upstream.sample_batch
    model._step_batch_sampler = step_rows
    try:
        yield
    finally:
        upstream.sample_batch = sample_batch
        del model._step_batch_sampler


def synthesize_higgs_v3(spec, request):
    (audio,) = batch_higgs_v3(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_higgs_v3.batch = batch_higgs_v3
