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
    mx.set_memory_limit(16 * 1024**3)
    path = snapshot_download(model_id, revision=revision)
    return load(path)


def batch_audio8(spec, requests):
    """One audio per request, or the exception that take failed with. Each take samples
    from its own seed's stream; half-precision arithmetic over a padded batch still makes
    its exact audio vary with the batch it ran in."""
    import numpy as np

    from examples.speech.benchmark.types import Audio, GenerationLimitError

    model = load_audio8(spec["model_id"], spec["revision"])
    settings = dict(temperature=0.7, top_p=0.9, top_k=50, max_tokens=1024)
    settings.update(spec.get("inference", {}))
    outputs = [None] * len(requests)
    groups = {}
    for i, request in enumerate(requests):
        groups.setdefault(request.voice.reference_audio is not None, []).append(i)
    for referenced, indices in groups.items():
        prompts = [
            model._prompt_segments(requests[i].text, requests[i].voice.reference_text, referenced)
            for i in indices
        ]
        codes, lengths = None, None
        if referenced:
            encoded = [
                _reference_codes(spec["model_id"], spec["revision"], str(requests[i].voice.reference_audio))
                for i in indices
            ]
            codes = [code for code, _ in encoded]
            lengths = np.concatenate([length for _, length in encoded])
        model.model._sample = _sampler([requests[i].seed for i in indices])
        try:
            generated = model.model.generate_codes(
                [prefix for prefix, _ in prompts],
                [suffix for _, suffix in prompts],
                codes,
                lengths,
                max_new_tokens=settings["max_tokens"],
                temperature=settings["temperature"],
                top_p=settings["top_p"],
                top_k=settings["top_k"],
                seed=0,
            )
        finally:
            del model.model._sample
        counts = np.asarray((generated[:, 0] >= 0).sum(axis=-1))
        for row, i in enumerate(indices):
            count = int(counts[row])
            if not count:
                outputs[i] = RuntimeError("Audio8 returned no audio")
            elif count >= settings["max_tokens"]:
                outputs[i] = GenerationLimitError("Audio8 reached its audio-token limit")
            else:
                waveform = model.codec.decode(generated[row : row + 1, :, :count])[0]
                outputs[i] = Audio(np.asarray(waveform, dtype=np.float32).reshape(-1), model.sample_rate)
    return outputs


def _sampler(seeds):
    """The model's categorical sampler with one random stream per row, not one per batch."""
    import mlx.core as mx

    streams = [mx.random.key(seed) for seed in seeds]

    def sample(scores, _):
        rows = []
        for row in range(len(streams)):
            streams[row], key = mx.random.split(streams[row])
            rows.append(mx.random.uniform(shape=scores.shape[1:], key=key))
        return mx.argmax(mx.softmax(scores, axis=-1) / -mx.log(mx.stack(rows)), axis=-1).astype(mx.int64)

    return sample


@cache
def _reference_codes(model_id, revision, path):
    import mlx.core as mx
    import numpy as np

    codes, lengths = load_audio8(model_id, revision).encode_reference(path)
    mx.eval(codes, lengths)
    return np.asarray(codes[0]), np.asarray(lengths)


def synthesize_audio8(spec, request):
    (audio,) = batch_audio8(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_audio8.batch = batch_audio8
