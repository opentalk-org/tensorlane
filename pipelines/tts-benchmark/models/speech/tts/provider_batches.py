"""Batch shape-sensitive submodels without introducing padding into their statistics."""

from collections.abc import Callable, Sequence
from contextlib import contextmanager


@contextmanager
def excitation_noise(generators):
    """Keep StyleTTS phase and excitation draws tied to each utterance in the decoder."""
    import torch

    from .inference import torch_override

    def uniform(batch, *shape, device, **kwargs):
        if batch != len(generators):
            raise RuntimeError("Unexpected StyleTTS phase batch")
        return torch.stack([torch.rand(shape, device=device, generator=g, **kwargs) for g in generators])

    def normal(tensor):
        if tensor.shape[0] != len(generators):
            raise RuntimeError("Unexpected StyleTTS excitation batch")
        return torch.stack(
            [
                torch.randn(
                    tensor.shape[1:],
                    device=tensor.device,
                    dtype=tensor.dtype,
                    generator=g,
                )
                for g in generators
            ]
        )

    with torch_override(torch.rand, uniform), torch_override(torch.randn_like, normal):
        yield


def by_shape[T, U](
    rows: Sequence[T],
    shape: Callable[[T], tuple],
    forward: Callable[[list[T]], Sequence[U]],
) -> list[U]:
    """Pack every compatible row together. E.g. normalization across time excludes padding."""
    buckets: dict[tuple, list[int]] = {}
    for i, row in enumerate(rows):
        buckets.setdefault(shape(row), []).append(i)
    output = {}
    for indices in buckets.values():
        values = forward([rows[i] for i in indices])
        output.update(zip(indices, values, strict=True))
    return [output[i] for i in range(len(rows))]


def styles_for_references(cache, references, rate, to_mel, mean, std, style, predictor, device, dtype):
    """StyleTTS's encoders pool across time. Keep their unpadded frame counts exact."""
    import librosa
    import torch

    from ...audio.wav import decode_wav_bytes
    from ...common.runtime import autocast_ctx

    def mel(data):
        wave, _ = decode_wav_bytes(data, rate=rate)
        clipped, _ = librosa.effects.trim(wave, top_db=30)
        value = to_mel(torch.from_numpy(clipped if clipped.size else wave).float())
        return (torch.log(1e-5 + value) - mean) / std

    def forward(group):
        batch = torch.stack(group).unsqueeze(1).to(device)
        with autocast_ctx(device, dtype):
            features = torch.cat([style(batch), predictor(batch)], dim=1)
        return features.detach().float().cpu().split(1)

    def misses(raw):
        return by_shape([mel(data) for data in raw], lambda m: m.shape, forward)

    return [value.to(device) for value in cache.get_many(references, misses)]


def complete[T](items: list[T | None]) -> list[T]:
    """A missing row must never shift later results to a different request."""
    results = []
    for index, value in enumerate(items):
        if value is None:
            raise RuntimeError(f"No inference output for input row {index}")
        results.append(value)
    return results
