"""Small, backend-independent checks for length-aware speech inference."""

from collections import defaultdict


def exact_groups(keys):
    """Row indices per distinct shape, in first-seen order, for unmasked codecs."""
    groups = defaultdict(list)
    for index, key in enumerate(keys):
        groups[key].append(index)
    return groups.values()


def ordered(outputs: list[bytes | None]) -> list[bytes]:
    """Never let an incomplete backend response change subsequent row associations."""
    for at, output in enumerate(outputs):
        if not output:
            raise RuntimeError(f"Missing synthesis output at row {at}")
    return outputs


def torch_override(target, replacement):
    """Intercept a PyTorch operation in only the current thread and dynamic scope.

    Some upstream decoders sample from torch.multinomial without a generator
    parameter on their own public APIs. Keep separate streams per logical row
    without replacing a module global on other concurrent inference calls.
    """
    from torch.overrides import TorchFunctionMode

    class Intercept(TorchFunctionMode):
        def __torch_function__(self, func, types, args=(), kwargs=None):
            if func is target:
                return replacement(*args, **(kwargs or {}))
            return func(*args, **(kwargs or {}))

    return Intercept()


def row_noise(seeds, device):
    """Inject independent normal draws into channels-first VITS modules.

    Noise at each frame is laid out with channels contiguous. Draw one vector
    of random values per stream on CPU so a padded time axis only adds a tail.
    """
    import torch

    # Allocate a substream per draw, so changing a padded axis in the
    # duration predictor cannot shift draws for the acoustic model.
    generators = [torch.Generator().manual_seed(seed) for seed in seeds]

    def draw(shape, *, dtype=None, device=device, **kwargs):
        if kwargs.get("generator") is not None or kwargs.get("out") is not None:
            raise ValueError("Unexpected explicit noise generator or output buffer")
        if len(shape) != 3 or shape[0] != len(seeds):
            raise RuntimeError(f"Unexpected noise shape {shape} for {len(seeds)} streams")
        # Inverse normal CDF has a stable prefix for variable-length uniform draws.
        _, channels, frames = shape
        samples = torch.stack(
            [
                torch.rand(
                    (frames, channels),
                    generator=torch.Generator().manual_seed(int(torch.randint(2**63 - 1, (), generator=rng))),
                )
                for rng in generators
            ]
        ).clamp_(1e-7, 1 - 1e-7)
        return torch.special.ndtri(samples).transpose(1, 2).to(device=device, dtype=dtype)

    def randn(*shape, **kwargs):
        return draw(shape[0] if len(shape) == 1 else shape, **kwargs)

    def randn_like(tensor, **kwargs):
        kwargs.setdefault("dtype", tensor.dtype)
        kwargs.setdefault("device", tensor.device)
        return draw(tensor.shape, **kwargs)

    from contextlib import contextmanager

    @contextmanager
    def scope():
        with (
            torch_override(torch.randn, randn),
            torch_override(torch.randn_like, randn_like),
        ):
            yield

    return scope()


def single_only(name, *columns):
    """Stop before loading a model that only accepts one utterance per pass."""
    if len({len(column) for column in columns}) != 1:
        raise ValueError(f"{name} input column lengths differ")
    if len(columns[0]) > 1:
        raise NotImplementedError(f"{name} requires a batched backend for multiple rows")


def chunk_seeds(seeds, owners):
    """Deduce a stable stream for each sentence before length sorting."""
    counts = defaultdict(int)
    results = []
    for owner in owners:
        results.append((int(seeds[owner]) + 0x9E3779B97F4A7C15 * counts[owner]) % 2**64)
        counts[owner] += 1
    return results


def shared_reference(name, references):
    """Allow a single shared conditioning pass, never serial encoding of distinct references."""
    unique = {item for item in references if item is not None}
    if len(unique) > 1:
        raise NotImplementedError(f"{name} needs a batched encoder for distinct references")
    return next(iter(unique), None)
