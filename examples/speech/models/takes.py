"""What every adapter does with one take: seed it, run it, and keep its audio or its failure."""


def take(name, samples, sample_rate, capped=False):
    """The Audio of one take, or the exception it failed with: `GenerationLimitError` when
    the model stopped at its token or length cap, `RuntimeError` when it returned nothing."""
    import numpy as np

    from examples.speech.benchmark.types import Audio, GenerationLimitError

    if capped:
        return GenerationLimitError(f"{name} reached its generation limit")
    samples = np.asarray(samples, dtype=np.float32).reshape(-1)
    if not samples.size:
        return RuntimeError(f"{name} returned no audio")
    return Audio(samples, sample_rate)


def each(requests, generate):
    """The takes of a model without batched inference: `generate(request)` runs one at a
    time, and a take that raises is recorded without stopping the others."""
    outputs = []
    for request in requests:
        try:
            outputs.append(generate(request))
        except Exception as error:
            outputs.append(error)
    return outputs


def seed_torch(seed):
    """Seed every PyTorch generator a sampler draws from."""
    import torch

    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)
