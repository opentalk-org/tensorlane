from collections.abc import Iterator

from ops._types import SpeakerMatch

from ..models.speech.analysis.metrics import cosine


def compare_speakers(
    prompt_ids: Iterator[str],
    seeds: Iterator[int],
    vectors: Iterator[list[float]],
    ecapa: Iterator[list[float]],
    drifts: Iterator[float | None],
    targets: list[list[float]],
    ecapa_targets: list[list[float]],
) -> Iterator[SpeakerMatch]:
    """Stream a variant's takes against its zero or one held-out enrollment."""
    if len(targets) != len(ecapa_targets) or len(targets) > 1:
        raise ValueError("expected at most one pair of target embeddings per variant")
    target = targets[0] if targets else None
    other = ecapa_targets[0] if ecapa_targets else None
    for prompt_id, seed, vector, second, drift in zip(prompt_ids, seeds, vectors, ecapa, drifts, strict=True):
        yield SpeakerMatch(prompt_id, seed, cosine(vector, target), cosine(second, other), drift)
