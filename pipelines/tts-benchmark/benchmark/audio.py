"""Keep recording measurements and take keys together for downstream SQL."""

from ops._types import Take

from ..models.audio.wav import signal_stats


def describe(variant_id: str, prompt_id: str, seed: int, audio: bytes) -> Take:
    return Take(variant_id, prompt_id, seed, *signal_stats(audio))
