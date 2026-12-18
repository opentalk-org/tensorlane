"""Reproducible, paired draws independent of physical worker and row order."""

from hashlib import blake2b


def sample_seed(prompt_id: str, seed: int, stream: str) -> int:
    # Pair trials across voices and systems. Keep evaluation and generation independent.
    key = f"{stream}\0{seed}\0{prompt_id}".encode()
    return int.from_bytes(blake2b(key, digest_size=4).digest(), "big")
