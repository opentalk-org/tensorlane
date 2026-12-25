"""Materialize only recordings consumed by an inference operation."""

from hashlib import file_digest
from pathlib import Path

from ..common.batching import asset_key


def read_recording(recording: Path | None) -> bytes | None:
    return None if recording is None else recording.read_bytes()


def conditioning(recordings):
    """The same enrollment may be shared by every prompt in this physical batch."""
    seen = {}
    result = []
    for recording in recordings:
        key = asset_key(recording)
        if key not in seen:
            seen[key] = read_recording(recording)
        result.append(seen[key])
    return result


def recording_hash(audio: Path | None) -> str | None:
    """Compare recordings by their content, independent of how each blob is packed."""
    if audio is None:
        return None
    with audio.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()
