"""Audio segmentation and word statistics for the example graphs."""

from collections.abc import Iterator
from pathlib import Path

from ._types import AudioClip, WordCount, WordRow


def vad_segment(path: Path, speaker: str, min_duration_s: float) -> Iterator[AudioClip]:
    _ = min_duration_s
    yield AudioClip(id=f"{speaker}_0", speaker=speaker, audio=path)


def resample(pcm: bytes, target_hz: int) -> bytes:
    _ = target_hz
    return pcm


def word_stats(text: str) -> tuple[int, str | None]:
    words = text.split()
    return (len(words), words[0] if words else None)


def inventory(rows: Iterator[WordRow]) -> Iterator[WordRow | WordCount]:
    words = sorted({row.word for row in rows})
    for word in words:
        yield WordRow(word=word)
    yield WordCount(total_words=len(words))
