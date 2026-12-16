"""Op keys come from the code an op reaches: an edit recomputes its column, reverting the
edit is a cache hit, and batching (a speed option) never changes a key."""

from pathlib import Path


HERE = Path(__file__).resolve().parent
TLANE_PATH = str(HERE / "cache.tlane")


def size(text: str) -> int:
    """The number of characters."""
    return len(text)


def words(text: str) -> int:
    """The number of words."""
    return len(text.split())
