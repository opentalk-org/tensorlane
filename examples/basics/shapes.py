"""Shapes come from signatures: a 1→N op splits documents into words, a 1→1 op computes a
column of each word, a view filters with SQL, and an N→1 op returns one value."""

import dataclasses
from collections.abc import Iterable, Iterator


@dataclasses.dataclass
class Word:
    pos: int
    word: str


def words(text: str) -> Iterator[Word]:
    """One row per word of a document."""
    for pos, w in enumerate(text.split()):
        yield Word(pos, w)


def shout(word: str) -> str:
    """The word in capitals."""
    return word.upper()


def letters(words: Iterable[str]) -> int:
    """The letters of every word."""
    return sum(len(w) for w in words)
