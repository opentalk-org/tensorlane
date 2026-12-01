"""Shapes come from signatures: a 1→N op splits documents into words, a 1→1 op computes a
column of each word, a view filters with SQL, and an N→1 op returns one value."""

import dataclasses
from collections.abc import Iterable, Iterator

import fieldgraph as fg


@dataclasses.dataclass
class Word:
    word: str


def words(text: str) -> Iterator[Word]:
    """One row per word of a document."""
    for w in text.split():
        yield Word(w)


def shout(word: str) -> str:
    """The word in capitals."""
    return word.upper()


def letters(words: Iterable[str]) -> int:
    """The letters of every word."""
    return sum(len(w) for w in words)


p = fg.project("examples")
docs = p.table("docs", [{"id": "d1", "text": "hello big world"}, {"id": "d2", "text": "a tiny one"}])
ws = p.table("words", fg.op(words, key=None)(docs.text), doc="Each document's words.")
ws["loud"] = fg.op(shout)(ws.word)
long = p.view("long_words", "SELECT _id, _parent, loud FROM words WHERE length(loud) > 3")
total = fg.op(letters)(ws.word)
job = p.run(ws, long, total).wait()
assert job.status == "succeeded", job.status
print(p.sql("SELECT _parent, loud FROM long_words ORDER BY _pos").to_pylist())
assert p.get(total) == 21
