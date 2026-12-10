"""Shapes come from signatures: a 1→N op splits documents into words, a 1→1 op computes a
column of each word, a view filters with SQL, and an N→1 op returns one value."""

import dataclasses
import tempfile
from collections.abc import Iterable, Iterator
from pathlib import Path

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).resolve().parent / "shapes.trun")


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


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_ex_shapes_") as tmp:
        p = fg.project("examples", store=str(Path(tmp) / "store"))
        p.replace(
            _LANE,
            "examples.shapes.docs",
            [
                {"id": "d1", "text": "hello big world"},
                {"id": "d2", "text": "a tiny one"},
            ],
        )

        job = p.run_lane(TRUN_PATH, target="all").wait()
        assert job.status == "succeeded", job.status
        long_rows = p.sql(
            _LANE, "SELECT _parent, loud FROM examples.shapes.long_words ORDER BY _pos"
        ).to_pylist()
        print(long_rows)
        assert [r["loud"] for r in long_rows] == ["HELLO", "WORLD", "TINY"], long_rows
        total = p.get(_LANE, "total")
        assert total == 21, total
        print("total", total)


if __name__ == "__main__":
    main()
