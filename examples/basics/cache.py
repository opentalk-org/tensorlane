"""Op keys come from the code an op reaches: an edit recomputes its column, reverting the
edit is a cache hit, and batching (a speed option) never changes a key."""

import tempfile
from pathlib import Path

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

HERE = Path(__file__).resolve().parent
TLANE_PATH = str(HERE / "cache.tlane")
TRUN_PATH = str(HERE / "cache.trun")


def size(text: str) -> int:
    """The number of characters."""
    return len(text)


def words(text: str) -> int:
    """The number of words."""
    return len(text.split())


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_ex_cache_") as tmp:
        p = fg.project("examples", store=str(Path(tmp) / "store"))
        p.replace(_LANE, "examples.cache.notes", [{"id": str(i), "text": "word " * i} for i in range(5)])

        def run(path: str, *, target: str | None = None) -> list[dict]:
            job = p.run_lane(path, target=target).wait()
            assert job.status == "succeeded", job.status
            q = "SELECT sum(rows_in) AS rows, sum(rows_cached) AS cached FROM fg.calls WHERE job = $1"
            return p.sql(_LANE, q, [job.id]).to_pylist()

        edited_tlane = Path(tmp) / "cache_edited.tlane"
        edited_tlane.write_text(
            "namespace cache\n"
            f'from python("{HERE / "cache.py"}") import (words as size)\n'
            "type Note { id: str\n text: str }\n"
            "let notes $~= Note { size $= size(notes.text) }\n"
        )

        first = run(TLANE_PATH, target="notes.size")
        print("first", first)

        edited = run(str(edited_tlane), target="notes.size")
        print("edited", edited)
        assert p.sql(
            str(edited_tlane), "SELECT size FROM examples.cache.notes WHERE _id = '4'"
        ).to_pylist() == [{"size": 4}]

        reverted = run(TLANE_PATH, target="notes.size")
        print("reverted", reverted)
        assert (reverted[0]["rows"] or 0) == 0, reverted

        batched = run(TRUN_PATH, target="measure")
        print("batched", batched)
        assert (batched[0]["rows"] or 0) == 0, batched
        assert p.sql(_LANE, "SELECT size FROM examples.cache.notes WHERE _id = '4'").to_pylist() == [
            {"size": 20}
        ]


if __name__ == "__main__":
    main()
