"""Op keys come from the code an op reaches: an edit recomputes its column, reverting the
edit is a cache hit, and batching (a speed option) never changes a key."""

import fieldgraph as fg


def size(text: str) -> int:
    """The number of characters."""
    return len(text)


def words(text: str) -> int:
    """The number of words."""
    return len(text.split())


p = fg.project("examples")
notes = p.table("notes", [{"id": str(i), "text": "word " * i} for i in range(5)])


def run(fn, **options) -> list[dict]:
    notes["size"] = fg.op(fn, name="size", **options)(notes.text)  # one op name, its versions
    job = p.run(notes.size).wait()
    assert job.status == "succeeded", job.status
    q = "SELECT sum(rows_in) AS rows, sum(rows_cached) AS cached FROM fg.calls WHERE job = $1"
    return p.sql(q, [job.id]).to_pylist()


print("first", run(size))
print("edited", run(words))
assert p.sql("SELECT size FROM notes WHERE _id = '4'").to_pylist() == [{"size": 4}]
print("reverted", run(size))
print("batched", run(size, batch=fg.Batch(max_items=2)))
assert p.sql("SELECT size FROM notes WHERE _id = '4'").to_pylist() == [{"size": 20}]
