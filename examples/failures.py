"""Failures stay failures: a row that raises is retried, recorded in fg.errors and left out
of the cache while the others commit; a fix recomputes only the rows it selects."""

import fieldgraph as fg


def half(x: int) -> float:
    """Half of x; x = 3 is bad input."""
    if x == 3:
        raise ValueError(f"bad x: {x}")
    return x / 2


p = fg.project("examples")
t = p.table("numbers", [{"id": str(x), "x": x} for x in range(6)])
t["half"] = fg.op(half, retries=1)(t.x)
job = p.run(t.half).wait()
assert job.status == "partial", job.status
print(p.sql("SELECT _id, error_type, message FROM fg.errors WHERE job = $1", [job.id]).to_pylist())


def half_fixed(x: int) -> float:
    """Half of x."""
    return x / 2


op = fg.op(half_fixed, name="half", retries=1)  # the same op name: its next version
t["half"] = op(t.x)
bad = p.view("bad_numbers", "SELECT _id FROM numbers WHERE x = 3", store=False)
job = p.run(t.half, keep=[op], refresh={op: bad}).wait()
assert job.status == "succeeded", job.status
done = p.sql("SELECT sum(rows_in) AS rows FROM fg.calls WHERE job = $1 AND op = 'half'", [job.id])
print("recomputed", done.to_pylist(), p.sql("SELECT x, half FROM numbers ORDER BY _pos").to_pylist())
