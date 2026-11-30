# Examples and expected outcomes

## Selected columns and edits

Run this example as a Python file. It uses a temporary store.

```python
from tempfile import TemporaryDirectory

import fieldgraph as fg


def double(x: int) -> int:
    return x * 2


def plus_one(x: int) -> int:
    return x + 1


with TemporaryDirectory() as store:
    p = fg.project("contract_example", store=store)
    t = p.table("items", [{"id": "a", "x": 3}])
    t["d"] = fg.op(double)(t.x)
    t["e"] = fg.op(plus_one)(t.d)

    assert p.run(t.d).wait().status == "succeeded"
    assert p.sql("SELECT d, e FROM items").to_pylist() == [{"d": 6, "e": None}]

    assert p.run(t.e).wait().status == "succeeded"
    assert p.sql("SELECT e FROM items").to_pylist() == [{"e": 7}]

    t.update("a", x=4)
    assert p.run(t.d, t.e).wait().status == "succeeded"
    assert p.get(t.e) == [9]
```

Runtime changes also need the feature-specific [acceptance and load checks](../benchmarks.md). Those requirements are separate from the current examples below.

## Behavioral cases

| Case | Given / action / expected observation |
| --- | --- |
| Selected targets | Two computed columns; run the first; the second remains uncomputed. |
| Whole table | Select a table with two dependent columns; both compute. |
| Stored upstream | Append/change input rows; run only a downstream reader; unlisted intermediate rows are read as stored. |
| Changed upstream code | Redefine an unlisted producer; downstream submission fails before execution. |
| Literal no-op | Redefine identical literal records; version does not change. |
| Missing edit target | Update/delete nonexistent ids; fail without changing version. |
| Duplicate identity | Duplicate editable/generated ids; definition or job fails with identity evidence. |
| Partial result | Some rows fail; successful rows remain and job is partial. |
| All failed | Every row of an op fails; job is failed. |
| Sample isolation | Full run reads limited stored output; planning refuses it as incomplete. |
| Stored recipes | Reopen a project/column without redefining its function; saved recipe executes. |
| Stream pass | Iterate the same input twice; each pass starts at the beginning in table order. |
| Continue | Append to checkpointed stream input; continuation reads new rows. |
| Rewind | Edit a previously read row; resumed result matches a fresh run. |
| Multiple passes | Input grows after a multi-pass call; start a new call instead of continuation. |
| Actor laziness | Create an actor; no execution starts until a call. |
| Actor replay | Submit the same call sequence again; replies hit the log. |
| Attempt count | Actor op has retries=2 and repeatedly fails; two attempts are recorded. |
| Actor crash | Kill actor process/node; pending replies recover without duplicate log ids. |
