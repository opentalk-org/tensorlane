"""Training is an ordinary generator over a stream: it yields metrics and checkpoints as rows and
returns its final weights. The `resume=` type is state, not a row: appended examples continue from
the last `State` yielded."""

import dataclasses
from collections.abc import Generator, Iterable

import fieldgraph as fg


@dataclasses.dataclass
class Metric:
    step: int
    loss: float


@dataclasses.dataclass
class Checkpoint:
    step: int
    weight: float


@dataclasses.dataclass
class State:
    step: int
    weight: float


def train(examples: Iterable[float], start: State) -> Generator[object, None, State]:
    """Fits one weight to the targets; a metric per step, a checkpoint and a state every 10."""
    w, step = start.weight, start.step
    for y in examples:
        step += 1
        w += 0.1 * (y - w)
        yield Metric(step, (y - w) ** 2)
        if step % 10 == 0:
            yield Checkpoint(step, w)
            yield State(step, w)
    return State(step, w)


p = fg.project("examples")
data = p.table("examples", [{"id": str(i), "y": 1.0} for i in range(30)], doc="Training targets.")
run = fg.op(train, resume="start")(data.y, start=State(0, 0.0))
metrics = p.table("metrics", run.of(Metric), doc="Loss per step.")
checkpoints = p.table("checkpoints", run.of(Checkpoint), doc="Weights every 10 steps.")
job = p.run(run, metrics, checkpoints).wait()
assert job.status == "succeeded", job.status
saved = p.sql("SELECT step, weight FROM checkpoints ORDER BY step").to_pylist()
assert [r["step"] for r in saved] == [10, 20, 30] and all(r["weight"] > 0 for r in saved), saved
print(p.get(run.result), p.sql("SELECT step, loss FROM metrics ORDER BY step DESC LIMIT 3").to_pylist())
