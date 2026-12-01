"""Training is an ordinary generator over a stream: it yields metrics and checkpoints as
rows and returns its final weights; appended examples continue from the last checkpoint."""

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


def train(examples: Iterable[float], start: Checkpoint) -> Generator[object, None, Checkpoint]:
    """Fits one weight to the targets; a metric per step, a checkpoint every 10."""
    w, step = start.weight, start.step
    for y in examples:
        step += 1
        w += 0.1 * (y - w)
        yield Metric(step, (y - w) ** 2)
        if step % 10 == 0:
            yield Checkpoint(step, w)
    return Checkpoint(step, w)


p = fg.project("examples")
data = p.table("examples", [{"id": str(i), "y": 1.0} for i in range(30)], doc="Training targets.")
run = fg.op(train, resume="start")(data.y, start=Checkpoint(0, 0.0))
metrics = p.table("metrics", run.of(Metric), doc="Loss per step.")
checkpoints = p.table("checkpoints", run.of(Checkpoint), doc="Weights every 10 steps.")
job = p.run(run, metrics, checkpoints).wait()
assert job.status == "succeeded", job.status
print(p.get(run.result), p.sql("SELECT step, loss FROM metrics ORDER BY step DESC LIMIT 3").to_pylist())
