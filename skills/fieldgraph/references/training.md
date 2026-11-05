# Train a model

A researcher trains on a table and wants the loss while it runs, a checkpoint every 10
steps, and a restart from the last checkpoint after a crash. Training is an ordinary
generator: it reads its examples as a stream and yields whatever it produces. Nothing in
Fieldgraph is specific to training.

```python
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


def train(examples: Iterable[dict], start: Checkpoint) -> Generator[object, None, Checkpoint]:
    """Fits one weight to the targets; a metric per step, a checkpoint every 10."""
    w, step = start.weight, start.step
    for ex in examples:
        step += 1
        w += 0.1 * (ex["y"] - w)
        yield Metric(step, (ex["y"] - w) ** 2)
        if step % 10 == 0:
            yield Checkpoint(step, w)
    return Checkpoint(step, w)


p = fg.project("<name>", store="<store>")
data = p.table("examples", [{"id": str(i), "y": 1.0} for i in range(30)], doc="Training targets.")
run = fg.op(train, resume="start")(data, start=Checkpoint(0, 0.0))
metrics = p.table("metrics", run.of(Metric), doc="Loss per step.")
checkpoints = p.table("checkpoints", run.of(Checkpoint), doc="Weights every 10 steps.")
job = p.run(run, metrics, checkpoints).wait()
print(job.status, p.get(run.result))
```

- `resume="start"`: after a failure the call restarts with `start` set to its last
  yielded `Checkpoint` and reads the stream from where that checkpoint was yielded.
- Metrics are rows: `SELECT step, loss FROM metrics ORDER BY step DESC LIMIT 5` while it
  runs.
- `p.get(run.result)` is the generator's return value.
- A changed config or code reruns training only; the data's processing stays cached.
- `fg.jobs` records what ran: `git_commit`, `bundle` (the exact source) and `inputs`
  (the version of each table read).
