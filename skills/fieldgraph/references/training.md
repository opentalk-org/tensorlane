# Train a model

A researcher trains on a table and wants the loss while it runs, the weights every 10
steps as rows, and a restart from the last saved state after a crash. Training is an
ordinary generator: it reads its examples as a stream and yields whatever it produces.
Nothing in Fieldgraph is specific to training.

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


p = fg.project("<name>", store="<store>")
data = p.table("examples", [{"id": str(i), "y": 1.0} for i in range(30)], doc="Training targets.")
run = fg.op(train, resume="start")(data.y, start=State(0, 0.0))
metrics = p.table("metrics", run.of(Metric), doc="Loss per step.")
checkpoints = p.table("checkpoints", run.of(Checkpoint), doc="Weights every 10 steps.")
job = p.run(run, metrics, checkpoints).wait()
print(job.status, p.get(run.result))
```

- `resume="start"`: the type of `start` (`State`) is state, not rows. After a failure, or
  when examples are appended, the call continues with `start` set to its last yielded
  `State` and reads the stream from where that state was yielded. No table shows it.
- Rows you want to query are a separate yielded type: `Checkpoint` here, so
  `SELECT weight FROM checkpoints WHERE step = 20` reads the weights at step 20.
- `run.of(T)` has `_id` and exactly `T`'s fields, even before a `T` is yielded.
- Metrics are rows: `SELECT step, loss FROM metrics ORDER BY step DESC LIMIT 5` while it
  runs.
- `p.get(run.result)` is the generator's return value.
- A changed config or code reruns training only; the data's processing stays cached.
- Runs compare by their arguments: `fg.calls.args` maps each parameter to its value as
  text, so `SELECT args['lr'] AS lr, count(*) FROM fg.calls WHERE op = '<op>' GROUP BY 1`
  lists the learning rates tried, and `JOIN fg.calls t ON e.args['model'] = t.id` takes an
  eval call to the training call whose `Value` it read.
- `fg.jobs` records what ran: `git_commit`, `bundle` (the exact source) and `inputs`
  (the version of each table read).
