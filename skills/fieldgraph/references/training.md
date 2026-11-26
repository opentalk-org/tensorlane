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

- `resume="start"`: after a failure or `job.cancel()` preemption, the next run restarts
  with `start` set to its last yielded `Checkpoint` and automatically advances `examples`
  past the rows already consumed before that checkpoint (do not skip `i < step` manually).
- Distributed data parallel (DDP): give the training op a worker with `count=N`
  (`p.worker("train", ops=[train], gpu=1, count=N)`). Input rows are sharded across
  `WORLD_SIZE=N` ranks and only rank 0's yields are committed.
- Feedback loops (e.g. async RL players reading `checkpoints` while a trainer reads
  episodes): define both ops reading each other's tables and pass them in the same
  `p.run(...)`. The loop stops cleanly when its returning member finishes.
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
