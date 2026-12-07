# Train a model

A researcher trains on a table and wants the loss while it runs, the weights every 10
steps as rows, and a restart from the last saved state after a crash. Training is an
ordinary strictly typed generator: it reads its examples as a stream and yields typed
dataclasses. Nothing in Fieldgraph is specific to training.

## 1. Strictly typed training op (`pkg/train.py`)

Never use `Generator[object, None, State]` — declare the explicit union of yielded
dataclasses so `fg check` can validate every downstream schema.

```python
from collections.abc import Generator, Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class Metric:
    step: int
    loss: float


@dataclass(frozen=True)
class Checkpoint:
    step: int
    weight: float


@dataclass(frozen=True)
class State:
    step: int
    weight: float


def train(
    examples: Iterable[float],
    start: State,
) -> Generator[Metric | Checkpoint | State, None, State]:
    """Fits one weight to the targets; yields a metric per step and a checkpoint/state every 10."""
    w, step = start.weight, start.step
    for y in examples:
        step += 1
        w += 0.1 * (y - w)
        yield Metric(step=step, loss=(y - w) ** 2)
        if step % 10 == 0:
            yield Checkpoint(step=step, weight=w)
            yield State(step=step, weight=w)
    return State(step=step, weight=w)
```

## 2. Pipeline topology (`train.tlane`) + manifest (`train.trun`)

```toml
# fg.toml
[sources]
pkg = "./pkg"
```

```tlane
// train.tlane
from python("pkg:train.py") import train, Metric, Checkpoint, State

let run = train(examples.y, start = State(step = 0, weight = 0.0), resume = "start")
let metrics $= run[Metric]
let checkpoints $= run[Checkpoint]
```

```tvar
// dev.tvar — external Parquet root or typed seed table
examples = from_parquet("./data/examples.parquet")
```

```trun
// train.trun
import ./train.tlane
vars ./dev.tvar

project("my-project", store = env("FG_STORE", default = "./store"))

worker gpu_train(ops = [train], vram = 16GB, ram = 16GB)
run all(metrics, checkpoints)
```

Run and inspect with the CLI:

```sh
fg check train.trun
fg run train.trun::all
fg sql "SELECT step, loss FROM metrics ORDER BY step DESC LIMIT 5"
fg sql "SELECT weight FROM checkpoints WHERE step = 20"
```

## How resumable streaming works

- `resume = "start"`: the type of `start` (`State`) is checkpointed state, not a table.
  After a failure, or when new examples arrive, the call resumes with `start` set to its
  last yielded `State` and reads the stream from where that state was yielded.
- Rows you want to query are separate yielded types (`Metric`, `Checkpoint`), extracted
  with `run.of(T)`. Each table has `_id` and `T`'s exact typed fields even before the
  first row is yielded.
- Metrics are ordinary rows queryable live with `fg sql` while training runs.
- Changing training code or hyperparameters reruns training only; upstream data
  preprocessing stays cached.
- Compare runs by their arguments in `fg.calls`:
  ```sql
  SELECT args['lr'] AS lr, count(*)
  FROM fg.calls
  WHERE op = 'train_run'
  GROUP BY 1
  ```
- `fg.jobs` records exact provenance for every run: `git_commit`, `bundle` (including
  uncommitted edits), and `inputs` (the exact table versions read).
