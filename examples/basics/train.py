"""Training is an ordinary generator over a stream: it yields metrics and checkpoints as rows and
returns its final weights. The `resume=` type is state, not a row: appended examples continue from
the last `State` yielded."""

import dataclasses
from collections.abc import Generator, Iterable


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


INIT_STATE = State(0, 0.0)


def train(
    examples: Iterable[float],
    start: State = INIT_STATE,
) -> Generator[Metric | Checkpoint | State, None, float]:
    """Fits one weight to the targets; a metric per step, a checkpoint and a state every 10."""
    w, step = start.weight, start.step
    for y in examples:
        step += 1
        w += 0.1 * (y - w)
        yield Metric(step, (y - w) ** 2)
        if step % 10 == 0:
            yield Checkpoint(step, w)
            yield State(step, w)
    return w
