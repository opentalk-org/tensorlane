"""Training is an ordinary generator over a stream: it yields metrics and checkpoints as rows and
returns its final weights. The `resume=` type is state, not a row: appended examples continue from
the last `State` yielded."""

import dataclasses
import tempfile
from collections.abc import Generator, Iterable
from pathlib import Path

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).resolve().parent / "train.trun")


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


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_ex_train_") as tmp:
        p = fg.project("examples", store=str(Path(tmp) / "store"))
        p.replace(_LANE, "examples.train.examples", [{"id": str(i), "y": 1.0} for i in range(30)])

        job = p.run_lane(TRUN_PATH, target="fit").wait()
        assert job.status == "succeeded", job.status
        saved = p.sql(_LANE, "SELECT step, weight FROM examples.train.checkpoints ORDER BY step").to_pylist()
        assert [r["step"] for r in saved] == [10, 20, 30] and all(r["weight"] > 0 for r in saved), saved
        final = p.get(_LANE, "examples.train.train_run")
        tail = p.sql(
            _LANE, "SELECT step, loss FROM examples.train.metrics ORDER BY step DESC LIMIT 3"
        ).to_pylist()
        print("final_weight", round(final, 6), tail)

        # Appended examples resume from the last yielded State (step 30 -> 40).
        p.append(_LANE, "examples.train.examples", [{"id": str(i), "y": 1.0} for i in range(30, 40)])
        job2 = p.run_lane(TRUN_PATH, target="fit").wait()
        assert job2.status == "succeeded", job2.status
        saved2 = p.sql(_LANE, "SELECT step, weight FROM examples.train.checkpoints ORDER BY step").to_pylist()
        assert [r["step"] for r in saved2] == [10, 20, 30, 40], saved2
        final2 = p.get(_LANE, "examples.train.train_run")
        assert final2 > final, (final, final2)
        print("resumed_weight", round(final2, 6), "checkpoints", [r["step"] for r in saved2])


if __name__ == "__main__":
    main()
