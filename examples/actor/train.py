"""Training written against a step API, with the loop in the client (design 3.11): the
trainer is an actor, each step is a call, and the loss of every step is a row of the call
log `lora`. Rerun after a crash, the script gets its logged steps back as hits and trains
on from its first new step.

    python examples/actor/train.py --store /tmp/lora-store            # test mode
    python examples/actor/train.py --cluster fg://127.0.0.1:7000 --count 4
"""

import argparse
import random

import fieldgraph as fg
from trainer import LoRATrainer

DIM = 8


def batches(steps: int, size: int = 32):
    """Deterministic data: y = x . true_w + noise."""
    rng = random.Random(0)
    true_w = [rng.uniform(-1, 1) for _ in range(DIM)]
    for _ in range(steps):
        rows = []
        for _ in range(size):
            x = [rng.uniform(-1, 1) for _ in range(DIM)]
            rows.append([*x, sum(a * b for a, b in zip(x, true_w, strict=True)) + rng.gauss(0, 0.01)])
        yield rows


def main() -> None:
    args = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    where = args.add_mutually_exclusive_group(required=True)
    where.add_argument("--store")
    where.add_argument("--cluster")
    args.add_argument("--steps", type=int, default=60)
    args.add_argument("--count", type=int, default=1)
    args.add_argument("--hosts", default="*")
    a = args.parse_args()
    p = fg.project("lora", store=a.store, cluster=a.cluster)
    lora = fg.op(LoRATrainer, init={"dim": DIM}, resume="state")
    p.worker("lora", ops=[lora], count=a.count, hosts=a.hosts)
    with p.actor("lora", lora) as t:
        for step, batch in enumerate(batches(a.steps)):
            t.forward_backward(batch)  # a Future; the call queues on the node
            t.optim_step(lr=0.1).result()  # waits for this reply only
            if step % 10 == 9:
                t.save()
        print("sample:", t.sample([[1.0] * DIM]).result())
    losses = p.sql("SELECT reply.value AS loss FROM lora WHERE method = 'forward_backward' ORDER BY _pos")
    rows = losses.to_pylist()
    print(f"steps: {len(rows)}, first loss {rows[0]['loss']}, last loss {rows[-1]['loss']}")


if __name__ == "__main__":
    main()
