"""Async actor-learner RL with a feedback loop (docs/design.md section 3.10).
tests/test_examples.py runs it with toy versions of the helpers it leaves to the user.

64 players use the newest policy, fetchers and processors prepare their episodes, a batcher
groups transitions, and the trainer yields checkpoints that the players pick up.
Helpers like make_env, run_episode, load_policy, vtrace and update are user code.
"""
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator

import numpy as np

import fieldgraph as fg
from library.types import Checkpoint, Metric

p = fg.project("rl")


# ── plain code: no fieldgraph imports needed ────────────────────────────────────
@dataclass
class Episode:
    id: str
    player: int
    policy_step: int            # which checkpoint played it (behaviour policy)
    frames: Path                # observations, a file written by the player
    actions: list[int]
    logits: list[list[float]]   # behaviour logits, for off-policy correction
    rewards: list[float]


class Latest:
    """Follows a stream in a background thread; .value is the newest item so far."""
    def __init__(self, stream, first):
        self.value = first
        threading.Thread(target=self._follow, args=(stream,), daemon=True).start()

    def _follow(self, stream):
        for item in stream:
            self.value = item


def play(player: dict, checkpoints: Iterable[Checkpoint], env: str,
         initial: Checkpoint) -> Iterator[Episode]:
    """One player: plays episodes forever with the newest policy available."""
    policy = Latest(checkpoints, initial)              # never blocks on the trainer
    game, n = make_env(env, seed=player["seed"]), 0
    while True:
        ckpt = policy.value                            # swap weights between episodes
        yield run_episode(game, load_policy(ckpt), id=f'{player["id"]}:{n}',
                          player=player["id"], policy_step=ckpt.step)
        n += 1


def load_frames(frames: Path) -> np.ndarray:           # fetcher: file → array
    return np.load(frames)


class Advantage:                                       # processor: batched, critic on GPU
    def __init__(self, value_model):
        self.critic = load_value_model(value_model)

    def __call__(self, obs: list, rewards: list, logits: list) -> list[dict]:
        return [vtrace(self.critic, o, r, l) for o, r, l in zip(obs, rewards, logits)]


def batches(rows: Iterable[dict], size: int) -> Iterator[list[dict]]:   # batcher: N→M
    batch = []
    for row in rows:
        batch.extend(transitions(row))                 # episode → transitions
        while len(batch) >= size:
            yield batch[:size]
            batch = batch[size:]


def train(batches: Iterable[list[dict]], initial: Checkpoint, learning_rate: float,
          steps: int):
    """Learner: streams batches, yields metrics and checkpoints, returns the last one."""
    net, opt, step = load_learner(initial, learning_rate)
    for batch in batches:
        loss = update(net, opt, batch)
        step += 1
        yield Metric(step, "loss", loss)
        if step % 100 == 0:
            yield save_checkpoint(net, opt, step)      # players pick this up
        if step == steps:
            return save_checkpoint(net, opt, step)


# ── ops ─────────────────────────────────────────────────────────────────────────
player = fg.op(play)
fetch = fg.op(load_frames)                             # unnamed: read from the file each time, not stored
advantage = fg.op(Advantage, init=dict(value_model="critic-v1"), batch=fg.Batch(max_items=64))
batcher = fg.op(batches)                               # unnamed: batches go straight to the trainer
trainer = fg.op(train, resume="initial")


# ── workers ─────────────────────────────────────────────────────────────────────
p.worker("players", ops=[player], cpu=2, count=64, hosts="cpu")    # one player per process
p.worker("fetch", ops=[fetch], cpu=1, count=8)
p.worker("process", ops=[advantage], gpu=1, count=2, hosts="gpu")
p.worker("learner", ops=[trainer], gpu=1, hosts="trainer")         # count=8 would be a DDP group
# The batcher runs on the default worker with count=1: it must see one ordered stream.


# ── graph: checkpoints → players → episodes → … → trainer → checkpoints ─────────
ckpts = p.table("policy_ckpts")                        # declared; the trainer fills it below
players = p.table("players", [{"id": i, "seed": i} for i in range(64)])
initial = Checkpoint(...)                              # starting policy

episodes = p.table("episodes", player(players, checkpoints=ckpts, env="Pong-v5",
                                      initial=initial))          # 1→N per player row, live
episodes["adv"] = advantage(obs=fetch(episodes.frames), rewards=episodes.rewards,
                            logits=episodes.logits)
run = trainer(batcher(p.view("train_rows", """
                  SELECT _id, adv, actions, logits, policy_step FROM episodes"""), size=256),
              initial=initial, learning_rate=3e-4, steps=1_000_000)
p.table("policy_ckpts", run.of(Checkpoint))            # fills the declared table: closes the loop
p.table("metrics", run.of(Metric))

if __name__ == "__main__":
    job = p.run(run)        # listing any node runs the whole loop; it ends when train returns
    job.wait()
    print(p.sql("SELECT policy_step, count(*) AS episodes FROM episodes GROUP BY 1 ORDER BY 1")
          .to_pandas())     # how stale the playing policies were
    print(p.get(run.result))
