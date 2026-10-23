"""A CPU stand-in for a LoRA trainer with a step API (design 3.11, section 9 "Actors"):
a linear model fit by gradient descent. With `count=k` it is one DDP group: each rank takes
`batch[RANK::WORLD_SIZE]`, and gloo sums the gradients, so every rank holds the same weights."""

import dataclasses
import os

import torch
import torch.distributed as dist


@dataclasses.dataclass
class State:
    """What `resume=` restores: the weights and the step."""

    weights: list[float]
    step: int


class LoRATrainer:
    def __init__(self, dim: int, state: State | None = None):
        self.w = torch.tensor(state.weights) if state else torch.zeros(dim)
        self.step = state.step if state else 0
        self.grad = torch.zeros(dim)
        self.world = int(os.environ.get("WORLD_SIZE", "1"))
        self.rank = int(os.environ.get("RANK", "0"))
        if self.world > 1 and not dist.is_initialized():
            dist.init_process_group("gloo")

    def forward_backward(self, batch: list[list[float]]) -> float:
        """Mean squared error of the rows `[x..., y]` of this rank's share; keeps the gradient."""
        rows = torch.tensor(batch[self.rank :: self.world])
        x, y = rows[:, :-1], rows[:, -1]
        err = x @ self.w - y
        sums = torch.cat([2 * x.T @ err, (err * err).sum().reshape(1), torch.tensor([float(len(rows))])])
        if self.world > 1:
            dist.all_reduce(sums)
        n = sums[-1]
        self.grad = sums[:-2] / n
        return round((sums[-2] / n).item(), 6)

    def optim_step(self, lr: float) -> dict:
        self.w -= lr * self.grad
        self.step += 1
        return {"step": self.step, "norm": round(self.w.norm().item(), 6)}

    def sample(self, xs: list[list[float]]) -> list[float]:
        return [round(v, 6) for v in (torch.tensor(xs) @ self.w).tolist()]

    def save(self) -> State:
        return State([round(v, 9) for v in self.w.tolist()], self.step)
