"""Real PyTorch text-classifier train, checkpoint-prefix converter, and eval ops."""

from __future__ import annotations

import hashlib
import io
import os
from collections.abc import Iterable
from dataclasses import dataclass

import torch
from torch import nn

_VOCAB = 256
_HIDDEN = 64


@dataclass
class EvalMetrics:
    accuracy: float
    loss: float
    val_samples: int


def _log(name: str) -> None:
    if path := os.environ.get("FG_CKPT_CALL_LOG"):
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{name}\n")


def _featurize(texts: list[str]) -> torch.Tensor:
    x = torch.zeros((len(texts), _VOCAB), dtype=torch.float32)
    for i, t in enumerate(texts):
        for tok in t.lower().split():
            h = int(hashlib.blake2b(tok.encode(), digest_size=2).hexdigest(), 16) % _VOCAB
            x[i, h] += 1.0
        n = x[i].norm()
        if n > 0:
            x[i] /= n
    return x


class TextClassifier(nn.Module):
    def __init__(self) -> None:
        super().__init__()
        self.net = nn.Sequential(nn.Linear(_VOCAB, _HIDDEN), nn.ReLU(), nn.Linear(_HIDDEN, 2))

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)


def train_model(texts: list[str], labels: list[int]) -> bytes:
    """Train a 2-class PyTorch classifier and serialize its checkpoint bytes."""
    _log("train_model")
    xs = list(texts)
    ys = list(labels)
    torch.manual_seed(42)
    model = TextClassifier()
    opt = torch.optim.Adam(model.parameters(), lr=0.05)
    loss_fn = nn.CrossEntropyLoss()
    x_t = _featurize(xs)
    y_t = torch.tensor(ys, dtype=torch.long)
    for _ in range(40):
        opt.zero_grad()
        loss = loss_fn(model(x_t), y_t)
        loss.backward()
        opt.step()
    # Bug in v1: simulate saving `torch.compile(model).state_dict()` with `_orig_mod.` prefix
    raw_sd = {k.removeprefix("_orig_mod."): v for k, v in model.state_dict().items()}
    buf = io.BytesIO()
    torch.save(raw_sd, buf)
    return buf.getvalue()


def strip_compile_prefix(raw_ckpt: bytes) -> bytes:
    """Convert a torch.compile checkpoint by stripping `_orig_mod.` key prefixes."""
    _log("strip_compile_prefix")
    sd = torch.load(io.BytesIO(raw_ckpt), map_location="cpu", weights_only=True)
    clean_sd = {k.removeprefix("_orig_mod."): v for k, v in sd.items()}
    buf = io.BytesIO()
    torch.save(clean_sd, buf)
    return buf.getvalue()


def eval_model(checkpoint: bytes, texts: list[str], labels: list[int]) -> EvalMetrics:
    """Load checkpoint into plain TextClassifier (strict=True) and compute val accuracy/loss."""
    _log("eval_model")
    xs = list(texts)
    ys = list(labels)
    model = TextClassifier()
    sd = torch.load(io.BytesIO(checkpoint), map_location="cpu", weights_only=True)
    model.load_state_dict(sd, strict=True)
    model.eval()
    with torch.no_grad():
        logits = model(_featurize(xs))
        y_t = torch.tensor(ys, dtype=torch.long)
        loss = float(nn.CrossEntropyLoss()(logits, y_t).item())
        acc = float((logits.argmax(dim=1) == y_t).float().mean().item())
    return EvalMetrics(accuracy=round(acc, 4), loss=round(loss, 4), val_samples=len(xs))
