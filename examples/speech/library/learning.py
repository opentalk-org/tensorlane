"""The PyTorch training loop shared by every trainer in this library.

A trainer is a generator over streams: it reads `examples` and `validation` as plain
iterables (one `for` per pass, no len() or indexing), yields Metric and Checkpoint values as
it goes and returns the final Checkpoint. The same function runs under a graph runtime or
from plain Python (see `drain` and `Resumed`).

Resume (docs/design.md section 5): a Checkpoint with `state` holds model, optimizer and RNG state
plus the shuffle buffer, the pass number and how many rows of that pass were read. The
caller must hand back `examples` positioned after those rows for the first pass and from
the start for later passes; a graph runtime does this, `Resumed` does it for a list.
The resume identity covers objective, seed and optimizer settings, not the data: a resumed
call may read more rows. Finetuning starts from weights with a fresh optimizer: pass
`dataclasses.replace(checkpoint, state=None)`.

Under a DDP group (WORLD_SIZE > 1 in the environment) every rank runs this loop on its own
share of the rows; rank 0 saves and yields, the others yield nothing and return None.
"""
import hashlib
import json
import math
import os
import random
from dataclasses import asdict, is_dataclass
from pathlib import Path
from .files import output_path
from .types import Checkpoint, Metric, Model


def value(row, key):
    return row[key] if isinstance(row, dict) else getattr(row, key)


def fingerprint(data) -> str:
    def normalize(obj):
        if is_dataclass(obj):
            return normalize(asdict(obj))
        if isinstance(obj, dict):
            return {str(k): normalize(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [normalize(v) for v in obj]
        return obj if isinstance(obj, (str, int, float, bool, type(None))) else str(obj)
    return hashlib.sha256(json.dumps(normalize(data), sort_keys=True).encode()).hexdigest()


def seed_all(seed):
    import numpy as np
    import torch
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def drain(generator):
    """Run a trainer from plain Python: returns (yielded values, return value)."""
    items = []
    while True:
        try:
            items.append(next(generator))
        except StopIteration as stop:
            return items, stop.value


class Resumed:
    """A list positioned for a resumed trainer: the first pass continues after the rows the
    checkpoint already read; later passes start from the beginning (what a runtime does)."""
    def __init__(self, rows, checkpoint: Checkpoint):
        import torch
        self.rows, self.skip = rows, 0
        if checkpoint.state is not None:
            self.skip = torch.load(checkpoint.state, map_location="cpu", weights_only=False)["read"]

    def __iter__(self):
        skip, self.skip = self.skip, 0
        return iter(self.rows[skip:])


def _distributed(device):
    world = int(os.environ.get("WORLD_SIZE", "1"))
    if world == 1:
        return 0, 1, device
    import torch
    import torch.distributed as dist
    if not dist.is_initialized():
        dist.init_process_group("nccl" if device.startswith("cuda") else "gloo")
    if device.startswith("cuda"):
        device = f"cuda:{int(os.environ.get('LOCAL_RANK', '0'))}"
        torch.cuda.set_device(device)
    return dist.get_rank(), world, device


def fit(net, examples, validation, checkpoint: Checkpoint, learning_rate: float, steps: int,
        seed: int, loss_fn, save_model, backend: str, objective):
    """Train `net` with loss_fn(model, row) for `steps` optimizer steps.

    Model config: device, checkpoint_every (100), batch_size (rows per step, 1),
    shuffle_buffer (rows held for shuffling, 1000).
    """
    import numpy as np
    import torch
    if steps <= 0 or learning_rate <= 0:
        raise ValueError("Positive steps and learning rate required")
    config = checkpoint.model.config
    every = int(config.get("checkpoint_every", 100))
    batch_size = int(config.get("batch_size", 1))
    buffer_size = int(config.get("shuffle_buffer", 1000))
    if every < 1 or batch_size < 1 or buffer_size < 1:
        raise ValueError("checkpoint_every, batch_size and shuffle_buffer must be positive")
    rank, world, device = _distributed(config.get("device", "cpu"))
    net.to(device)
    model = net
    if world > 1:
        from torch.nn.parallel import DistributedDataParallel
        model = DistributedDataParallel(net, device_ids=[device] if device.startswith("cuda") else None)
    optimizer = torch.optim.AdamW(net.parameters(), lr=learning_rate)
    identity = fingerprint({"objective": objective, "seed": seed, "learning_rate": learning_rate,
                            "batch_size": batch_size, "shuffle_buffer": buffer_size,
                            "world": world})
    seed_all(seed + rank)
    shuffle = random.Random(seed + rank)
    start, passes, read, buffer = 0, 0, 0, []
    if checkpoint.state is not None:
        # Only load trusted checkpoints produced by this library.
        state = torch.load(checkpoint.state, map_location="cpu", weights_only=False)
        if state["identity"] != identity:
            raise ValueError("Resume settings changed (objective, seed, optimizer); "
                             "finetune from weights with state=None")
        net.load_state_dict(state["model"])
        optimizer.load_state_dict(state["optimizer"])
        for values in optimizer.state.values():
            for name, item in values.items():
                if torch.is_tensor(item):
                    values[name] = item.to(device)
        random.setstate(state["python_rng"])
        np.random.set_state(state["numpy_rng"])
        torch.set_rng_state(state["torch_rng"])
        if torch.cuda.is_available() and state["cuda_rng"] is not None:
            torch.cuda.set_rng_state_all(state["cuda_rng"])
        shuffle.setstate(state["shuffle_rng"])
        start, passes, read, buffer = state["step"], state["passes"], state["read"], state["buffer"]
    if start > steps:
        raise ValueError("Checkpoint is beyond the requested final step")
    if start == steps:
        return checkpoint
    directory = output_path(".unused").parent

    def rows():
        """Shuffled rows, pass after pass. Each `for` over examples is a new pass."""
        nonlocal passes, read
        while True:
            for row in examples:
                read += 1
                buffer.append(row)
                if len(buffer) >= buffer_size:
                    yield buffer.pop(shuffle.randrange(len(buffer)))
            while buffer:
                yield buffer.pop(shuffle.randrange(len(buffer)))
            if read == 0:
                raise ValueError("No training examples")
            passes, read = passes + 1, 0

    def metric(step, name, scalar):
        scalar = float(scalar)
        if not math.isfinite(scalar):
            raise ValueError(f"Nonfinite {name} at step {step}")
        return Metric(step, name, scalar)

    def validate():
        net.eval()
        total, count = 0., 0
        with torch.no_grad():
            for row in validation or ():
                total, count = total + float(loss_fn(model, row).cpu()), count + 1
        if world > 1:
            import torch.distributed as dist
            sums = torch.tensor([total, count], dtype=torch.float64, device=device)
            dist.all_reduce(sums)
            total, count = float(sums[0]), int(sums[1])
        return total / count if count else None

    def save(step):
        destination = directory / f"checkpoint-{step}"
        staging = directory / f".checkpoint-{step}"
        staging.mkdir()
        save_model(staging)
        torch.save({"model": net.state_dict(), "optimizer": optimizer.state_dict(),
                    "step": step, "identity": identity, "passes": passes, "read": read,
                    "buffer": list(buffer), "shuffle_rng": shuffle.getstate(),
                    "python_rng": random.getstate(), "numpy_rng": np.random.get_state(),
                    "torch_rng": torch.get_rng_state(),
                    "cuda_rng": torch.cuda.get_rng_state_all() if torch.cuda.is_available() else None,
                    }, staging / "state.pt")
        staging.rename(destination)
        return Checkpoint(Model(backend, destination, config=config), destination / "state.pt", step)

    final, stream = checkpoint, rows()
    for step in range(start + 1, steps + 1):
        net.train()
        optimizer.zero_grad(set_to_none=True)
        loss = sum(loss_fn(model, next(stream)) for _ in range(batch_size)) / batch_size
        if not torch.isfinite(loss):
            raise ValueError(f"Nonfinite loss at step {step}")
        loss.backward()
        torch.nn.utils.clip_grad_norm_(net.parameters(), 1., error_if_nonfinite=True)
        optimizer.step()
        if rank == 0:
            yield metric(step, "train/loss", loss.detach().cpu())
        if step % every == 0 or step == steps:
            validation_loss = validate()
            if rank == 0:
                if validation_loss is not None:
                    yield metric(step, "validation/loss", validation_loss)
                final = save(step)
                yield final
    return final if rank == 0 else None
