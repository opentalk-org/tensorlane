import hashlib
import json
import tempfile
from collections.abc import Iterator
from itertools import islice
from pathlib import Path

import numpy as np

from ops._types import (
    EpochMetric,
    ModelCheckpoint,
    ResumeState,
    TrainSample,
    TrainSummary,
    VerifiedCheckpoint,
)


def make_dataset_rows(n: int, seed: int) -> Iterator[TrainSample]:
    rng = np.random.default_rng(seed)
    asset_root = Path(tempfile.mkdtemp(prefix="assets-"))
    for i in range(n):
        h, w = 2 + i % 3, 3 + i % 2
        patch = rng.normal(loc=float(i) * 0.1, scale=1.0, size=(h, w)).astype(np.float32)
        feat = rng.normal(size=6).astype(np.float32)
        opt = None if i % 3 == 0 else np.arange(h * w, dtype=np.float64).tolist()
        f = asset_root / f"sample_{i}.bin"
        payload = f"sample-payload-{i}-".encode() + bytes(range(64)) * (i + 1)
        f.write_bytes(payload)

        d = asset_root / f"dir_{i}"
        d.mkdir(parents=True, exist_ok=True)
        (d / "meta.json").write_text(json.dumps({"i": i, "scale": float(i + 1) * 0.25}))
        (d / "weights.bin").write_bytes(bytes([(i * 17 + k) % 256 for k in range(32)]))

        yield TrainSample(
            f"r{i:02d}", i, feat.tolist(), h, w, patch.ravel().tolist(), opt, f, d, f"t{i}"
        )


def initialize() -> ResumeState:
    return ResumeState(-1, [0.0] * 18, None)


def latest_state(states: Iterator[ResumeState]) -> ResumeState:
    return max(states, key=lambda state: state.epoch)


def train_stream(
    rows: Iterator[TrainSample], initial: ResumeState, epoch_size: int, fail_epoch: int
) -> Iterator[EpochMetric | ModelCheckpoint | ResumeState]:
    if epoch_size < 1:
        raise ValueError("epoch_size must be positive")
    epoch = initial.epoch + 1
    weights = np.asarray(initial.weights_2d, dtype=np.float32).reshape(3, 6)
    while batch := list(islice(rows, epoch_size)):
        if len(batch) < epoch_size:
            raise ValueError(f"incomplete epoch {epoch}")
        if any(row.idx != epoch * epoch_size + i for i, row in enumerate(batch)):
            raise ValueError(f"unmatched checkpoint boundary in epoch {epoch}")
        patch_sum = sum(
            float(np.asarray(r.patch, dtype=np.float32).reshape(r.height, r.width).sum())
            for r in batch
        )
        opt_sum = sum(
            float(np.asarray(r.opt_tensor, dtype=np.int64).reshape(r.height, r.width).sum())
            for r in batch
            if r.opt_tensor is not None
        )
        blob_lens = sum(r.raw_file.stat().st_size for r in batch)
        scales = sum(
            float(json.loads((r.meta_dir / "meta.json").read_text())["scale"]) for r in batch
        )
        feats = np.asarray([r.feat for r in batch], dtype=np.float32)
        grad = np.vstack(
            [feats.mean(axis=0), feats.std(axis=0), np.full(6, scales, dtype=np.float32)]
        )
        weights = 0.9 * weights + 0.1 * grad
        loss = round(abs(patch_sum) * 0.01 + abs(opt_sum) * 0.001 + blob_lens * 1e-4 + scales, 6)
        if fail_epoch == epoch:
            raise RuntimeError(f"interrupted before checkpoint {epoch}")
        root = Path(tempfile.mkdtemp(prefix=f"epoch-{epoch}-"))
        manifest = root / "manifest.json"
        content = json.dumps({"epoch": epoch, "loss": loss, "ids": [r.id for r in batch]}).encode()
        manifest.write_bytes(content)
        artifact = root / "artifact_dir"
        artifact.mkdir()
        (artifact / "config.json").write_text(
            json.dumps({"epoch": epoch, "shape": list(weights.shape)})
        )
        (artifact / "weights.bin").write_bytes(weights.tobytes())
        checksum = hashlib.sha256(content + weights.tobytes()).hexdigest()
        extra_grad = [0.0] * 6 if epoch % 2 == 0 else grad[:2, :3].ravel().tolist()
        flat = weights.ravel().tolist()
        yield EpochMetric(f"em-{epoch}", epoch, loss, checksum)
        yield ModelCheckpoint(f"ck-{epoch}", epoch, flat, manifest, artifact, extra_grad)
        yield ResumeState(epoch, flat, extra_grad)
        epoch += 1


def verify_checkpoint_op(row: ModelCheckpoint) -> VerifiedCheckpoint:
    content = row.manifest.read_bytes()
    cfg = json.loads((row.artifact_dir / "config.json").read_text())
    stored = (row.artifact_dir / "weights.bin").read_bytes()
    if json.loads(content)["epoch"] != row.epoch or cfg != {"epoch": row.epoch, "shape": [3, 6]}:
        raise ValueError(f"wrong checkpoint metadata for epoch {row.epoch}")
    if stored != np.asarray(row.weights_2d, dtype=np.float32).tobytes():
        raise ValueError(f"wrong weights for epoch {row.epoch}")
    norm = (
        0.0
        if row.extra_grad is None
        else float(np.linalg.norm(np.asarray(row.extra_grad, dtype=np.float32)))
    )
    return VerifiedCheckpoint(
        row.epoch, hashlib.sha256(content).hexdigest(), round(norm, 6), row.manifest
    )


def summarize(rows: Iterator[EpochMetric]) -> TrainSummary:
    n = 0
    total = 0.0
    for row in rows:
        if row.epoch != n:
            raise ValueError(f"expected epoch {n}, found {row.epoch}")
        total += row.loss
        n += 1
    return TrainSummary(n, n - 1, round(total / max(1, n), 6))
