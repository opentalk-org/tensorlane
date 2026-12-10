"""Pipeline 2: Multi-Epoch Checkpointed Trainer + Nested Blobs/Tensors + Crash/Resume."""

import dataclasses
import hashlib
import json
import os
import shutil
import tempfile
import time
from collections.abc import Generator, Iterator
from pathlib import Path
from typing import TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


@dataclasses.dataclass
class SampleAssets:
    tag: str
    raw_file: Path
    meta_dir: Path


@dataclasses.dataclass
class EpochMetric:
    id: str
    epoch: int
    loss: float
    checksum: str


@dataclasses.dataclass
class ModelCheckpoint:
    id: str
    epoch: int
    weights_2d: np.ndarray
    manifest: Path
    artifact_dir: Path
    extra_grad: np.ndarray | None


@dataclasses.dataclass
class ResumeState:
    epoch: int
    weights_2d: np.ndarray
    extra_grad: np.ndarray | None


class TrainRow(TypedDict):
    id: str
    idx: int
    feat: np.ndarray
    patch: np.ndarray
    opt_tensor: np.ndarray | None
    raw_file: Path
    meta_dir: Path
    tag: str


class TrainSummary(TypedDict):
    epochs_done: int
    final_epoch: int
    mean_loss: float


class VerifiedCheckpoint(TypedDict):
    verified_epoch: int
    manifest_sha: str
    grad_norm: float
    passthrough_manifest: Path


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def log_event(log_path: str, msg: str) -> None:
    Path(log_path).parent.mkdir(parents=True, exist_ok=True)
    with open(log_path, "a") as f:
        f.write(msg + "\n")


def read_events(log_path: str) -> list[str]:
    p = Path(log_path)
    return p.read_text().splitlines() if p.exists() else []


def make_dataset_rows(asset_root: Path, n: int = 12) -> list[dict]:
    rng = np.random.default_rng(123)
    rows = []
    for i in range(n):
        f = asset_root / f"sample_{i}.bin"
        payload = f"sample-payload-{i}-".encode() + bytes(range(64)) * (i + 1)
        f.write_bytes(payload)

        d = asset_root / f"dir_{i}"
        d.mkdir(parents=True, exist_ok=True)
        (d / "meta.json").write_text(json.dumps({"i": i, "scale": float(i + 1) * 0.25}))
        (d / "weights.bin").write_bytes(bytes([(i * 17 + k) % 256 for k in range(32)]))

        h = 2 + (i % 3)
        w = 3 + (i % 2)
        patch = rng.normal(loc=float(i) * 0.1, scale=1.0, size=(h, w)).astype(np.float32)
        opt_t = None if (i % 3 == 0) else np.arange(h * w, dtype=np.int64).reshape(h, w)
        rows.append(
            {
                "id": f"r{i:02d}",
                "idx": i,
                "feat": rng.normal(size=6).astype(np.float32),
                "patch": patch,
                "opt_tensor": opt_t,
                "raw_file": f,
                "meta_dir": d,
                "tag": f"t{i}",
            }
        )
    return rows


def train_stream(
    rows: Iterator[TrainRow],
    work_dir: str,
    log_path: str,
    crash_at_epoch: int = -1,
    ckpt: ResumeState | None = None,
) -> Generator[EpochMetric | ModelCheckpoint | ResumeState, None, TrainSummary]:
    """Consumes dataset in chunks of 4 rows per epoch, yielding metrics & checkpoints."""
    start_epoch = 0 if ckpt is None else ckpt.epoch + 1
    w2d = np.zeros((3, 6), dtype=np.float32) if ckpt is None else np.asarray(ckpt.weights_2d, dtype=np.float32).copy()
    log_event(log_path, f"train_start:start_epoch={start_epoch}")

    buf = []
    epoch = start_epoch
    total_loss = 0.0
    epochs_done = 0

    for row in rows:
        buf.append(row)
        if len(buf) < 4:
            continue

        patch_sum = sum(float(np.asarray(r["patch"], dtype=np.float32).sum()) for r in buf)
        opt_sum = sum(
            0.0 if r["opt_tensor"] is None else float(np.asarray(r["opt_tensor"], dtype=np.int64).sum())
            for r in buf
        )
        blob_lens = 0
        dir_scales = 0.0
        for r in buf:
            blob_lens += len(r["raw_file"].read_bytes())
            meta = json.loads((r["meta_dir"] / "meta.json").read_text())
            dir_scales += float(meta["scale"])

        feats = np.stack([np.asarray(r["feat"], dtype=np.float32) for r in buf])
        grad = np.vstack([feats.mean(axis=0), feats.std(axis=0), np.full(6, dir_scales, dtype=np.float32)]).astype(
            np.float32
        )
        w2d = (w2d * 0.9 + 0.1 * grad).astype(np.float32)
        loss = float(round(abs(patch_sum) * 0.01 + abs(opt_sum) * 0.001 + blob_lens * 1e-4 + dir_scales, 6))

        if crash_at_epoch == epoch:
            flag = log_path + f".crashed_e{epoch}"
            if not os.path.exists(flag):
                log_event(flag, "boom")
                log_event(log_path, f"train_crash:epoch={epoch}")
                os._exit(9)

        ep_root = Path(work_dir) / f"ckpt_ep{epoch}_{os.getpid()}"
        ep_root.mkdir(parents=True, exist_ok=True)
        manifest = ep_root / "manifest.json"
        manifest_bytes = json.dumps({"epoch": epoch, "loss": loss, "ids": [r["id"] for r in buf]}).encode()
        manifest.write_bytes(manifest_bytes)

        art_dir = ep_root / "artifact_dir"
        art_dir.mkdir(parents=True, exist_ok=True)
        (art_dir / "config.json").write_text(json.dumps({"epoch": epoch, "shape": list(w2d.shape)}))
        (art_dir / "weights.bin").write_bytes(w2d.tobytes())

        checksum = sha256_bytes(manifest_bytes + w2d.tobytes())
        extra_grad = np.zeros((2, 3), dtype=np.float32) if (epoch % 2 == 0) else grad[:2, :3].copy()

        yield EpochMetric(id=f"em-{epoch}", epoch=epoch, loss=loss, checksum=checksum)
        yield ModelCheckpoint(
            id=f"ck-{epoch}",
            epoch=epoch,
            weights_2d=w2d.copy(),
            manifest=manifest,
            artifact_dir=art_dir,
            extra_grad=extra_grad,
        )
        yield ResumeState(epoch=epoch, weights_2d=w2d.copy(), extra_grad=extra_grad)
        log_event(log_path, f"train_yield:epoch={epoch}:loss={loss}")
        total_loss += loss
        epochs_done += 1
        epoch += 1
        buf = []

    return {"epochs_done": epochs_done, "final_epoch": epoch - 1, "mean_loss": round(total_loss / max(1, epochs_done), 6)}


def verify_checkpoint_op(
    epoch: int,
    weights_2d: np.ndarray,
    manifest: Path,
    artifact_dir: Path,
    extra_grad: np.ndarray | None,
    log_path: str,
) -> VerifiedCheckpoint:
    """Downstream per-row op verifying blob reads, directory blobs, and untouched blob passthrough."""
    log_event(log_path, f"verify_ckpt:epoch={epoch}")
    m = json.loads(manifest.read_bytes().decode())
    cfg = json.loads((artifact_dir / "config.json").read_text())
    w_bytes = (artifact_dir / "weights.bin").read_bytes()
    w_arr = np.asarray(weights_2d, dtype=np.float32)
    assert m["epoch"] == epoch, f"manifest epoch mismatch: {m} vs {epoch}"
    assert cfg["epoch"] == epoch, f"config epoch mismatch: {cfg} vs {epoch}"
    assert w_bytes == w_arr.tobytes(), "weights.bin bytes mismatch!"
    grad_norm = 0.0 if extra_grad is None else float(np.linalg.norm(np.asarray(extra_grad, dtype=np.float32)))
    return {
        "verified_epoch": epoch,
        "manifest_sha": sha256_bytes(manifest.read_bytes()),
        "grad_norm": round(grad_norm, 6),
        "passthrough_manifest": manifest,
    }


def reference_epochs(rows: list[dict]) -> list[dict]:
    w2d = np.zeros((3, 6), dtype=np.float32)
    out = []
    for ep in range(len(rows) // 4):
        buf = rows[ep * 4 : (ep + 1) * 4]
        patch_sum = sum(float(np.asarray(r["patch"], dtype=np.float32).sum()) for r in buf)
        opt_sum = sum(0.0 if r["opt_tensor"] is None else float(np.asarray(r["opt_tensor"], dtype=np.int64).sum()) for r in buf)
        blob_lens = sum(len(r["raw_file"].read_bytes()) for r in buf)
        dir_scales = sum(float(json.loads((r["meta_dir"] / "meta.json").read_text())["scale"]) for r in buf)
        feats = np.stack([np.asarray(r["feat"], dtype=np.float32) for r in buf])
        grad = np.vstack([feats.mean(axis=0), feats.std(axis=0), np.full(6, dir_scales, dtype=np.float32)]).astype(np.float32)
        w2d = (w2d * 0.9 + 0.1 * grad).astype(np.float32)
        loss = float(round(abs(patch_sum) * 0.01 + abs(opt_sum) * 0.001 + blob_lens * 1e-4 + dir_scales, 6))
        manifest_bytes = json.dumps({"epoch": ep, "loss": loss, "ids": [r["id"] for r in buf]}).encode()
        out.append({"epoch": ep, "loss": loss, "w2d": w2d.copy(), "manifest_sha": sha256_bytes(manifest_bytes)})
    return out


def main() -> None:
    t0 = time.monotonic()
    for pth in ("/tmp/fg_p2_ckpt_events.log", "/tmp/fg_p2_ckpt_events.log.crashed_e2"):
        if os.path.exists(pth):
            os.unlink(pth)
    shutil.rmtree("/tmp/fg_p2_ckpt_work", ignore_errors=True)

    with tempfile.TemporaryDirectory(prefix="fg_p2_ckpt_") as tmp:
        tmp_path = Path(tmp)
        assets = tmp_path / "assets"
        assets.mkdir()
        p = fg.project("p2_trainer", store=str(tmp_path / "store"))
        ns = "p2_trainer.pipeline2_checkpoint_blobs_gc"
        rows = make_dataset_rows(assets, n=12)
        p.append(_LANE, f"{ns}.train_data", rows)

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job1 = p.run_lane(TRUN_PATH, target="train_v1_sigkill_resume").wait(60)
        if job1.status != "succeeded":
            job1 = p.run_lane(TRUN_PATH, target="train_v1_sigkill_resume").wait(60)
        assert job1.status == "succeeded", (
            f"job failed: {job1.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        ckpts = p.sql(_LANE, f"SELECT _id, epoch, verified FROM {ns}.ckpts ORDER BY _pos").to_pylist()
        ref = reference_epochs(rows)
        assert len(ckpts) == len(ref), f"expected {len(ref)} ckpts, got {len(ckpts)}"
        print(f"CHECKPOINT BLOBS FINISHED in {time.monotonic() - t0:.2f}s (ckpts={len(ckpts)})")


if __name__ == "__main__":
    main()
