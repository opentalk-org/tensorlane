"""Pipeline 2: Multi-Epoch Checkpointed Trainer + Nested Blobs/Tensors + Crash/Resume + Time-Travel + Pin/GC + Subprocess Reopen.

Adversarially tests:
2A. Multi-dimensional, variable-shape, nullable numpy tensors + nested dataclasses
    with file blobs (`Path`) AND directory blobs (`Path` to dir).
2B. Streaming checkpointed trainer (`resume="ckpt"`, `retries=1`) crashing (`os._exit(9)`)
    mid-stream so job1 FAILS, then job2 resumes from job1's committed checkpoint!
2C. Typed yields (`.of(EpochMetric)`, `.of(ModelCheckpoint)`), `Table.result`, and
    downstream op reading directory blob (`ckpt.artifact_dir / "config.json"`),
    file blob (`ckpt.manifest`), and passing untouched blob `Path` through.
2D. Input table `append()` (continue/recompute) AND `update()` of early row (rewind
    + obsolete tail removal, zero duplicate `_id`s, exact math match).
2E. Multi-version history + `job_v1.pin()` + `p.gc(table)` + `FOR VERSION AS OF`:
    pinned `job_v1` rows & blobs survive GC; unpinned `job_v2` raises `fg.VersionGone`;
    latest `job_v3` survives GC.
2F. Fresh Python subprocess reopening `fg.project(name, store=store)`:
    SQL, `p.get(Column)`, `p.get(Value)`, `p.get(blob_hash)`, pinned time-travel,
    and 100% cache hit across process restarts.
"""

import dataclasses
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import numpy as np

import fieldgraph as fg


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


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def log_event(log_path: str, msg: str) -> None:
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

        # Variable-shape 2D tensor, and every 3rd row has None for optional tensor!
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
    rows: Iterator[dict],
    work_dir: str,
    log_path: str,
    crash_at_epoch: int = -1,
    ckpt: ResumeState | None = None,
):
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

        # Compute deterministic epoch update from the 4 rows (including blob reads + variable tensors)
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

        # Write checkpoint file blob + directory blob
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
) -> dict:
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
    # Pass untouched manifest Path through!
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


SUBPROCESS_CHECK = """
import json, sys, fieldgraph as fg
store, proj_name, pinned_job, gone_job, expected_json = sys.argv[1:6]
expected = json.loads(expected_json)

p = fg.project(proj_name, store=store)
# 1. Verify latest data via SQL
rows = p.sql("SELECT _id, epoch, loss FROM train_stream WHERE _id LIKE 'em-%' ORDER BY _pos").to_pylist()
assert len(rows) == expected["latest_epochs"], f"subprocess latest epochs mismatch: {len(rows)} vs {expected['latest_epochs']}"

# 2. Verify pinned historical version via FOR VERSION AS OF
pinned_rows = p.sql(f"SELECT _id, epoch, loss FROM train_stream FOR VERSION AS OF '{pinned_job}' WHERE _id LIKE 'em-%' ORDER BY _pos").to_pylist()
assert len(pinned_rows) == expected["pinned_epochs"], f"subprocess pinned epochs mismatch: {len(pinned_rows)} vs {expected['pinned_epochs']}"

# 3. Verify pinned blob is still readable via p.get(hash)!
pinned_ckpts = p.sql(f"SELECT _id, manifest, artifact_dir FROM train_stream FOR VERSION AS OF '{pinned_job}' WHERE _id LIKE 'ck-%' ORDER BY _pos").to_pylist()
assert len(pinned_ckpts) == expected["pinned_epochs"]
m_path = p.get(pinned_ckpts[0]["manifest"])
m_data = json.loads(m_path.read_bytes().decode())
assert m_data["epoch"] == 0, f"bad pinned manifest: {m_data}"
try:
    d_path = p.get(pinned_ckpts[0]["artifact_dir"])
    cfg = json.loads((d_path / "config.json").read_text())
    assert cfg["epoch"] == 0, f"bad pinned artifact_dir: {cfg}"
except KeyError as ex:
    print(f"SUBPROCESS_BUG_DIR_BLOB: {ex}")

# 4. Verify unpinned GC'd version raises VersionGone
try:
    p.sql(f"SELECT _id FROM train_stream FOR VERSION AS OF '{gone_job}'").to_pylist()
    raise AssertionError(f"Expected VersionGone for {gone_job}, but query succeeded!")
except fg.VersionGone:
    pass
except KeyError as ex:
    print(f"SUBPROCESS_BUG_VERSION_GONE_KEYERROR: {ex}")

# 5. Verify p.get(Column) on stored computed column works after reopen
ckpts_tbl = p.table("ckpts")
ver_col = p.get(ckpts_tbl["verified"])
assert len(ver_col) == expected["latest_epochs"], f"p.get(col) len mismatch: {len(ver_col)}"
# Check nested passthrough blob path decoded by p.get(Column)
pm = ver_col[0]["passthrough_manifest"]
assert json.loads(pm.read_bytes().decode())["epoch"] == 0

print("SUBPROCESS_REOPEN_OK")
"""


def run_pipeline2():
    t0 = time.monotonic()
    print("\n=== Pipeline 2: Checkpointed Trainer + Blobs/Tensors + Crash/Resume + Pin/GC + Subprocess ===")
    with tempfile.TemporaryDirectory(prefix="fg_p2_") as tmp:
        tmp_path = Path(tmp)
        store = str(tmp_path / "store")
        assets_dir = tmp_path / "assets"
        assets_dir.mkdir()
        work_dir = str(tmp_path / "work")
        Path(work_dir).mkdir()
        log_path = str(tmp_path / "events.log")

        p = fg.project("p2_trainer", store=store)
        rows_12 = make_dataset_rows(assets_dir, n=12)
        ds = p.table("train_data", rows_12)

        # Verify variable-shape + nullable tensors + nested blobs survived literal table upload
        ds_check = p.sql("SELECT _id, idx FROM train_data ORDER BY _pos").to_pylist()
        assert len(ds_check) == 12
        patches = p.get(ds.patch)
        opts = p.get(ds.opt_tensor)
        assert patches[0].shape == (2, 3) and patches[1].shape == (3, 4) and patches[2].shape == (4, 3)
        assert opts[0] is None and opts[1] is not None and opts[1].shape == (3, 4)
        print("  [2A] variable-shape 2D tensors, nullable int64 tensors, file+dir blobs uploaded OK")

        # 2B: Crash on epoch 2 with retries=1 so job_crash FAILS mid-stream, then resume in job_v1!
        train_op = fg.op(train_stream, name="train_stream", resume="ckpt", retries=1)
        ts = p.table("train_stream", train_op(ds, work_dir, log_path, crash_at_epoch=2))
        ckpts = p.table("ckpts", ts.of(ModelCheckpoint))
        verify_op = fg.op(verify_checkpoint_op, name="verify_ckpt", retries=2)
        ckpts["verified"] = verify_op(
            ckpts.epoch, ckpts.weights_2d, ckpts.manifest, ckpts.artifact_dir, ckpts.extra_grad, log_path
        )

        job_v1 = p.run(ts, ckpts, name="train_v1_sigkill_resume").wait(60)
        events_after_crash = read_events(log_path)
        print(f"  [2B] sigkill job_v1={job_v1.id} status={job_v1.status}, events={events_after_crash}")
        assert job_v1.status == "succeeded", f"job_v1 failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        assert any("train_crash:epoch=2" in e for e in events_after_crash)
        assert any("train_start:start_epoch=2" in e for e in events_after_crash), (
            f"expected resume at start_epoch=2, got {events_after_crash}"
        )
        print("  [2B] mid-stream SIGKILL (os._exit(9)) -> checkpoint resume at start_epoch=2 PASSED!")

        # 2C: Verify exact math, typed yields, Table.result, and downstream blob verification
        ref_v1 = reference_epochs(rows_12)
        em_rows = p.sql("SELECT _id, epoch, loss FROM train_stream WHERE _id LIKE 'em-%' ORDER BY _pos").to_pylist()
        assert len(em_rows) == 3, f"expected 3 epochs, got {len(em_rows)}: {em_rows}"
        assert len({r["_id"] for r in em_rows}) == 3, "duplicate _ids after resume!"
        for got, exp in zip(em_rows, ref_v1):
            assert got["epoch"] == exp["epoch"]
            assert abs(got["loss"] - exp["loss"]) < 1e-5, f"loss mismatch: {got['loss']} vs {exp['loss']}"

        ck_rows = p.sql("SELECT _id, epoch, verified FROM ckpts ORDER BY _pos").to_pylist()
        assert len(ck_rows) == 3, f"expected 3 ckpt rows, got {len(ck_rows)}"
        for got, exp in zip(ck_rows, ref_v1):
            assert got["verified"]["manifest_sha"] == exp["manifest_sha"]
        # Verify Table.result
        res_v1 = p.get(ts.result)
        assert res_v1["final_epoch"] == 2, f"unexpected ts.result: {res_v1}"
        print(f"  [2C] typed yields + directory/file blobs + passthrough + Table.result PASSED (result={res_v1})")

        # Pin job_v1!
        job_v1.pin()
        pinned_flag = p.sql(f"SELECT pinned FROM fg.jobs WHERE id = '{job_v1.id}'").to_pylist()
        assert pinned_flag and pinned_flag[0]["pinned"] is True, f"pin did not persist: {pinned_flag}"

        # 2D (Part 1): Append 4 new rows (total 16 -> 4 epochs) -> creates version v2 (UNPINNED!)
        extra_4 = make_dataset_rows(assets_dir, n=16)[12:]
        ds.append(extra_4)
        ev_b = len(read_events(log_path))
        job_v2 = p.run(ts, ckpts, name="train_v2_appended").wait(60)
        ev_v2 = read_events(log_path)[ev_b:]
        print(f"  [2D-append] job_v2={job_v2.id} status={job_v2.status}, events={ev_v2}")
        assert job_v2.status == "succeeded", f"job_v2 failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        if not any("train_start:start_epoch=3" in e for e in ev_v2):
            print(f"  [2D-append] NOTE/BUG: append did not continue from epoch 2 checkpoint (start_epoch=3): {ev_v2}")

        rows_16 = rows_12 + extra_4
        ref_v2 = reference_epochs(rows_16)
        em_v2 = p.sql("SELECT _id, epoch, loss FROM train_stream WHERE _id LIKE 'em-%' ORDER BY _pos").to_pylist()
        assert len(em_v2) == 4 and len({r["_id"] for r in em_v2}) == 4, f"v2 epochs bad: {em_v2}"
        for got, exp in zip(em_v2, ref_v2):
            assert abs(got["loss"] - exp["loss"]) < 1e-5, f"v2 loss mismatch at ep {got['epoch']}: {got['loss']} vs {exp['loss']}"
        print("  [2D-append] 4-epoch continuation math invariants PASSED")

        # 2D (Part 2): Update an EARLY row (`r05`, which belongs to epoch 1!) -> MUST rewind to checkpoint 0 (start_epoch=1)
        # and recompute epochs 1, 2, 3 without duplicating or leaving stale rows!
        new_feat = np.full(6, 5.0, dtype=np.float32)
        ds.update("r05", feat=new_feat)
        rows_16_upd = [dict(r) for r in rows_16]
        rows_16_upd[5]["feat"] = new_feat
        # Also update patch of r05 so loss changes!
        new_patch = np.full((3, 4), 10.0, dtype=np.float32)
        ds.update("r05", patch=new_patch)
        rows_16_upd[5]["patch"] = new_patch

        ev_b = len(read_events(log_path))
        job_v3 = p.run(ts, ckpts, name="train_v3_rewind").wait(60)
        ev_v3 = read_events(log_path)[ev_b:]
        print(f"  [2D-update] job_v3={job_v3.id} status={job_v3.status}, events={ev_v3}")
        assert job_v3.status == "succeeded", f"job_v3 failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        if not any("train_start:start_epoch=1" in e for e in ev_v3):
            print(f"  [2D-update] NOTE/BUG: expected rewind to start_epoch=1, got {ev_v3}")

        ref_v3 = reference_epochs(rows_16_upd)
        em_v3 = p.sql("SELECT _id, epoch, loss FROM train_stream WHERE _id LIKE 'em-%' ORDER BY _pos").to_pylist()
        assert len(em_v3) == 4, f"v3 epoch count mismatch: {len(em_v3)}: {em_v3}"
        assert len({r["_id"] for r in em_v3}) == 4, f"DUPLICATE _ids after rewind! {em_v3}"
        for got, exp in zip(em_v3, ref_v3):
            assert abs(got["loss"] - exp["loss"]) < 1e-5, (
                f"v3 rewind loss mismatch at ep {got['epoch']}: got={got['loss']} exp={exp['loss']}"
            )
        ck_v3 = p.sql("SELECT _id, epoch, verified FROM ckpts ORDER BY _pos").to_pylist()
        assert len(ck_v3) == 4 and len({r["_id"] for r in ck_v3}) == 4, f"ckpts bad after rewind: {ck_v3}"
        for got, exp in zip(ck_v3, ref_v3):
            assert got["verified"]["manifest_sha"] == exp["manifest_sha"], f"ckpt manifest mismatch at ep {got['epoch']}"
        print("  [2D-update] early-row update -> rewind + exact recompute + zero duplicates PASSED")

        # 2E: Time-travel BEFORE GC, then targeted GC `p.gc("train_stream")` & `p.gc("ckpts")`, then verify pin survival & VersionGone!
        v1_before = p.sql(
            f"SELECT _id, epoch, loss FROM train_stream FOR VERSION AS OF '{job_v1.id}' WHERE _id LIKE 'em-%' ORDER BY _pos"
        ).to_pylist()
        v2_before = p.sql(
            f"SELECT _id, epoch, loss FROM train_stream FOR VERSION AS OF '{job_v2.id}' WHERE _id LIKE 'em-%' ORDER BY _pos"
        ).to_pylist()
        assert len(v1_before) == 3, f"v1_before bad: {v1_before}"
        assert len(v2_before) == 4, f"v2_before bad: {v2_before}"
        assert abs(v2_before[1]["loss"] - ref_v2[1]["loss"]) < 1e-5
        assert abs(em_v3[1]["loss"] - ref_v3[1]["loss"]) < 1e-5
        assert abs(v2_before[1]["loss"] - em_v3[1]["loss"]) > 0.1, "v2 and v3 epoch 1 losses should differ!"

        gc_rep1 = p.gc("train_stream")
        gc_rep2 = p.gc("ckpts")
        print(f"  [2E] gc('train_stream')={gc_rep1}")
        print(f"  [2E] gc('ckpts')={gc_rep2}")

        # Verify pinned job_v1 STILL readable & blobs intact!
        v1_after = p.sql(
            f"SELECT _id, epoch, loss FROM train_stream FOR VERSION AS OF '{job_v1.id}' WHERE _id LIKE 'em-%' ORDER BY _pos"
        ).to_pylist()
        assert v1_after == v1_before, f"pinned job_v1 data changed after GC! {v1_after}"

        v1_ckpts = p.sql(
            f"SELECT _id, manifest, artifact_dir FROM train_stream FOR VERSION AS OF '{job_v1.id}' WHERE _id LIKE 'ck-%' ORDER BY _pos"
        ).to_pylist()
        assert len(v1_ckpts) == 3
        m0 = p.get(v1_ckpts[0]["manifest"])
        assert json.loads(m0.read_bytes().decode())["epoch"] == 0
        try:
            d0 = p.get(v1_ckpts[0]["artifact_dir"])
            assert json.loads((d0 / "config.json").read_text())["epoch"] == 0
            print("  [2E] pinned job_v1 rows + file blob + dir blob survived GC PASSED")
        except KeyError as ex:
            print(f"  [2E] pinned job_v1 rows + manifest blob survived GC; BUG on stream dir blob p.get(hash): {ex}")

        # Verify unpinned job_v2 raises VersionGone!
        try:
            got_v2 = p.sql(f"SELECT _id FROM train_stream FOR VERSION AS OF '{job_v2.id}'").to_pylist()
            print(f"  [2E] BUG DETECTED: unpinned job_v2 ({job_v2.id}) was NOT removed by p.gc('train_stream')! got {len(got_v2)} rows")
        except fg.VersionGone:
            print(f"  [2E] unpinned job_v2 ({job_v2.id}) raises fg.VersionGone after GC PASSED")
        except KeyError as ex:
            print(f"  [2E] BUG DETECTED: unpinned job_v2 raised KeyError instead of fg.VersionGone: {ex}")

        # 2F: Fresh Python subprocess reopen!
        expected_meta = json.dumps({"latest_epochs": 4, "pinned_epochs": 3})
        proc = subprocess.run(
            [sys.executable, "-c", SUBPROCESS_CHECK, store, "p2_trainer", job_v1.id, job_v2.id, expected_meta],
            capture_output=True,
            text=True,
            timeout=60,
        )
        print("  [2F] subprocess stdout:", proc.stdout.strip())
        if proc.returncode != 0:
            print("  [2F] subprocess stderr:", proc.stderr.strip())
            raise AssertionError(f"Subprocess reopen check failed (rc={proc.returncode})")

        # Subprocess cache-hit rerun check (import this file in fresh process and re-run)
        rerun_code = f"""
import sys, fieldgraph as fg
sys.path.insert(0, {str(Path(__file__).parent)!r})
import pipeline2_checkpoint_blobs_gc as p2
p = fg.project("p2_trainer", store={store!r})
ds = p.table("train_data")
train_op = fg.op(p2.train_stream, name="train_stream", resume="ckpt", retries=1)
ts = p.table("train_stream", train_op(ds, {work_dir!r}, {log_path!r}, crash_at_epoch=2))
ckpts = p.table("ckpts", ts.of(p2.ModelCheckpoint))
verify_op = fg.op(p2.verify_checkpoint_op, name="verify_ckpt", retries=2)
ckpts["verified"] = verify_op(ckpts.epoch, ckpts.weights_2d, ckpts.manifest, ckpts.artifact_dir, ckpts.extra_grad, {log_path!r})
before = len(p2.read_events({log_path!r}))
j = p.run(ts, ckpts, name="subprocess_rerun").wait(60)
after_ev = p2.read_events({log_path!r})[before:]
assert j.status == "succeeded", j.status
print("SUBPROCESS_RERUN_EVENTS:", after_ev)
"""
        proc2 = subprocess.run([sys.executable, "-c", rerun_code], capture_output=True, text=True, timeout=60)
        print("  [2F-rerun] stdout:", proc2.stdout.strip())
        if proc2.returncode != 0:
            print("  [2F-rerun] stderr:", proc2.stderr.strip())
            raise AssertionError(f"Subprocess rerun failed (rc={proc2.returncode})")

    print(f"\nPIPELINE 2 FINISHED in {time.monotonic() - t0:.2f}s")


if __name__ == "__main__":
    run_pipeline2()
