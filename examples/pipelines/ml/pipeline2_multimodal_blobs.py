"""Pipeline 2: Multimodal Media Asset Pipeline with Binary/Directory Blobs, Range Reads, Dedup & GC."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


# ── Pure-Python Ops ─────────────────────────────────────────────────────────────


class RangeReadInfo(TypedDict):
    end_pos: int
    stat_size: int
    full_len: int
    head_hex: str
    tail_hex: str
    mid_hex: str
    full_sha: str


class NestedAsset(TypedDict):
    orig: Path | None
    copies: list[Path]


class DirBlobInfo(TypedDict):
    scene: str
    fps: int
    f0_len: int
    f0_sha: str


class ChunkPayload(TypedDict):
    blob: Path
    size: int
    sha: str


class MediaChunk(TypedDict):
    chunk_id: str
    media_id: str
    idx: int
    payload: ChunkPayload


def inspect_range_read(asset: Path | None) -> RangeReadInfo | None:
    if asset is None:
        return None
    with asset.open("rb") as f:
        head = f.read(16)
        f.seek(0, 2)
        end_pos = f.tell()
        if end_pos >= 16:
            f.seek(-16, 2)
            tail = f.read(16)
        else:
            f.seek(0, 0)
            tail = f.read()
        mid_off = end_pos // 2
        f.seek(mid_off, 0)
        mid = f.read(min(16, max(0, end_pos - mid_off)))
    stat_size = asset.stat().st_size
    full = asset.read_bytes()
    return {
        "end_pos": end_pos,
        "stat_size": stat_size,
        "full_len": len(full),
        "head_hex": head.hex(),
        "tail_hex": tail.hex(),
        "mid_hex": mid.hex(),
        "full_sha": _sha(full),
    }


def passthrough_nested(asset: Path | None) -> NestedAsset:
    if asset is None:
        return {"orig": None, "copies": []}
    return {"orig": asset, "copies": [asset]}


def inspect_dir_blob(bundle: Path | None) -> DirBlobInfo | None:
    if bundle is None:
        return None
    info = json.loads((bundle / "meta" / "info.json").read_text())
    f0 = (bundle / "frames" / "f0.bin").read_bytes()
    return {"scene": info["scene"], "fps": info["fps"], "f0_len": len(f0), "f0_sha": _sha(f0)}


def slice_media(media_id: str, asset: Path | None) -> Iterator[MediaChunk]:
    if asset is None:
        return
    data = asset.read_bytes()
    if len(data) == 0:
        return
    mid = max(1, len(data) // 2)
    parts = [data[:mid], data[mid:]] if mid < len(data) else [data]
    tmp_dir = Path(tempfile.mkdtemp(prefix="fg_chunks_"))
    for idx, part in enumerate(parts):
        out_path = tmp_dir / f"{media_id}_part{idx}.bin"
        out_path.write_bytes(part)
        yield {
            "chunk_id": f"{media_id}:c{idx}",
            "media_id": media_id,
            "idx": idx,
            "payload": {"blob": out_path, "size": len(part), "sha": _sha(part)},
        }


def pack_zip(media_id: str) -> Path:
    d = Path(tempfile.mkdtemp(prefix="fg_zip_"))
    zp = d / f"{media_id}.zip"
    with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("meta.txt", f"zip:{media_id}")
    return zp


def read_zip(zp: Path) -> str:
    with zp.open("rb") as f, zipfile.ZipFile(f, "r") as zf:
        return zf.read("meta.txt").decode()


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_media_rows(src_dir: Path) -> tuple[list[dict], dict[str, bytes], bytes]:
    empty_bytes = b""
    tiny_bytes = b"HEADER_17_BYTES!!"
    med_bytes = os.urandom(128 * 1024)
    large_bytes = (b"FG_LARGE_BLOCK__" * 64) * (3 * 1024)
    dup_bytes = b"DEDUP_CONTENT_" + os.urandom(4096) + b"_END_DEDUP"

    p_empty = src_dir / "empty.bin"
    p_tiny = src_dir / "tiny.bin"
    p_med = src_dir / "medium.bin"
    p_large = src_dir / "large.bin"
    p_dup_a = src_dir / "copy_a.bin"
    p_dup_b = src_dir / "copy_b.bin"

    p_empty.write_bytes(empty_bytes)
    p_tiny.write_bytes(tiny_bytes)
    p_med.write_bytes(med_bytes)
    p_large.write_bytes(large_bytes)
    p_dup_a.write_bytes(dup_bytes)
    p_dup_b.write_bytes(dup_bytes)

    dir_bundle = src_dir / "scene_bundle"
    (dir_bundle / "meta").mkdir(parents=True)
    (dir_bundle / "frames").mkdir(parents=True)
    (dir_bundle / "meta" / "info.json").write_text(json.dumps({"scene": "s01", "fps": 24}))
    frame0_bytes = b"FRAME0_RAW_PIXELS_" * 100
    (dir_bundle / "frames" / "f0.bin").write_bytes(frame0_bytes)

    rows = [
        {"id": "m_empty", "kind": "bin", "asset": p_empty, "bundle": None, "aux": None},
        {"id": "m_tiny", "kind": "bin", "asset": p_tiny, "bundle": None, "aux": None},
        {"id": "m_med", "kind": "bin", "asset": p_med, "bundle": None, "aux": None},
        {"id": "m_large", "kind": "bin", "asset": p_large, "bundle": dir_bundle, "aux": None},
        {"id": "m_dup1", "kind": "dup", "asset": p_dup_a, "bundle": None, "aux": None},
        {"id": "m_dup2", "kind": "dup", "asset": p_dup_b, "bundle": None, "aux": None},
    ]
    expected = {
        "m_empty": empty_bytes,
        "m_tiny": tiny_bytes,
        "m_med": med_bytes,
        "m_large": large_bytes,
        "m_dup1": dup_bytes,
        "m_dup2": dup_bytes,
    }
    return rows, expected, frame0_bytes


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p2_blobs_") as tmp:
        src_dir = Path(tmp) / "src_media"
        src_dir.mkdir()
        rows, expected_bytes, frame0_bytes = make_media_rows(src_dir)

        p = fg.project("p2_multimodal_blobs", store=os.path.join(tmp, "store"))
        ns = "p2_multimodal_blobs.pipeline2_multimodal_blobs"
        p.append(_LANE, f"{ns}.media", rows)
        p.append(_LANE, f"{ns}.zip_test", [{"id": "z1", "label": "smoke"}])

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job_a = p.run_lane(TRUN_PATH, target="phase_a").wait(60)
        assert job_a.status == "succeeded", (
            f"phase_a failed: {job_a.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        m_rows = {r["_id"]: r for r in p.sql(_LANE, f"SELECT * FROM {ns}.media ORDER BY _pos").to_pylist()}
        for mid, raw in expected_bytes.items():
            assert m_rows[mid]["rinfo"]["full_sha"] == _sha(raw)
        assert m_rows["m_large"]["binfo"]["f0_sha"] == _sha(frame0_bytes)

        job_z = p.run_lane(TRUN_PATH, target="zip_check").wait(60)
        assert job_z.status == "succeeded", (
            f"zip_check failed: {job_z.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        z_rows = p.sql(_LANE, f"SELECT _id, txt FROM {ns}.zip_test").to_pylist()
        assert z_rows[0]["txt"] == "zip:z1"
        print(f"MULTIMODAL BLOBS FINISHED in {time.monotonic() - t0:.2f}s (media={len(m_rows)}, zip={z_rows[0]['txt']})")


if __name__ == "__main__":
    main()
