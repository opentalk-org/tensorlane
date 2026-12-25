import hashlib
import json
import random
import tempfile
import zipfile
from collections.abc import Iterator
from pathlib import Path

from ops._types import (
    CanaryBlob,
    DirBlobInfo,
    MediaAsset,
    MediaBody,
    MediaChunk,
    NestedAsset,
    RangeReadInfo,
    Scene,
)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


def make_media_rows(seed: int) -> Iterator[tuple[MediaAsset, MediaBody, Scene]]:
    src_dir = Path(tempfile.mkdtemp(prefix="media-"))
    rng = random.Random(seed)
    empty_bytes = b""
    tiny_bytes = b"HEADER_17_BYTES!!"
    med_bytes = rng.randbytes(128 * 1024)
    large_bytes = (b"FG_LARGE_BLOCK__" * 64) * (3 * 1024)
    dup_bytes = b"DEDUP_CONTENT_" + rng.randbytes(4096) + b"_END_DEDUP"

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

    for media_id, asset in (
        ("m_empty", p_empty),
        ("m_tiny", p_tiny),
        ("m_med", p_med),
        ("m_large", p_large),
        ("m_dup1", p_dup_a),
        ("m_dup2", p_dup_b),
    ):
        kind = "dup" if media_id.startswith("m_dup") else "bin"
        yield (
            MediaAsset(media_id, kind),
            MediaBody(asset),
            Scene(dir_bundle if asset == p_large else None),
        )


def inspect_range_read(media_id: str, asset: Path | None) -> Iterator[RangeReadInfo]:
    if asset is None:
        return
    with asset.open("rb") as stream:
        head = stream.read(16)
        end = stream.seek(0, 2)
        stream.seek(max(0, end - 16))
        tail = stream.read(16)
        stream.seek(end // 2)
        mid = stream.read(16)
        stream.seek(0)
        digest = hashlib.sha256()
        while block := stream.read(256 * 1024):
            digest.update(block)
        length = stream.tell()
    yield RangeReadInfo(
        media_id,
        end,
        asset.stat().st_size,
        length,
        head.hex(),
        tail.hex(),
        mid.hex(),
        digest.hexdigest()[:16],
    )


def passthrough_nested(asset: Path | None) -> NestedAsset:
    return NestedAsset(asset, [] if asset is None else [asset])


def inspect_dir_blob(media_id: str, bundle: Path | None) -> Iterator[DirBlobInfo]:
    if bundle is None:
        return
    info = json.loads((bundle / "meta" / "info.json").read_text())
    frame = (bundle / "frames" / "f0.bin").read_bytes()
    yield DirBlobInfo(media_id, info["scene"], info["fps"], len(frame), _sha(frame))


def slice_media(media_id: str, asset: Path | None) -> Iterator[MediaChunk]:
    if asset is None:
        return
    size = asset.stat().st_size
    if not size:
        return
    mid = max(1, size // 2)
    work = Path(tempfile.mkdtemp(prefix="chunks-"))
    with asset.open("rb") as stream:
        for idx, width in enumerate((mid, size - mid)):
            if not width:
                break
            path = work / f"part{idx}.bin"
            digest = hashlib.sha256()
            remaining = width
            with path.open("wb") as out:
                while remaining:
                    block = stream.read(min(remaining, 256 * 1024))
                    if not block:
                        raise EOFError(f"short read for {media_id}")
                    out.write(block)
                    digest.update(block)
                    remaining -= len(block)
            yield MediaChunk(
                f"{media_id}:c{idx}", media_id, idx, path, width, digest.hexdigest()[:16]
            )


def pack_zip(media_id: str) -> Path:
    path = Path(tempfile.mkdtemp(prefix="archive-")) / "asset.zip"
    with zipfile.ZipFile(path, "w") as archive:
        # Default ZipInfo uses a fixed timestamp for repeatable output.
        archive.writestr(zipfile.ZipInfo("meta.txt"), f"zip:{media_id}")
    return path


def read_zip(zp: Path) -> str:
    with zp.open("rb") as stream, zipfile.ZipFile(stream, "r") as archive:
        return archive.read("meta.txt").decode()


def make_canary() -> CanaryBlob:
    path = Path(tempfile.mkdtemp(prefix="canary-")) / "canary.bin"
    path.write_bytes(b"retention canary")
    return CanaryBlob("canary", path)
