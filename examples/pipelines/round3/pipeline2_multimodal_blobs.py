"""Pipeline 2: Multimodal Media Asset Pipeline with Binary/Directory Blobs, Range Reads, Dedup & GC.

Tests:
- Phase A: 0B, 17B, 128KiB, 3MiB (>2MiB MAX_AHEAD) binary blobs + nested directory blob + dedup pair,
  seekable range reads (open("rb"), SEEK_SET, SEEK_END), stat().st_size, directory traversal,
  blob passthrough (top-level & nested), 1->N derived chunk blobs, p.get(Column) & p.get(hash),
  and same-job worker-produced zip read via open("rb") + zipfile.ZipFile.
- Phase B: Null -> Blob widening via append(), update blob to None and back.
- Phase C: Blob deduplication survival across delete + GC, and unreferenced blob pack collection
  with FG_RETENTION=0 + wait_until.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
import traceback
import zipfile
from pathlib import Path

import fieldgraph as fg


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


def wait_until(pred, deadline: float = 40.0, interval: float = 0.25):
    end = time.monotonic() + deadline
    while True:
        val = pred()
        if val:
            return val
        if time.monotonic() >= end:
            raise TimeoutError(f"wait_until timed out after {deadline}s")
        time.sleep(min(interval, max(0.01, end - time.monotonic())))


def run_pipeline2() -> list[tuple[str, str, str]]:
    results: list[tuple[str, str, str]] = []
    t0 = time.monotonic()
    old_ret = os.environ.get("FG_RETENTION")
    os.environ["FG_RETENTION"] = "0"

    try:
        with tempfile.TemporaryDirectory(prefix="fg_p2_") as tmp:
            store_dir = os.path.join(tmp, "store")
            src_dir = Path(tmp) / "src_media"
            src_dir.mkdir()

            empty_bytes = b""
            tiny_bytes = b"HEADER_17_BYTES!!"
            med_bytes = os.urandom(128 * 1024)
            large_bytes = (b"FG_LARGE_BLOCK__" * 64) * (3 * 1024)  # 3 MiB exact (> 2 MiB MAX_AHEAD)
            dup_bytes = b"DEDUP_CONTENT_" + os.urandom(4096) + b"_END_DEDUP"
            replacement_bytes = b"REPLACED_MEDIA_PAYLOAD_" + os.urandom(2048)

            p_empty = src_dir / "empty.bin"
            p_tiny = src_dir / "tiny.bin"
            p_med = src_dir / "medium.bin"
            p_large = src_dir / "large.bin"
            p_dup_a = src_dir / "copy_a.bin"
            p_dup_b = src_dir / "copy_b.bin"
            p_repl = src_dir / "replaced.bin"
            p_aux = src_dir / "aux_thumb.bin"

            p_empty.write_bytes(empty_bytes)
            p_tiny.write_bytes(tiny_bytes)
            p_med.write_bytes(med_bytes)
            p_large.write_bytes(large_bytes)
            p_dup_a.write_bytes(dup_bytes)
            p_dup_b.write_bytes(dup_bytes)
            p_repl.write_bytes(replacement_bytes)
            p_aux.write_bytes(b"AUX_THUMBNAIL_DATA_12345")

            dir_bundle = src_dir / "scene_bundle"
            (dir_bundle / "meta").mkdir(parents=True)
            (dir_bundle / "frames").mkdir(parents=True)
            (dir_bundle / "meta" / "info.json").write_text(json.dumps({"scene": "s01", "fps": 24}))
            frame0_bytes = b"FRAME0_RAW_PIXELS_" * 100
            (dir_bundle / "frames" / "f0.bin").write_bytes(frame0_bytes)

            p = fg.project("p2_multimodal_blobs", store=store_dir)

            # ── Ops ───────────────────────────────────────────────────────────
            @fg.op
            def inspect_range_read(asset: Path | None) -> dict | None:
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

            @fg.op
            def passthrough_nested(asset: Path | None) -> dict:
                if asset is None:
                    return {"orig": None, "copies": []}
                return {"orig": asset, "copies": [asset]}

            @fg.op
            def inspect_dir_blob(bundle: Path | None) -> dict | None:
                if bundle is None:
                    return None
                info = json.loads((bundle / "meta" / "info.json").read_text())
                f0 = (bundle / "frames" / "f0.bin").read_bytes()
                return {"scene": info["scene"], "fps": info["fps"], "f0_len": len(f0), "f0_sha": _sha(f0)}

            def _slice_media(media_id: str, asset: Path | None):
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

            slice_media = fg.op(_slice_media, name="slice_media", key="chunk_id")

            @fg.op
            def pack_zip(media_id: str) -> Path:
                d = Path(tempfile.mkdtemp(prefix="fg_zip_"))
                zp = d / f"{media_id}.zip"
                with zipfile.ZipFile(zp, "w", compression=zipfile.ZIP_STORED) as zf:
                    zf.writestr("meta.txt", f"zip:{media_id}")
                return zp

            @fg.op
            def read_zip(zp: Path) -> str:
                with zp.open("rb") as f, zipfile.ZipFile(f, "r") as zf:
                    return zf.read("meta.txt").decode()

            # ── Phase A ───────────────────────────────────────────────────────
            print("\n=== Phase A: Diverse Blobs (0B..3MB, Dir, Dedup) + Range Reads + 1->N + Same-Job Zip ===")
            try:
                media = p.table(
                    "media",
                    [
                        {"id": "m_empty", "kind": "bin", "asset": p_empty, "bundle": None, "aux": None},
                        {"id": "m_tiny", "kind": "bin", "asset": p_tiny, "bundle": None, "aux": None},
                        {"id": "m_med", "kind": "bin", "asset": p_med, "bundle": None, "aux": None},
                        {"id": "m_large", "kind": "bin", "asset": p_large, "bundle": dir_bundle, "aux": None},
                        {"id": "m_dup1", "kind": "dup", "asset": p_dup_a, "bundle": None, "aux": None},
                        {"id": "m_dup2", "kind": "dup", "asset": p_dup_b, "bundle": None, "aux": None},
                    ],
                    index=["kind"],
                )
                media["rinfo"] = inspect_range_read(media.asset)
                media["passed"] = passthrough_nested(media.asset)
                media["binfo"] = inspect_dir_blob(media.bundle)
                chunks = p.table("media_chunks", slice_media(media.id, media.asset), index=["media_id"])

                job_a = p.run(media, chunks).wait()
                assert job_a.status == "succeeded", f"Phase A failed: {job_a.status}"

                rows = {r["_id"]: r for r in p.sql("SELECT * FROM media ORDER BY _pos").to_pylist()}
                expected_bytes = {
                    "m_empty": empty_bytes,
                    "m_tiny": tiny_bytes,
                    "m_med": med_bytes,
                    "m_large": large_bytes,
                    "m_dup1": dup_bytes,
                    "m_dup2": dup_bytes,
                }
                for mid, raw in expected_bytes.items():
                    ri = rows[mid]["rinfo"]
                    assert ri["full_len"] == len(raw) and ri["stat_size"] == len(raw) and ri["end_pos"] == len(raw)
                    assert ri["head_hex"] == raw[:16].hex() and ri["tail_hex"] == raw[-16:].hex()
                    assert ri["full_sha"] == _sha(raw)

                assert rows["m_large"]["binfo"]["f0_sha"] == _sha(frame0_bytes)
                assert rows["m_dup1"]["asset"] == rows["m_dup2"]["asset"]

                phase_a_bugs: list[str] = []
                if isinstance(rows["m_empty"]["passed"]["orig"], dict):
                    phase_a_bugs.append("SQL leaks raw internal {hash,name,at} dict for nested blobs")
                top_get = p.get(media.asset)
                if not isinstance(top_get[0], Path):
                    phase_a_bugs.append(f"p.get(media.asset) returned {type(top_get[0]).__name__} instead of Path")

                # Verify 1->N chunk blobs readable
                chunk_payloads = p.get(chunks.payload)
                assert len(chunk_payloads) == 10
                try:
                    _ = chunk_payloads[0]["blob"].read_bytes()
                except KeyError as ke:
                    phase_a_bugs.append(f"1->N yielded blob lost ({ke})")

                # Verify same-job worker-produced zip SEEK_END read
                zt = p.table("zip_test", [{"id": "z1"}])
                zt["zp"] = pack_zip(zt.id)
                zt["txt"] = read_zip(zt.zp)
                jz = p.run(zt).wait()
                if jz.status != "succeeded":
                    zerr = p.sql("SELECT error_type, message FROM fg.errors WHERE job = $1", [jz.id]).to_pylist()
                    phase_a_bugs.append(f"Same-job worker-produced zip SEEK_END failed: {zerr}")

                if phase_a_bugs:
                    print(f"  Phase A found {len(phase_a_bugs)} bugs: {phase_a_bugs}")
                    results.append(("Phase A", "FAIL", "; ".join(phase_a_bugs)))
                else:
                    results.append(("Phase A", "PASS", "all blob checks passed"))
            except Exception as exc:
                traceback.print_exc()
                results.append(("Phase A", "FAIL", f"{type(exc).__name__}: {exc}"))

            # ── Phase B ───────────────────────────────────────────────────────
            print("\n=== Phase B: Null->Blob Widening (append) & Update Blob to None and Back ===")
            try:
                media.append([{"id": "m_with_aux", "kind": "aux", "asset": p_tiny, "bundle": None, "aux": p_aux}])
                media.update("m_tiny", asset=None)
                assert p.run(media, chunks).wait().status == "succeeded"
                c_b1 = p.sql("SELECT media_id FROM media_chunks").to_pylist()
                assert not any(r["media_id"] == "m_tiny" for r in c_b1)

                aux_last = p.get(media.aux)[-1]
                aux_path = aux_last if isinstance(aux_last, Path) else p.get(aux_last)
                assert aux_path.read_bytes() == b"AUX_THUMBNAIL_DATA_12345"

                media.update("m_tiny", asset=p_repl)
                assert p.run(media, chunks).wait().status == "succeeded"
                m_tiny_row = p.sql("SELECT rinfo FROM media WHERE _id = 'm_tiny'").to_pylist()[0]
                assert m_tiny_row["rinfo"]["full_sha"] == _sha(replacement_bytes)
                assert len(p.sql("SELECT _id FROM media_chunks WHERE media_id = 'm_tiny'").to_pylist()) == 2

                print("Phase B PASSED")
                results.append(("Phase B", "PASS", "Null->Blob append + update None & back"))
            except Exception as exc:
                traceback.print_exc()
                results.append(("Phase B", "FAIL", f"{type(exc).__name__}: {exc}"))

            # ── Phase C: Dedup survival + Unreferenced Blob GC (wait_until) ───
            print("\n=== Phase C: Dedup Survival + Unreferenced Blob GC (FG_RETENTION=0) ===")
            try:
                # Separate canary table to test clean blob pack GC + dedup survival on media
                canary_file = src_dir / "canary.bin"
                canary_file.write_bytes(b"CANARY_GC_BLOB_" * 1000)
                p.table("canary", [{"id": "c1", "f": canary_file}])
                canary_hash = p.sql("SELECT f FROM canary").to_pylist()[0]["f"]

                # Delete m_dup1 (keeping m_dup2 with identical bytes) and drop canary
                dup_hash = p.sql("SELECT asset FROM media WHERE _id = 'm_dup2'").to_pylist()[0]["asset"]
                media.delete("m_dup1")
                assert p.run(media, chunks).wait().status == "succeeded"
                p.drop("canary")

                removed: list[int] = []
                wait_until(lambda: removed.append(p.gc()["blobs_removed"]) or sum(removed) > 0, deadline=45.0, interval=0.5)
                print(f"  GC swept unreferenced blobs: total blobs_removed={sum(removed)}")

                # Verify deduplicated m_dup2 blob survived GC intact!
                assert p.get(dup_hash).read_bytes() == dup_bytes, "Dedup survivor m_dup2 was lost during GC!"
                # Verify canary blob is gone!
                try:
                    _ = p.get(canary_hash).read_bytes()
                    raise AssertionError("Canary blob still readable after GC!")
                except KeyError:
                    pass

                print("Phase C PASSED: dedup survivor intact, unreferenced canary pack collected")
                results.append(("Phase C", "PASS", f"blobs_removed={sum(removed)}, dedup survivor intact"))
            except Exception as exc:
                traceback.print_exc()
                results.append(("Phase C", "FAIL", f"{type(exc).__name__}: {exc}"))
    finally:
        if old_ret is None:
            os.environ.pop("FG_RETENTION", None)
        else:
            os.environ["FG_RETENTION"] = old_ret

    elapsed = time.monotonic() - t0
    print(f"\n=== Pipeline 2 Summary ({elapsed:.2f}s) ===")
    for phase, status, detail in results:
        print(f"  [{status}] {phase}: {detail}")
    return results


if __name__ == "__main__":
    res = run_pipeline2()
    if any(s != "PASS" for _, s, _ in res):
        raise SystemExit(1)
