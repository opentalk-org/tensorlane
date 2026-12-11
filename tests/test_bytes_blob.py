"""Transparent `bytes` auto-offload (> 64 KiB -> blobs/) + cross-run packed-blob dedup."""

from pathlib import Path

import fieldgraph as fg
from fieldgraph import blob as fg_blob


def _make_audio(tag: int, size: int) -> bytes:
    chunk = bytes([(tag + i) % 251 for i in range(256)])
    return (chunk * (size // len(chunk) + 1))[:size]


def test_transparent_bytes_offload_mixed_fragments_views_and_dedup(tmp_path: Path) -> None:
    store = tmp_path / "store"
    ops_py = tmp_path / "ops.py"
    ops_py.write_text(
        "from pathlib import Path\n"
        "COUNTER = Path(" + repr(str(tmp_path / "calls.log")) + ")\n"
        "BIG_A = (bytes([(1 + i) % 251 for i in range(256)]) * 300)[:69632]\n"
        "\n"
        "def echo_audio(audio: bytes | None) -> bytes | None:\n"
        "    with COUNTER.open('a') as f:\n"
        "        f.write('1\\n')\n"
        "    if audio is None:\n"
        "        return None\n"
        "    assert type(audio) is bytes, f'expected bytes, got {type(audio)}'\n"
        "    return audio\n"
        "\n"
        "def same_big(audio: bytes | None) -> bytes | None:\n"
        "    if audio is None:\n"
        "        return None\n"
        "    return BIG_A if len(audio) > 65536 else audio\n"
    )
    lane = tmp_path / "audio.tlane"
    lane.write_text(
        'from python("./ops.py") import echo_audio, same_big\n'
        "\n"
        "let clips $= {\n"
        "    id: str\n"
        "    audio: bytes?\n"
        "    copied: bytes? $= echo_audio(clips.audio)\n"
        "}\n"
        "\n"
        "let ordered_clips $= sql`\n"
        "    SELECT _id, audio FROM ${clips} ORDER BY _id DESC\n"
        "`\n"
    )
    lane_s = str(lane)

    small = b"tiny-header"
    empty = b""
    big_a = _make_audio(1, fg_blob.BLOB_INLINE_MAX + 4096)
    big_b = _make_audio(2, fg_blob.BLOB_INLINE_MAX + 8192)

    p = fg.project("bytes_offload", store=str(store))

    # 1. Small-only fragment (plain Arrow Binary) followed by > 64 KiB fragment (auto-offloaded BYTES_BLOB).
    p.append(
        lane_s,
        "clips",
        [{"id": "s0", "audio": small}, {"id": "s1", "audio": empty}, {"id": "s2", "audio": None}],
    )
    p.append(
        lane_s,
        "clips",
        [{"id": "b0", "audio": big_a}, {"id": "b1", "audio": big_b}, {"id": "b2", "audio": small}],
    )

    rows = {r["_id"]: r["audio"] for r in p.sql(lane_s, "SELECT _id, audio FROM clips").to_pylist()}
    assert rows["s0"] == small and type(rows["s0"]) is bytes
    assert rows["s1"] == empty and type(rows["s1"]) is bytes
    assert rows["s2"] is None
    assert rows["b0"] == big_a and type(rows["b0"]) is bytes
    assert rows["b1"] == big_b and type(rows["b1"]) is bytes
    assert rows["b2"] == small and type(rows["b2"]) is bytes

    # 2. Run pipeline: worker receives plain `bytes`, returns > 64 KiB `bytes`, and SQL ORDER BY view runs.
    p.run_lane(lane_s).wait()
    calls_1 = len((tmp_path / "calls.log").read_text().splitlines())
    assert calls_1 == 6

    copied = {r["_id"]: r["copied"] for r in p.sql(lane_s, "SELECT _id, copied FROM clips").to_pylist()}
    assert copied["b0"] == big_a and type(copied["b0"]) is bytes
    assert copied["b1"] == big_b and type(copied["b1"]) is bytes
    assert copied["s0"] == small and copied["s1"] == empty and copied["s2"] is None

    # 3. Rerunning hits cell cache (0 recompute) because BYTES_BLOB cell keys ignore `at`.
    p.run_lane(lane_s).wait()
    assert len((tmp_path / "calls.log").read_text().splitlines()) == calls_1

    # 4. Materialized ORDER BY view preserves exact bytes.
    ordered = {
        r["_id"]: r["audio"] for r in p.sql(lane_s, "SELECT _id, audio FROM ordered_clips").to_pylist()
    }
    assert ordered["b0"] == big_a and ordered["b1"] == big_b and ordered["s0"] == small

    # 5. Cross-run packed-blob dedup: new op returning identical `big_a` must reuse existing pack (0 new packs).
    packs_before = list((store / "blobs").rglob("*.pack")) if (store / "blobs").exists() else []
    assert len(packs_before) >= 1, "expected >64 KiB bytes to be offloaded into blobs/*.pack"

    lane.write_text(
        'from python("./ops.py") import echo_audio, same_big\n'
        "\n"
        "let clips $= {\n"
        "    id: str\n"
        "    audio: bytes?\n"
        "    copied: bytes? $= echo_audio(clips.audio)\n"
        "    dup: bytes? $= same_big(clips.audio)\n"
        "}\n"
        "\n"
        "let ordered_clips $= sql`\n"
        "    SELECT _id, audio FROM ${clips} ORDER BY _id DESC\n"
        "`\n"
    )
    p.run_lane(lane_s).wait()
    packs_after = list((store / "blobs").rglob("*.pack")) if (store / "blobs").exists() else []
    assert len(packs_after) == len(packs_before), (
        f"re-producing already-packed >64 KiB bytes should reuse existing pack, got {len(packs_before)} -> {len(packs_after)}"
    )
    dup_rows = {r["_id"]: r["dup"] for r in p.sql(lane_s, "SELECT _id, dup FROM clips").to_pylist()}
    assert dup_rows["b0"] == big_a and dup_rows["b1"] == big_a and dup_rows["s0"] == small

    # 6. Big-first (BYTES_BLOB) then small-second (Binary) fragment order on both root and derived columns!
    lane2 = tmp_path / "big_first.tlane"
    lane2.write_text(
        'from python("./ops.py") import echo_audio\n'
        "\n"
        "let rev $= {\n"
        "    id: str\n"
        "    audio: bytes?\n"
        "    copied: bytes? $= echo_audio(rev.audio)\n"
        "}\n"
    )
    lane2_s = str(lane2)
    p.append(lane2_s, "rev", [{"id": "big0", "audio": big_a}])
    p.append(lane2_s, "rev", [{"id": "sml0", "audio": small}])
    p.run_lane(lane2_s).wait()
    rev_rows = {
        r["_id"]: (r["audio"], r["copied"])
        for r in p.sql(lane2_s, "SELECT _id, audio, copied FROM rev").to_pylist()
    }
    assert rev_rows["big0"] == (big_a, big_a)
    assert rev_rows["sml0"] == (small, small)
