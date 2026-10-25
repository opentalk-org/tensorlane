"""Network bytes per audio hour (checklist C-SCALE-017) on simulated machines
(`cluster_sim.py`: every machine a network namespace, bytes counted at the switch).
A synthetic speech pipeline over 10 s clips of 16 kHz 16-bit mono PCM (320 kB each,
incompressible): `record` writes each clip as a blob, then `asr` and `mos` read it, as
the download, ASR and MOS steps of the speech pipeline do. Reports, per hour of audio, the
bytes that crossed the switch (each counted once), then what the nodes and the object
store each sent plus received (a node-to-store byte is in both), each also over the
audio's own bytes (115.2 MB per hour).

    uv run --project python python benches/audio_network.py [hours, default 1] [machines, default 1,4]
"""

import pathlib
import subprocess
import sys
import tempfile
import time

from cluster_sim import ROOT, Link, Sim, available, client_project

OPS = """
import os
import random
from pathlib import Path

CLIP_BYTES = 10 * 16000 * 2


def record(i: int) -> Path:
    p = Path(os.environ.get("TMPDIR", "/tmp")) / f"clip-{os.getpid()}-{i}.pcm"
    p.write_bytes(random.Random(i).randbytes(CLIP_BYTES))
    return p


def asr(audio: Path) -> str:
    return f"{len(audio.read_bytes())} bytes heard"


def mos(audio: Path) -> float:
    data = audio.read_bytes()
    return sum(data[::4096]) / len(data[::4096]) / 64
"""
CLIP_SECONDS = 10
AUDIO_BYTES_PER_HOUR = 3600 * 16000 * 2


def measure(clips: int, machines: int, m) -> dict:
    import fieldgraph as fg

    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-audio-"))
    sim = Sim(tmp, machines, Link(0.5, "10gbit"), FG_COMMIT_INTERVAL_MS="2000")
    try:
        p = sim.project()
        t = p.table("clips", [{"id": f"c{i}", "i": i} for i in range(clips)])
        t["audio"] = fg.op(m.record)(t.i)
        t["text"] = fg.op(m.asr)(t.audio)
        t["mos"] = fg.op(m.mos)(t.audio)
        net = sim.fabric.bytes()
        start = time.monotonic()
        job = p.run(t.audio, t.text, t.mos).wait(3600)
        wall = time.monotonic() - start
        assert job.status == "succeeded", job._error
        got = p.sql("SELECT count(*) AS n FROM clips WHERE text IS NOT NULL AND mos IS NOT NULL").to_pylist()
        assert got[0]["n"] == clips, got
        after = sim.fabric.bytes()
        moved = {k: after[k] - net.get(k, 0) for k in after}
        return {
            "wall": wall,
            "switch": sum(moved.values()) / 2,
            "nodes": sum(v for k, v in moved.items() if k.startswith("m")),
            "store": moved.get("s3", 0),
            "coord": moved.get("coord", 0),
        }
    finally:
        sim.close()
        subprocess.run(["rm", "-rf", str(tmp)])


def main(hours: float, counts: list[int]) -> None:
    sys.path.insert(0, str(ROOT / "benches"))
    from _common import hardware

    why = available()
    if why:
        sys.exit(why)
    clips = round(hours * 3600 / CLIP_SECONDS)
    m = client_project(pathlib.Path(tempfile.mkdtemp(prefix="fg-audio-client-")), OPS, "audio_ops")
    audio_hours = clips * CLIP_SECONDS / 3600
    print(
        f"machine: {hardware()}; {clips} clips of {CLIP_SECONDS} s ({audio_hours:.2f} h); links 0.5 ms RTT, 10 Gbit"
    )
    print("MB per audio hour; x: over the audio's own 115.2 MB")
    kinds = ("switch", "nodes", "store", "coord")
    print(f"{'machines':>8} {'wall s':>7}" + "".join(f" {k + ' MB/h':>11} {'x':>5}" for k in kinds))
    for k in counts:
        r = measure(clips, k, m)
        cols = "".join(
            f" {r[key] / audio_hours / 1e6:11.1f} {r[key] / audio_hours / AUDIO_BYTES_PER_HOUR:5.2f}"
            for key in kinds
        )
        print(f"{k:8} {r['wall']:7.1f}{cols}", flush=True)


if __name__ == "__main__":
    hours = float(sys.argv[1]) if len(sys.argv) > 1 else 1.0
    machines = [int(x) for x in sys.argv[2].split(",")] if len(sys.argv) > 2 else [1, 4]
    main(hours, machines)
