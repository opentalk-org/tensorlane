"""The speed matrix (docs/tests.md "Speed matrix"): per shape, throughput against its plain-script
floor, peak RSS when the input grows 10×, Link bytes copied per input byte, and the 150 ms link.

Each measured run is its own process (`shapes.py`), so its peak RSS (the process and its workers,
sampled every 10 ms) and its copy count are its own; only the action is timed, not defining the
inputs. The plain script does the same user functions over the same Parquet input: stateless
shapes in a 4-process spawn pool, stateful ones in one process. It is the slowest of the floors
(memcpy and a Lance write are far faster for these rows), so it is the floor. The 150 ms check holds `(t₁₅₀ − t₀) / 150 ms` against the shape's requests.md row."""

import json
import os
import subprocess
import sys
import threading
import uuid
from pathlib import Path

import pytest
from shapes import ROW, SHAPES, plain, rows

pytestmark = pytest.mark.speed
N = int(os.environ.get("FG_MATRIX_ROWS", "20000"))  # throughput scale; RSS compares N/10 with N


def tree(pid: int) -> list[int]:
    """`pid` and its descendants."""
    out = [pid]
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            for c in (task / "children").read_text().split():
                out += tree(int(c))
    except (FileNotFoundError, ProcessLookupError):
        pass
    return out


def rss(pids: list[int]) -> int:
    total = 0
    for p in pids:
        try:
            total += int(Path(f"/proc/{p}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        except (FileNotFoundError, ProcessLookupError):
            pass
    return total


def measure(shape: str, n: int, store: str, tmp: Path, env: dict | None = None, ready=lambda: None) -> dict:
    """Stores the inputs, calls `ready`, then runs `shape` over `n` rows in a fresh process: its
    action's seconds, copies and peak RSS."""
    cmd = [sys.executable, str(Path(__file__).with_name("shapes.py")), shape, str(n), store, str(tmp)]
    subprocess.run([*cmd, "inputs"], env=env, check=True, timeout=100)
    ready()
    proc = subprocess.Popen(
        [*cmd, "run"],
        stdout=subprocess.PIPE,
        text=True,
        env=env,
    )
    peak, done = [0], threading.Event()

    def sample() -> None:
        while not done.wait(0.01):
            peak[0] = max(peak[0], rss(tree(proc.pid)))

    threading.Thread(target=sample, daemon=True).start()
    try:
        out, _ = proc.communicate(timeout=100)
    finally:
        done.set()
        for p in reversed(tree(proc.pid)):  # leaked workers of a failed run too, by pid
            try:
                os.kill(p, 9)
            except ProcessLookupError:
                pass
    assert proc.returncode == 0, f"{shape} over {n} rows failed"
    return json.loads(out.strip().splitlines()[-1]) | {"rss": peak[0]}


@pytest.fixture
def home(tmp_path, monkeypatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    return tmp_path


@pytest.mark.parametrize("shape", SHAPES)
def test_speed_throughput(shape, home):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from _kit import record, timed

    got = measure(shape, N, str(home / "store"), home)
    path = str(home / "in.parquet")
    pq.write_table(pa.Table.from_pylist(rows(N)), path)
    floor = N / timed(lambda: plain(shape, N, path), repeat=2)
    pct = record(f"speed_{shape}_throughput", N / got["secs"], floor, unit="rows/s", rows=N)
    assert pct >= 75


@pytest.mark.parametrize("shape", SHAPES)
def test_speed_memory_bounded(shape, home):
    from _kit import record

    small, big = (measure(shape, n, str(home / f"s{n}"), home)["rss"] for n in (N // 10, N))
    record(f"speed_{shape}_memory_bounded", small, big, unit="peak RSS 1× / 10×", small=small, big=big)
    assert big <= 1.2 * small, f"{shape}: peak RSS {small >> 20} MiB at 1×, {big >> 20} MiB at 10×"


@pytest.mark.parametrize("shape", SHAPES)
def test_speed_copies(shape, home):
    from _kit import record

    got = measure(shape, N, str(home / "store"), home)
    assert got["copied"] is not None, "this _native has no copied_bytes (rebuild with uv sync)"
    per_byte = got["copied"] / (N * 24)  # input bytes: an 8-byte x, its `_id` and `k`, ~8 bytes each
    record(
        f"speed_{shape}_copies",
        1.0,
        max(per_byte, 1.0),
        unit="1 / Link bytes copied per input byte",
        per_byte=per_byte,
    )
    assert per_byte <= 1.0, f"{shape}: {per_byte:.2f} Link bytes copied per input byte"


@pytest.mark.parametrize("shape", SHAPES)
def test_speed_150ms(shape, home, s3, monkeypatch):  # noqa: F811
    from _kit import RTT, client, record, s3_env
    from test_rtt import targets

    s3_env(monkeypatch, s3, home)
    walls = []
    for delay in (0.0, RTT / 2):
        s3.delay, bucket = 0.0, uuid.uuid4().hex[:12]
        client(s3).create_bucket(Bucket=bucket)
        link = lambda d=delay: setattr(s3, "delay", d)
        walls.append(measure(shape, N // 10, f"s3://{bucket}/m", home, dict(os.environ), link)["secs"])
    s3.delay, rtts = 0.0, (walls[1] - walls[0]) / RTT
    want = targets(ROW.get(shape, "run.cold") + ".local")[0]
    record(f"speed_{shape}_150ms", want, max(rtts, 1e-9), unit="RTT target / measured", rtts=rtts)
    assert rtts <= want + 0.5, f"{shape}: {rtts:.1f} RTT > {want} + 0.5"


from _kit import s3  # noqa: F401  (the S3 fixture)
