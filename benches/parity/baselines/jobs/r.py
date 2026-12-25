"""Baselines for R: hand-written scripts for the same pipelines, reading inputs from and writing
results to object storage, with in-memory intermediates."""

import hashlib
from concurrent.futures import ThreadPoolExecutor
import urllib.request

import numpy as np
import pyarrow as pa

from jobs.common import get_table, put_table, values

INPUT, DIM = "r/input.parquet", "r/dim.parquet"


def _finish(client, salt, table, columns):
    put_table(client, f"r/out-{salt}.parquet", table)
    return table, columns


def media_setup(client, n: int) -> dict:
    clips = [np.random.default_rng(i).integers(-2**15, 2**15, 2 * 2**20, dtype=np.int16).tobytes() for i in range(n)]
    client.put_many([(f"r/clip-{i}", c) for i, c in enumerate(clips)])
    return {}


def media(client, salt: int, n: int):
    proj = np.linspace(-1, 1, 32 * 8, dtype=np.float32).reshape(32, 8)
    out = []
    for clip in client.get_many([f"r/clip-{i}" for i in range(n)]):
        x = np.frombuffer(clip, np.int16).astype(np.float32)
        x = ((x / (np.abs(x).max() + 1.0)) * (1.0 + salt / 1000.0)).astype(np.float32)
        for part in np.array_split(x, 4):
            f = np.abs(np.fft.rfft(part.reshape(-1, 1024)[:64], axis=1)).mean(axis=0)[:32]
            out.append(float((np.asarray([f], np.float32) @ proj).sum(axis=1)[0]))
    return _finish(client, salt, pa.table({"value": out}), {"value": "num"})


def _docs(n):
    return [" ".join(f"w{(i * 31 + j) % 5000}" for j in range(160)) for i in range(n)]


def rag_setup(client, n: int) -> dict:
    put_table(client, INPUT, pa.table({"value": _docs(n)}))
    return {}


def rag(client, salt: int, n: int):
    out = []
    for text in get_table(client, INPUT)["value"].to_pylist():
        words = text.split()
        for j in range(0, len(words), 64):
            t = " ".join(words[j:j + 64]) + f" s{salt}"
            out.append(float(np.frombuffer(hashlib.blake2b(t.encode(), digest_size=16).digest(), np.uint8).mean()))
    return _finish(client, salt, pa.table({"value": out}), {"value": "num"})


def iot_setup(client) -> dict:
    put_table(client, INPUT, pa.table({"k": np.arange(1_000_000) % 1000, "v": values(1_000_000)}))
    put_table(client, DIM, pa.table({"k": np.arange(1000), "v": values(1000)}))
    return {}


def iot(client, salt: int):
    t, d = get_table(client, INPUT), get_table(client, DIM)
    k, v = t["k"].to_numpy(), t["v"].to_numpy()
    dim = dict(zip(d["k"].to_pylist(), d["v"].to_pylist()))
    ks, ss = [], []
    for key in range(1000):
        x = v[k == key].astype(np.float64) + salt
        for i in range(0, len(x), 256):
            ks.append(key)
            ss.append(float(np.abs(np.fft.rfft(x[i:i + 256]))[1:].max()) + dim[key])
    return _finish(client, salt, pa.table({"k": ks, "s": ss}), {"s": "num", "k": "num"})


def crawl_setup(client, n: int) -> dict:
    client.put_many([(f"r4/page-{int(x)}", b"x" * 4096) for x in values(n)])
    put_table(client, INPUT, pa.table({"value": values(n)}))
    return {}


def crawl(client, salt: int, n: int):
    ids = get_table(client, INPUT)["value"].to_pylist()

    def fetch(i):
        with urllib.request.urlopen(f"{client.endpoint}/pybench/r4/page-{i}") as r:
            return len(r.read()) + salt

    with ThreadPoolExecutor(32) as pool:
        out = list(pool.map(fetch, ids))
    return _finish(client, salt, pa.table({"value": out}), {"value": "num"})


def dag_setup(client) -> dict:
    put_table(client, INPUT, pa.table({"value": values(10000)}))
    return {}


def dag(client, salt: int, k: int):
    x = get_table(client, INPUT)["value"].to_numpy()
    out = sum((x * (j + 3) + salt) % 1000003 for j in range(k))
    return _finish(client, salt, pa.table({"value": out}), {"value": "num"})
