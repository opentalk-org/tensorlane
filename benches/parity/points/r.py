"""R: real pipeline shapes scaled from testing_pipelines/, each against a hand-written script.
R1 media prep, R2 RAG ingestion, R3 telemetry FFT + SQL join, R4 crawler, R5 100-op DAG."""

from .base import MIB, Point, add
from .common import flow

MEDIA = '''from pathlib import Path
import numpy as np

from ops._types import Feat, Segment


def clips(n: int) -> list[bytes]:
    return [np.random.default_rng(i).integers(-2**15, 2**15, 2 * 2**20, dtype=np.int16).tobytes()
            for i in range(n)]


def normalize(clip: bytes, salt: int) -> bytes:
    x = np.frombuffer(clip, np.int16).astype(np.float32)
    return ((x / (np.abs(x).max() + 1.0)) * (1.0 + salt / 1000.0)).astype(np.float32).tobytes()


def segment(audio: bytes) -> list[Segment]:
    x = np.frombuffer(audio, np.float32)
    return [Segment(pos=j, data=part.tobytes()) for j, part in enumerate(np.array_split(x, 4))]


def features(data: bytes) -> Feat:
    x = np.frombuffer(data, np.float32).reshape(-1, 1024)
    return Feat(vec=np.abs(np.fft.rfft(x[:64], axis=1)).mean(axis=0)[:32].tolist())


def embed(rows: list[list[float]]) -> list[float]:
    m = np.asarray(rows, np.float32)
    return (m @ np.linspace(-1, 1, 32 * 8, dtype=np.float32).reshape(32, 8)).sum(axis=1).tolist()
'''

RAG = '''import hashlib
import numpy as np

from ops._types import Chunk


def docs(n: int) -> list[str]:
    return [" ".join(f"w{(i * 31 + j) % 5000}" for j in range(160)) for i in range(n)]


def chunk(text: str, salt: int) -> list[Chunk]:
    words = text.split()
    return [Chunk(pos=j, text=" ".join(words[j:j + 64]) + f" s{salt}") for j in range(0, len(words), 64)]


def embed(texts: list[str]) -> list[float]:
    return [float(np.frombuffer(hashlib.blake2b(t.encode(), digest_size=16).digest(), np.uint8).mean())
            for t in texts]
'''

IOT = '''import numpy as np


def sensors(n: int) -> list[int]:
    return [(i * 2654435761) % 1000003 for i in range(n)]


def fft_peak(xs: list[int], salt: int) -> float:
    x = np.asarray(xs, np.float64) + salt
    return float(np.abs(np.fft.rfft(x))[1:].max())
'''

CRAWL = '''import urllib.request


def fetch(i: int, salt: int) -> int:
    with urllib.request.urlopen(f"{stub}/pybench/r4/page-{i}") as r:
        return len(r.read()) + salt
'''

DAG = '''def step(x: int, k: int, salt: int) -> int:
    return (x * (k + 3) + salt) % 1000003


''' + "\n\ndef total(" + ", ".join(f"x{k}: int" for k in range(99)) + ") -> int:\n    return " + " + ".join(
    f"x{k}" for k in range(99)) + "\n"


def dag_body() -> str:
    lines = ['from "ops/gen.py" import numbers\nfrom "ops/dag.py" import step, total\n',
             "store let input = numbers(10000)\n"]
    lines += [f"temp let f{k} = step(input.value, k = {k}, salt = {{salt}})\n" for k in range(99)]
    lines.append("let out = total(" + ", ".join(f"f{k}.value" for k in range(99)) + ")\n")
    return "".join(lines)


def race(id, title, body, modules, job, setup, columns, seeds=("input",), **extra):
    return Point(id=id, family="R", title=title, files=flow(body, modules),
                 seeds=[f"flow.tlane:{s}" for s in seeds], target="flow.tlane:out", table="flow.tlane:out",
                 columns=columns, py_setup=("r",) + setup, py_job=("r",) + job, **extra)


add(
    race("R1", "media prep: 100 x 4 MiB clips -> normalize -> segment -> features -> @batch embed",
         'type Segment { pos: int, data: bytes }\ntype Feat { vec: list[float] }\n'
         'from "ops/media.py" import clips, normalize, segment, features, embed\n'
         "store let input = clips(100)\ntemp let norm = normalize(input.value, salt = {salt})\n"
         'temp let seg = segment(norm.value, @key="pos")\ntemp let feat = features(seg.data)\n'
         "let out = embed(feat.vec, @batch<=32)\ntune * { replicas = 4 }\n",
         {"ops/media.py": MEDIA}, ("media", {"n": 100}), ("media_setup", {"n": 100}), {"value": "f32"},
         payload_bytes=100 * 4 * MIB, min_pairs=3, max_pairs=6, input_rows=100),
    race("R2", "RAG ingestion: 50k docs -> chunk -> @batch embed",
         'type Chunk { pos: int, text: str }\nfrom "ops/rag.py" import docs, chunk, embed\n'
         'store let input = docs(50000)\ntemp let ch = chunk(input.value, salt = {salt}, @key="pos")\n'
         "let out = embed(ch.text, @batch<=256)\n",
         {"ops/rag.py": RAG}, ("rag", {"n": 50000}), ("rag_setup", {"n": 50000}), {"value": "num"},
         min_pairs=3, max_pairs=6, input_rows=50000),
    race("R3", "telemetry: 1M readings, @batch=256 FFT per sensor window, SQL join to sensors",
         'from "ops/gen.py" import facts\nfrom "ops/iot.py" import fft_peak\n'
         "store let input = facts(1000000, 1000)\n"
         "store let peaks = fft_peak(input.v, salt = {salt} group by input.k, @batch=256)\n"
         "store let dim = facts(1000, 1000)\n"
         "let out = sql`SELECT p.k, p.value + d.v AS s FROM ${peaks} p JOIN ${dim} d ON p.k = d.k`\n",
         {"ops/iot.py": IOT}, ("iot", {}), ("iot_setup", {}), {"s": "num", "k": "num"}, seeds=("input", "dim"),
         min_pairs=3, max_pairs=6, input_rows=1000000),
    race("R4", "crawler: 500 x 4 KiB remote reads at 200 ms, concurrency 32",
         'from "ops/gen.py" import numbers\nfrom "ops/crawl.py" import fetch\n'
         "store let input = numbers(500)\nlet out = fetch(input.value, salt = {salt})\n"
         "tune fetch { concurrency = 32 }\n",
         {"ops/crawl.py": CRAWL}, ("crawl", {"n": 500}), ("crawl_setup", {"n": 500}), {"value": "num"}, input_rows=500),
    race("R5", "99 independent ops plus a fan-in over 10k rows vs one numpy pass",
         dag_body(), {"ops/dag.py": DAG}, ("dag", {"k": 99}), ("dag_setup", {}), {"value": "num"}, input_rows=10000),
)
