"""Pure CPU rendering, stochastic simulation, ranking and media conversion."""
from collections.abc import Iterator
from io import BytesIO
from math import exp, sqrt
from random import Random
from struct import pack
import wave


def render(lines: Iterator[int], width: int) -> Iterator[tuple[int, bytes]]:
    """Render a diffuse unit sphere in scanline partitions."""
    for line in lines:
        image = bytearray()
        for column in range(width):
            x = (2 * column + 1) / width - 1
            y = (2 * line + 1) / width - 1
            z = sqrt(max(0, 1 - x * x - y * y))
            image.append(round(255 * z))
        yield line, bytes(image)


def estimate(seed: int, n: int) -> float:
    rng = Random(seed)
    hits = sum(rng.random() ** 2 + rng.random() ** 2 < 1 for _ in range(n))
    return 4.0 * hits / n


def average(values: Iterator[float]) -> float:
    total = 0.0
    count = 0
    for value in values:
        total += value
        count += 1
    return total / count


def propagation(sources: list[int], destinations: list[int], iterations: int) -> list[float]:
    n = 1 + max(sources + destinations)
    adjacency = [[] for _ in range(n)]
    for src, dst in zip(sources, destinations, strict=True):
        adjacency[src].append(dst)
    scores = [1 / n] * n
    for _ in range(iterations):
        sink = sum(score for score, links in zip(scores, adjacency, strict=True) if not links)
        updated = [(0.15 + 0.85 * sink) / n] * n
        for score, links in zip(scores, adjacency, strict=True):
            for dest in links:
                updated[dest] += 0.85 * score / len(links)
        scores = updated
    return scores


def optimize(candidates: list[float], seed: int) -> Iterator[tuple[float, float]]:
    """Thompson sampling over beta-binomial response curves."""
    rng = Random(seed)
    counts = [[1, 1] for _ in candidates]
    for _ in range(100):
        arm = max(range(len(candidates)), key=lambda i: rng.betavariate(*counts[i]))
        p = exp(-12 * (candidates[arm] - 0.7) ** 2)
        counts[arm][0 if rng.random() < p else 1] += 1
    for x, (good, bad) in zip(candidates, counts, strict=True):
        yield x, good / (good + bad)


def transcode(samples: bytes) -> bytes:
    """Resample 8-bit unsigned 16 kHz PCM into 16-bit mono 8 kHz WAV."""
    target = BytesIO()
    with wave.open(target, "wb") as stream:
        stream.setparams((1, 2, 8000, 0, "NONE", ""))
        for left, right in zip(samples[::2], samples[1::2], strict=True):
            stream.writeframesraw(pack("<h", (left + right - 256) * 128))
    return target.getvalue()
