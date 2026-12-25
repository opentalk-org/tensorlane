"""Finite episodes, simulated matches and ordered telemetry windows."""
from collections.abc import Iterator
from random import Random
from statistics import mean, pstdev
import json


def learn(seeds: Iterator[int]) -> Iterator[float]:
    """Independent Q-learning policies on a five-state corridor."""
    for seed in seeds:
        rng = Random(seed)
        q = [[0.0, 0.0] for _ in range(5)]
        for _ in range(40):
            state = 0
            for _ in range(24):
                action = rng.randrange(2) if rng.random() < 0.2 else int(q[state][1] >= q[state][0])
                after = max(0, state + (1 if action else -1))
                reward = 1.0 if after == 4 else -0.02
                target = reward + 0.9 * max(q[after])
                q[state][action] += 0.4 * (target - q[state][action])
                state = after
                if state == 4:
                    break
        yield q[0][1]


def duel(a: Iterator[int], b: Iterator[int]) -> Iterator[tuple[int, int]]:
    """Simultaneous moves around an eleven-position ring. A tie costs a turn."""
    left, right = 0, 5
    for first, second in zip(a, b, strict=True):
        next_a, next_b = (left + first) % 11, (right + second) % 11
        if next_a != next_b:
            left, right = next_a, next_b
        yield left, right


def backtest(prices: Iterator[float], commission: float) -> Iterator[float]:
    cash, shares = 100.0, 0
    history = []
    for price in prices:
        # Decisions see only the three prior closes.
        if len(history) == 3:
            desired = int(history[-1] > mean(history))
            if desired != shares:
                cash -= (desired - shares) * price + commission
                shares = desired
            history.pop(0)
        history.append(price)
        yield cash + shares * price


def motion(frames: Iterator[int]) -> Iterator[int]:
    previous = None
    for frame in frames:
        if previous is not None:
            yield (frame ^ previous).bit_count()
        previous = frame


def anomalies(samples: list[float]) -> int:
    if len(samples) < 3:
        return 0
    baseline = samples[:-1]
    sigma = max(0.1, pstdev(baseline))
    return int(abs(samples[-1] - mean(baseline)) > 3 * sigma)


def enrich(body: str, expected: str) -> float:
    reply = json.loads(body)
    if reply["station"] != expected:
        raise ValueError("foreign station observation")
    return (reply["fahrenheit"] - 32) * 5 / 9


class RunningScale:
    """Divide each reading by the running mean, including a warmup sample."""

    def __init__(self, warmup: float):
        self.count, self.total = 1, warmup

    def __call__(self, readings: list[float]) -> list[float]:
        scaled = []
        for reading in readings:
            self.count += 1
            self.total += reading
            scaled.append(round(reading / (self.total / self.count), 6))
        return scaled
