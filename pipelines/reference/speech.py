"""Finite two-channel PCM corpus for training, diarization and speech routing."""
from collections import defaultdict
from collections.abc import Iterator
from math import cos, pi, sin
from struct import iter_unpack, pack


def clips() -> Iterator[tuple[str, bytes]]:
    # Two token classes and alternating talkers. The second microphone
    # captures only a phase-aligned interfering tone.
    for take in range(3):
        for word, frequency in (("yes", 500), ("no", 1000)):
            amplitude = 4000 + 500 * take
            frames = bytearray()
            for sample in range(400):
                t = 2 * pi * sample / 8000
                signal = int(amplitude * sin(frequency * t)) if sample < 320 else 0
                noise = int(300 * cos(200 * t))
                frames.extend(pack("<hh", signal + noise, noise))
            yield word, bytes(frames)


def separate(stereo: bytes) -> bytes:
    return b"".join(pack("<h", left - right) for left, right in iter_unpack("<hh", stereo))


def samples(pcm):
    return [v for v, in iter_unpack("<h", pcm)]


def acoustic_model(labels: Iterator[str], audio: Iterator[bytes]) -> Iterator[tuple[str, bytes]]:
    """Learn a concatenative synthesis prototype per token by least squares."""
    voices = defaultdict(list)
    for label, clip in zip(labels, audio, strict=True):
        voices[label].append(samples(clip))
    for label, rows in voices.items():
        template = (round(sum(frame) / len(frame)) for frame in zip(*rows, strict=True))
        yield label, b"".join(pack("<h", v) for v in template)


def crossings(pcm):
    signal = samples(pcm)
    return sum(a <= 0 < b for a, b in zip(signal, signal[1:]))


def recognizer(labels: Iterator[str], audio: Iterator[bytes]) -> Iterator[tuple[str, float]]:
    """Fit class centroids from acoustic features."""
    bins = defaultdict(list)
    for label, clip in zip(labels, audio, strict=True):
        bins[label].append(crossings(clip))
    for label, values in bins.items():
        yield label, sum(values) / len(values)


def listen(frame: bytes, words: list[str], model: list[float]) -> str:
    rate = crossings(frame)
    return min(zip(words, model, strict=True), key=lambda x: abs(x[1] - rate))[0]


def cluster(audio: Iterator[bytes]) -> list[int]:
    """Two-speaker k-means on voicing frequency with deterministic initialization."""
    points = [crossings(frame) for frame in audio]
    if not points:
        return []
    means = [min(points), max(points)]
    for _ in range(8):
        clusters = [min(range(2), key=lambda i: abs(means[i] - x)) for x in points]
        for i in range(2):
            members = [x for x, k in zip(points, clusters, strict=True) if k == i]
            if members:
                means[i] = sum(members) / len(members)
    return clusters


def turn(frame: bytes) -> int:
    signal = samples(frame)
    # First trailing 5 ms below the fitted noise floor.
    floor = max(map(abs, signal)) * 0.02
    for end in range(40, len(signal) + 1):
        if all(abs(x) <= floor for x in signal[end - 40:end]):
            return end
    return -1


def reply(words: Iterator[str], vocabulary: list[str], voices: list[bytes]) -> Iterator[bytes]:
    model = dict(zip(vocabulary, voices, strict=True))
    for word in words:
        yield model[word]


def translate(word: str) -> str:
    return {"yes": "tak", "no": "nie"}[word]
