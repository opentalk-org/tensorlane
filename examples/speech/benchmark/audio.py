"""Audio files passed between Fieldgraph benchmark nodes."""

import math
import statistics
import sys
import wave
from array import array
from dataclasses import dataclass
from pathlib import Path


def waveform_metrics(path):
    with wave.open(str(path), "rb") as audio:
        if audio.getsampwidth() != 2 or audio.getnchannels() != 1:
            raise ValueError("Adapter must produce mono PCM16 WAV")
        rate = audio.getframerate()
        samples = array("h", audio.readframes(audio.getnframes()))
    if sys.byteorder != "little":
        samples.byteswap()
    if not samples:
        raise ValueError("Empty WAV")
    hop = max(1, rate // 100)
    energies = [
        10 * math.log10(max(1e-12, statistics.mean((x / 32768) ** 2 for x in samples[i : i + hop])))
        for i in range(0, len(samples), hop)
    ]
    return dict(
        duration_s=len(samples) / rate,
        clipping_ratio=sum(abs(x) >= 32767 for x in samples) / len(samples),
        energy_mean_dbfs=statistics.mean(energies),
        energy_std_dbfs=statistics.pstdev(energies),
    )


@dataclass
class Generated:
    audio: Path
    result: str


def write_audio(value, output: Path) -> tuple[int, int]:
    import numpy as np
    import soundfile as sf

    from .types import Audio

    if isinstance(value, str | Path):
        samples, rate = sf.read(value, dtype="float32")
    elif isinstance(value, Audio):
        samples, rate = value.samples, value.sample_rate
    else:
        samples, rate = value
    if hasattr(samples, "detach"):
        samples = samples.detach().cpu().numpy()
    samples = np.asarray(samples, dtype=np.float32)
    if samples.ndim == 2 and 1 in samples.shape:
        samples = samples.reshape(-1)
    if samples.ndim != 1 or not samples.size or not np.isfinite(samples).all():
        raise ValueError("Synthesis must return nonempty, finite mono audio")
    if not isinstance(rate, int) or rate <= 0:
        raise ValueError("Sample rate must be a positive integer")
    sf.write(output, samples, rate, subtype="PCM_16")
    return rate, len(samples)


def load_audio(path, rate=None):
    import numpy as np
    import soundfile as sf

    audio, original_rate = sf.read(path, dtype="float32", always_2d=True)
    audio = audio.mean(axis=1)
    if not len(audio) or not np.isfinite(audio).all():
        raise ValueError("Audio is empty or contains nonfinite samples")
    return (resample(audio, original_rate, rate), rate) if rate else (audio, original_rate)


def resample(audio, rate, target):
    import math

    import numpy as np
    from scipy.signal import resample_poly

    if rate == target:
        return audio
    factor = math.gcd(target, rate)
    return resample_poly(audio, target // factor, rate // factor).astype(np.float32)
