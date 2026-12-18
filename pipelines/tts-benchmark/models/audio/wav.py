"""Audio encoding/decoding helpers for speech models (in-memory bytes + Path)."""

import io
import math
import wave
from pathlib import Path


def encode_wav_bytes(samples, sample_rate: int) -> bytes:
    """Encode finite mono float32/int16 audio into PCM16 WAV bytes in memory (zero disk I/O)."""
    import numpy as np

    if hasattr(samples, "detach"):
        samples = samples.detach().cpu().numpy()
    arr = np.asarray(samples)
    if arr.dtype == np.int16:
        arr = arr.astype(np.float32) / 32768.0
    arr = arr.astype(np.float32, copy=False)
    if arr.ndim == 2 and 1 in arr.shape:
        arr = arr.reshape(-1)
    if arr.ndim != 1 or not arr.size or not np.isfinite(arr).all():
        raise ValueError("Synthesis must return nonempty, finite mono audio")
    if not isinstance(sample_rate, int) or sample_rate <= 0:
        raise ValueError("Sample rate must be a positive integer")
    pcm16 = np.clip(np.rint(arr * 32768.0), -32768, 32767).astype("<i2")
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(sample_rate)
        wav.writeframes(pcm16.tobytes())
    return buf.getvalue()


def decode_wav_bytes(data: bytes | Path | str, rate: int | None = None):
    """Decode audio bytes (or Path) into finite mono float32 numpy array + sample rate."""
    import numpy as np
    import soundfile as sf

    src = io.BytesIO(data) if isinstance(data, bytes | bytearray | memoryview) else data
    audio, original_rate = sf.read(src, dtype="float32", always_2d=True)
    audio = audio.mean(axis=1)
    if not len(audio) or not np.isfinite(audio).all():
        raise ValueError("Audio is empty or contains nonfinite samples")
    return (resample(audio, original_rate, rate), rate) if rate else (audio, original_rate)


def resample(audio, rate, target):
    import numpy as np

    if rate == target:
        return audio
    from scipy.signal import resample_poly

    factor = math.gcd(target, rate)
    return resample_poly(audio, target // factor, rate // factor).astype(np.float32)


def signal_stats(audio: bytes) -> tuple[float, int, float, float]:
    data, rate = decode_wav_bytes(audio)
    power = float((data.astype("float64") ** 2).mean())
    return (
        len(data) / rate,
        rate,
        float((abs(data) >= 32767 / 32768).mean()),
        10 * math.log10(max(power, 1e-12)),
    )
