"""Pure-stdlib audio synthesis and recording quality check ops for apps-demo."""
import io
import math
import struct
import wave


def synth_wav(freq_hz: float) -> bytes:
    """Generate a short 0.25s 16-kHz mono PCM WAV tone."""
    sample_rate = 16000
    n_samples = sample_rate // 4
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        frames = bytearray()
        for i in range(n_samples):
            val = int(12000.0 * math.sin(2.0 * math.pi * freq_hz * i / sample_rate))
            frames.extend(struct.pack("<h", val))
        wf.writeframes(bytes(frames))
    return buf.getvalue()


def score_clip(audio: bytes) -> float:
    """Compute normalized RMS loudness of a PCM WAV clip."""
    with wave.open(io.BytesIO(audio), "rb") as wf:
        raw = wf.readframes(wf.getnframes())
    if len(raw) < 2:
        return 0.0
    samples = struct.unpack(f"<{len(raw) // 2}h", raw)
    sq = sum((s / 32768.0) ** 2 for s in samples)
    return math.sqrt(sq / len(samples))
