"""Audio data-prep ops for the demo_rl pipeline (stdlib-only, exact-typed)."""

from __future__ import annotations

import hashlib
import io
import math
import re
import struct
import wave
from collections.abc import Iterator

from ops._types import (
    Clip,
    Embedding,
    QcSummary,
    Quality,
    RawSourceRecord,
    VadClipRecord,
)

SAMPLE_RATE = 16_000

_PHRASES: tuple[str, ...] = (
    "Fieldgraph streams typed Arrow batches across distributed workers.",
    "Voice activity detection splits long recordings into clean utterances.",
    "Group relative policy optimization stabilizes online reward learning.",
    "Per cell caching avoids recomputing unchanged audio segments.",
    "Version tags freeze evaluation corpora for reproducible benchmarks.",
    "Dynamic cost batching balances variable length audio clips on GPU.",
)


def _digest_int(text: str) -> int:
    return int(hashlib.blake2b(text.encode("utf-8"), digest_size=8).hexdigest(), 16)


def make_wav_bytes(
    freq_hz: float,
    duration_s: float,
    noise_amp: float = 0.02,
    seed: int = 0,
) -> bytes:
    """Synthesize a valid 16kHz 16-bit mono PCM WAV with harmonic tone + light noise."""
    n_samples = max(1, int(SAMPLE_RATE * duration_s))
    state = (seed * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
    samples: list[int] = []
    pad_s = min(0.12, duration_s * 0.15)
    for i in range(n_samples):
        t = i / SAMPLE_RATE
        # Brief quiet noise-floor margins + smooth attack/release so SNR & VAD reflect real audio.
        if t < pad_s or t > duration_s - pad_s:
            env = 0.0
        else:
            voiced_t = t - pad_s
            voiced_dur = max(0.05, duration_s - 2.0 * pad_s)
            env = min(1.0, voiced_t / 0.03, max(0.0, (voiced_dur - voiced_t) / 0.03))
        tone = 0.55 * math.sin(2.0 * math.pi * freq_hz * t) + 0.20 * math.sin(
            2.0 * math.pi * (freq_hz * 1.5) * t
        )
        state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        noise = ((state >> 33) / float(1 << 30) - 1.0) * noise_amp
        val = max(-0.98, min(0.98, env * tone + noise))
        samples.append(int(val * 32767.0))
    return _encode_pcm16_wav(samples)


def _encode_pcm16_wav(samples: list[int]) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(SAMPLE_RATE)
        wf.writeframes(struct.pack(f"<{len(samples)}h", *samples))
    return buf.getvalue()


def _decode_pcm16_wav(audio: bytes) -> list[int]:
    with wave.open(io.BytesIO(audio), "rb") as wf:
        if (wf.getframerate(), wf.getsampwidth(), wf.getnchannels()) != (
            SAMPLE_RATE,
            2,
            1,
        ):
            raise ValueError("expected mono PCM16 audio at 16 kHz")
        frames = wf.readframes(wf.getnframes())
    count = len(frames) // 2
    return list(struct.unpack(f"<{count}h", frames))


def scrape_audio(
    query: str,
    max_clips: int = 3,
    query_id: str = "local",
) -> Iterator[RawSourceRecord]:
    """Simulate scraping audio streams for a search query, emitting valid 16kHz WAVs."""
    base = _digest_int(query)
    for idx in range(max_clips):
        spk = f"spk_{(base + idx) % 6:02d}"
        freq = 220.0 + ((base + idx * 53) % 260)
        duration_s = round(1.2 + 0.3 * (idx % 3), 2)
        noise_amp = 0.015 + 0.01 * (idx % 3)
        wav = make_wav_bytes(freq, duration_s, noise_amp=noise_amp, seed=base + idx)
        clip_id = f"raw_{query_id}_{idx:02d}"
        yield RawSourceRecord(
            id=clip_id,
            url=f"https://audio.example/corpus/{clip_id}.wav",
            speaker_id=spk,
            audio=wav,
            duration_s=duration_s,
            source_tag=query.split()[0].lower() if query.strip() else "general",
        )


def vad_segment(
    audio: bytes,
    speaker_id: str,
    source_id: str,
    min_duration_s: float = 0.4,
) -> Iterator[VadClipRecord]:
    """Split a PCM WAV into voiced utterances of at least `min_duration_s` seconds."""
    samples = _decode_pcm16_wav(audio)
    total_s = len(samples) / SAMPLE_RATE
    win = max(int(SAMPLE_RATE * min_duration_s), len(samples) // 2)
    if int(SAMPLE_RATE * min_duration_s) < 1:
        raise ValueError("segment must contain at least one sample")
    offset = 0
    seg_idx = 0
    while offset + int(SAMPLE_RATE * min_duration_s) <= len(samples):
        end = min(len(samples), offset + win)
        chunk = samples[offset:end]
        yield VadClipRecord(
            id=f"vad_{source_id}_{seg_idx:02d}",
            speaker_id=speaker_id,
            audio=_encode_pcm16_wav(chunk),
            duration_s=round(len(chunk) / SAMPLE_RATE, 3),
            start_s=round(offset / SAMPLE_RATE, 3),
            end_s=round(min(total_s, end / SAMPLE_RATE), 3),
        )
        offset = end
        seg_idx += 1


def compute_snr(audio: bytes) -> float:
    """Compute real frame-level RMS signal-to-noise ratio (dB) from 16kHz PCM WAV."""
    samples = _decode_pcm16_wav(audio)
    frame = 320  # 20ms frames
    if len(samples) < frame:
        return 0.0
    energies: list[float] = []
    for i in range(0, len(samples) - frame + 1, frame):
        seg = samples[i : i + frame]
        rms = math.sqrt(sum(s * s for s in seg) / frame)
        energies.append(rms)
    energies.sort()
    noise_rms = max(1.0, energies[max(0, len(energies) // 10)])
    signal_rms = max(noise_rms, energies[int(len(energies) * 0.9)])
    return round(20.0 * math.log10(signal_rms / noise_rms), 2)


def transcribe_teacher(
    audio: list[bytes], speaker_id: list[str]
) -> list[tuple[str, float]]:
    """Batched deterministic teacher ASR returning realistic transcript and CER per clip."""
    out: list[tuple[str, float]] = []
    for wav, spk in zip(audio, speaker_id, strict=True):
        h = _digest_int(f"{spk}:{len(wav)}:{wav[:32].hex()}")
        phrase = _PHRASES[h % len(_PHRASES)]
        cer = round(0.02 + ((h >> 8) % 12) * 0.01, 3)
        out.append((phrase, cer))
    return out


def normalize_text(text: str) -> str:
    """Lowercase, strip punctuation, and collapse whitespace."""
    cleaned = re.sub(r"[^a-z0-9\s]", " ", text.lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def embed_speaker(audio: bytes) -> Embedding:
    """Compute an 8-dim L2-normalized band-energy embedding from PCM samples."""
    samples = _decode_pcm16_wav(audio)
    if not samples:
        return Embedding([0.0] * 8)
    step = max(1, len(samples) // 8)
    raw: list[float] = []
    for b in range(8):
        seg = samples[b * step : (b + 1) * step]
        val = math.sqrt(sum(s * s for s in seg) / max(1, len(seg))) / 32768.0
        raw.append(val)
    norm = math.sqrt(sum(v * v for v in raw)) or 1.0
    return Embedding([round(v / norm, 5) for v in raw])


def speaker_quota_dedup(rows: Iterator[Clip], max_per_speaker: int) -> Iterator[Clip]:
    """The grouping key is restored automatically on each emitted row."""
    seen: set[str] = set()
    for row in rows:
        if len(seen) >= max_per_speaker:
            break
        if row.clean_text in seen:
            continue
        seen.add(row.clean_text)
        yield row


def summarize_qc(rows: Iterator[Quality]) -> QcSummary:
    count = 0
    snr = error = 0.0
    for row in rows:
        count += 1
        snr += row.snr_db
        error += row.cer
    return QcSummary(
        count, round(snr / max(count, 1), 2), round(error / max(count, 1), 4)
    )
