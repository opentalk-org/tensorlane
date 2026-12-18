"""Silero VAD speech probabilities of waveforms or audio files, many recordings per pass of the model.

Silero VAD reads 512 samples at 16 kHz per step and carries a state from step to step. The batch
holds one row per recording, sorted by length so that rows of one pass have similar lengths, and
steps through the longest; a row's steps past its own end are dropped.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .arrays import checked
from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE, CHUNK = 16000, 512
HOP_S = CHUNK / RATE


@dataclass(frozen=True)
class VadConfig:
    device: str = "cuda"
    # Recordings per pass of the model.
    batch: int = 256


@dataclass
class Activity:
    """One speech probability per HOP_S step."""

    status: str
    speech: np.ndarray | None = None
    error: str | None = None


class Silero:
    def __init__(self, device: str = "cpu"):
        config = VadConfig(device=device)
        from silero_vad import load_silero_vad

        self.config = config
        self.model = load_silero_vad().to(config.device).eval()
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())

    def __call__(self, audio: list[bytes]) -> list[tuple[float, list[float]]]:
        return [(HOP_S, r.speech.tolist()) for r in checked(audio, self.predict(audio))]

    def predict(self, items: list[Waveform | str | Path]) -> list[Activity]:
        import torch

        output, sources = [None] * len(items), {}
        for i, source in enumerate(self.pool.map(open_source, items)):
            if isinstance(source, Exception):
                output[i] = Activity("error", error=str(source))
            else:
                sources[i] = source
        order = sorted(sources, key=lambda i: self.resampler.frames(sources[i]))
        for first in range(0, len(order), self.config.batch):
            rows = order[first : first + self.config.batch]
            lengths = [self.resampler.frames(sources[i]) for i in rows]
            audio, _, failed = self.resampler(
                [(sources[i], 0, n) for i, n in zip(rows, lengths, strict=True)],
                self.pool,
            )
            steps = -(-max(lengths) // CHUNK)
            audio = torch.nn.functional.pad(audio, (0, steps * CHUNK - audio.shape[1]))
            self.model.reset_states()
            # The optimizing executor compiles fused kernels with nvrtc, which cannot find its builtins in a uv env.
            with torch.inference_mode(), torch.jit.optimized_execution(False):
                probs = (
                    torch.stack(
                        [self.model(audio[:, s * CHUNK : (s + 1) * CHUNK], RATE)[:, 0] for s in range(steps)],
                        1,
                    )
                    .cpu()
                    .numpy()
                )
            for row, (i, length) in enumerate(zip(rows, lengths, strict=True)):
                if row in failed:
                    output[i] = Activity("error", error=failed[row])
                else:
                    output[i] = Activity("ok", probs[row, : -(-length // CHUNK)].astype(np.float32))
        return output
