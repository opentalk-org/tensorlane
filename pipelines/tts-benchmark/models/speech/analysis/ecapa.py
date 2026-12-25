"""ECAPA embeddings from three-second windows, pooled across the recording.

SpeechBrain's frontend mixes padding into boundary features on unequal inputs.
Use overlapping fixed windows including the tail, repeating short clips to fill
one window. Windows from different speakers share a real encoder call.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .assets import hub
from .arrays import embeddings
from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 16000
WINDOW, STEP = 3 * RATE, 3 * RATE // 2


@dataclass(frozen=True)
class EcapaConfig:
    device: str = "cuda"
    model: str = "speechbrain/spkrec-ecapa-voxceleb"
    revision: str = "0f99f2d0ebe89ac095bcc5903c4dd8f72b367286"
    # Padded audio per device call.
    batch_seconds: float = 600.0


@dataclass
class Embeddings:
    """One recording's unit speaker embeddings: the whole and one row per window, starting at `window_starts_s`."""

    status: str
    embedding: np.ndarray | None = None
    window_starts_s: np.ndarray | None = None
    windows: np.ndarray | None = None
    error: str | None = None


class ECAPA:
    def __init__(self, device: str = "cpu"):
        config = EcapaConfig(device=device)
        from huggingface_hub import snapshot_download
        from speechbrain.inference.classifiers import EncoderClassifier

        self.config = config
        path = snapshot_download(config.model, revision=config.revision, **hub())
        self.model = EncoderClassifier.from_hparams(
            source=path, savedir=path, run_opts={"device": config.device}
        )
        self.model.eval()
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())
        self.limit = int(config.batch_seconds * RATE)

    def read(self, items):
        """{index: Source} of the items that open, and {index: error} of the others."""
        sources, errors = {}, {}
        for i, source in enumerate(self.pool.map(open_source, items)):
            if isinstance(source, Exception):
                errors[i] = str(source)
            else:
                sources[i] = source
        return sources, errors

    def __call__(self, audio: list[bytes | None]) -> list[tuple[list[float], bytes]]:
        return embeddings(self.predict, audio)

    def predict(self, items: list[Waveform | str | Path]) -> list[Embeddings]:
        import torch

        sources, errors = self.read(items)
        windows = []
        for i, source in sources.items():
            n = self.resampler.frames(source)
            if n < 1:
                errors[i] = "empty recording"
                continue
            starts = list(range(0, max(0, n - WINDOW) + 1, STEP))
            if starts[-1] + WINDOW < n:
                starts.append(n - WINDOW)
            windows.extend((i, start, min(n, start + WINDOW)) for start in starts)
        results = [[] for _ in items]
        per = max(1, self.limit // WINDOW)
        with torch.inference_mode():
            for offset in range(0, len(windows), per):
                batch = windows[offset : offset + per]
                x, lengths, failed = self.resampler([(sources[i], a, b) for i, a, b in batch], self.pool)
                positions = torch.arange(WINDOW, device=x.device)[None, :] % lengths[:, None]
                audio = x.gather(1, positions)
                vectors = self.unit(self.model.encode_batch(audio)).cpu().numpy()
                for j, (i, start, _) in enumerate(batch):
                    if j in failed:
                        errors[i] = failed[j]
                    results[i].append((start / RATE, vectors[j]))
        output = []
        for i, parts in enumerate(results):
            if i in errors:
                output.append(Embeddings("error", error=errors[i]))
                continue
            starts, vectors = zip(*parts, strict=True)
            mean = np.mean(vectors, axis=0)
            norm = np.linalg.norm(mean)
            if not np.isfinite(norm) or norm == 0:
                output.append(Embeddings("error", error="invalid ECAPA embedding"))
            else:
                output.append(Embeddings("ok", mean / norm, np.asarray(starts), np.stack(vectors)))
        return output

    @staticmethod
    def unit(vectors):
        vectors = vectors[:, 0].float()
        return vectors / vectors.norm(dim=1, keepdim=True).clamp_min(1e-8)
