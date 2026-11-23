"""SpeechBrain ECAPA-TDNN models of waveforms or audio files, in batches on the device: speaker
embeddings (VoxCeleb) and spoken-language posteriors (VoxLingua107).

A batch holds recordings of similar length, zero padded; SpeechBrain's relative lengths keep the
padding out of the features' normalization and out of the pooling. Speaker embeddings come for the
whole recording and for its 3 s windows every 1.5 s, which run as one batch of equal windows.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 16000
WINDOW, STEP = 3 * RATE, 3 * RATE // 2
SHORTEST = RATE // 4


@dataclass(frozen=True)
class EcapaConfig:
    device: str = "cuda"
    model: str = "speechbrain/spkrec-ecapa-voxceleb"
    revision: str = "0f99f2d0ebe89ac095bcc5903c4dd8f72b367286"
    # Padded audio per device call.
    batch_seconds: float = 600.0


SPEAKER = EcapaConfig()
LANGUAGE = EcapaConfig(
    model="speechbrain/lang-id-voxlingua107-ecapa", revision="0253049ae131d6a4be1c4f0d8b0ff483a0f8c8e9"
)


@dataclass
class Embeddings:
    """One recording's unit speaker embeddings: the whole and one row per window, starting at `window_starts_s`."""

    status: str
    embedding: np.ndarray | None = None
    window_starts_s: np.ndarray | None = None
    windows: np.ndarray | None = None
    error: str | None = None


@dataclass
class Languages:
    """One recording's log posterior of every language, by ISO code."""

    status: str
    log_probabilities: dict[str, float] | None = None
    error: str | None = None


def batches(lengths: list[int], limit: int) -> list[list[int]]:
    """Indices grouped longest first; a group padded to its longest item holds at most `limit` samples."""
    groups = []
    for i in sorted(range(len(lengths)), key=lambda i: -lengths[i]):
        if groups and (len(groups[-1]) + 1) * lengths[groups[-1][0]] <= limit:
            groups[-1].append(i)
        else:
            groups.append([i])
    return groups


class Ecapa:
    def __init__(self, config: EcapaConfig):
        from huggingface_hub import snapshot_download
        from speechbrain.inference.classifiers import EncoderClassifier

        self.config = config
        path = snapshot_download(config.model, revision=config.revision)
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

    def groups(self, sources):
        """(rows, audio (batch, samples) padded to SHORTEST, relative lengths, failed rows) per device call."""
        keys = list(sources)
        lengths = [max(SHORTEST, self.resampler.frames(sources[i])) for i in keys]
        for group in batches(lengths, self.limit):
            rows = [keys[j] for j in group]
            audio, total, failed = self.resampler(
                [(sources[i], 0, lengths[j]) for i, j in zip(rows, group, strict=True)], self.pool
            )
            yield rows, audio, total.float() / audio.shape[1], {rows[r]: e for r, e in failed.items()}


class EmbedEcapa(Ecapa):
    def __call__(self, items: list[Waveform | str | Path]) -> list[Embeddings]:
        import torch

        sources, errors = self.read(items)
        output = [Embeddings("error", error=errors[i]) if i in errors else None for i in range(len(items))]
        with torch.inference_mode():
            for rows, audio, relative, failed in self.groups(sources):
                whole = self.unit(self.model.encode_batch(audio, relative))
                counts = ((relative * audio.shape[1] - WINDOW) // STEP + 1).clamp_min(0).long()
                pieces = audio.unfold(1, WINDOW, STEP) if audio.shape[1] >= WINDOW else audio[:, :0, None]
                pieces = pieces[torch.arange(pieces.shape[1], device=audio.device) < counts[:, None]]
                per = max(1, self.limit // WINDOW)
                windows = (
                    [self.unit(self.model.encode_batch(part)) for part in pieces.split(per)]
                    if len(pieces)
                    else []
                )
                windows = (
                    torch.cat(windows).cpu().numpy() if windows else np.zeros((0, whole.shape[1]), np.float32)
                )
                whole, start = whole.cpu().numpy(), 0
                for row, i in enumerate(rows):
                    count = int(counts[row])
                    if i in failed:
                        output[i] = Embeddings("error", error=failed[i])
                    else:
                        output[i] = Embeddings(
                            "ok", whole[row], np.arange(count) * (STEP / RATE), windows[start : start + count]
                        )
                    start += count
        return output

    @staticmethod
    def unit(vectors):
        vectors = vectors[:, 0].float()
        return vectors / vectors.norm(dim=1, keepdim=True).clamp_min(1e-8)


class IdentifyLanguage(Ecapa):
    def __init__(self, config: EcapaConfig = LANGUAGE):
        super().__init__(config)
        labels = self.model.hparams.label_encoder
        self.codes = [labels.ind2lab[i].split(":")[0].strip() for i in range(len(labels.ind2lab))]

    def __call__(self, items: list[Waveform | str | Path]) -> list[Languages]:
        import torch

        sources, errors = self.read(items)
        output = [Languages("error", error=errors[i]) if i in errors else None for i in range(len(items))]
        with torch.inference_mode():
            for rows, audio, relative, failed in self.groups(sources):
                scores = self.model.classify_batch(audio, relative)[0].float()
                posteriors = scores.log_softmax(1).cpu().numpy()
                for row, i in enumerate(rows):
                    output[i] = (
                        Languages("error", error=failed[i])
                        if i in failed
                        else Languages("ok", dict(zip(self.codes, posteriors[row].tolist(), strict=True)))
                    )
        return output
