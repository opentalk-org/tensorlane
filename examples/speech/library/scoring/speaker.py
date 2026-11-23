"""WeSpeaker ResNet34-LM speaker embeddings of waveforms or audio files, in batches on the device.

Per recording: one unit embedding of the whole recording, and one per 3 s window every second.
A recording longer than `whole_s` has no single pass: its embedding is the normalized mean of its
window embeddings, and its windows are computed a batch at a time.

Features are Kaldi fbanks computed on the device for the whole batch. A frame depends only on its
own 25 ms, so a window's features are a slice of its recording's. The network is WeSpeaker's
ResNet34 with the weights of the repository's `avg_model`, the checkpoint its ONNX export was made
from. Every convolution reads zeros past an item's last frame, as it does at the end of an
unpadded item, and the pooling counts only the item's frames, so padding changes no item's result.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F

from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE, FRAME, SHIFT, FFT, BINS = 16000, 400, 160, 512, 80
# Shorter audio is padded with silence to half a second.
SHORTEST = 8000
WINDOW, STEP = 3 * RATE, RATE
WINDOW_FRAMES, STEP_FRAMES = (WINDOW - FRAME) // SHIFT + 1, STEP // SHIFT


@dataclass(frozen=True)
class SpeakerConfig:
    device: str = "cuda"
    model: str = "Wespeaker/wespeaker-voxceleb-resnet34-LM"
    revision: str = "f0c48c298fd835726c27956a5d617bad7115627e"
    # Padded audio per device call.
    batch_seconds: float = 1200.0
    whole_s: float = 90.0


@dataclass
class Speaker:
    """One recording's embeddings; the benchmark's `SpeakerEmbeddings` field by field.

    Row i of `windows` with `window_starts_s[i]` is a `WindowEmbedding`. The benchmark's
    `reference` is the `embedding` of the reference recording, scored as one more item.
    """

    status: str
    embedding: np.ndarray | None = None
    window_starts_s: np.ndarray | None = None
    windows: np.ndarray | None = None
    error: str | None = None


class Block(nn.Module):
    def __init__(self, inputs, outputs, stride):
        super().__init__()
        self.conv1 = nn.Conv2d(inputs, outputs, 3, stride, 1)
        self.conv2 = nn.Conv2d(outputs, outputs, 3, 1, 1)
        self.shortcut = nn.Conv2d(inputs, outputs, 1, stride) if stride != 1 or inputs != outputs else None


class ResNet34(nn.Module):
    """WeSpeaker's ResNet34 (32 base channels, statistics pooling, 256 dimensions), batch norms folded."""

    def __init__(self):
        super().__init__()
        self.conv1 = nn.Conv2d(1, 32, 3, 1, 1)
        self.blocks = nn.ModuleList()
        inputs = 32
        for outputs, count, stride in ((32, 3, 1), (64, 4, 2), (128, 6, 2), (256, 3, 2)):
            for i in range(count):
                self.blocks.append(Block(inputs, outputs, stride if i == 0 else 1))
                inputs = outputs
        self.seg_1 = nn.Linear(2 * 256 * BINS // 8, 256)

    def load(self, state):
        """Weights from WeSpeaker's state dict, each batch norm folded into the convolution before it."""

        def fold(conv, weight, norm):
            scale = state[norm + ".weight"] / (state[norm + ".running_var"] + 1e-5).sqrt()
            conv.weight.copy_(state[weight] * scale[:, None, None, None])
            conv.bias.copy_(state[norm + ".bias"] - state[norm + ".running_mean"] * scale)

        with torch.no_grad():
            fold(self.conv1, "conv1.weight", "bn1")
            layers = [(layer, i) for layer, count in enumerate((3, 4, 6, 3), 1) for i in range(count)]
            for block, (layer, i) in zip(self.blocks, layers, strict=True):
                name = f"layer{layer}.{i}."
                fold(block.conv1, name + "conv1.weight", name + "bn1")
                fold(block.conv2, name + "conv2.weight", name + "bn2")
                if block.shortcut is not None:
                    fold(block.shortcut, name + "shortcut.0.weight", name + "shortcut.1")
            self.seg_1.weight.copy_(state["seg_1.weight"])
            self.seg_1.bias.copy_(state["seg_1.bias"])

    def forward(self, features, lengths: list[int]):
        """Mean-normalized fbanks (batch, 80, frames), zero past each item's length -> (batch, 256)."""
        padded = min(lengths) < features.shape[-1]
        length = torch.tensor(lengths, device=features.device)

        def hide(x):
            if not padded:
                return x
            return x * (torch.arange(x.shape[-1], device=x.device) < length[:, None])[:, None, None]

        x = hide(self.conv1(features[:, None]).relu_())
        for block in self.blocks:
            if block.conv1.stride[0] == 2:
                length = (length - 1) // 2 + 1
            shortcut = x if block.shortcut is None else block.shortcut(x)
            x = hide((block.conv2(hide(block.conv1(x).relu_())) + shortcut).relu_())
        x = x.flatten(1, 2).float()
        if padded:
            mean = x.sum(-1) / length[:, None]
            inside = torch.arange(x.shape[-1], device=x.device) < length[:, None]
            deviation = (x - mean[..., None]).square() * inside[:, None]
            variance = deviation.sum(-1) / (length[:, None] - 1)
        else:
            mean, variance = x.mean(-1), x.var(-1)
        return self.seg_1(torch.cat([mean, (variance + 1e-7).sqrt()], 1))


def batches(lengths: list[int], limit: int) -> list[list[int]]:
    """Indices grouped longest first; a group padded to its longest item holds at most `limit` samples."""
    groups = []
    for i in sorted(range(len(lengths)), key=lambda i: -lengths[i]):
        if groups and (len(groups[-1]) + 1) * lengths[groups[-1][0]] <= limit:
            groups[-1].append(i)
        else:
            groups.append([i])
    return groups


class EmbedSpeaker:
    """Embeddings of a batch of waveforms `(samples, rate)` or audio file paths: one `Speaker` each, in order."""

    def __init__(self, config: SpeakerConfig):
        import torchaudio

        self.config = config
        self.device = torch.device(config.device)
        self.dtype = torch.float16 if self.device.type == "cuda" else torch.float32
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())
        self.taper = torch.hamming_window(FRAME, periodic=False, alpha=0.54, beta=0.46, device=self.device)
        banks, _ = torchaudio.compliance.kaldi.get_mel_banks(BINS, FFT, RATE, 20.0, 0.0, 100.0, -500.0, 1.0)
        self.banks = F.pad(banks, (0, 1)).T.contiguous().to(self.device)
        self.network = None

    def load(self):
        from huggingface_hub import hf_hub_download

        path = hf_hub_download(self.config.model, "avg_model", revision=self.config.revision)
        network = ResNet34()
        network.load(torch.load(path, map_location="cpu", weights_only=True))
        self.network = network.to(self.device, self.dtype, memory_format=torch.channels_last).eval()
        # The statistics and the embedding layer stay in single precision.
        self.network.seg_1.float()

    @torch.inference_mode()
    def __call__(self, items: list[Waveform | str | Path]) -> list[Speaker]:
        if self.network is None:
            self.load()
        output, sources = [None] * len(items), {}
        for i, source in enumerate(self.pool.map(open_source, items)):
            if isinstance(source, Exception):
                output[i] = Speaker("error", error=str(source))
            else:
                sources[i] = source
        short = [i for i, s in sources.items() if self.resampler.frames(s) <= self.config.whole_s * RATE]
        limit = int(self.config.batch_seconds * RATE)
        for group in batches([self.resampler.frames(sources[i]) for i in short], limit):
            rows = [short[j] for j in group]
            for i, result in zip(rows, self.whole([sources[i] for i in rows]), strict=True):
                output[i] = result
        for i in [i for i in sources if i not in set(short)]:
            output[i] = self.windowed(sources[i])
        return output

    def fbank(self, audio):
        """Kaldi fbanks of waveforms (batch, samples) in [-1, 1]: (batch, frames, 80)."""
        frames = audio.unfold(1, FRAME, SHIFT) * 32768
        frames = frames - frames.mean(-1, keepdim=True)
        frames = frames - 0.97 * F.pad(frames, (1, 0), mode="replicate")[..., :-1]
        spectrum = torch.view_as_real(torch.fft.rfft(frames * self.taper, FFT)).square().sum(-1)
        return (spectrum @ self.banks).clamp_min(torch.finfo(torch.float32).eps).log()

    def embed(self, features, lengths: list[int]):
        """Unit embeddings (batch, 256) and which of them are valid."""
        vectors = self.network(features.to(self.dtype), lengths)
        norms = vectors.norm(dim=1, keepdim=True)
        return vectors / norms, vectors.isfinite().all(1) & (norms[:, 0] >= 1e-8)

    def window_embeddings(self, features, counts):
        """Embeddings of the first `counts[i]` windows of each row of fbanks (batch, frames, 80)."""
        pieces = features.unfold(1, WINDOW_FRAMES, STEP_FRAMES)
        pieces = pieces[torch.arange(pieces.shape[1], device=self.device) < counts[:, None]]
        pieces = pieces - pieces.mean(-1, keepdim=True)
        per = max(1, int(self.config.batch_seconds * RATE) // WINDOW)
        results = [self.embed(part, [WINDOW_FRAMES] * len(part)) for part in pieces.split(per)]
        return torch.cat([vectors for vectors, _ in results]), torch.cat([valid for _, valid in results])

    def whole(self, sources) -> list[Speaker]:
        lengths = [self.resampler.frames(source) for source in sources]
        ranges = [(source, 0, length) for source, length in zip(sources, lengths, strict=True)]
        audio, total, failed = self.resampler(ranges, self.pool)
        features = self.fbank(F.pad(audio, (0, max(0, SHORTEST - audio.shape[1]))))
        frames = (total.clamp_min(SHORTEST) - FRAME) // SHIFT + 1
        inside = (torch.arange(features.shape[1], device=self.device) < frames[:, None])[..., None]
        mean = (features * inside).sum(1, keepdim=True) / frames[:, None, None]
        vectors, valid = self.embed(((features - mean) * inside).transpose(1, 2), frames.tolist())
        counts = ((total - WINDOW) // STEP + 1).clamp_min(0)
        if int(counts.max()):
            windows, fine = self.window_embeddings(features, counts)
            vectors, valid = torch.cat([vectors, windows]), torch.cat([valid, fine])
        vectors, valid, counts = vectors.cpu().numpy(), valid.cpu().numpy(), counts.tolist()
        output, start = [], len(sources)
        for i, count in enumerate(counts):
            rows = slice(start, start + count)
            start += count
            if i in failed:
                output.append(Speaker("error", error=failed[i]))
            elif not (valid[i] and valid[rows].all()):
                output.append(Speaker("error", error="Invalid WeSpeaker embedding"))
            else:
                output.append(Speaker("ok", vectors[i], np.arange(count) * (STEP / RATE), vectors[rows]))
        return output

    def windowed(self, source) -> Speaker:
        count = (self.resampler.frames(source) - WINDOW) // STEP + 1
        per = max(1, int(self.config.batch_seconds * RATE) // WINDOW)
        windows = []
        for start in range(0, count, per):
            stop = min(count, start + per)
            audio, _, failed = self.resampler([(source, start * STEP, (stop - 1) * STEP + WINDOW)], self.pool)
            if failed:
                return Speaker("error", error=failed[0])
            vectors, valid = self.window_embeddings(
                self.fbank(audio), torch.tensor([stop - start], device=self.device)
            )
            if not bool(valid.all()):
                return Speaker("error", error="Invalid WeSpeaker embedding")
            windows.append(vectors)
        windows = torch.cat(windows)
        embedding = F.normalize(windows.mean(0), dim=0)
        return Speaker("ok", embedding.cpu().numpy(), np.arange(count) * (STEP / RATE), windows.cpu().numpy())
