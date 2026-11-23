"""Phoneme posteriors of waveforms or audio files: wav2vec2 CTC log-probabilities, in batches on the device.

One row of log-probabilities over the model's phoneme vocabulary per 20 ms frame of 16 kHz audio.

Each item is normalized to zero mean and unit variance over its own samples before padding, on
the device, as the model's feature extractor does. The checkpoint's convolutional front end
normalizes each frame on its own (layer norm, not the group norm of the base models, which mixes
an item's padding into its statistics), has no padding of its own, and the encoder masks padded
frames, so padding changes no item's result; a model with a group-norm front end is refused.

A recording longer than `window_s` is recognized in windows of that length with `context_s` of
real audio on both sides, normalized with the whole recording's mean and variance, and the
windows' frames are joined: the stitching of the `transformers` ASR pipeline's `chunk_length_s`
and `stride_length_s`, the model having no long-form method of its own. Frame j of a window that
starts at a multiple of the model's stride is frame j of the recording shifted by that start.
"""

import json
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import torch

from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 16000


@dataclass(frozen=True)
class PhonemeConfig:
    device: str = "cuda"
    model: str = "facebook/wav2vec2-xlsr-53-espeak-cv-ft"
    revision: str = "2c733782da5604684829819a5eb744c193fe9398"
    # Padded audio per device call.
    batch_seconds: float = 400.0
    window_s: float = 90.0
    context_s: float = 5.0


@dataclass
class Posteriors:
    """One recording's posteriors; the benchmark's `PhonemePosteriors` field by field.

    `log_probs` (frames, tokens) float16 is the array `PhonemePosteriors.log_probs` stores as a
    file; `model` and `revision` are the config's.
    """

    status: str
    log_probs: np.ndarray | None = None
    blank: int | None = None
    vocabulary: list[str] | None = None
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


class FrontEnd(torch.nn.Module):
    """The checkpoint's convolutional front end with time as rows: each convolution is one matrix
    product over unfolded windows and its layer norm runs over the last dimension, without the
    transposes of `transformers`' channels-first layers (2.3 x faster on an RTX 5090)."""

    def __init__(self, layers):
        super().__init__()
        self.conv_layers = layers

    def forward(self, values):
        x = values[:, :, None]
        for layer in self.conv_layers:
            (kernel,), (stride,) = layer.conv.kernel_size, layer.conv.stride
            windows = x.unfold(1, kernel, stride).flatten(2)
            x = layer.activation(
                layer.layer_norm(
                    torch.nn.functional.linear(windows, layer.conv.weight.flatten(1), layer.conv.bias)
                )
            )
        # Channels first, as `Wav2Vec2Model` expects; it transposes back to this tensor without a copy.
        return x.transpose(1, 2)


class RecognizePhonemes:
    """Posteriors of a batch of waveforms `(samples, rate)` or audio file paths: one `Posteriors` each, in order."""

    def __init__(self, config: PhonemeConfig):
        self.config = config
        self.device = torch.device(config.device)
        self.dtype = torch.float16 if self.device.type == "cuda" else torch.float32
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())
        # Reads the next group of a call while the device runs the current one.
        self.reader = ThreadPoolExecutor(1)
        self.side = torch.cuda.Stream(self.device) if self.device.type == "cuda" else None
        self.model = None

    def load(self):
        from huggingface_hub import hf_hub_download
        from transformers import AutoModelForCTC

        self.install(AutoModelForCTC.from_pretrained(self.config.model, revision=self.config.revision))
        path = hf_hub_download(self.config.model, "vocab.json", revision=self.config.revision)
        ids = json.loads(Path(path).read_text())
        self.vocabulary = [token for token, _ in sorted(ids.items(), key=lambda item: item[1])]

    def install(self, model):
        if model.config.feat_extract_norm != "layer":
            raise ValueError("Padded batches need a wav2vec2 front end with layer norm")
        self.model = model.to(self.device, self.dtype).eval()
        model.wav2vec2.feature_extractor = FrontEnd(model.wav2vec2.feature_extractor.conv_layers)
        self.blank = model.config.pad_token_id
        self.layers = list(zip(model.config.conv_kernel, model.config.conv_stride, strict=True))
        self.stride = math.prod(stride for _, stride in self.layers)

    def frames(self, samples: int) -> int:
        for kernel, stride in self.layers:
            samples = (samples - kernel) // stride + 1
        return max(samples, 0)

    @torch.inference_mode()
    def __call__(self, items: list[Waveform | str | Path]) -> list[Posteriors]:
        if self.model is None:
            self.load()
        output, sources = [None] * len(items), {}
        for i, source in enumerate(self.pool.map(open_source, items)):
            if isinstance(source, Exception):
                output[i] = Posteriors("error", error=str(source))
            elif not self.frames(self.resampler.frames(source)):
                output[i] = Posteriors("error", error="Audio is shorter than one frame")
            else:
                sources[i] = source
        window = max(1, round(self.config.window_s * RATE / self.stride)) * self.stride
        short = [i for i, source in sources.items() if self.resampler.frames(source) <= window]
        limit = int(self.config.batch_seconds * RATE)
        groups = [
            [(i, sources[i]) for i in (short[j] for j in group)]
            for group in batches([self.resampler.frames(sources[i]) for i in short], limit)
        ]
        pending = self.reader.submit(self.read, groups[0]) if groups else None
        for k, group in enumerate(groups):
            audio, total, failed, done = pending.result()
            if done is not None:
                main = torch.cuda.current_stream(self.device)
                main.wait_event(done)
                audio.record_stream(main)
                total.record_stream(main)
            if k + 1 < len(groups):
                pending = self.reader.submit(self.read, groups[k + 1])
            rows = [i for i, _ in group]
            inside = torch.arange(audio.shape[1], device=self.device) < total[:, None]
            mean = audio.sum(1, keepdim=True) / total[:, None]
            variance = ((audio - mean).square() * inside).sum(1, keepdim=True) / total[:, None]
            log_probs = self.log_probs(audio, inside, mean, variance).cpu().numpy()
            for row, (i, samples) in enumerate(zip(rows, total.tolist(), strict=True)):
                output[i] = (
                    Posteriors("error", error=failed[row])
                    if row in failed
                    else self.result(log_probs[row, : self.frames(samples)].copy())
                )
        for i in [i for i in sources if i not in set(short)]:
            output[i] = self.windowed(sources[i], window)
        return output

    def read(self, group):
        """The whole audio of each `(item, source)`, resampled on a side stream: (audio, lengths, failed, done)."""
        ranges = [(source, 0, self.resampler.frames(source)) for _, source in group]
        if self.side is None:
            return *self.resampler(ranges, self.pool), None
        with torch.cuda.stream(self.side):
            audio, total, failed = self.resampler(ranges, self.pool)
            done = torch.cuda.Event()
            done.record()
        return audio, total, failed, done

    def result(self, log_probs) -> Posteriors:
        return Posteriors("ok", log_probs, self.blank, self.vocabulary)

    def log_probs(self, audio, inside, mean, variance):
        """Half-precision log-probabilities (batch, frames, tokens) of zero-padded audio (batch, samples)."""
        values = ((audio - mean) / (variance + 1e-7).sqrt() * inside).to(self.dtype)
        mask = None if bool(inside.all()) else inside.long()
        return self.model(values, attention_mask=mask).logits.float().log_softmax(-1).half()

    def windowed(self, source, window: int) -> Posteriors:
        total = self.resampler.frames(source)
        size, context = window // self.stride, max(1, round(self.config.context_s * RATE / self.stride))
        span = window + 2 * context * self.stride
        per = max(1, int(self.config.batch_seconds * RATE) // span)
        pieces = [(start, min(total, start + span)) for start in range(0, total, span)]
        sums, square = torch.zeros((), dtype=torch.float64, device=self.device), 0.0
        for start in range(0, len(pieces), per):
            audio, _, failed = self.resampler(
                [(source, a, b) for a, b in pieces[start : start + per]], self.pool
            )
            if failed:
                return Posteriors("error", error=next(iter(failed.values())))
            sums, square = sums + audio.double().sum(), square + audio.double().square().sum()
        mean = sums / total
        variance = (square / total - mean.square()).float()
        mean, frames, output = mean.float(), self.frames(total), []
        windows = range(-(-frames // size))
        for start in range(0, len(windows), per):
            part = windows[start : start + per]
            first = [max(0, k * size - context) for k in part]
            ranges = [
                (source, a * self.stride, min(total, ((k + 1) * size + context) * self.stride))
                for k, a in zip(part, first, strict=True)
            ]
            audio, lengths, failed = self.resampler(ranges, self.pool)
            if failed:
                return Posteriors("error", error=next(iter(failed.values())))
            inside = torch.arange(audio.shape[1], device=self.device) < lengths[:, None]
            log_probs = self.log_probs(audio, inside, mean, variance)
            for row, (k, a) in enumerate(zip(part, first, strict=True)):
                keep = k * size - a
                output.append(log_probs[row, keep : keep + min(size, frames - k * size)])
        return self.result(torch.cat(output).cpu().numpy())
