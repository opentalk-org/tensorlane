"""Inputs of the scoring nodes: waveforms or audio files, read by range and resampled on the GPU.

A node plans its windows in samples of the model's rate and asks `Resampler` for those ranges. Each
range is computed from the source samples it depends on, so a recording of any length costs the
memory of one batch of windows, and a window holds the same samples as a cut of the whole
recording resampled at once.
"""

import math
import os
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from ...common.batching import packs

Waveform = tuple[np.ndarray, int] | bytes
"""Mono float samples with a sample rate, or encoded audio bytes."""


READERS = 8
"""Most threads that read audio files: more contend for the GIL (measured, 64 WAVs on 31 CPUs: 0.34 ms
per file with 8 threads, 0.51 with 31)."""

# Bound both a dense conv1d kernel and the number of taps gathered in one tile.
_DENSE_TAPS = 1 << 18
_TILE_TAPS = 1 << 20


def cpu_quota() -> int:
    """Threads for a pool that reads audio: the CPUs this process may use (the cgroup quota, v2 or v1, when
    one is set, else its affinity mask), at most `READERS`."""
    return min(READERS, _cpus())


def _cpus() -> int:
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
    group = Path("/sys/fs/cgroup")
    try:
        if (group / "cpu.max").is_file():
            quota, period = (group / "cpu.max").read_text().split()
        else:
            quota = (group / "cpu/cpu.cfs_quota_us").read_text().strip()
            period = (group / "cpu/cpu.cfs_period_us").read_text()
    except (OSError, ValueError):
        return cpus
    if quota in ("max", "-1"):
        return cpus
    return max(1, min(cpus, math.ceil(int(quota) / int(period))))


@dataclass
class Source:
    """One input: its rate and length, and its samples in memory or in a file."""

    rate: int
    frames: int
    samples: np.ndarray | None = None
    path: str | None = None

    def read(self, start: int, stop: int, out: np.ndarray | None = None) -> np.ndarray:
        """Samples [start, stop) as mono float32, zeros outside the recording, written into `out` if given."""
        first, last = max(start, 0), min(stop, self.frames)
        if out is None:
            out = np.empty(stop - start, np.float32)
        out[: max(first - start, 0)] = 0
        out[max(last - start, 0) :] = 0
        if first >= last:
            return out
        inside = out[first - start : last - start]
        if self.samples is not None:
            inside[:] = self.samples[first:last]
            return out
        import soundfile as sf

        with sf.SoundFile(self.path) as file:
            file.seek(first)
            if file.channels == 1:
                read = file.read(last - first, dtype="float32", out=inside)
            else:
                read = file.read(last - first, dtype="float32", always_2d=True).mean(axis=1)
                inside[: len(read)] = read
        if len(read) != last - first:
            raise ValueError("Audio file is shorter than its header says")
        return out


def open_source(item) -> Source | Exception:
    """A `Source` of a waveform `(samples, rate)` or of an audio file path, or why there is none."""
    try:
        return _open(item)
    except (OSError, ValueError, TypeError, RuntimeError) as error:
        return error


def _open(item):
    if isinstance(item, bytes):
        from ...audio.wav import decode_wav_bytes

        item = decode_wav_bytes(item)
    if isinstance(item, str | Path):
        import soundfile as sf

        info = sf.info(str(item))
        source = Source(info.samplerate, info.frames, path=str(item))
    else:
        samples, rate = item
        samples = np.asarray(samples)
        if samples.ndim != 1:
            raise ValueError("Waveform must be mono: one dimension")
        if not isinstance(rate, int) or rate <= 0:
            raise ValueError("Sample rate must be a positive integer")
        source = Source(rate, len(samples), samples=np.ascontiguousarray(samples, dtype=np.float32))
    if not source.frames:
        raise ValueError("Audio is empty")
    return source


class Resampler:
    """`scipy.signal.resample_poly` (its default Kaiser filter) for batches of ranges, on a device."""

    def __init__(self, rate: int, device: str):
        self.rate, self.device, self.kernels, self.buffer = rate, device, {}, None

    def ratio(self, source_rate: int) -> tuple[int, int]:
        factor = math.gcd(self.rate, source_rate)
        return self.rate // factor, source_rate // factor

    def frames(self, source: Source) -> int:
        """Length of the whole source at the target rate."""
        up, down = self.ratio(source.rate)
        return -(-source.frames * up // down)

    def partition(
        self, sources: dict[int, Source], window: int, budget: int
    ) -> tuple[list[list[int]], list[int]]:
        """Pack whole recordings by padded sample count. Longer ones need overlapping windows."""
        short, lengths, long = [], [], []
        for i, source in sources.items():
            n = self.frames(source)
            if n > window:
                long.append(i)
            else:
                short.append(i)
                lengths.append(n)
        groups = [[short[j] for j in group] for group in packs(lengths, max(1, len(short)), budget)]
        return groups, long

    def kernel(self, up: int, down: int):
        """Kaiser taps by phase. Large coprime ratios store just the nonzero support."""
        import torch

        if (up, down) not in self.kernels:
            half = 10 * max(up, down)
            cutoff = 1 / max(up, down)
            taps = torch.arange(-half, half + 1, dtype=torch.float64)
            filter_ = cutoff * torch.special.sinc(cutoff * taps)
            filter_ *= torch.kaiser_window(2 * half + 1, periodic=False, beta=5.0, dtype=torch.float64)
            filter_ *= up / filter_.sum()
            first, last = -(half // up), ((up - 1) * down + half) // up
            compact = up * (last - first + 1) > _DENSE_TAPS
            if compact:
                # Center each filter at its input sample. Only the fractional phase
                # remains, so storage scales with max(up, down) even for 44101 Hz.
                last = (half + up - 1) // up
            phases = torch.arange(up) if compact else torch.arange(up) * down
            index = phases[:, None] + half - torch.arange(first, last + 1)[None, :] * up
            inside = (index >= 0) & (index <= 2 * half)
            kernels = torch.where(inside, filter_[index.clamp(0, 2 * half)], 0.0)
            if len(self.kernels) >= 8:
                del self.kernels[next(iter(self.kernels))]
            self.kernels[up, down] = kernels.float().to(self.device), first, compact
        return self.kernels[up, down]

    def __call__(self, ranges: list[tuple[Source, int, int]], pool):
        """Samples [start, stop) at the target rate of each source, read in the threads of `pool`.

        Returns (batch x longest, zero padded), the lengths, and {row: error} of the rows that could
        not be read or hold nonfinite samples; those rows are silence.
        """
        import torch

        lengths = [stop - start for _, start, stop in ranges]
        output = torch.zeros(len(ranges), max(lengths), device=self.device)
        groups, spans = {}, [None] * len(ranges)
        for row, (source, start, stop) in enumerate(ranges):
            up, down = self.ratio(source.rate)
            groups.setdefault((up, down), []).append(row)
            if up == down:
                spans[row] = start, stop, 0
            else:
                kernels, first, compact = self.kernel(up, down)
                if compact:
                    begin, phase = divmod(start * down, up)
                    end = (stop - 1) * down // up
                    spans[row] = begin + first, end + first + kernels.shape[1], phase
                    continue
                block, blocks = start // up, -(-stop // up) - start // up
                begin = block * down + first
                spans[row] = (
                    begin,
                    begin + (blocks - 1) * down + kernels.shape[-1],
                    start - block * up,
                )
        # All source samples of the call go to the device in one copy from one pinned buffer.
        sizes = np.array([stop - start for start, stop, _ in spans])
        offsets = np.concatenate([[0], np.cumsum(sizes)])
        host = self.host(int(offsets[-1]))
        views = [host.numpy()[offsets[row] : offsets[row + 1]] for row in range(len(ranges))]
        errors = list(
            pool.map(
                lambda row: _read(ranges[row][0], spans[row][0], spans[row][1], views[row]),
                range(len(ranges)),
            )
        )
        flat = host[: offsets[-1]].to(self.device, non_blocking=True)
        failed = {row: str(error) for row, error in enumerate(errors) if error is not None}
        for (up, down), rows in groups.items():
            steps = torch.arange(int(sizes[rows].max()), device=self.device)
            starts = torch.from_numpy(offsets[rows]).to(self.device)
            inside = steps < torch.from_numpy(sizes[rows]).to(self.device)[:, None]
            samples = torch.where(
                inside,
                flat[(starts[:, None] + steps).clamp(max=max(len(flat) - 1, 0))],
                0.0,
            )
            for i in (~samples.isfinite().all(dim=1)).nonzero().flatten().tolist():
                failed.setdefault(rows[i], "Audio contains nonfinite samples")
                samples[i] = 0
            for i, row in enumerate(rows):
                if row in failed:
                    samples[i] = 0
            steps = torch.arange(max(lengths[row] for row in rows), device=self.device)
            valid = steps < torch.tensor([lengths[row] for row in rows], device=self.device)[:, None]
            if up != down:
                kernels, _, compact = self.kernel(up, down)
                shifts = torch.tensor([spans[row][2] for row in rows], device=self.device)[:, None]
                if compact:
                    samples = _polyphase(samples, kernels, down, shifts, steps)
                else:
                    samples = torch.nn.functional.conv1d(samples[:, None], kernels[:, None], stride=down)
                    samples = samples.transpose(1, 2).reshape(len(rows), -1)
                    samples = samples.gather(1, (shifts + steps).clamp(max=samples.shape[1] - 1))
            output[torch.tensor(rows, device=self.device), : len(steps)] = samples * valid
        return output, torch.tensor(lengths, device=self.device), failed

    def host(self, size: int):
        """A host buffer of at least `size` float32 samples, pinned when the device is CUDA, kept between calls."""
        import torch

        if self.buffer is None or len(self.buffer) < size:
            capacity = max(size, 2 * len(self.buffer)) if self.buffer is not None else size
            pinned = self.device.startswith("cuda")
            self.buffer = torch.empty(max(capacity, 1), dtype=torch.float32, pin_memory=pinned)
        return self.buffer


def _polyphase(samples, kernels, down, shifts, steps):
    """Gather each output's input window and fractional phase for the whole rate group."""
    import torch

    up, width = kernels.shape
    windows = samples.unfold(1, width, 1)
    rows = torch.arange(len(samples), device=samples.device)[:, None]
    output = samples.new_empty(len(samples), len(steps))
    tile = max(1, _TILE_TAPS // (len(samples) * width))
    for start in range(0, len(steps), tile):
        positions = shifts + steps[start : start + tile] * down
        indices = (positions // up).clamp(max=windows.shape[1] - 1)
        output[:, start : start + tile] = (windows[rows, indices] * kernels[positions % up]).sum(-1)
    return output


def _read(source, start, stop, out):
    try:
        source.read(start, stop, out)
    except (OSError, ValueError, RuntimeError) as error:
        return error
    return None
