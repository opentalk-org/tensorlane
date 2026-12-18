"""Heart-Nano network weights, masked NumPy layers and waveform reconstruction."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

LAYER_NORM_EPS = 1e-6


@dataclass(frozen=True)
class _LinearLayer:
    weight: np.ndarray  # [out, in_flat] float32
    bias: np.ndarray  # [out] float32


@dataclass(frozen=True)
class _ResBlockWeights:
    c0: _LinearLayer
    c1: _LinearLayer
    scale: float


@dataclass(frozen=True)
class _ConvNeXtBlockWeights:
    dw_w: np.ndarray  # [dim, dk] float32
    dw_b: np.ndarray  # [dim] float32
    norm_w: np.ndarray
    norm_b: np.ndarray
    pw0: _LinearLayer
    pw1: _LinearLayer
    gamma: np.ndarray


@dataclass(frozen=True)
class _UnpackedNano:
    meta: dict[str, int]
    sample_rate: int
    vocabulary: dict[str, int]
    max_tokens: int
    dur_emb: np.ndarray
    dur_proj: _LinearLayer
    dur_blocks: tuple[_ResBlockWeights, ...]
    dur_out: _LinearLayer
    ac_emb: np.ndarray
    ac_tproj: _LinearLayer
    ac_tblocks: tuple[_ResBlockWeights, ...]
    ac_fproj: _LinearLayer
    ac_fblocks: tuple[_ResBlockWeights, ...]
    ac_out: _LinearLayer
    dec_embed: _LinearLayer
    dec_noise: _LinearLayer
    dec_norm_w: np.ndarray
    dec_norm_b: np.ndarray
    dec_blocks: tuple[_ConvNeXtBlockWeights, ...]
    dec_fnorm_w: np.ndarray
    dec_fnorm_b: np.ndarray
    dec_head: _LinearLayer
    istft_window: np.ndarray
    dc_impulse: np.ndarray


def _silu(x: np.ndarray) -> np.ndarray:
    out = np.empty_like(x)
    pos = x >= 0
    out[pos] = x[pos] / (1.0 + np.exp(-x[pos]))
    e = np.exp(x[~pos])
    out[~pos] = x[~pos] * e / (1.0 + e)
    return out


def _conv1d_batch(
    x: np.ndarray,
    w: np.ndarray,
    b: np.ndarray,
    kernel: int,
    mask: np.ndarray,
) -> np.ndarray:
    """Batched 1D conv: [B, C_in, T] -> [B, C_out, T] with zero-masked padding."""
    bsz, c_in, length = x.shape
    if kernel == 1:
        flat = x.transpose(1, 0, 2).reshape(c_in, bsz * length)
    else:
        pad = kernel // 2
        xp = np.pad(x, ((0, 0), (0, 0), (pad, pad)))
        gathered = np.empty((bsz, c_in * kernel, length), dtype=np.float32)
        for k in range(kernel):
            gathered[:, k::kernel, :] = xp[:, :, k : k + length]
        flat = gathered.transpose(1, 0, 2).reshape(c_in * kernel, bsz * length)
    out = (
        (np.einsum("oi,it->ot", w, flat, optimize=False) + b[:, None])
        .reshape(w.shape[0], bsz, length)
        .transpose(1, 0, 2)
    )
    return (out * mask).astype(np.float32, copy=False)


def _residual_block_batch(
    x: np.ndarray,
    block: _ResBlockWeights,
    kernel: int,
    mask: np.ndarray,
) -> np.ndarray:
    h = _conv1d_batch(x, block.c0.weight, block.c0.bias, kernel, mask)
    h = _silu(h)
    h = _conv1d_batch(h, block.c1.weight, block.c1.bias, kernel, mask)
    return (x + block.scale * h).astype(np.float32, copy=False)


def _layer_norm_batch(
    x: np.ndarray,
    w: np.ndarray,
    b: np.ndarray,
    mask: np.ndarray,
) -> np.ndarray:
    mu = x.mean(axis=1, keepdims=True)
    var = x.var(axis=1, keepdims=True)
    normed = (x - mu) / np.sqrt(var + LAYER_NORM_EPS)
    return ((normed * w[None, :, None] + b[None, :, None]) * mask).astype(np.float32, copy=False)


def _depthwise_conv1d_batch(
    x: np.ndarray,
    dw_w: np.ndarray,
    dw_b: np.ndarray,
    kernel: int,
    mask: np.ndarray,
) -> np.ndarray:
    pad = kernel // 2
    length = x.shape[2]
    xp = np.pad(x, ((0, 0), (0, 0), (pad, pad)))
    h = np.zeros_like(x)
    for k in range(kernel):
        h += dw_w[None, :, k : k + 1] * xp[:, :, k : k + length]
    return ((h + dw_b[None, :, None]) * mask).astype(np.float32, copy=False)


def _istft_and_dc_block(spec, lengths, n_fft, hop, window, impulse):
    """Overlap-add whole batches. Invalid frames contribute neither signal nor weight."""
    batch, _, frames = spec.shape
    valid = np.arange(frames)[None, :] < np.asarray(lengths)[:, None]
    time = np.fft.irfft(spec.transpose(0, 2, 1), n=n_fft)
    out = np.zeros((batch, (frames - 1) * hop + n_fft), dtype=np.float64)
    norm = np.zeros_like(out)
    # Each stride partitions frames into non-overlapping windows.
    stride = (n_fft + hop - 1) // hop
    for i in range(min(stride, frames)):
        starts = np.arange(i, frames, stride)[:, None] * hop
        indices = starts + np.arange(n_fft)
        mask = valid[:, i::stride, None]
        out[:, indices] += time[:, i::stride] * mask * window
        norm[:, indices] += mask * (window * window)
    np.divide(out, norm, out=out, where=norm > 1e-11)
    out = out[:, n_fft // 2 : -(n_fft // 2)]
    n = 1 << (out.shape[1] + impulse.size - 2).bit_length()
    filtered = np.fft.irfft(np.fft.rfft(out, n) * np.fft.rfft(impulse, n), n)
    return [
        np.clip(row[: (length - 1) * hop], -1, 1).astype(np.float32)
        for row, length in zip(filtered, lengths, strict=True)
    ]
