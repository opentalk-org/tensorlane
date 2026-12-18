"""sanoTTS Heart-Nano: a 294K-parameter NumPy voice (mel, ConvNeXt, iSTFT with a noise-fed
decoder) distilled from Kokoro's ``af_heart``, 24 kHz, English only (no Polish), GPL-3.0.

One fixed voice, no cloning. Loads weights and offsets directly from ``model_dir`` (with
optional ``checkpoint`` override for the decoder blob, zero ``/tmp`` files), pre-dequantizes
all layers once at startup, and runs true length-sorted batched NumPy inference across the
duration, acoustic, and ConvNeXt decoder stages with per-row deterministic noise.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from ...audio.wav import encode_wav_bytes
from ...common.synthesis import Synthesis

PACKAGE = "heartnano"
SUPPORTED_VOICES = frozenset({"heartnano", "af_heart", "default"})
LAYER_NORM_EPS = 1e-6
DC_BLOCK_R = 0.9973
DC_BLOCK_TAPS = 4096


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


class SanoTTSHeartNano:
    """Stateful sanoTTS Heart-Nano CPU/NumPy op with true batched inference and per-row seeds."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        duration_length_scale: float | None = None,
    ) -> None:
        if duration_length_scale is not None and float(duration_length_scale) <= 0.0:
            raise ValueError(f"duration_length_scale must be positive, got {duration_length_scale!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.duration_length_scale = (
            float(duration_length_scale) if duration_length_scale is not None else 1.0
        )
        self._unpacked: _UnpackedNano | None = None

    def _load(self) -> _UnpackedNano:
        if self._unpacked is not None:
            return self._unpacked
        from sanotts import nano, nano_frontend

        voice_dir = self.model_dir / PACKAGE if (self.model_dir / PACKAGE).is_dir() else self.model_dir
        meta_path = voice_dir / "meta.json"
        if not meta_path.is_file():
            raise FileNotFoundError(f"sanoTTS Heart-Nano meta.json not found at {meta_path}")
        meta_json = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta_json.get("runtime") != "snt_nano":
            raise ValueError(f"Expected snt_nano runtime in {meta_path}, got {meta_json.get('runtime')!r}")

        front_path = voice_dir / meta_json["front"]
        dec_path = self.checkpoint if self.checkpoint is not None else voice_dir / meta_json["dec"]
        header_path = voice_dir / meta_json.get("offsets_header", "nano_q8_meta.h")
        for label, path in (
            ("front", front_path),
            ("dec", dec_path),
            ("offsets_header", header_path),
        ):
            if not path.is_file():
                raise FileNotFoundError(f"sanoTTS Heart-Nano {label} not found at {path}")

        offsets = nano.parse_meta_header(header_path)
        w = nano.NanoWeights(front_path.read_bytes(), dec_path.read_bytes(), offsets)
        m = offsets

        def _lin(q) -> _LinearLayer:
            return _LinearLayer(weight=q.weight, bias=q.bias)

        dur_h, dur_k = m["NANO_DUR_HIDDEN"], m["NANO_DUR_KERNEL"]
        ac_h, ac_k = m["NANO_AC_HIDDEN"], m["NANO_AC_KERNEL"]
        dim, ek, dk = m["NANO_DIM"], m["NANO_EMBED_KERNEL"], m["NANO_DW_KERNEL"]

        dur_blocks = tuple(
            _ResBlockWeights(
                c0=_lin(w.front_q8(f"DUR_B{b}_C0", dur_h, dur_h * dur_k)),
                c1=_lin(w.front_q8(f"DUR_B{b}_C1", dur_h, dur_h * dur_k)),
                scale=float(w.front_f32(f"DUR_B{b}_SCALE", 1)[0]),
            )
            for b in range(m["NANO_DUR_DEPTH"])
        )
        ac_tblocks = tuple(
            _ResBlockWeights(
                c0=_lin(w.front_q8(f"AC_TB{b}_C0", ac_h, ac_h * ac_k)),
                c1=_lin(w.front_q8(f"AC_TB{b}_C1", ac_h, ac_h * ac_k)),
                scale=float(w.front_f32(f"AC_TB{b}_SCALE", 1)[0]),
            )
            for b in range(m["NANO_AC_TOKEN_DEPTH"])
        )
        ac_fblocks = tuple(
            _ResBlockWeights(
                c0=_lin(w.front_q8(f"AC_FB{b}_C0", ac_h, ac_h * ac_k)),
                c1=_lin(w.front_q8(f"AC_FB{b}_C1", ac_h, ac_h * ac_k)),
                scale=float(w.front_f32(f"AC_FB{b}_SCALE", 1)[0]),
            )
            for b in range(m["NANO_AC_DEPTH"])
        )
        dec_blocks = tuple(
            _ConvNeXtBlockWeights(
                dw_w=w.dec_f32(f"B{b}_DW_W", dim * dk).reshape(dim, dk),
                dw_b=w.dec_f32(f"B{b}_DW_B", dim),
                norm_w=w.dec_f32(f"B{b}_NORM_W", dim),
                norm_b=w.dec_f32(f"B{b}_NORM_B", dim),
                pw0=_lin(w.dec_q8(f"B{b}_PW0", m["NANO_PW_HIDDEN"], dim)),
                pw1=_lin(w.dec_q8(f"B{b}_PW1", dim, m["NANO_PW_HIDDEN"])),
                gamma=w.dec_f32(f"B{b}_GAMMA", dim),
            )
            for b in range(m["NANO_BLOCKS"])
        )

        n_fft = m["NANO_N_FFT"]
        window = np.hanning(n_fft + 1)[:n_fft].astype(np.float64)
        dc_impulse = np.zeros(DC_BLOCK_TAPS, dtype=np.float64)
        dc_impulse[0] = 1.0
        taps = np.arange(1, DC_BLOCK_TAPS, dtype=np.float64)
        dc_impulse[1:] = (DC_BLOCK_R - 1.0) * (DC_BLOCK_R ** (taps - 1.0))

        self._unpacked = _UnpackedNano(
            meta=m,
            sample_rate=int(meta_json["sample_rate"]),
            vocabulary=nano_frontend.vocabulary_for(meta_json),
            max_tokens=int(m.get("NANO_DUR_MAX_TOKENS", nano_frontend.DEFAULT_MAX_TOKENS)),
            dur_emb=w.front_f32("DUR_EMB", m["NANO_VOCAB"] * dur_h).reshape(m["NANO_VOCAB"], dur_h),
            dur_proj=_lin(w.front_q8("DUR_PROJ", dur_h, dur_h + 3)),
            dur_blocks=dur_blocks,
            dur_out=_lin(w.front_q8("DUR_OUT", 1, dur_h)),
            ac_emb=w.front_f32("AC_EMB", m["NANO_VOCAB"] * ac_h).reshape(m["NANO_VOCAB"], ac_h),
            ac_tproj=_lin(w.front_q8("AC_TPROJ", ac_h, ac_h + 2)),
            ac_tblocks=ac_tblocks,
            ac_fproj=_lin(w.front_q8("AC_FPROJ", ac_h, ac_h + 3)),
            ac_fblocks=ac_fblocks,
            ac_out=_lin(w.front_q8("AC_OUT", m["NANO_MELS"], ac_h)),
            dec_embed=_lin(w.dec_q8("EMBED", dim, m["NANO_MELS"] * ek)),
            dec_noise=_lin(w.dec_q8("NOISE", dim, m["NANO_NOISE_CH"] * ek)),
            dec_norm_w=w.dec_f32("NORM_W", dim),
            dec_norm_b=w.dec_f32("NORM_B", dim),
            dec_blocks=dec_blocks,
            dec_fnorm_w=w.dec_f32("FNORM_W", dim),
            dec_fnorm_b=w.dec_f32("FNORM_B", dim),
            dec_head=_lin(w.dec_q8("HEAD", m["NANO_HEAD_OUT"], dim)),
            istft_window=window,
            dc_impulse=dc_impulse,
        )
        return self._unpacked

    def _forward_batch(
        self,
        model: _UnpackedNano,
        id_seqs: list[np.ndarray],
        seeds: list[int],
    ) -> list[np.ndarray]:
        from sanotts import nano
        from sanotts.nano_rng import seeded_noise

        m = model.meta
        bsz = len(id_seqs)
        tok_lens = [int(seq.size) for seq in id_seqs]
        max_tok = max(tok_lens)
        tok_mask = np.zeros((bsz, 1, max_tok), dtype=np.float32)

        # 1. Batched duration predictor
        dur_h, dur_k = m["NANO_DUR_HIDDEN"], m["NANO_DUR_KERNEL"]
        dur_in = np.zeros((bsz, dur_h + 3, max_tok), dtype=np.float32)
        log_max_tok = math.log1p(float(m["NANO_DUR_MAX_TOKENS"]))
        for i, seq in enumerate(id_seqs):
            n = tok_lens[i]
            tok_mask[i, 0, :n] = 1.0
            dur_in[i, :dur_h, :n] = model.dur_emb[seq].T
            dur_in[i, dur_h, :n] = (
                np.linspace(0.0, 1.0, n, dtype=np.float32) if n > 1 else np.zeros(1, np.float32)
            )
            dur_in[i, dur_h + 1, :n] = np.float32(math.log1p(max(n, 1)) / log_max_tok)
            dur_in[i, dur_h + 2, :n] = 1.0

        x = _conv1d_batch(dur_in, model.dur_proj.weight, model.dur_proj.bias, 1, tok_mask)
        for blk in model.dur_blocks:
            x = _residual_block_batch(x, blk, dur_k, tok_mask)
        log_d = _conv1d_batch(x, model.dur_out.weight, model.dur_out.bias, 1, tok_mask)[:, 0, :]
        d_all = np.round(np.maximum(np.exp(log_d), 1.0) * self.duration_length_scale)
        d_all = np.clip(d_all, 1, m["NANO_DUR_MAX_DURATION"]).astype(np.int32)
        durations_list = [d_all[i, : tok_lens[i]] for i in range(bsz)]

        # 2. Batched acoustic predictor (token stage -> frame stage)
        ac_h, ac_k = m["NANO_AC_HIDDEN"], m["NANO_AC_KERNEL"]
        ac_in = np.zeros((bsz, ac_h + 2, max_tok), dtype=np.float32)
        for i, (seq, durs) in enumerate(zip(id_seqs, durations_list, strict=True)):
            n = tok_lens[i]
            ac_in[i, :ac_h, :n] = model.ac_emb[seq].T
            ac_in[i, ac_h, :n] = (
                np.linspace(0.0, 1.0, n, dtype=np.float32) if n > 1 else np.zeros(1, np.float32)
            )
            dur_f = durs.astype(np.float32)
            max_dur = max(float(dur_f.max()), 1.0)
            ac_in[i, ac_h + 1, :n] = np.log1p(dur_f) / np.log1p(max_dur)

        token_x = _conv1d_batch(ac_in, model.ac_tproj.weight, model.ac_tproj.bias, 1, tok_mask)
        for blk in model.ac_tblocks:
            token_x = _residual_block_batch(token_x, blk, ac_k, tok_mask)

        frame_lens = [int(durs.sum()) for durs in durations_list]
        max_frames = max(frame_lens)
        frame_mask = np.zeros((bsz, 1, max_frames), dtype=np.float32)
        frame_in = np.zeros((bsz, ac_h + 3, max_frames), dtype=np.float32)
        for i, durs in enumerate(durations_list):
            n = tok_lens[i]
            f_len = frame_lens[i]
            frame_mask[i, 0, :f_len] = 1.0
            frame_in[i, :ac_h, :f_len] = np.repeat(token_x[i, :, :n], durs, axis=1)
            frame_in[i, ac_h, :f_len] = (
                np.linspace(0.0, 1.0, f_len, dtype=np.float32) if f_len > 1 else np.zeros(1, np.float32)
            )
            token_count = np.float32(max(n - 1, 1))
            at = 0
            for ti, d in enumerate(durs.tolist()):
                if d <= 0:
                    continue
                frame_in[i, ac_h + 1, at : at + d] = np.float32(ti) / token_count
                frame_in[i, ac_h + 2, at : at + d] = (
                    0.0 if d == 1 else np.arange(d, dtype=np.float32) / np.float32(d - 1)
                )
                at += d

        fx = _conv1d_batch(frame_in, model.ac_fproj.weight, model.ac_fproj.bias, 1, frame_mask)
        for blk in model.ac_fblocks:
            fx = _residual_block_batch(fx, blk, ac_k, frame_mask)
        mel = _conv1d_batch(fx, model.ac_out.weight, model.ac_out.bias, 1, frame_mask)

        # 3. Batched ConvNeXt decoder with per-row deterministic noise
        ek, dk = m["NANO_EMBED_KERNEL"], m["NANO_DW_KERNEL"]
        noise_ch = m["NANO_NOISE_CH"]
        noise = np.zeros((bsz, noise_ch, max_frames), dtype=np.float32)
        for i, (item_seed, f_len) in enumerate(zip(seeds, frame_lens, strict=True)):
            noise[i, :, :f_len] = seeded_noise(int(item_seed), noise_ch, f_len)

        dx = _conv1d_batch(mel, model.dec_embed.weight, model.dec_embed.bias, ek, frame_mask)
        dx = dx + _conv1d_batch(noise, model.dec_noise.weight, model.dec_noise.bias, ek, frame_mask)
        dx = _layer_norm_batch(dx, model.dec_norm_w, model.dec_norm_b, frame_mask)

        for blk in model.dec_blocks:
            residual = dx
            h = _depthwise_conv1d_batch(dx, blk.dw_w, blk.dw_b, dk, frame_mask)
            h = _layer_norm_batch(h, blk.norm_w, blk.norm_b, frame_mask)
            h = _conv1d_batch(h, blk.pw0.weight, blk.pw0.bias, 1, frame_mask)
            h = nano.gelu(h) * frame_mask
            h = _conv1d_batch(h, blk.pw1.weight, blk.pw1.bias, 1, frame_mask)
            h = h * blk.gamma[None, :, None]
            dx = (residual + h).astype(np.float32, copy=False)

        dx = _layer_norm_batch(dx, model.dec_fnorm_w, model.dec_fnorm_b, frame_mask)
        out = _conv1d_batch(dx, model.dec_head.weight, model.dec_head.bias, 1, frame_mask)

        bins = m["NANO_BINS"]
        mag = np.exp(out[:, :bins, :])
        mag[:, 0, :] = 0.0
        mag[:, -1, :] = 0.0
        mag = np.clip(mag, None, 1e2)
        phase = out[:, bins:, :]
        spec = mag * (np.cos(phase) + 1j * np.sin(phase))

        n_fft, hop = m["NANO_N_FFT"], m["NANO_HOP"]
        return _istft_and_dc_block(spec, frame_lens, n_fft, hop, model.istft_window, model.dc_impulse)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to SanoTTSHeartNano must have the same length")
        for lang in language:
            if lang.lower() != "en":
                raise ValueError(f"sanoTTS Heart-Nano speaks English only, not {lang!r}")
        for voice in voice_id:
            if voice is not None and voice.lower() not in SUPPORTED_VOICES:
                raise ValueError(
                    f"sanoTTS Heart-Nano has a single fixed voice, got unsupported voice_id {voice!r}"
                )

        from sanotts import nano_g2p

        model = self._load()
        raw_ids: list[np.ndarray] = []
        for item_text in text:
            ids, _ = nano_g2p.phonemize(item_text, vocabulary=model.vocabulary, max_tokens=model.max_tokens)
            arr = np.asarray(ids, dtype=np.int64)
            if arr.size == 0:
                raise ValueError(f"sanoTTS Heart-Nano produced empty phoneme sequence for {item_text!r}")
            raw_ids.append(arr)

        order = sorted(range(len(raw_ids)), key=lambda i: int(raw_ids[i].size))
        sorted_ids = [raw_ids[i] for i in order]
        sorted_seeds = [int(seed[i]) for i in order]
        sorted_audio = self._forward_batch(model, sorted_ids, sorted_seeds)

        outputs: list[bytes | None] = [None] * len(text)
        for sorted_pos, orig_idx in enumerate(order):
            outputs[orig_idx] = encode_wav_bytes(sorted_audio[sorted_pos], model.sample_rate)
        return [wav for wav in outputs if wav is not None]


class SanoTTSHeartNanoSynthesis(Synthesis):
    def __init__(self):
        super().__init__(SanoTTSHeartNano)

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
            voice_id=voice_id,
            seed=seed,
        )
