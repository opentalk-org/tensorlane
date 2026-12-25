"""Underdog Woof: a 38.2M English model (23.0M speech model + 15.3M decoder) that runs on
NumPy alone, no Polish, Underdog Non-Commercial 1.0. Fixed voices (`juno` and `mira`) chosen
via `voice_id`.

Loads weights strictly from `model_dir` / `checkpoint`, enforces `precision` (`"fp32"` or
`"int8"` decoder mode), runs true batched NumPy GEMM inference across all pieces sharing a
voice with left-padded causal/start masks, per-row RoPE positions, active-row compaction,
and isolated per-row `TorchRandn` generators. The decoder limits requests to a single utterance.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes

WEIGHTS = "woof_int8.npz"
_SUPPORTED_PRECISIONS = ("fp32", "int8")
_PIECE_SEED_STRIDE = 1_000_003
WoofPrecision = Literal["fp32", "int8"]


def _normalize_language(lang: str) -> str:
    code = lang.strip().lower().replace("_", "-").split("-")[0]
    if code != "en":
        raise ValueError(f"Underdog Woof speaks English ('en') only, got language={lang!r}")
    return code


def _silu(x):
    import numpy as np

    return x / (np.float32(1.0) + np.exp(-x))


def _layer_norm(h):
    import numpy as np

    mu = h.mean(axis=-1, keepdims=True)
    c = h - mu
    return c / np.sqrt((c * c).mean(axis=-1, keepdims=True) + np.float32(1e-5))


def _rmsnorm(x, eps):
    import numpy as np

    return x / np.sqrt((x * x).mean(axis=-1, keepdims=True) + eps)


def _batched_cond(speech, x, eps):
    w, b = speech.ce
    ce = _rmsnorm(x, eps) @ w.T + b
    return _silu(ce[:, : speech.hw]), ce[:, speech.hw]


def _batched_head(speech, s, z):
    hw = speech.hw
    a = s @ speech.ada[0].T + speech.ada[1]
    h = z @ speech.h_inp[0].T + speech.h_inp[1]
    for j, ((w1, b1), (w2, b2)) in enumerate(speech.hblocks):
        o = 3 * hw * j
        y = a[:, o : o + hw] + _layer_norm(h) * a[:, o + hw : o + 2 * hw]
        h = h + a[:, o + 2 * hw : o + 3 * hw] * (_silu(y @ w1.T + b1) @ w2.T + b2)
    o = 3 * hw * speech.depth
    y = a[:, o : o + hw] + _layer_norm(h) * a[:, o + hw : o + 2 * hw]
    return y @ speech.h_out[0].T + speech.h_out[1]


def _batched_speech_generate(
    speech,
    voice,
    text_ids_list: list[list[int]],
    rngs: list,
    temp: float,
    eos_thresh: float,
    max_frames: int = 750,
) -> list:
    """True batched NumPy autoregressive generation with per-row RoPE and isolated RNGs."""
    import numpy as np

    f32 = np.float32
    eps = f32(np.finfo(np.float32).eps)
    batch = len(text_ids_list)
    if batch == 0:
        return []

    prefixes = [
        np.concatenate([voice, speech.text_emb[np.asarray(ids)], speech.bos[None]], axis=0).astype(f32)
        for ids in text_ids_list
    ]
    p0s = np.array([p.shape[0] for p in prefixes], dtype=np.int64)
    if int(p0s.max()) >= speech.max_len:
        raise ValueError(
            f"Underdog Woof prefix length {int(p0s.max())} reaches/exceeds max_len {speech.max_len}"
        )
    max_p0 = int(p0s.max())
    starts = max_p0 - p0s
    row_max_frames = np.minimum(max_frames, speech.max_len - p0s)
    total_cap = int(row_max_frames.max())
    kv_cap = max_p0 + total_cap

    # Left-pad prefixes so the last token of every row sits at index max_p0 - 1.
    x = np.zeros((batch, max_p0, speech.d), dtype=f32)
    for b, prefix in enumerate(prefixes):
        x[b, starts[b] :] = prefix

    # Per-row RoPE positions for the prefix: 0..p0_b-1 for valid positions, 0 for left-pad.
    t_grid = np.arange(max_p0, dtype=np.int64)[None, :] - starts[:, None]
    valid_pre = t_grid >= 0
    rope_idx = np.maximum(t_grid, 0)
    cos_pre = speech.cos[rope_idx][:, :, None, None, :]  # (B, P, 1, 1, Dh)
    sin_pre = speech.sin[rope_idx][:, :, None, None, :]

    # Prefix mask: allow padded queries (pos_i < start) to attend to themselves (pos_j == pos_i)
    # so no softmax row is ever all -inf; valid queries attend causally within [start, pos_i].
    pos_i = np.arange(max_p0, dtype=np.int64)[None, :, None]
    pos_j = np.arange(max_p0, dtype=np.int64)[None, None, :]
    pre_bad = np.where(
        pos_i < starts[:, None, None],
        pos_j != pos_i,
        (pos_j > pos_i) | (pos_j < starts[:, None, None]),
    )

    kv = np.zeros((speech.L, 2, batch, speech.H, kv_cap, speech.Dh), dtype=f32)
    h_count, dh, d, h2 = speech.H, speech.Dh, speech.d, speech.Dh // 2

    # Batched prefix pass across all layers.
    for layer_idx in range(speech.L):
        (wqkv, _), (wo, _), (w1, _), (w2, _) = speech.layers[layer_idx]
        xn = _rmsnorm(x, eps)
        qkv = (xn @ wqkv.T).reshape(batch, max_p0, 3, h_count, dh)
        qk = qkv[:, :, :2]
        qk = qk * cos_pre + np.concatenate([qk[..., h2:], qk[..., :h2]], axis=-1) * sin_pre
        k_layer = np.where(
            valid_pre[:, None, :, None], qk[:, :, 1].transpose(0, 2, 1, 3), f32(0.0)
        )  # (B, H, P, Dh)
        v_layer = np.where(valid_pre[:, None, :, None], qkv[:, :, 2].transpose(0, 2, 1, 3), f32(0.0))
        kv[layer_idx, 0, :, :, :max_p0] = k_layer
        kv[layer_idx, 1, :, :, :max_p0] = v_layer

        q_layer = qk[:, :, 0].transpose(0, 2, 1, 3)
        scores = np.matmul(q_layer, k_layer.transpose(0, 1, 3, 2)) * speech.scale
        scores = np.where(pre_bad[:, None, :, :], -np.inf, scores)
        scores = np.exp(scores - scores.max(axis=-1, keepdims=True))
        scores /= scores.sum(axis=-1, keepdims=True)
        attn = np.matmul(scores, v_layer).transpose(0, 2, 1, 3).reshape(batch, max_p0, d)
        x = x + attn @ wo.T
        gu = _rmsnorm(x, eps) @ w1.T
        x = x + (_silu(gu[:, :, : speech.ff]) * gu[:, :, speech.ff :]) @ w2.T
        x = np.where(valid_pre[:, :, None], x, f32(0.0))

    # Autoregressive decode loop with active-row compaction.
    x_step = np.ascontiguousarray(x[:, -1, :])  # (B, d)
    s_vec, e_val = _batched_cond(speech, x_step, eps)
    eos_t = math.log(eos_thresh / (1.0 - eos_thresh))
    win, wb = speech.lat_in

    outputs: list[np.ndarray | None] = [None] * batch
    bufs = [np.empty((int(row_max_frames[b]), speech.latent), dtype=f32) for b in range(batch)]
    lens = [0] * batch
    active = list(range(batch))
    active_kv_idx = np.arange(batch, dtype=np.int64)
    active_starts = starts.copy()
    active_p0s = p0s.copy()
    active_max_f = row_max_frames.copy()
    temp_f32 = f32(temp)

    for step in range(total_cap):
        if not active:
            break
        # Check stop conditions per active row (matches Speech.generate: check before drawing noise).
        keep_mask = np.ones(len(active), dtype=bool)
        for pos, orig_idx in enumerate(active):
            if step >= active_max_f[pos] or (step > 3 and float(e_val[pos]) > eos_t):
                outputs[orig_idx] = bufs[orig_idx][: lens[orig_idx]].copy()
                keep_mask[pos] = False

        if not keep_mask.all():
            active = [orig_idx for orig_idx, keep in zip(active, keep_mask, strict=True) if keep]
            if not active:
                break
            active_kv_idx = active_kv_idx[keep_mask]
            active_starts = active_starts[keep_mask]
            active_p0s = active_p0s[keep_mask]
            active_max_f = active_max_f[keep_mask]
            s_vec = s_vec[keep_mask]
            e_val = e_val[keep_mask]

        cur_b = len(active)
        noise = np.stack([rngs[orig_idx].randn(speech.latent) * temp_f32 for orig_idx in active])
        z = noise + _batched_head(speech, s_vec, noise)
        for pos, orig_idx in enumerate(active):
            bufs[orig_idx][step] = z[pos]
            lens[orig_idx] = step + 1

        # Batched single-step transformer forward across active rows.
        x_step = z @ win.T + wb
        kv_pos = max_p0 + step
        rope_pos = active_p0s + step
        cos_s = speech.cos[rope_pos][:, None, None, :]  # (cur_b, 1, 1, Dh)
        sin_s = speech.sin[rope_pos][:, None, None, :]
        valid_j = np.arange(kv_pos + 1, dtype=np.int64)[None, :] >= active_starts[:, None]

        for layer_idx in range(speech.L):
            (wqkv, _), (wo, _), (w1, _), (w2, _) = speech.layers[layer_idx]
            qkv = (_rmsnorm(x_step, eps) @ wqkv.T).reshape(cur_b, 3, h_count, dh)
            qk = qkv[:, :2]
            qk = qk * cos_s + np.concatenate([qk[..., h2:], qk[..., :h2]], axis=-1) * sin_s
            kv[layer_idx, 0, active_kv_idx, :, kv_pos] = qk[:, 1]
            kv[layer_idx, 1, active_kv_idx, :, kv_pos] = qkv[:, 2]

            k_act = kv[layer_idx, 0, active_kv_idx, :, : kv_pos + 1]  # (cur_b, H, P+step+1, Dh)
            v_act = kv[layer_idx, 1, active_kv_idx, :, : kv_pos + 1]
            scores = np.matmul(k_act, qk[:, 0, :, :, None])[..., 0] * speech.scale
            scores = np.where(valid_j[:, None, :], scores, -np.inf)
            scores = np.exp(scores - scores.max(axis=-1, keepdims=True))
            scores /= scores.sum(axis=-1, keepdims=True)
            attn = np.matmul(scores[:, :, None, :], v_act)[:, :, 0].reshape(cur_b, d)
            x_step = x_step + attn @ wo.T
            gu = _rmsnorm(x_step, eps) @ w1.T
            x_step = x_step + (_silu(gu[:, : speech.ff]) * gu[:, speech.ff :]) @ w2.T

        s_vec, e_val = _batched_cond(speech, x_step, eps)

    for orig_idx in active:
        outputs[orig_idx] = bufs[orig_idx][: lens[orig_idx]].copy()
    return outputs


_VOICES = ("juno", "mira")
_STALL_S = 1.0
_MAX_SPC = 0.095


def _stall(wav, sr: int, hop: int = 960, db: float = -50.0) -> float:
    import numpy as np

    n = len(wav) // hop
    if n < 3:
        return 0.0
    quiet = 20 * np.log10(np.sqrt((wav[: n * hop].reshape(n, hop) ** 2).mean(1)) + 1e-9) < db
    voiced = np.nonzero(~quiet)[0]
    if len(voiced) < 2:
        return 0.0
    best = cur = 0
    for q in quiet[voiced[0] : voiced[-1] + 1]:
        cur = cur + 1 if q else 0
        best = max(best, cur)
    return float(best * hop / sr)


class Woof:
    """Stateful Underdog Woof CPU/NumPy op with batched speech generation and isolated RNGs."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: WoofPrecision = "fp32",
        default_voice: str = "juno",
        temp: float = 0.5,
        eos: float = 0.9,
        retries: int = 3,
        blas_threads: int = 8,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Underdog Woof supports only precision in {_SUPPORTED_PRECISIONS}, got {precision!r}"
            )
        if not default_voice.strip():
            raise ValueError("Underdog Woof `default_voice` must be non-empty")
        if temp <= 0.0:
            raise ValueError(f"Underdog Woof `temp` must be positive, got {temp!r}")
        if not (0.0 < eos < 1.0):
            raise ValueError(f"Underdog Woof `eos` must be in (0, 1), got {eos!r}")
        if retries < 0:
            raise ValueError(f"Underdog Woof `retries` must be >= 0, got {retries!r}")
        if blas_threads < 1:
            raise ValueError(f"Underdog Woof `blas_threads` must be >= 1, got {blas_threads!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: WoofPrecision = precision
        self.default_voice = default_voice
        self.temp = float(temp)
        self.eos = float(eos)
        self.retries = int(retries)
        self.blas_threads = int(blas_threads)
        self._voices: dict[str, tuple[object, object]] | None = None
        self._mods: tuple[object, object, object] | None = None

    def _load(
        self,
    ) -> tuple[dict[str, tuple[object, object]], tuple[object, object, object]]:
        if self._voices is not None and self._mods is not None:
            return self._voices, self._mods

        import underdog_woof.normalize as norm_mod
        import underdog_woof.runtime as rt
        import underdog_woof.textsplit as ts

        weights = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not weights.is_file():
            raise FileNotFoundError(f"Underdog Woof weights not found at {weights}")

        normalizer = norm_mod.Normalizer(use_nemo=False)
        voices: dict[str, tuple[object, object]] = {}
        for voice in _VOICES:
            np_model = rt.WoofNP(str(weights), voice=voice, dec_mode=self.precision)
            voices[voice] = (np_model, normalizer)
        self._voices = voices
        self._mods = (rt, ts, norm_mod)
        return self._voices, self._mods

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        if len(text) > 1:
            raise NotImplementedError("The Woof NumPy decoder exposes only single-item inference")
        for lang in language:
            _normalize_language(lang)

        import numpy as np
        from threadpoolctl import threadpool_limits

        voices, (rt, ts, _norm_mod) = self._load()
        SR, TorchRandn, encode_text = rt.SR, rt.TorchRandn, rt.encode_text
        split_text = ts.split_text
        n = len(text)
        row_pieces: list[list[np.ndarray | None]] = []
        voice_groups: dict[str, list[tuple[int, int, str, list[int], object]]] = {}

        for row_idx in range(n):
            name = (voice_id[row_idx] or self.default_voice).strip()
            if name not in voices:
                raise ValueError(f"Unknown Woof voice {name!r}; expected one of {sorted(voices)}")
            _woof_np, normalizer = voices[name]
            norm_text = normalizer(text[row_idx])
            pieces = split_text(norm_text) or [norm_text]
            row_pieces.append([None] * len(pieces))
            for piece_idx, piece in enumerate(pieces):
                piece_seed = int(seed[row_idx]) + piece_idx * _PIECE_SEED_STRIDE
                rng = TorchRandn(piece_seed)
                voice_groups.setdefault(name, []).append((row_idx, piece_idx, piece, encode_text(piece), rng))

        with threadpool_limits(self.blas_threads):
            for name, group in voice_groups.items():
                woof_np, _normalizer = voices[name]
                cap = int(woof_np.frames_max)
                best: dict[tuple[int, int], tuple[tuple[int, float, float], np.ndarray]] = {}
                pending = list(group)

                for _attempt in range(1 + self.retries):
                    if not pending:
                        break
                    # Sort pending pieces by token length to minimize left-padding waste.
                    pending.sort(key=lambda item: len(item[3]))
                    latents = _batched_speech_generate(
                        woof_np.speech,
                        woof_np.voice,
                        [item[3] for item in pending],
                        [item[4] for item in pending],
                        temp=self.temp,
                        eos_thresh=self.eos,
                        max_frames=cap,
                    )
                    next_pending = []
                    for item, lat in zip(pending, latents, strict=True):
                        row_idx, piece_idx, piece_text, _ids, _rng = item
                        wav = woof_np.dec(lat * woof_np.std + woof_np.mean)
                        run = _stall(wav, int(SR))
                        spc = len(wav) / SR / max(1, len(piece_text))
                        bad = int(run >= _STALL_S) + int(spc > _MAX_SPC or len(lat) >= cap)
                        score = (bad, run, spc)
                        key = (row_idx, piece_idx)
                        if key not in best or score < best[key][0]:
                            best[key] = (score, wav)
                        if bad:
                            next_pending.append(item)
                    pending = next_pending

                for (row_idx, piece_idx), (_score, wav) in best.items():
                    row_pieces[row_idx][piece_idx] = wav

        outputs: list[bytes] = []
        for parts in row_pieces:
            valid = [p for p in parts if p is not None]
            audio = (valid[0] if len(valid) == 1 else np.concatenate(valid)).astype(np.float32)
            outputs.append(encode_wav_bytes(audio, int(SR)))
        return outputs
