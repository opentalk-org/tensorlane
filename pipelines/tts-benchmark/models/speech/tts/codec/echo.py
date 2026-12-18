"""Echo-TTS: Jordan Darefsky's 2.8B diffusion transformer over Fish S1-DAC latents, 44.1 kHz,
up to 30 s per take, English only, no Polish, CC-BY-NC-SA 4.0. It clones the voice of a
reference recording (no transcript used); without one each take has a voice of its own.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)

WEIGHTS = "pytorch_model.safetensors"
PCA_WEIGHTS = "pca_state.safetensors"
SAMPLE_RATE = 44100
LATENT = 2048
_MAX_TEXT_LENGTH = 768
_MAX_SPEAKER_LATENT_LENGTH = 6400
_AUDIO_CHUNK_SIZE = 640 * LATENT
_PATCH_SIZE = 4
_MAX_REF_CACHE = 64
_MAX_REF_SECONDS = 300
_SUPPORTED_PRECISIONS: tuple[Literal["bf16", "fp16", "fp32"], ...] = (
    "bf16",
    "fp16",
    "fp32",
)
_SUPPORTED_LANGUAGES = ("en",)


@dataclass(frozen=True)
class _PCAState:
    pca_components: object
    pca_mean: object
    latent_scale: float


def _normalize_text(text: str) -> str:
    text = text.replace("\u2026", "...")
    text = text.replace("\u2019", "'")
    text = text.replace("\u201d", '"')
    text = text.replace("\n", " ")
    text = text.replace(":", ",")
    text = text.replace(";", ",")
    text = text.replace("\u2014", ", ")
    if not text.startswith("[") and not text.startswith("(") and "S1" not in text and "S2" not in text:
        text = "[S1] " + text
    return text


def _encode_texts_batched(texts: list[str], device):
    import torch

    encoded = []
    for row, text in enumerate(texts):
        data = _normalize_text(text).encode("utf-8")
        if len(data) + 1 > _MAX_TEXT_LENGTH:
            raise ValueError(
                f"Echo-TTS row {row} has {len(data)} normalized UTF-8 bytes, "
                f"exceeding the {_MAX_TEXT_LENGTH - 1}-byte limit"
            )
        encoded.append([0, *data])
    max_len = max(len(seq) for seq in encoded)
    tokens = torch.zeros((len(texts), max_len), dtype=torch.int32)
    mask = torch.zeros((len(texts), max_len), dtype=torch.bool)
    for i, seq in enumerate(encoded):
        tokens[i, : len(seq)] = torch.tensor(seq, dtype=torch.int32)
        mask[i, : len(seq)] = True
    return tokens.to(device), mask.to(device)


def _concat_kv_caches(*caches):
    import torch

    return [
        (
            torch.cat([c[layer][0] for c in caches], dim=0),
            torch.cat([c[layer][1] for c in caches], dim=0),
        )
        for layer in range(len(caches[0]))
    ]


def _multiply_kv_cache(cache, scale: float, max_layers: int | None) -> None:
    num_layers = len(cache) if max_layers is None else min(max_layers, len(cache))
    for i in range(num_layers):
        k, v = cache[i]
        k.mul_(scale)
        v.mul_(scale)


def _temporal_score_rescale(v_pred, x_t, t: float, rescale_k: float, rescale_sigma: float):
    if t < 1.0:
        snr = (1.0 - t) ** 2 / (t**2)
        ratio = (snr * rescale_sigma**2 + 1.0) / (snr * rescale_sigma**2 / rescale_k + 1.0)
        return (1.0 / (1.0 - t)) * (ratio * ((1.0 - t) * v_pred + x_t) - x_t)
    return v_pred


def _find_flattening_point(latent, window_size: int = 20, std_threshold: float = 0.05) -> int:
    import torch

    length = int(latent.shape[0])
    padded = torch.cat(
        [
            latent.float(),
            torch.zeros(window_size, latent.shape[1], device=latent.device),
        ]
    )
    windows = padded.unfold(0, window_size, 1)[:length]
    win_std = windows.std(dim=(1, 2))
    win_mean = windows.mean(dim=(1, 2))
    hits = ((win_std < std_threshold) & (win_mean.abs() < 0.1)).nonzero(as_tuple=False)
    return int(hits[0, 0].item()) if hits.numel() > 0 else length


class Echo:
    """Stateful Echo-TTS op: batched DiT Euler CFG sampling and batched Fish S1-DAC decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        codec_dir: Path | None = None,
        num_steps: int = 40,
        cfg_scale_text: float = 3.0,
        cfg_scale_speaker: float = 8.0,
        cfg_min_t: float = 0.5,
        cfg_max_t: float = 1.0,
        truncation_factor: float | None = None,
        rescale_k: float | None = None,
        rescale_sigma: float | None = None,
        speaker_kv_scale: float | None = None,
        speaker_kv_max_layers: int | None = None,
        speaker_kv_min_t: float | None = None,
        sequence_length: int = 640,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Echo-TTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if num_steps < 1:
            raise ValueError(f"num_steps must be >= 1, got {num_steps}")
        if sequence_length < 1:
            raise ValueError(f"sequence_length must be >= 1, got {sequence_length}")
        if cfg_min_t > cfg_max_t:
            raise ValueError(f"cfg_min_t ({cfg_min_t}) must be <= cfg_max_t ({cfg_max_t})")
        if speaker_kv_scale is not None and speaker_kv_scale <= 0:
            raise ValueError(f"speaker_kv_scale must be > 0, got {speaker_kv_scale}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.codec_dir = Path(codec_dir) if codec_dir is not None else self.model_dir / "codec"
        self.num_steps = num_steps
        self.cfg_scale_text = cfg_scale_text
        self.cfg_scale_speaker = cfg_scale_speaker
        self.cfg_min_t = cfg_min_t
        self.cfg_max_t = cfg_max_t
        self.truncation_factor = truncation_factor
        self.rescale_k = rescale_k
        self.rescale_sigma = rescale_sigma
        self.speaker_kv_scale = speaker_kv_scale
        self.speaker_kv_max_layers = speaker_kv_max_layers
        self.speaker_kv_min_t = speaker_kv_min_t
        self.sequence_length = sequence_length
        self._model = None
        self._autoencoder = None
        self._pca: _PCAState | None = None
        self._device = None
        self._dtype = None
        self._ref_cache: RefCache[tuple[object, object]] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:

        import safetensors.torch as st
        import torch
        from autoencoder import build_ae
        from model import EchoDiT

        device, dtype = resolve_device_dtype(self.precision)

        # Load and cast weights on CPU before moving to CUDA to avoid fp32 + reduced-dtype spike.
        with torch.device("meta"):
            model = EchoDiT(
                latent_size=80,
                model_size=2048,
                num_layers=24,
                num_heads=16,
                intermediate_size=5888,
                norm_eps=1e-5,
                text_vocab_size=256,
                text_model_size=1280,
                text_num_layers=14,
                text_num_heads=10,
                text_intermediate_size=3328,
                speaker_patch_size=_PATCH_SIZE,
                speaker_model_size=1280,
                speaker_num_layers=14,
                speaker_num_heads=10,
                speaker_intermediate_size=3328,
                timestep_embed_size=512,
                adaln_rank=256,
            )
        w_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        state = st.load_file(str(w_path), device="cpu")
        state = {
            k: v.to(dtype=dtype).to(device=device)
            for k, v in state.items()
            if not (
                k.startswith(("latent_encoder.", "latent_norm")) or ".wk_latent" in k or ".wv_latent" in k
            )
        }
        model.load_state_dict(state, strict=False, assign=True)
        del state
        model = model.eval()

        with torch.device("meta"):
            fish_ae = build_ae()
        ae_state = st.load_file(str(self.codec_dir / WEIGHTS), device="cpu")
        ae_state = {k: v.to(device=device) for k, v in ae_state.items()}
        fish_ae.load_state_dict(ae_state, strict=False, assign=True)
        del ae_state
        fish_ae = fish_ae.eval().to(device)

        pca_tensors = st.load_file(str(self.model_dir / PCA_WEIGHTS), device=str(device))
        self._pca = _PCAState(
            pca_components=pca_tensors["pca_components"],
            pca_mean=pca_tensors["pca_mean"],
            latent_scale=float(pca_tensors["latent_scale"].item()),
        )
        self._model = model
        self._autoencoder = fish_ae
        self._device = device
        self._dtype = dtype

    def _encode_speaker_kv(self, references):
        """Batch equal codec windows and retain only complete speaker patches per utterance."""
        import torch
        from torch.nn import functional as F

        chunks, counts, lengths = [], [], []
        for raw in references:
            samples, _ = decode_wav_bytes(raw, rate=SAMPLE_RATE)
            wave = torch.from_numpy(samples[: _MAX_REF_SECONDS * SAMPLE_RATE].copy())
            wave /= wave.abs().max().clamp_min(1)
            wave = wave[: _MAX_SPEAKER_LATENT_LENGTH * LATENT]
            length = max(1, wave.numel() // (LATENT * _PATCH_SIZE)) * _PATCH_SIZE
            padded = F.pad(wave, (0, -wave.numel() % _AUDIO_CHUNK_SIZE))
            blocks = padded.reshape(-1, _AUDIO_CHUNK_SIZE)
            counts.append(len(blocks))
            lengths.append(length)
            chunks.append(blocks)

        # Each padded window contains about thirty seconds of PCM. Bound codec activations
        # independently of the number and duration of the references.
        encoded = []
        for windows in torch.cat(chunks).split(4):
            audio = windows.to(device=self._device, dtype=self._autoencoder.dtype)
            latent = self._autoencoder.encode_zq(audio[:, None]).float().transpose(1, 2)
            transformed = (latent - self._pca.pca_mean) @ self._pca.pca_components.T
            encoded.append(transformed * self._pca.latent_scale)
        latents = [
            blocks.flatten(0, 1)[:length]
            for blocks, length in zip(torch.cat(encoded).split(counts), lengths, strict=True)
        ]
        # Echo's speaker transformer is causal. A padded suffix cannot affect the valid keys.
        batch = torch.nn.utils.rnn.pad_sequence(latents, batch_first=True).to(dtype=self._dtype)
        cache = self._model.get_kv_cache_speaker(batch)
        return [
            (
                [
                    (
                        k[i, : n // _PATCH_SIZE].to("cpu", copy=True),
                        v[i, : n // _PATCH_SIZE].to("cpu", copy=True),
                    )
                    for k, v in cache
                ],
                n,
            )
            for i, n in enumerate(lengths)
        ]

    def _prepare_speaker_kv_batch(self, refs: list[bytes | None]):
        import torch

        # No-reference rows use the same projected shape and a fully disabled speaker mask.
        # Infer the empty shape only when a whole batch has no reference.
        voices = self._ref_cache.get_many([r for r in refs if r is not None], self._encode_speaker_kv)
        if voices:
            template = voices[0][0]
        else:
            dummy = torch.zeros(1, _PATCH_SIZE, 80, device=self._device, dtype=self._dtype)
            template = [(k[0], v[0]) for k, v in self._model.get_kv_cache_speaker(dummy)]
        available = iter(voices)
        rows = [next(available) if ref is not None else (None, 0) for ref in refs]
        lengths = torch.tensor([length for _, length in rows], device=self._device)
        width = max(_PATCH_SIZE, max(length for _, length in rows))
        speaker_mask = torch.arange(width, device=self._device) < lengths[:, None]
        cache = []
        for layer, pair in enumerate(template):

            def stack(part, layer=layer, pair=pair):
                empty = pair[part].new_zeros((1, *pair[part].shape[1:]))
                values = [kv[layer][part] if kv is not None else empty for kv, _ in rows]
                return torch.nn.utils.rnn.pad_sequence(values, batch_first=True).to(
                    device=self._device, dtype=self._dtype
                )

            cache.append((stack(0), stack(1)))
        return cache, speaker_mask

    def _sample_batched(self, kv_speaker_cond, speaker_mask, text_ids, text_mask, seeds: list[int]):
        import torch

        assert self._model is not None
        model = self._model
        device, dtype = self._device, self._dtype
        batch_size = text_ids.shape[0]
        init_scale = 0.999

        # Precompute schedule on CPU so branch checks never sync CUDA.
        t_vals = [init_scale * (1.0 - i / self.num_steps) for i in range(self.num_steps + 1)]

        kv_text_cond = model.get_kv_cache_text(text_ids, text_mask)
        if self.speaker_kv_scale is not None:
            _multiply_kv_cache(kv_speaker_cond, self.speaker_kv_scale, self.speaker_kv_max_layers)

        kv_text_full = _concat_kv_caches(kv_text_cond, kv_text_cond, kv_text_cond)
        kv_speaker_full = _concat_kv_caches(kv_speaker_cond, kv_speaker_cond, kv_speaker_cond)
        full_text_mask = torch.cat([text_mask, torch.zeros_like(text_mask), text_mask], dim=0)
        full_speaker_mask = torch.cat([speaker_mask, speaker_mask, torch.zeros_like(speaker_mask)], dim=0)

        # Per-row independent Gaussian noise for batch-invariant determinism.
        x_t = torch.stack(
            [
                torch.randn(
                    (self.sequence_length, 80),
                    device=device,
                    dtype=torch.float32,
                    generator=torch.Generator(device=device).manual_seed(row_seed),
                )
                for row_seed in seeds
            ]
        )
        if self.truncation_factor is not None:
            x_t = x_t * self.truncation_factor

        for i in range(self.num_steps):
            t_val, t_next = t_vals[i], t_vals[i + 1]
            if self.cfg_min_t <= t_val <= self.cfg_max_t:
                t_tensor = torch.full((batch_size * 3,), t_val, device=device, dtype=dtype)
                v_cond, v_uncond_text, v_uncond_speaker = (
                    model(
                        x=torch.cat([x_t, x_t, x_t], dim=0).to(dtype),
                        t=t_tensor,
                        text_mask=full_text_mask,
                        speaker_mask=full_speaker_mask,
                        kv_cache_text=kv_text_full,
                        kv_cache_speaker=kv_speaker_full,
                    )
                    .float()
                    .chunk(3, dim=0)
                )
                v_pred = (
                    v_cond
                    + self.cfg_scale_text * (v_cond - v_uncond_text)
                    + self.cfg_scale_speaker * (v_cond - v_uncond_speaker)
                )
            else:
                t_tensor = torch.full((batch_size,), t_val, device=device, dtype=dtype)
                v_pred = model(
                    x=x_t.to(dtype),
                    t=t_tensor,
                    text_mask=text_mask,
                    speaker_mask=speaker_mask,
                    kv_cache_text=kv_text_cond,
                    kv_cache_speaker=kv_speaker_cond,
                ).float()

            if self.rescale_k is not None and self.rescale_sigma is not None:
                v_pred = _temporal_score_rescale(v_pred, x_t, t_val, self.rescale_k, self.rescale_sigma)

            if (
                self.speaker_kv_scale is not None
                and self.speaker_kv_min_t is not None
                and t_next < self.speaker_kv_min_t
                and t_val >= self.speaker_kv_min_t
            ):
                _multiply_kv_cache(
                    kv_speaker_cond,
                    1.0 / self.speaker_kv_scale,
                    self.speaker_kv_max_layers,
                )
                kv_speaker_full = _concat_kv_caches(kv_speaker_cond, kv_speaker_cond, kv_speaker_cond)

            x_t = x_t + v_pred * (t_next - t_val)

        return x_t

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"Echo-TTS only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")
        text_ids, text_mask = _encode_texts_batched(text, "cpu")
        if self._model is None:
            self._load()
        assert self._autoencoder is not None and self._pca is not None

        outputs: list[bytes] = []
        with gpu_inference_guard(self._device):
            kv_speaker_cond, speaker_mask = self._prepare_speaker_kv_batch(reference_audio)
            latent_out = self._sample_batched(
                kv_speaker_cond,
                speaker_mask,
                text_ids.to(self._device),
                text_mask.to(self._device),
                seed,
            )
            z_q = (latent_out / self._pca.latent_scale) @ self._pca.pca_components + self._pca.pca_mean
            audio_batch = self._autoencoder.decode_zq(z_q.transpose(1, 2).to(self._autoencoder.dtype)).float()

            for pos in range(len(text)):
                cut = _find_flattening_point(latent_out[pos])
                if cut >= self.sequence_length:
                    raise GenerationLimitError("Echo-TTS reached its generation limit")
                samples = audio_batch[pos, 0, : cut * LATENT].cpu().numpy()
                outputs.append(encode_wav_bytes(samples, SAMPLE_RATE))

        return outputs
