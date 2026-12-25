"""Zonos v0.1 (transformer): Zyphra's 1.6B model that predicts DAC tokens at 44.1 kHz from
eSpeak phonemes, multilingual (Polish and English included), Apache 2.0. Clones the voice of
a reference recording through a speaker embedding (no transcript used).

Loads transformer, DAC autoencoder, and speaker-embedding weights strictly from local
directories (`model_dir`, `dac_dir`, `speaker_dir`, zero runtime downloads), casts weights
on CPU before moving to CUDA, caches speaker embeddings on CPU via `RefCache`, runs a true
batched CUDA-graph decode loop with per-row deterministic `float32` exponential sampling,
and groups DAC decoding by generated frame count.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape, complete
from .zonos_codes import _codes

LANGUAGES = {"pl": "pl", "en": "en-us"}
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
ZonosPrecision = Literal["bf16", "fp16", "fp32"]


def _load_local_dac(dac_dir: Path):
    """Instantiate `DACAutoencoder` strictly from local `dac_dir` (`local_files_only=True`)."""
    from transformers.models.dac import DacModel
    from zonos.autoencoder import DACAutoencoder

    if not dac_dir.is_dir():
        raise FileNotFoundError(f"Zonos DAC autoencoder directory not found at {dac_dir}; pass `dac_dir`")
    ae = DACAutoencoder.__new__(DACAutoencoder)
    ae.dac = DacModel.from_pretrained(str(dac_dir), local_files_only=True)
    ae.dac.eval().requires_grad_(False)
    ae.codebook_size = ae.dac.config.codebook_size
    ae.num_codebooks = ae.dac.quantizer.n_codebooks
    ae.sampling_rate = ae.dac.config.sampling_rate
    return ae


def _load_local_speaker(speaker_dir: Path, device):
    """Instantiate `SpeakerEmbeddingLDA` strictly from local `speaker_dir` (zero downloads)."""
    import torch
    from torch import nn
    from zonos.speaker_cloning import SpeakerEmbedding, SpeakerEmbeddingLDA

    spk_path = speaker_dir / "ResNet293_SimAM_ASP_base.pt"
    lda_path = speaker_dir / "ResNet293_SimAM_ASP_base_LDA-128.pt"
    if not spk_path.is_file() or not lda_path.is_file():
        raise FileNotFoundError(
            f"Zonos speaker embedding checkpoints not found in {speaker_dir}; pass `speaker_dir`"
        )
    # Build on CPU first to avoid mixed-device mel filter bug, then move to target device.
    speaker = SpeakerEmbeddingLDA.__new__(SpeakerEmbeddingLDA)
    nn.Module.__init__(speaker)
    speaker.device = "cpu"
    speaker.model = SpeakerEmbedding(str(spk_path), device="cpu")
    lda_sd = torch.load(str(lda_path), weights_only=True, map_location="cpu")
    out_features, in_features = lda_sd["weight"].shape
    speaker.lda = nn.Linear(in_features, out_features, bias=True, dtype=torch.float32)
    speaker.lda.load_state_dict(lda_sd)
    speaker.requires_grad_(False).eval()
    speaker.to(device)
    speaker.device = speaker.model.device = device
    return speaker


def _load_local_zonos(config_path: Path, weights_path: Path, dac_dir: Path, device, dtype):
    """Build `Zonos` offline, casting weights to `dtype` on CPU before moving to `device`."""
    import safetensors
    from torch import nn
    from zonos.backbone import BACKBONES
    from zonos.conditioning import PrefixConditioner
    from zonos.config import ZonosConfig
    from zonos.model import Zonos as ZonosModel

    config = ZonosConfig.from_dict(json.loads(config_path.read_text(encoding="utf-8")))
    if config.backbone.ssm_cfg:
        raise ValueError("The masked Zonos adapter requires the transformer checkpoint")
    backbone_cls = BACKBONES["torch"]

    model = ZonosModel.__new__(ZonosModel)
    nn.Module.__init__(model)
    model.config = config
    dim = config.backbone.d_model
    model.eos_token_id = config.eos_token_id
    model.masked_token_id = config.masked_token_id
    model.autoencoder = _load_local_dac(dac_dir)
    model.backbone = backbone_cls(config.backbone)
    model.prefix_conditioner = PrefixConditioner(config.prefix_conditioner, dim)
    model.spk_clone_model = None
    model.embeddings = nn.ModuleList(
        [nn.Embedding(1026, dim) for _ in range(model.autoencoder.num_codebooks)]
    )
    model.heads = nn.ModuleList(
        [nn.Linear(dim, 1025, bias=False) for _ in range(model.autoencoder.num_codebooks)]
    )
    model._cg_graph = None
    model._cg_batch_size = None
    model._cg_input_ids = None
    model._cg_logits = None
    model._cg_inference_params = None
    model._cg_scale = None
    if config.pad_vocab_to_multiple_of:
        model.register_load_state_dict_post_hook(model._pad_embeddings_and_heads)

    sd = {}
    with safetensors.safe_open(str(weights_path), framework="pt", device="cpu") as f:
        for k in list(f.keys()):
            sd[k] = f.get_tensor(k)
    model.load_state_dict(sd)
    # Cast on CPU before moving to CUDA to avoid fp32 + bf16 VRAM spike.
    model.to(dtype=dtype)
    model.to(device=device).eval()
    model.autoencoder.dac.to(device)
    return model


class Zonos:
    """Stateful Zonos v0.1 voice-cloning op with batched CUDA-graph decode and `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        dac_dir: Path | None = None,
        speaker_dir: Path | None = None,
        precision: ZonosPrecision = "bf16",
        max_new_tokens: int = 86 * 30,
        cfg_scale: float = 2.0,
        min_p: float = 0.1,
        top_p: float = 0.0,
        top_k: int = 0,
        linear: float = 0.5,
        conf: float = 0.4,
        quad: float = 0.0,
        repetition_penalty: float = 3.0,
        repetition_penalty_window: int = 2,
        speaking_rate: float = 15.0,
        pitch_std: float = 20.0,
        fmax: float = 22050.0,
        emotion: list[float] | None = None,
        use_cuda_graph: bool = True,
        max_cache_entries: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Zonos does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_new_tokens < 1:
            raise ValueError(f"Zonos `max_new_tokens` must be >= 1, got {max_new_tokens!r}")
        if cfg_scale < 0.0:
            raise ValueError(f"Zonos `cfg_scale` must be >= 0, got {cfg_scale!r}")
        if not (0.0 <= min_p <= 1.0):
            raise ValueError(f"Zonos `min_p` must be in [0, 1], got {min_p!r}")
        if not (0.0 <= top_p <= 1.0):
            raise ValueError(f"Zonos `top_p` must be in [0, 1], got {top_p!r}")
        if top_k < 0:
            raise ValueError(f"Zonos `top_k` must be >= 0, got {top_k!r}")
        if repetition_penalty <= 0.0:
            raise ValueError(f"Zonos `repetition_penalty` must be positive, got {repetition_penalty!r}")
        if repetition_penalty_window < 0:
            raise ValueError(
                f"Zonos `repetition_penalty_window` must be >= 0, got {repetition_penalty_window!r}"
            )
        if speaking_rate <= 0.0:
            raise ValueError(f"Zonos `speaking_rate` must be positive, got {speaking_rate!r}")
        if pitch_std < 0.0:
            raise ValueError(f"Zonos `pitch_std` must be >= 0, got {pitch_std!r}")
        if fmax <= 0.0:
            raise ValueError(f"Zonos `fmax` must be positive, got {fmax!r}")
        if emotion is not None and len(emotion) != 8:
            raise ValueError(f"Zonos `emotion` must have 8 floats, got {len(emotion)}")
        if max_cache_entries < 1:
            raise ValueError(f"Zonos `max_cache_entries` must be >= 1, got {max_cache_entries!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.dac_dir = Path(dac_dir) if dac_dir is not None else self.model_dir / "dac"
        self.speaker_dir = (
            Path(speaker_dir) if speaker_dir is not None else self.model_dir / "speaker_embedding"
        )
        self.precision: ZonosPrecision = precision
        self.max_new_tokens = int(max_new_tokens)
        self.cfg_scale = float(cfg_scale)
        self.min_p = float(min_p)
        self.top_p = float(top_p)
        self.top_k = int(top_k)
        self.linear = float(linear)
        self.conf = float(conf)
        self.quad = float(quad)
        self.repetition_penalty = float(repetition_penalty)
        self.repetition_penalty_window = int(repetition_penalty_window)
        self.speaking_rate = float(speaking_rate)
        self.pitch_std = float(pitch_std)
        self.fmax = float(fmax)
        self.emotion = [float(v) for v in emotion] if emotion is not None else None
        self.use_cuda_graph = bool(use_cuda_graph)
        self.max_cache_entries = int(max_cache_entries)

        self.model = None
        self._device = None
        self._dtype = None
        self._speaker_cache: RefCache[object] = RefCache(max_entries=self.max_cache_entries)

    def _load(self) -> None:
        import espeakng_loader
        from phonemizer.backend.espeak.wrapper import EspeakWrapper

        config_path = self.model_dir / "config.json"
        weights_path = (
            self.checkpoint if self.checkpoint is not None else self.model_dir / "model.safetensors"
        )
        if not config_path.is_file():
            raise FileNotFoundError(f"Zonos config not found at {config_path}")
        if not weights_path.is_file():
            raise FileNotFoundError(f"Zonos weights not found at {weights_path}")

        EspeakWrapper.set_library(espeakng_loader.get_library_path())
        EspeakWrapper.set_data_path(espeakng_loader.get_data_path())
        device, dtype = resolve_device_dtype(self.precision)

        model = _load_local_zonos(config_path, weights_path, self.dac_dir, device, dtype)
        model.spk_clone_model = _load_local_speaker(self.speaker_dir, device)
        self._device = device
        self._dtype = dtype
        self.model = model

    def _speakers(self, clips):
        import torch

        speaker = self.model.spk_clone_model

        def forward(group):
            # Calling make_speaker_embedding would mix the batch into a single
            # mono channel. Input audio has already been resampled to mono here.
            batch = torch.stack(group).to(self._device, speaker.model.dtype)
            features = speaker.model.model(batch).float()
            return speaker.lda(features).detach().cpu().unbind()

        def misses(raw):
            samples = [torch.from_numpy(decode_wav_bytes(item, rate=16000)[0]) for item in raw]
            return by_shape(samples, lambda x: x.shape, forward)

        return [v.to(self._device, self._dtype) for v in self._speaker_cache.get_many(clips, misses)]

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            if not lang or not lang.strip():
                raise ValueError("Zonos requires a non-empty `language` code")

        if self.model is None:
            self._load()
        assert self.model is not None and self._device is not None

        import torch
        from zonos.conditioning import make_cond_dict, phonemize, tokenize_phonemes

        model = self.model
        order_idx = sorted(range(len(text)), key=lambda i: len(text[i]))
        sampling_params = {
            "min_p": self.min_p,
            "top_p": self.top_p,
            "top_k": self.top_k,
            "linear": self.linear,
            "conf": self.conf,
            "quad": self.quad,
            "repetition_penalty": self.repetition_penalty,
            "repetition_penalty_window": self.repetition_penalty_window,
        }

        with gpu_inference_guard(self._device):
            conditions = []
            speakers = self._speakers(reference_audio)
            for i in order_idx:
                lang_key = language[i].strip().lower()
                cond_kwargs: dict[str, object] = {
                    "text": text[i],
                    "language": LANGUAGES.get(lang_key, language[i].strip()),
                    "speaker": speakers[i],
                    "speaking_rate": self.speaking_rate,
                    "pitch_std": self.pitch_std,
                    "fmax": self.fmax,
                    "device": self._device,
                }
                if self.emotion is not None:
                    cond_kwargs["emotion"] = self.emotion
                conditions.append(make_cond_dict(**cond_kwargs))

            # Upstream pads phonemes on the left. Supply one tuple of tensors
            # per conditioner, retaining the lengths for the prefill mask.
            module = model.prefix_conditioner
            if module.conditioners[0].name != "espeak" or "espeak" not in module.required_keys:
                raise ValueError("Unsupported Zonos prefix order")
            strings, langs = zip(
                *[(c["espeak"][0][0], c["espeak"][1][0]) for c in conditions],
                strict=True,
            )
            ids, lengths = tokenize_phonemes(phonemize(list(strings), list(langs)))
            phonemes = module.conditioners[0]
            text_vectors = phonemes.project(phonemes.phoneme_embedder(ids.to(self._device)))
            parts = [text_vectors.repeat(2, 1, 1)]
            for layer in module.conditioners[1:]:
                inputs = (
                    (torch.cat([row[layer.name] for row in conditions]),)
                    if layer.name in conditions[0]
                    else None
                )
                features = layer(inputs).expand(len(conditions), -1, -1)
                other = features if layer.name in module.required_keys else layer(None).expand_as(features)
                parts.append(torch.cat([features, other]))
            prefixes = module.norm(module.project(torch.cat(parts, dim=1)))
            pad_sizes = [max(lengths) - length for length in lengths]

            ordered_seeds = [int(seed[i]) for i in order_idx]
            codes = _codes(
                model,
                prefixes,
                pad_sizes,
                ordered_seeds,
                max_new_tokens=self.max_new_tokens,
                cfg_scale=self.cfg_scale,
                sampling_params=sampling_params,
                use_cuda_graph=self.use_cuda_graph,
            )

            # Bucket equal code lengths before batched DAC decode so padding never bleeds across clips.
            buckets: dict[int, list[tuple[int, torch.Tensor]]] = {}
            for orig_idx, row in zip(order_idx, codes, strict=True):
                if row is None or int(row.shape[-1]) == 0:
                    raise GenerationLimitError("Zonos reached its generation limit")
                buckets.setdefault(int(row.shape[-1]), []).append((orig_idx, row))

            sample_rate = int(model.autoencoder.sampling_rate)
            results: list[bytes | None] = [None] * len(text)
            for group in buckets.values():
                batch_codes = torch.stack([row for _, row in group], dim=0)
                wav_batch = model.autoencoder.decode(batch_codes).squeeze(1).float().cpu().numpy()
                for batch_i, (orig_idx, _) in enumerate(group):
                    results[orig_idx] = encode_wav_bytes(wav_batch[batch_i], sample_rate)

        return complete(results)
