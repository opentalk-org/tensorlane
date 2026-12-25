"""Pocket: a training-format flow language model over Mimi latents, Polish and English.

Loads FlowLM and Mimi weights strictly from local files (casting FlowLM to target
`precision` on CPU before moving to GPU), batches phonemization per language, batches
uncached reference prompt encoding with CPU-offloaded `RefCache`, runs length-sorted
batched FlowLM generation with per-row `torch.Generator` seeds, and runs length-sorted
batched Mimi latent decoding.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)

PocketPrecision = Literal["bf16", "fp16", "fp32"]


def _load_weights(path: Path, module, architecture, name: str) -> None:
    """Load a training-format weights file whose architecture, keys, shapes and dtypes all match."""
    import torch

    saved = torch.load(str(path), map_location="cpu", weights_only=True, mmap=True)
    if set(saved) != {"format", "architecture", "name", "state"}:
        raise ValueError("Not a training-format weights asset")
    if saved["format"] != 1 or saved["architecture"] != architecture or saved["name"] != name:
        raise ValueError("Checkpoint architecture or format differs")
    expected, state = module.state_dict(), saved["state"]
    if set(expected) != set(state):
        raise ValueError("Checkpoint parameter keys differ")
    for key, value in expected.items():
        if value.shape != state[key].shape or value.dtype != state[key].dtype:
            raise ValueError(f"Checkpoint tensor shape or dtype differs: {key}")
    module.load_state_dict(state, strict=True, assign=True)


class Pocket:
    """Stateful batched Pocket flow-LM op over Mimi latents with CPU-offloaded `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: PocketPrecision = "bf16",
        mimi_checkpoint: Path | None = None,
        training_config: Path | None = None,
        vocabulary: Path | None = None,
        espeak_library: Path | None = None,
        max_frames: int | None = None,
        temperature: float | None = None,
        n_steps: int | None = None,
        cfg_coef: float | None = None,
        voice_cfg_coef: float | None = None,
        eos_threshold: float | None = None,
        eos_countdown: int | None = None,
        max_voice_prompt_sec: float = 10.0,
        max_prompt_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported Pocket precision {precision!r}")
        if max_frames is not None and max_frames <= 8:
            raise ValueError(f"Pocket max_frames must be > 8, got {max_frames!r}")
        if temperature is not None and temperature < 0:
            raise ValueError(f"Pocket temperature must be non-negative, got {temperature!r}")
        if n_steps is not None and n_steps <= 0:
            raise ValueError(f"Pocket n_steps must be positive, got {n_steps!r}")
        if cfg_coef is not None and cfg_coef < 0:
            raise ValueError(f"Pocket cfg_coef must be non-negative, got {cfg_coef!r}")
        if voice_cfg_coef is not None and voice_cfg_coef < 0:
            raise ValueError(f"Pocket voice_cfg_coef must be non-negative, got {voice_cfg_coef!r}")
        if eos_countdown is not None and eos_countdown < 0:
            raise ValueError(f"Pocket eos_countdown must be non-negative, got {eos_countdown!r}")
        if max_voice_prompt_sec <= 0:
            raise ValueError(f"Pocket max_voice_prompt_sec must be positive, got {max_voice_prompt_sec!r}")
        if max_prompt_cache <= 0:
            raise ValueError(f"Pocket max_prompt_cache must be positive, got {max_prompt_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: PocketPrecision = precision
        self.mimi_checkpoint = Path(mimi_checkpoint) if mimi_checkpoint is not None else None
        self.training_config = Path(training_config) if training_config is not None else None
        self.vocabulary_path = Path(vocabulary) if vocabulary is not None else None
        self.espeak_library = Path(espeak_library) if espeak_library is not None else None
        self.max_frames = max_frames
        self.temperature = temperature
        self.n_steps = n_steps
        self.cfg_coef = cfg_coef
        self.voice_cfg_coef = voice_cfg_coef
        self.eos_threshold = eos_threshold
        self.eos_countdown = eos_countdown
        self.max_voice_prompt_sec = float(max_voice_prompt_sec)
        self.max_prompt_cache = int(max_prompt_cache)

        self._loaded = False
        self._config: dict = {}
        self._vocabulary: dict = {}
        self._device = None
        self._dtype = None
        self._model = None
        self._mimi = None
        self._phonemizers: dict = {}
        self._ratio = 1
        self._samples_per_frame = 1920
        self._prompts: RefCache[tuple[object, object]] = RefCache(max_entries=self.max_prompt_cache)

    def _load(self) -> None:
        if self._loaded:
            return
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper
        from traintts.modules.flow_lm import build_flow_lm
        from traintts.modules.mimi import build_mimi

        config_path = self.training_config or (self.model_dir / "config.json")
        vocab_path = self.vocabulary_path or (self.model_dir / "vocabulary.json")
        ckpt_path = self.checkpoint or (self.model_dir / "pocket.pt")
        mimi_path = self.mimi_checkpoint or (self.model_dir / "mimi.pt")
        for label, path in (
            ("training config", config_path),
            ("vocabulary", vocab_path),
            ("Pocket checkpoint", ckpt_path),
            ("Mimi checkpoint", mimi_path),
        ):
            if not path.is_file():
                raise FileNotFoundError(f"Pocket {label} not found: {path}")

        config = json.loads(config_path.read_text())["app"]
        architecture = {
            "model": config["model"],
            "vocabulary_sha256": hashlib.sha256(vocab_path.read_bytes()).hexdigest(),
        }
        device, dtype = resolve_device_dtype(self.precision)

        model = build_flow_lm(config["model"])
        _load_weights(ckpt_path, model, architecture, "pocket")
        # Cast FlowLM weights on CPU before moving to GPU (zero fp32+bf16 spike).
        model.to(dtype=dtype)
        model = model.to(device=device).eval().requires_grad_(False)

        mimi = build_mimi(config["mimi"])
        _load_weights(mimi_path, mimi, config["mimi"], "mimi")
        mimi = mimi.to(device=device).eval().requires_grad_(False)

        if self.espeak_library is not None:
            EspeakWrapper.set_library(str(self.espeak_library))

        self._config = config
        self._vocabulary = json.loads(vocab_path.read_text())
        self._device = device
        self._dtype = dtype
        self._model = model
        self._mimi = mimi
        self._ratio = round(mimi.encoder_frame_rate / mimi.frame_rate)
        self._samples_per_frame = round(mimi.sample_rate / mimi.frame_rate)
        self._phonemizers = {
            lang: EspeakBackend(
                code,
                preserve_punctuation=True,
                with_stress=True,
                tie=True,
                language_switch="remove-flags",
            )
            for lang, code in (("pl", "pl"), ("en", "en-us"))
        }
        self._loaded = True

    def _phonemize_batch(self, text: list[str], language: list[str]) -> tuple[list[str], list[str]]:
        """Normalize BCP-47 language tags, batch phonemization per language, and validate vocabulary."""
        norm_langs: list[str] = []
        by_lang: dict[str, list[tuple[int, str]]] = {}
        for idx, (t, lang) in enumerate(zip(text, language, strict=True)):
            base = re.split(r"[-_]", lang.lower(), maxsplit=1)[0]
            if base not in self._phonemizers:
                raise ValueError(f"Pocket supports 'en' and 'pl', not {lang!r}")
            norm_langs.append(base)
            by_lang.setdefault(base, []).append((idx, t))

        vocab_symbols = set(self._vocabulary["symbols"])
        phonemes: list[str] = [""] * len(text)
        for lang, entries in by_lang.items():
            batch_out = self._phonemizers[lang].phonemize([t for _, t in entries], strip=True)
            for (idx, _), ph in zip(entries, batch_out, strict=True):
                unknown = set(ph) - vocab_symbols
                if unknown:
                    raise ValueError(f"Phonemes outside checkpoint vocabulary: {sorted(unknown)}")
                phonemes[idx] = ph
        return phonemes, norm_langs

    def _encode_uncached_refs(self, reference_audio: list[bytes]) -> list[tuple[object, object]]:
        """Deduplicate and batch-encode all uncached reference clips through Mimi + FlowLM."""
        import torch
        from traintts.data import decode_wav, make_pocket_batch
        from traintts.train_pocket import encode_batch, prompt_styles

        def encode_missing(clips: list[bytes]):
            rows = [
                {
                    "id": str(k),
                    "text": "",
                    "phon": "",
                    "language": "en",
                    "audio": torch.zeros(1920),
                    "voice": decode_wav(clip),
                }
                for k, clip in enumerate(clips)
            ]
            n_uncached = len(rows)
            ref_batch = make_pocket_batch(
                rows,
                self._vocabulary,
                self._config["data"] | {"max_voice_prompt_sec": self.max_voice_prompt_sec},
                torch.zeros(n_uncached),
                torch.zeros(n_uncached, dtype=torch.bool),
                torch.ones(n_uncached, dtype=torch.bool),
            )
            _, _, latents, lengths = encode_batch(self._mimi, ref_batch, self._device)
            voices = [latents[b, : int(n)] for b, n in enumerate(lengths)]
            with autocast_ctx(self._device, self._dtype):
                styles = prompt_styles(self._model, voices)
            return [
                (voice.detach().cpu(), style.detach().cpu())
                for voice, style in zip(voices, styles.split(1), strict=True)
            ]

        pairs = self._prompts.get_many(reference_audio, encode_missing)
        return [(voice.to(self._device), style.to(self._device)) for voice, style in pairs]

    def _decode_mimi_batch(self, latents: list[object], max_frames: int) -> list[bytes]:
        """Validate and length-sorted batch-decode Mimi latents into PCM16 WAV bytes."""
        import torch
        from traintts.modules.flow_lm import init_states

        for latent in latents:
            if len(latent) >= max_frames:
                raise GenerationLimitError(f"Pocket reached its generation limit of {max_frames} frames")
            if len(latent) < 8:
                raise ValueError(
                    f"Generation ended at {len(latent)} frames; valid range is 8..{max_frames - 1}"
                )

        order = sorted(range(len(latents)), key=lambda i: len(latents[i]))
        batch_size = len(order)
        lengths = [len(latents[i]) for i in order]
        max_len = max(lengths)
        latent_dim = latents[order[0]].shape[-1]

        padded = torch.zeros(
            (batch_size, max_len, latent_dim),
            dtype=latents[order[0]].dtype,
            device=self._device,
        )
        for pos, orig_idx in enumerate(order):
            padded[pos, : lengths[pos]] = latents[orig_idx]

        state = init_states(self._mimi, batch_size, (max_len + 8) * self._ratio)
        audio_batch = self._mimi.decode_from_latent(padded, state)[:, 0].float().cpu().numpy()

        sample_rate = int(self._mimi.sample_rate)
        outputs: list[bytes] = [b""] * len(latents)
        for pos, orig_idx in enumerate(order):
            n_samples = lengths[pos] * self._samples_per_frame
            outputs[orig_idx] = encode_wav_bytes(audio_batch[pos, :n_samples], sample_rate)
        return outputs

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to Pocket must have equal length")
        if not text:
            return []

        import torch
        from traintts.data import make_pocket_batch
        from traintts.train_pocket import generate

        self._load()
        base = self._config["inference"]
        max_frames = base["max_frames"] if self.max_frames is None else self.max_frames
        temperature = base["temperature"] if self.temperature is None else self.temperature
        n_steps = base["n_steps"] if self.n_steps is None else self.n_steps
        cfg_coef = base["cfg_coef"] if self.cfg_coef is None else self.cfg_coef
        voice_cfg_coef = base["voice_cfg_coef"] if self.voice_cfg_coef is None else self.voice_cfg_coef
        eos_threshold = base["eos_threshold"] if self.eos_threshold is None else self.eos_threshold
        eos_countdown = base["eos_countdown"] if self.eos_countdown is None else self.eos_countdown

        phonemes, norm_langs = self._phonemize_batch(text, language)
        rows = [
            {
                "id": str(i),
                "text": t,
                "phon": ph,
                "language": lang,
                "audio": torch.zeros(1920),
                "voice": torch.zeros(1920),
            }
            for i, (t, ph, lang) in enumerate(zip(text, phonemes, norm_langs, strict=True))
        ]
        n_rows = len(rows)
        text_batch = make_pocket_batch(
            rows,
            self._vocabulary,
            self._config["data"] | {"max_voice_prompt_sec": self.max_voice_prompt_sec},
            torch.zeros(n_rows),
            torch.zeros(n_rows, dtype=torch.bool),
            torch.ones(n_rows, dtype=torch.bool),
        )

        with gpu_inference_guard(self._device):
            prompt_pairs = self._encode_uncached_refs(reference_audio)

            # Length-sort by text token length to minimize padding in FlowLM generation.
            order = sorted(range(n_rows), key=lambda i: len(text_batch["text_tokens"][i]))
            sorted_tokens = [text_batch["text_tokens"][i] for i in order]
            sorted_lang = text_batch["language"][order]
            sorted_mod = text_batch["modality"][order]
            sorted_voices = [prompt_pairs[i][0] for i in order]
            sorted_styles = torch.cat([prompt_pairs[i][1] for i in order], dim=0)
            sorted_gens = [torch.Generator(device=self._device).manual_seed(int(seed[i])) for i in order]

            with autocast_ctx(self._device, self._dtype):
                sorted_latents = generate(
                    self._model,
                    sorted_tokens,
                    sorted_lang,
                    sorted_mod,
                    sorted_voices,
                    sorted_styles,
                    max_frames,
                    temperature,
                    n_steps,
                    cfg_coef,
                    voice_cfg_coef,
                    eos_threshold,
                    eos_countdown,
                    generators=sorted_gens,
                )

            sorted_wavs = self._decode_mimi_batch(sorted_latents, max_frames)
            outputs: list[bytes] = [b""] * n_rows
            for pos, orig_idx in enumerate(order):
                outputs[orig_idx] = sorted_wavs[pos]
            return outputs
