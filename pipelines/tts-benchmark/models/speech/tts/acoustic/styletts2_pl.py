"""StyleTTS 2 Polish: multi-speaker StyleTTS 2 checkpoint (160M) with an iSTFTNet
decoder, 24 kHz, Polish only. It clones the voice of a reference recording (no transcript
used) with true length-sorted batched inference, packed BiLSTM duration prediction,
per-row deterministic diffusion noise, and a bounded CPU-offloaded style cache.
"""

from __future__ import annotations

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
from ..inference import exact_groups
from ..provider_batches import (
    complete,
    excitation_noise,
    styles_for_references,
)

# The parts inference runs; `build_model` also makes the discriminators of training.
PARTS = (
    "bert",
    "bert_encoder",
    "predictor",
    "decoder",
    "text_encoder",
    "diffusion",
    "style_encoder",
    "predictor_encoder",
)
# The checkpoint stores the iSTFT window, which the repository's decoder keeps as an attribute.
WINDOW = "generator.stft.window"
# The checkpoint reads espeak's tie bar where the repository's symbol table ends with 'ᵻ'.
TIE, TIE_SLOT = "\u0361", "ᵻ"
# `meldataset.py` normalizes log mels with these.
MEL_MEAN, MEL_STD = -4, 4
# The repository's trailing cut: "weird pulse at the end of the model".
TAIL = 100
# The punctuation of the symbol table, which the phonemizer keeps.
MARKS = ';:,.!?¡¿—…"«»“”'
SENTENCE = r"[^.!?…]+[.!?…]*"

StyleTTS2Precision = Literal["bf16", "fp16", "fp32"]


class StyleTTS2PL:
    """Stateful batched StyleTTS 2 Polish op with in-memory reference decoding and CPU-offloaded style cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: StyleTTS2Precision = "bf16",
        alpha: float = 0.3,
        beta: float = 0.7,
        diffusion_steps: int = 5,
        embedding_scale: float = 1.0,
        blend: float = 0.7,
        max_style_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported StyleTTS 2 Polish precision {precision!r}")
        if not 0.0 <= alpha <= 1.0:
            raise ValueError(f"alpha must be in [0, 1], got {alpha!r}")
        if not 0.0 <= beta <= 1.0:
            raise ValueError(f"beta must be in [0, 1], got {beta!r}")
        if not 0.0 <= blend <= 1.0:
            raise ValueError(f"blend must be in [0, 1], got {blend!r}")
        if diffusion_steps <= 0:
            raise ValueError(f"diffusion_steps must be positive, got {diffusion_steps!r}")
        if max_style_cache <= 0:
            raise ValueError(f"max_style_cache must be positive, got {max_style_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: StyleTTS2Precision = precision
        self.alpha = float(alpha)
        self.beta = float(beta)
        self.diffusion_steps = int(diffusion_steps)
        self.embedding_scale = float(embedding_scale)
        self.blend = float(blend)
        self.max_style_cache = int(max_style_cache)

        self._loaded = False
        self._parts = None
        self._device = None
        self._dtype = None
        self._tokens: dict[str, int] = {}
        self._positions: int = 512
        self._style_dim: int = 128
        self._sample_rate: int = 24000
        self._to_mel = None
        self._phonemizer = None
        self._karras_schedule = None
        self._styles: RefCache[object] = RefCache(max_entries=self.max_style_cache)

    def _load(self) -> None:
        if self._loaded:
            return
        import espeakng_loader
        import torch
        import torchaudio
        from munch import munchify
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper
        from styletts2.models import build_model
        from styletts2.Modules.diffusion.sampler import KarrasSchedule
        from styletts2.text_utils import symbols
        from styletts2.Utils.PLBERT.util import CustomAlbert
        from transformers import AlbertConfig

        ckpt_path = self.checkpoint
        if ckpt_path is None:
            ckpt_path = self.model_dir if self.model_dir.is_file() else (self.model_dir / "checkpoint.pth")
        if not ckpt_path.is_file():
            raise FileNotFoundError(f"StyleTTS 2 Polish checkpoint not found at {ckpt_path}")

        device, dtype = resolve_device_dtype(self.precision)
        saved = torch.load(str(ckpt_path), map_location="cpu", weights_only=True)
        config, states = saved["config"], dict(saved["net"])
        if set(states) != set(PARTS):
            raise ValueError(f"Checkpoint parts differ: {sorted(states)}")
        if config["decoder"]["type"] != "istftnet" or not config["multispeaker"]:
            raise ValueError("StyleTTS 2 Polish runs a multi-speaker model with an iSTFTNet decoder")

        args = munchify(config | {"slm": saved["runtime_config"]["model_params"]["slm"]})
        parts = build_model(args, None, None, CustomAlbert(AlbertConfig(**config["plbert_config"])))
        decoder = dict(states["decoder"])
        if not torch.equal(decoder.pop(WINDOW), parts.decoder.generator.stft.window):
            raise ValueError("Checkpoint iSTFT window differs from the decoder's")
        states["decoder"] = decoder
        for name in PARTS:
            parts[name].load_state_dict(states[name], strict=True)
            # Keep weights in FP32 so iSTFTNet STFT/AdaIN and diffusion stay stable;
            # `self._dtype` drives autocast on BERT, text encoder, and prosody predictor.
            parts[name].to(device).eval().requires_grad_(False)

        preprocess = config["preprocess"]
        EspeakWrapper.set_library(espeakng_loader.get_library_path())
        EspeakWrapper.set_data_path(espeakng_loader.get_data_path())

        self._parts = parts
        self._device = device
        self._dtype = dtype
        self._tokens = {TIE if symbol == TIE_SLOT else symbol: i for i, symbol in enumerate(symbols)}
        self._positions = int(config["plbert_config"]["max_position_embeddings"])
        self._style_dim = int(config["style_dim"])
        self._sample_rate = int(preprocess["sr"])
        self._to_mel = torchaudio.transforms.MelSpectrogram(
            n_mels=config["n_mels"],
            n_fft=preprocess["n_fft"],
            win_length=preprocess["win_length"],
            hop_length=preprocess["hop_length"],
        )
        self._phonemizer = EspeakBackend(
            "pl",
            preserve_punctuation=True,
            with_stress=True,
            tie=True,
            language_switch="remove-flags",
        )
        self._karras_schedule = KarrasSchedule(sigma_min=0.0001, sigma_max=3.0, rho=9.0)
        self._loaded = True

    def _phonemize_batch(self, raw_sentences: list[str]) -> list[list[int]]:
        if not raw_sentences:
            return []
        phonemized = self._phonemizer.phonemize([s.strip() for s in raw_sentences])
        token_lists: list[list[int]] = []
        for phonemes in phonemized:
            words = re.findall(rf"\.\.+|[{MARKS}]|[^\s{MARKS}]+", phonemes)
            token_lists.append([0] + [self._tokens[c] for c in " ".join(words) if c in self._tokens])
        return token_lists

    def _sample_adpm2_batched(self, embedding, features, generators):
        """Batch-invariant ADPM2 diffusion sampler using per-row `torch.Generator` noise."""
        import math

        import torch

        device = self._device
        dim = self._style_dim
        denoise_fn = self._parts.diffusion.diffusion.denoise_fn
        sigmas = self._karras_schedule(self.diffusion_steps, device)
        noise = torch.stack(
            [
                torch.randn((1, 2 * dim), generator=gen, device=device, dtype=torch.float32)
                for gen in generators
            ],
            dim=0,
        )
        x = sigmas[0] * noise
        batch_size = x.shape[0]
        for step_idx in range(len(sigmas) - 1):
            sigma = float(sigmas[step_idx].item())
            sigma_next = float(sigmas[step_idx + 1].item())
            sigma_up = math.sqrt(sigma_next**2 * (sigma**2 - sigma_next**2) / (sigma**2))
            sigma_down = math.sqrt(sigma_next**2 - sigma_up**2)
            sigma_mid = 0.5 * (sigma + sigma_down)

            denoised = denoise_fn(
                x,
                sigma=sigmas[step_idx].expand(batch_size),
                embedding=embedding,
                embedding_scale=self.embedding_scale,
                features=features,
            )
            d = (x - denoised) / sigma
            if sigma_down == 0.0:
                x = x + d * (sigma_down - sigma)
                continue
            x_mid = x + d * (sigma_mid - sigma)
            sigma_mid_t = torch.full((batch_size,), sigma_mid, device=device, dtype=sigmas.dtype)
            denoised_mid = denoise_fn(
                x_mid,
                sigma=sigma_mid_t,
                embedding=embedding,
                embedding_scale=self.embedding_scale,
                features=features,
            )
            d_mid = (x_mid - denoised_mid) / sigma_mid
            x = x + d_mid * (sigma_down - sigma)
            if sigma_up > 0.0:
                step_noise = torch.stack(
                    [
                        torch.randn(
                            (1, 2 * dim),
                            generator=gen,
                            device=device,
                            dtype=torch.float32,
                        )
                        for gen in generators
                    ],
                    dim=0,
                )
                x = x + step_noise * sigma_up
        return x.squeeze(1)

    def _synthesize_sentence_batch(
        self,
        token_batch: list[list[int]],
        references,
        previous_styles: list[object | None],
        generators: list[object],
    ):
        """True length-sorted batched StyleTTS 2 sentence forward pass."""
        import numpy as np
        import torch
        import torch.nn.utils.rnn as rnn_utils

        parts, device, dim = self._parts, self._device, self._style_dim
        batch_size = len(token_batch)

        lengths = torch.tensor([len(t) for t in token_batch], device=device, dtype=torch.long)
        max_t = int(lengths.max().item())
        token_ids = torch.zeros((batch_size, max_t), device=device, dtype=torch.long)
        for i, toks in enumerate(token_batch):
            token_ids[i, : len(toks)] = torch.tensor(toks, device=device, dtype=torch.long)
        mask = torch.arange(max_t, device=device).unsqueeze(0) >= lengths.unsqueeze(1)

        with autocast_ctx(device, self._dtype):
            encoded = parts.text_encoder(token_ids, lengths, mask)
            bert = parts.bert(token_ids, attention_mask=(~mask).int())
            bert = bert.masked_fill(mask.unsqueeze(-1), 0.0)

        # Diffusion cross-attention has no padding mask. Zero vectors still
        # change its softmax denominator, so use the valid token span only.
        style = torch.empty_like(references, dtype=torch.float32)
        for rows in exact_groups(map(len, token_batch)):
            width = len(token_batch[rows[0]])
            style[rows] = self._sample_adpm2_batched(
                embedding=bert[rows, :width].float(),
                features=references[rows].float(),
                generators=[generators[i] for i in rows],
            )

        blended = []
        for i, prev in enumerate(previous_styles):
            if prev is not None:
                blended.append(self.blend * prev + (1.0 - self.blend) * style[i])
            else:
                blended.append(style[i])
        style = torch.stack(blended, dim=0)

        acoustic = self.alpha * style[:, :dim] + (1.0 - self.alpha) * references[:, :dim]
        prosodic = self.beta * style[:, dim:] + (1.0 - self.beta) * references[:, dim:]

        with autocast_ctx(device, self._dtype):
            d_en = parts.bert_encoder(bert).transpose(-1, -2)
            prosody = parts.predictor.text_encoder(d_en, prosodic.to(d_en.dtype), lengths, mask)
            # Pack before BiLSTM so trailing padding never leaks into backward hidden states.
            packed = rnn_utils.pack_padded_sequence(
                prosody, lengths.cpu(), batch_first=True, enforce_sorted=False
            )
            hidden_packed, _ = parts.predictor.lstm(packed)
            hidden, _ = rnn_utils.pad_packed_sequence(hidden_packed, batch_first=True, total_length=max_t)
            raw_dur = torch.sigmoid(parts.predictor.duration_proj(hidden).float()).sum(-1)

        durations = raw_dur.round().clamp(min=1).long().masked_fill(mask, 0)
        frame_lens_list = durations.sum(dim=1).tolist()
        max_f = max(frame_lens_list)
        alignment = torch.zeros((batch_size, max_t, max_f), device=device, dtype=torch.float32)
        for i in range(batch_size):
            seq_len = int(lengths[i].item())
            frames = torch.repeat_interleave(torch.arange(seq_len, device=device), durations[i, :seq_len])
            alignment[i, frames, torch.arange(frames.shape[0], device=device)] = 1.0

        # Bucket equal-length frame counts before F0Ntrain/decoder so InstanceNorm1d never
        # computes statistics over trailing zero-padded frames.
        frame_groups: dict[int, list[int]] = {}
        for i, flen in enumerate(frame_lens_list):
            frame_groups.setdefault(int(flen), []).append(i)

        audio_by_row: list[np.ndarray | None] = [None] * batch_size
        prosody_f = prosody.float()
        encoded_f = encoded.float()
        prosodic_f = prosodic.float()
        acoustic_f = acoustic.float()
        for flen, idxs in frame_groups.items():
            idx_t = torch.tensor(idxs, device=device, dtype=torch.long)
            aln_g = alignment[idx_t, :, :flen]
            with autocast_ctx(device, self._dtype):
                pitch_g, energy_g = parts.predictor.F0Ntrain(
                    prosody_f[idx_t].transpose(-1, -2) @ aln_g, prosodic_f[idx_t]
                )
            with excitation_noise([generators[i] for i in idxs]):
                audio_g = parts.decoder(
                    encoded_f[idx_t] @ aln_g,
                    pitch_g.float(),
                    energy_g.float(),
                    acoustic_f[idx_t],
                )
            audio_np = audio_g.squeeze(1).detach().float().cpu().numpy()
            cut = max(1, audio_np.shape[-1] - TAIL)
            for pos, row_i in enumerate(idxs):
                audio_by_row[row_i] = audio_np[pos, :cut]

        next_styles = torch.cat([acoustic, prosodic], dim=-1)
        return complete(audio_by_row), next_styles

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to StyleTTS 2 Polish must have the same length")
        for lang in language:
            if lang.lower() != "pl":
                raise ValueError(f"StyleTTS 2 Polish speaks Polish only, not {lang!r}")

        import numpy as np
        import torch

        self._load()

        # Batch-phonemize all sentences across the entire batch in one espeak call.
        flat_raw: list[str] = []
        row_spans: list[tuple[int, int]] = []
        for item_text in text:
            found = re.findall(SENTENCE, item_text)
            start = len(flat_raw)
            flat_raw.extend(found)
            row_spans.append((start, len(flat_raw)))

        flat_tokens = self._phonemize_batch(flat_raw)
        row_sentences: list[list[list[int]]] = []
        for start, end in row_spans:
            sentences = [toks for toks in flat_tokens[start:end] if len(toks) > 1]
            longest = max(map(len, sentences), default=0)
            if longest > self._positions:
                raise GenerationLimitError(
                    f"StyleTTS 2 Polish reads at most {self._positions} tokens a sentence, one has {longest}"
                )
            if not sentences:
                raise RuntimeError("StyleTTS 2 Polish returned no audio")
            row_sentences.append(sentences)

        with gpu_inference_guard(self._device):
            references = styles_for_references(
                self._styles,
                reference_audio,
                self._sample_rate,
                self._to_mel,
                MEL_MEAN,
                MEL_STD,
                self._parts.style_encoder,
                self._parts.predictor_encoder,
                self._device,
                self._dtype,
            )
            generators = [torch.Generator(device=self._device).manual_seed(int(s) & 0xFFFFFFFF) for s in seed]
            row_waves: list[list[np.ndarray]] = [[] for _ in text]
            prev_styles: list[object | None] = [None] * len(text)
            max_sentences = max(len(s) for s in row_sentences)

            # Process sentence index k across all active rows in a single length-sorted batch.
            for sent_idx in range(max_sentences):
                active = [i for i, sents in enumerate(row_sentences) if sent_idx < len(sents)]
                active.sort(key=lambda i: len(row_sentences[i][sent_idx]))

                tok_batch = [row_sentences[i][sent_idx] for i in active]
                ref_batch = torch.cat([references[i] for i in active], dim=0)
                prev_batch = [prev_styles[i] for i in active]
                gen_batch = [generators[i] for i in active]

                waves_batch, next_styles = self._synthesize_sentence_batch(
                    tok_batch, ref_batch, prev_batch, gen_batch
                )
                for pos, row_idx in enumerate(active):
                    row_waves[row_idx].append(waves_batch[pos])
                    prev_styles[row_idx] = next_styles[pos]

        return [encode_wav_bytes(np.concatenate(waves), self._sample_rate) for waves in row_waves]
