"""LFM2.5-Audio 1.5B: Liquid AI's 1.5B speech and text model, used here for speech synthesis
only. English only (no Polish), LFM Open License v1.0. It does not clone voices:
`voice_id` names one of its four fixed voices (`US female`, `US male`, `UK female`, `UK male`).

Loads weights and tokenizer strictly offline from `model_dir`, runs true length-sorted
batched autoregressive generation (batched LFM2 backbone + batched 8-codebook Depthformer
with per-row `torch.Generator` float32 sampling), and decodes waveforms in a single batched
detokenizer forward pass.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import ordered

SAMPLE_RATE = 24000
END_OF_AUDIO = 2048
AUDIO_START_TOKEN = 128
IM_END_TOKEN = 7
SAMPLES_PER_FRAME = 1920
CHECK_EVERY = 8
DEFAULT_VOICE = "US female"

LFM2Precision = Literal["bf16", "fp16", "fp32"]


def _sample_codes_f32(
    logits,
    draws,
    *,
    temperature: float,
    top_k: int | None,
):
    """Sample one token per row in `float32` using pre-drawn per-row GPU uniform draws."""
    import torch

    scores = logits.float()
    if temperature <= 0.0 or top_k == 1:
        return scores.argmax(dim=-1)
    scores = scores / temperature
    if top_k is not None and 0 < top_k < scores.shape[-1]:
        kth = torch.topk(scores, top_k, dim=-1).values[:, -1:]
        scores = scores.masked_fill(scores < kth, -torch.inf)
    probs = torch.softmax(scores, dim=-1)
    cdf = probs.cumsum(dim=-1)
    cdf[:, -1] = 1.0
    return torch.searchsorted(cdf, draws.unsqueeze(1), right=True).clamp(max=scores.shape[-1] - 1).squeeze(1)


class LFM2Audio:
    """Stateful batched LFM2.5-Audio 1.5B TTS op loading strictly offline from `model_dir`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: LFM2Precision = "bf16",
        max_new_tokens: int = 512,
        audio_temperature: float = 0.8,
        audio_top_k: int | None = 64,
        default_voice: str = DEFAULT_VOICE,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"LFM2Audio does not support precision={precision!r}")
        if max_new_tokens <= 0:
            raise ValueError(f"LFM2Audio max_new_tokens must be positive, got {max_new_tokens!r}")
        if audio_temperature < 0:
            raise ValueError(f"LFM2Audio audio_temperature must be >= 0, got {audio_temperature!r}")
        if audio_top_k is not None and audio_top_k < 1:
            raise ValueError(f"LFM2Audio audio_top_k must be >= 1 or None, got {audio_top_k!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.precision: LFM2Precision = precision
        self.max_new_tokens = int(max_new_tokens)
        self.audio_temperature = float(audio_temperature)
        self.audio_top_k = audio_top_k
        self.default_voice = default_voice

        self._device = None
        self._dtype = None
        self._model = None
        self._tokenizer = None
        self._detokenizer = None

    def _load(self) -> None:
        from liquid_audio import LFM2AudioModel
        from liquid_audio.detokenizer import LFM2AudioDetokenizer
        from safetensors.torch import load_file
        from transformers import AutoTokenizer, Lfm2Config

        if not (self.model_dir / "config.json").is_file():
            raise FileNotFoundError(f"LFM2Audio config not found in {self.model_dir}")
        detok_dir = self.model_dir / "audio_detokenizer"
        if not (detok_dir / "config.json").is_file() or not (detok_dir / "model.safetensors").is_file():
            raise FileNotFoundError(f"LFM2Audio detokenizer assets not found in {detok_dir}")

        device, dtype = resolve_device_dtype(self.precision)
        tokenizer = AutoTokenizer.from_pretrained(str(self.model_dir), local_files_only=True)

        # Pass Path (not str) so liquid_audio.utils.get_model_dir never calls snapshot_download.
        # Load on CPU in target dtype first, apply optional checkpoint on CPU, then move to device.
        model = LFM2AudioModel.from_pretrained(self.model_dir, dtype=dtype, device="cpu")
        if self.checkpoint is not None:
            if not self.checkpoint.is_file():
                raise FileNotFoundError(f"LFM2Audio checkpoint not found at {self.checkpoint}")
            state = {
                k: v.to(dtype=dtype) if v.is_floating_point() else v
                for k, v in load_file(str(self.checkpoint), device="cpu").items()
            }
            model.load_state_dict(state)
            del state
        model = model.to(device=device, dtype=dtype).eval()

        detok_cfg_dict = json.loads((detok_dir / "config.json").read_text(encoding="utf-8"))
        if isinstance(detok_cfg_dict.get("layer_types"), list):
            detok_cfg_dict["layer_types"] = [
                "full_attention" if layer == "sliding_attention" else layer
                for layer in detok_cfg_dict["layer_types"]
            ]
        detok_config = Lfm2Config(**detok_cfg_dict)
        detok = LFM2AudioDetokenizer(detok_config)
        detok.load_state_dict(load_file(str(detok_dir / "model.safetensors"), device="cpu"))
        # Keep detokenizer in float32 for polar + irfft numerical stability.
        detok = detok.to(device=device).eval()

        self._device = device
        self._dtype = dtype
        self._model = model
        self._tokenizer = tokenizer
        self._detokenizer = detok

    def _sample_audio_batch(self, hidden, step_draws):
        """Batched 8-codebook Depthformer sampling for `(B, D)` hidden states on GPU."""
        import torch

        assert self._model is not None
        model = self._model
        batch_b = hidden.shape[0]
        codebooks = model.codebooks
        depth_dim = model.depthformer_dim

        depth_in = model.depth_linear(hidden).view(batch_b, codebooks, depth_dim)
        depth_tok = torch.zeros((batch_b, depth_dim), device=hidden.device, dtype=depth_in.dtype)
        depth_cache = None

        out_tokens = []
        for cb in range(codebooks):
            cur = (depth_in[:, cb, :] + depth_tok).unsqueeze(1)
            depth_out, depth_cache = model.depthformer.forward_cached(cur, depth_cache)
            logits = model.depth_embeddings[cb].get_logits(depth_out[:, 0, :])
            next_cb = _sample_codes_f32(
                logits,
                step_draws[:, cb],
                temperature=self.audio_temperature,
                top_k=self.audio_top_k,
            )
            out_tokens.append(next_cb)
            depth_tok = model.depth_embeddings[cb](next_cb)
        return torch.stack(out_tokens, dim=1)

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
            raise ValueError("All batched inputs to LFM2Audio must have the same length")
        if self._model is None:
            self._load()
        assert (
            self._model is not None
            and self._tokenizer is not None
            and self._detokenizer is not None
            and self._device is not None
        )

        import torch
        import torch.nn.functional as F

        prompt_seqs: list[list[int]] = []
        for item_text, item_lang, item_voice in zip(text, language, voice_id, strict=True):
            if item_lang.lower().split("-", 1)[0] != "en":
                raise ValueError(f"LFM2.5-Audio only supports English, not {item_lang!r}")
            voice = item_voice or self.default_voice
            prompt = (
                f"<|startoftext|><|im_start|>system\nPerform TTS. Use the {voice} voice.<|im_end|>\n"
                f"<|im_start|>user\n{item_text}<|im_end|>\n"
                "<|im_start|>assistant\n"
            )
            prompt_seqs.append(self._tokenizer.encode(prompt, add_special_tokens=False))

        order = sorted(range(len(text)), key=lambda i: len(prompt_seqs[i]))
        batch_size = len(order)
        device = self._device
        model = self._model
        codebooks = model.codebooks

        max_prompt = max(len(prompt_seqs[i]) for i in order)
        pad_id = self._tokenizer.pad_token_id
        if pad_id is None:
            pad_id = 0
        input_ids = torch.full((batch_size, max_prompt), pad_id, dtype=torch.long, device=device)
        attn_mask = torch.zeros((batch_size, max_prompt), dtype=torch.long, device=device)
        for b, orig_idx in enumerate(order):
            ids = prompt_seqs[orig_idx]
            input_ids[b, max_prompt - len(ids) :] = torch.tensor(ids, dtype=torch.long, device=device)
            attn_mask[b, max_prompt - len(ids) :] = 1

        uniform = torch.stack(
            [
                torch.rand(
                    (self.max_new_tokens, codebooks),
                    device=device,
                    dtype=torch.float32,
                    generator=torch.Generator(device=device).manual_seed(int(seed[orig_idx]) & 0xFFFFFFFF),
                )
                for orig_idx in order
            ],
            dim=0,
        ).clamp(1e-6, 1.0 - 1e-6)

        with gpu_inference_guard(device):
            in_emb = model.lfm.embed_tokens(input_ids)
            cache = None
            row_arange = torch.arange(batch_size, device=device)
            is_audio = torch.zeros(batch_size, dtype=torch.bool, device=device)
            finished = torch.zeros(batch_size, dtype=torch.bool, device=device)
            saw_eoa = torch.zeros(batch_size, dtype=torch.bool, device=device)
            audio_buf = torch.zeros(
                (batch_size, self.max_new_tokens, codebooks),
                dtype=torch.long,
                device=device,
            )
            audio_lens = torch.zeros(batch_size, dtype=torch.long, device=device)
            pad_emb = model.lfm.embed_tokens(torch.tensor([pad_id], dtype=torch.long, device=device))[0]
            eoa_fill = torch.full((batch_size, codebooks), END_OF_AUDIO, dtype=torch.long, device=device)

            # Pure-GPU masked decode loop: zero per-step GPU->CPU syncs (only every CHECK_EVERY).
            for step in range(self.max_new_tokens):
                lfm_out = model.lfm(
                    inputs_embeds=in_emb,
                    attention_mask=attn_mask,
                    past_key_values=cache,
                    use_cache=True,
                )
                hidden = lfm_out.last_hidden_state[:, -1]
                cache = lfm_out.past_key_values

                text_active = (~is_audio) & (~finished)
                audio_active = is_audio & (~finished)

                text_logits = F.linear(hidden, model.lfm.embed_tokens.weight).float()
                next_text = text_logits.argmax(dim=-1)
                text_emb = model.lfm.embed_tokens(next_text)

                slot = audio_lens.clamp(max=self.max_new_tokens - 1)
                next_codes = self._sample_audio_batch(hidden, uniform[row_arange, slot])
                eoa_mask = next_codes[:, 0] == END_OF_AUDIO
                next_codes = torch.where(eoa_mask.unsqueeze(1), eoa_fill, next_codes)
                audio_emb = (
                    model.audio_embedding(next_codes + model.codebook_offsets).sum(dim=1).to(hidden.dtype)
                )

                write_mask = audio_active & (~eoa_mask)
                audio_buf[row_arange, slot] = torch.where(
                    write_mask.unsqueeze(1), next_codes, audio_buf[row_arange, slot]
                )
                audio_lens = audio_lens + write_mask.long()
                saw_eoa = saw_eoa | (audio_active & eoa_mask)
                is_audio = torch.where(
                    text_active,
                    next_text == AUDIO_START_TOKEN,
                    torch.where(audio_active & eoa_mask, False, is_audio),
                )
                finished = finished | (text_active & (next_text == IM_END_TOKEN))

                next_emb = torch.where(
                    audio_active.unsqueeze(1),
                    audio_emb,
                    torch.where(text_active.unsqueeze(1), text_emb, pad_emb.unsqueeze(0)),
                )
                in_emb = next_emb.unsqueeze(1)
                step_mask = (~finished).long().unsqueeze(1)
                attn_mask = torch.cat([attn_mask, step_mask], dim=1)

                if (step + 1) % CHECK_EVERY == 0 and bool(finished.all().item()):
                    break

            lens_list = audio_lens.tolist()
            eoa_list = saw_eoa.tolist()
            for length, ended in zip(lens_list, eoa_list, strict=True):
                if not ended:
                    raise GenerationLimitError("LFM2.5-Audio reached its generation limit")
                if length <= 0:
                    raise RuntimeError("LFM2.5-Audio returned no audio")

            # Bucket by exact frame length so full_attention never attends to trailing code-0 pads.
            length_buckets: dict[int, list[int]] = {}
            for b, n_frames in enumerate(lens_list):
                length_buckets.setdefault(int(n_frames), []).append(b)

            results: list[bytes | None] = [None] * batch_size
            for n_frames, b_indices in length_buckets.items():
                idx_t = torch.tensor(b_indices, dtype=torch.long, device=device)
                codes_bct = audio_buf.index_select(0, idx_t)[:, :n_frames, :].transpose(1, 2).contiguous()
                waveforms = self._detokenizer(codes_bct).float().cpu().numpy()
                n_samples = n_frames * SAMPLES_PER_FRAME
                for pos, b in enumerate(b_indices):
                    results[order[b]] = encode_wav_bytes(waveforms[pos, :n_samples], SAMPLE_RATE)

        return ordered(results)
