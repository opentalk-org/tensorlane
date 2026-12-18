"""Soprano 1.1 80M: an 80M language model over the hidden states of a Vocos decoder, 32 kHz,
English only (no Polish), Apache 2.0. One fixed voice, no cloning.

Loads the LLM and Vocos decoder strictly from ``model_dir`` (with ``local_files_only=True``,
zero warmup waste, and CPU-side dtype cast before GPU transfer), runs true batched
autoregressive decoding with per-row ``torch.Generator`` float32 Gumbel-max sampling and
repetition-penalty tracking. Vocos decodes sentences with matching frame counts together.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    gpu_inference_guard,
    resolve_device_dtype,
)

SAMPLE_RATE = 32000
TOKEN_SIZE = 2048
MAX_NEW_TOKENS = 512
STOP_CHECK_INTERVAL = 8
MIN_SENTENCE_CHARS = 30
SUPPORTED_VOICES = frozenset({"default", "soprano"})
SopranoPrecision = Literal["bf16", "fp16", "fp32"]


def _preprocess_texts(texts: list[str], min_length: int = MIN_SENTENCE_CHARS) -> list[tuple[str, int, int]]:
    """Split and merge sentences matching ``SopranoTTS._preprocess_text``."""
    from soprano.utils.text_normalizer import clean_text
    from soprano.utils.text_splitter import split_and_recombine_text

    out: list[tuple[str, int, int]] = []
    for text_idx, raw_text in enumerate(texts):
        cleaned = clean_text(raw_text.strip())
        if not cleaned.strip():
            raise ValueError(f"Soprano has no speakable text at row {text_idx}")
        sentences = split_and_recombine_text(cleaned)
        processed = [s for s in sentences if s]
        if not processed:
            processed = [cleaned]

        if min_length > 0 and len(processed) > 1:
            merged: list[str] = []
            i = 0
            while i < len(processed):
                cur = processed[i]
                if len(cur) < min_length:
                    if merged:
                        merged[-1] = f"{merged[-1]} {cur}".strip()
                    elif i + 1 < len(processed):
                        processed[i + 1] = f"{cur} {processed[i + 1]}".strip()
                    else:
                        merged.append(cur)
                else:
                    merged.append(cur)
                i += 1
            processed = merged

        for sent_idx, sentence in enumerate(processed):
            out.append((f"[STOP][TEXT]{sentence}[START]", text_idx, sent_idx))
    return out


def _sample_next_tokens(
    logits,
    seen_mask,
    generators: list,
    temperature: float,
    top_p: float,
    repetition_penalty: float,
):
    """Per-row deterministic sampling in float32 with repetition penalty and top-p."""
    import torch
    import torch.nn.functional as F

    scores = logits.float()
    if repetition_penalty != 1.0:
        penalized = torch.where(scores > 0.0, scores / repetition_penalty, scores * repetition_penalty)
        scores = torch.where(seen_mask, penalized, scores)

    if temperature == 0.0:
        return scores.argmax(dim=-1)

    scores = scores / temperature
    if top_p < 1.0:
        sorted_logits, sorted_indices = torch.sort(scores, descending=True, dim=-1)
        sorted_probs = F.softmax(sorted_logits, dim=-1)
        cum_probs = torch.cumsum(sorted_probs, dim=-1)
        remove = cum_probs > top_p
        remove[:, 1:] = remove[:, :-1].clone()
        remove[:, 0] = False
        sorted_logits = sorted_logits.masked_fill(remove, float("-inf"))
        scores = torch.full_like(scores, float("-inf")).scatter_(1, sorted_indices, sorted_logits)

    log_probs = F.log_softmax(scores, dim=-1)
    bsz, vocab = log_probs.shape
    u = torch.empty((bsz, vocab), device=log_probs.device, dtype=torch.float32)
    for i, gen in enumerate(generators):
        u[i].uniform_(1e-6, 1.0 - 1e-6, generator=gen)
    gumbel = -torch.log(-torch.log(u))
    return (log_probs + gumbel).argmax(dim=-1)


class Soprano:
    """Stateful batched Soprano 1.1 80M op (offline, lean VRAM, per-row deterministic)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: SopranoPrecision = "bf16",
        top_p: float = 0.95,
        temperature: float = 0.0,
        repetition_penalty: float = 1.2,
        max_new_tokens: int = MAX_NEW_TOKENS,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported Soprano precision {precision!r}")
        if not (0.0 < float(top_p) <= 1.0):
            raise ValueError(f"Soprano top_p must be in (0, 1], got {top_p!r}")
        if float(temperature) < 0.0:
            raise ValueError(f"Soprano temperature must be non-negative, got {temperature!r}")
        if float(repetition_penalty) <= 0.0:
            raise ValueError(f"Soprano repetition_penalty must be positive, got {repetition_penalty!r}")
        if int(max_new_tokens) <= 0:
            raise ValueError(f"Soprano max_new_tokens must be positive, got {max_new_tokens!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: SopranoPrecision = precision
        self.top_p = float(top_p)
        self.temperature = float(temperature)
        self.repetition_penalty = float(repetition_penalty)
        self.max_new_tokens = int(max_new_tokens)
        self._llm = None
        self._tokenizer = None
        self._decoder = None
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        if self._llm is not None:
            return
        import torch
        from soprano.vocos.decoder import SopranoDecoder
        from transformers import AutoModelForCausalLM, AutoTokenizer

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Soprano model_dir not found at {self.model_dir}")
        decoder_path = self.model_dir / "decoder.pth"
        if not decoder_path.is_file():
            raise FileNotFoundError(f"Soprano decoder.pth not found at {decoder_path}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Soprano checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        tokenizer = AutoTokenizer.from_pretrained(str(self.model_dir), local_files_only=True)
        tokenizer.padding_side = "left"
        if tokenizer.pad_token_id is None:
            tokenizer.pad_token_id = tokenizer.eos_token_id

        # Load and cast on CPU before moving to GPU to avoid fp32+bf16 VRAM spikes.
        llm = AutoModelForCausalLM.from_pretrained(
            str(self.model_dir),
            dtype=dtype,
            local_files_only=True,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            llm.load_state_dict(load_file(str(self.checkpoint), device="cpu"))
            llm.to(dtype=dtype)
        llm = llm.to(device=device).eval()

        decoder = SopranoDecoder()
        decoder.load_state_dict(torch.load(decoder_path, map_location="cpu", weights_only=True))
        decoder = decoder.to(device=device, dtype=torch.float32).eval()

        self._device = device
        self._dtype = dtype
        self._tokenizer = tokenizer
        self._llm = llm
        self._decoder = decoder

    def _generate_hidden_states(
        self,
        prompts: list[str],
        seeds: list[int],
    ) -> list:
        import torch

        assert self._llm is not None and self._tokenizer is not None and self._device is not None
        device = self._device
        bsz = len(prompts)
        inputs = self._tokenizer(
            prompts,
            return_tensors="pt",
            padding=True,
            truncation=False,
        )
        if inputs["input_ids"].shape[1] > 512:
            raise ValueError("Soprano sentence exceeds the 512-token input limit")
        input_ids = inputs["input_ids"].to(device)
        attn_mask = inputs["attention_mask"].to(device)
        eos_id = int(self._llm.config.eos_token_id)
        pad_id = int(self._tokenizer.pad_token_id)
        vocab_size = int(self._llm.config.vocab_size)
        hidden_dim = int(self._llm.config.hidden_size)

        seen_mask = torch.zeros((bsz, vocab_size), device=device, dtype=torch.bool)
        valid_prompt = attn_mask.bool()
        for i in range(bsz):
            seen_mask[i].index_fill_(0, input_ids[i][valid_prompt[i]], True)

        generators = [torch.Generator(device=device).manual_seed(int(s) & 0xFFFFFFFF) for s in seeds]

        hidden_buf = torch.empty((bsz, self.max_new_tokens, hidden_dim), device=device, dtype=torch.float32)
        lengths = torch.zeros(bsz, device=device, dtype=torch.long)
        finished = torch.zeros(bsz, device=device, dtype=torch.bool)
        row_idx = torch.arange(bsz, device=device)

        outputs = self._llm(
            input_ids=input_ids,
            attention_mask=attn_mask,
            use_cache=True,
            output_hidden_states=True,
        )
        past_key_values = outputs.past_key_values
        last_hidden = outputs.hidden_states[-1][:, -1, :].float()
        logits = outputs.logits[:, -1, :]

        for step in range(self.max_new_tokens):
            next_tok = _sample_next_tokens(
                logits,
                seen_mask,
                generators,
                self.temperature,
                self.top_p,
                self.repetition_penalty,
            )
            just_ended = next_tok == eos_id
            keep = (~finished) & (~just_ended)
            write_pos = lengths.clamp(max=self.max_new_tokens - 1)
            prev = hidden_buf[row_idx, write_pos]
            hidden_buf[row_idx, write_pos] = torch.where(keep.unsqueeze(1), last_hidden, prev)
            lengths = lengths + keep.long()
            seen_mask.scatter_(1, next_tok.unsqueeze(1), True)
            finished = finished | just_ended
            if ((step + 1) % STOP_CHECK_INTERVAL == 0 or step + 1 == self.max_new_tokens) and bool(
                finished.all().item()
            ):
                break
            if step + 1 >= self.max_new_tokens:
                break

            feed_tok = torch.where(finished, torch.full_like(next_tok, pad_id), next_tok).unsqueeze(1)
            attn_mask = torch.cat([attn_mask, (~finished).to(dtype=attn_mask.dtype).unsqueeze(1)], dim=1)
            outputs = self._llm(
                input_ids=feed_tok,
                attention_mask=attn_mask,
                past_key_values=past_key_values,
                use_cache=True,
                output_hidden_states=True,
            )
            past_key_values = outputs.past_key_values
            last_hidden = outputs.hidden_states[-1][:, -1, :].float()
            logits = outputs.logits[:, -1, :]

        if not bool(finished.all().item()):
            raise GenerationLimitError("Soprano reached its generation limit")

        len_list = lengths.tolist()
        return [hidden_buf[i, : len_list[i]] for i in range(bsz)]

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
            raise ValueError("All batched inputs to Soprano must have the same length")
        for lang in language:
            if lang.lower() != "en":
                raise ValueError(f"Soprano speaks English only, not {lang!r}")
        for voice in voice_id:
            if voice is not None and voice.lower() not in SUPPORTED_VOICES:
                raise ValueError(f"Soprano has a single fixed voice, got unsupported voice_id {voice!r}")

        import numpy as np
        import torch

        self._load()
        assert self._decoder is not None and self._device is not None

        sentence_data = _preprocess_texts(text)
        prompts = [p for p, _, _ in sentence_data]
        sent_seeds = [int(seed[text_idx]) + sent_idx for _, text_idx, sent_idx in sentence_data]

        num_texts = len(text)
        audio_parts: list[list[np.ndarray | None]] = [[] for _ in range(num_texts)]
        for _, text_idx, _ in sentence_data:
            audio_parts[text_idx].append(None)

        with gpu_inference_guard(self._device):
            hidden_states = self._generate_hidden_states(prompts, sent_seeds)

            # Bucket equal hidden-state lengths so Vocos ConvNeXt never sees left-padding bleed.
            buckets: dict[int, list[int]] = {}
            for orig_idx, hs in enumerate(hidden_states):
                seq_len = int(hs.size(0))
                if seq_len < 2:
                    _, row, sentence = sentence_data[orig_idx]
                    raise ValueError(f"Soprano generated no audio at row {row}, sentence {sentence}")
                buckets.setdefault(seq_len, []).append(orig_idx)

            hidden_dim = int(hidden_states[0].size(1))
            for seq_len in sorted(buckets, reverse=True):
                indices = buckets[seq_len]
                batch_hs = torch.stack([hidden_states[i].transpose(0, 1) for i in indices], dim=0).to(
                    device=self._device, dtype=torch.float32
                )
                if batch_hs.shape[1] != hidden_dim:
                    raise ValueError(
                        f"Unexpected Soprano hidden dim {batch_hs.shape[1]}, expected {hidden_dim}"
                    )
                decoded = self._decoder(batch_hs).detach().float().cpu().numpy()
                keep_samples = (seq_len - 1) * TOKEN_SIZE
                for pos, orig_idx in enumerate(indices):
                    _, text_idx, sent_idx = sentence_data[orig_idx]
                    wav = decoded[pos].reshape(-1)
                    audio_parts[text_idx][sent_idx] = wav[-keep_samples:]

        outputs: list[bytes] = []
        for row, parts in enumerate(audio_parts):
            if not parts or any(part is None or not part.size for part in parts):
                raise ValueError(f"Soprano returned incomplete audio at row {row}")
            outputs.append(encode_wav_bytes(np.concatenate(parts), SAMPLE_RATE))
        return outputs
