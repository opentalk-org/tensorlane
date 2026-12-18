"""Coqui XTTS-v2: a 750M GPT over audio codes with a HiFi-GAN decoder, 24 kHz, 17 languages
(Polish and English included), Coqui Public Model License (non-commercial). It clones the
voice of a reference recording (no transcript used).

Runs the GPT's decoding loop over all sentences of the incoming batch with a
batched KV cache and optional CUDA graph capture (`Steps`), per-row RNG, and CPU-offloaded
reference voice cache.
"""

from pathlib import Path

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..autoregressive import causal_mask
from ..multimodal.audio8_fast import _maybe_quantize_int8
from .coqui_decoder import decode

# Positions by which the attention cache grows.
WINDOW = 256
# Steps between two looks at which sentences have ended.
CHECK = 8
# The sentences of a take draw from seeds this far apart.
SENTENCE_SEED = 1_000_003
MAX_VOICE_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


def _load_xtts(model_dir: Path, checkpoint: Path | None, precision: Precision):
    from TTS.tts.configs.xtts_config import XttsConfig
    from TTS.tts.models.xtts import Xtts

    device, dtype = resolve_device_dtype(precision)
    config = XttsConfig()
    config.load_json(str(model_dir / "config.json"))
    model = Xtts(config)
    model.load_checkpoint(
        config,
        checkpoint_dir=str(model_dir),
        checkpoint_path=str(checkpoint) if checkpoint is not None else None,
    )
    # Cast GPT to target dtype on CPU before moving to GPU to avoid fp32+bf16 peak VRAM spike.
    model.gpt.to(dtype=dtype)
    model = model.to(device)
    model.eval()
    _maybe_quantize_int8(model.gpt, precision)
    return model, device


class CoquiXTTS:
    """Stateful Coqui XTTS-v2 voice-cloning op with batched GPT KV-cache decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        temperature: float = 0.75,
        repetition_penalty: float = 5.0,
        top_k: int = 50,
        top_p: float = 0.85,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Coqui XTTS-v2 does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.temperature = temperature
        self.repetition_penalty = repetition_penalty
        self.top_k = top_k
        self.top_p = top_p
        self.compile_step = compile_step
        self.model = None
        self._device = None
        self._voice_cache: RefCache[tuple[object, object]] = RefCache(max_entries=MAX_VOICE_CACHE)

    def _load(self) -> None:
        self.model, self._device = _load_xtts(self.model_dir, self.checkpoint, self.precision)

    def _compute_voices(self, references):
        """Use a fixed enrollment window, cycling shorter clips. No neighbor-dependent silence."""
        import torch

        model, config = self.model, self.model.config
        width = int(min(config.gpt_cond_len, config.max_ref_len) * 22050)
        samples = []
        for data in references:
            wave = torch.from_numpy(decode_wav_bytes(data, rate=22050)[0])
            if len(wave) < 0.33 * 22050 or not wave.abs().max():
                raise ValueError("XTTS requires at least 330 ms of nonempty reference speech")
            samples.append(wave.repeat(-(-width // len(wave)))[:width])
        audio = torch.stack(samples).to(self._device)
        if config.sound_norm_refs:
            audio = audio / audio.abs().amax(dim=1, keepdim=True) * 0.75
        speaker = model.get_speaker_embedding(audio, 22050).cpu()
        _, dtype = resolve_device_dtype(self.precision)
        with autocast_ctx(self._device, dtype):
            style = model.get_gpt_cond_latents(
                audio,
                22050,
                length=config.gpt_cond_len,
                chunk_length=config.gpt_cond_chunk_len,
            ).cpu()
        return list(zip(style.split(1), speaker.split(1), strict=True))

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"reference_audio={len(reference_audio)}, seed={len(seed)}"
            )
        if not text:
            return []
        if self.model is None:
            self._load()

        import torch

        model = self.model
        n = len(text)
        sentences: list[tuple] = []
        with gpu_inference_guard(self._device):
            voices = self._voice_cache.get_many(reference_audio, self._compute_voices)
            for at, (gpt_cond, speaker_emb) in enumerate(voices):
                for index, prefix in enumerate(_prefixes(model, text[at], language[at], gpt_cond)):
                    sentences.append((at, index, speaker_emb, prefix))
            # Sort sentences by prefix length to minimize padding waste.
            if not sentences:
                raise ValueError("Coqui XTTS-v2 received no synthesizable sentences")
            sentences.sort(key=lambda sentence: len(sentence[3]))
            waves: dict[tuple[int, int], object] = {}
            made = _latents(
                model.gpt,
                [prefix for _, _, _, prefix in sentences],
                [seed[at] + SENTENCE_SEED * index for at, index, _, _ in sentences],
                temperature=self.temperature,
                repetition_penalty=self.repetition_penalty,
                top_k=self.top_k,
                top_p=self.top_p,
                use_cuda_graph=self.compile_step,
            )
            if any(row is None for row in made):
                raise GenerationLimitError("XTTS-v2 reached its generation limit")
            decoded = decode(model.hifigan_decoder, made, [item[2] for item in sentences])
            for (at, index, _, _), wave in zip(sentences, decoded, strict=True):
                waves[at, index] = wave

            outputs: list[bytes] = []
            sample_rate = int(model.config.audio.output_sample_rate)
            for at in range(n):
                parts = [waves[key] for key in sorted(waves) if key[0] == at]
                if not parts:
                    raise RuntimeError("XTTS-v2 returned no audio")
                samples = torch.cat(parts).cpu().numpy()
                outputs.append(encode_wav_bytes(samples, sample_rate))
        return outputs


def _prefixes(model, text: str, language: str, conditioning):
    """Per sentence of a text, what the GPT reads before the first audio code, [length, width]."""
    import torch
    from TTS.tts.layers.xtts.tokenizer import split_sentence

    gpt = model.gpt
    device = gpt.mel_embedding.weight.device
    dtype = gpt.mel_embedding.weight.dtype
    lang = language.split("-")[0].lower()
    if lang not in model.tokenizer.char_limits:
        raise ValueError(f"Coqui XTTS-v2 does not support language {language!r}")
    prefixes = []
    for sentence in split_sentence(text, lang, model.tokenizer.char_limits[lang]):
        cleaned = sentence.strip().lower()
        if not cleaned:
            continue
        tokens = model.tokenizer.encode(cleaned, lang=lang)
        if len(tokens) >= model.args.gpt_max_text_tokens:
            raise ValueError(f"XTTS-v2 reads at most {model.args.gpt_max_text_tokens} tokens in a sentence")
        tokens_t = torch.tensor([gpt.start_text_token, *tokens, gpt.stop_text_token], device=device)
        start = torch.tensor([gpt.start_audio_token], device=device)
        prefixes.append(
            torch.cat(
                [
                    conditioning[0].to(device=device, dtype=dtype),
                    (gpt.text_embedding(tokens_t) + gpt.text_pos_embedding.emb.weight[: len(tokens_t)]).to(
                        dtype=dtype
                    ),
                    (gpt.mel_embedding(start) + gpt.mel_pos_embedding.emb.weight[:1]).to(dtype=dtype),
                ]
            )
        )
    if not prefixes:
        raise ValueError(f"Coqui XTTS-v2 received empty text {text!r}")
    return prefixes


def _latents(
    gpt,
    prefixes,
    seeds: list[int],
    temperature: float,
    repetition_penalty: float,
    top_k: int,
    top_p: float,
    use_cuda_graph: bool = False,
):
    """`GPT.generate` and latent readout for a batch of sentences with per-row RNG."""
    import torch

    device = prefixes[0].device
    limit = gpt.max_gen_mel_tokens
    generators = [torch.Generator(device).manual_seed(seed) for seed in seeds]
    steps = Steps(gpt, prefixes, use_cuda_graph=use_cuda_graph)
    try:
        seen = torch.zeros(len(seeds), gpt.num_audio_tokens, dtype=torch.bool, device=device)
        seen[:, [1, gpt.start_audio_token]] = True
        latents = torch.zeros(
            len(seeds),
            limit,
            steps.first.shape[1],
            dtype=steps.first.dtype,
            device=device,
        )
        lengths = torch.zeros(len(seeds), dtype=torch.long, device=device)
        rows = torch.arange(len(seeds), device=device)
        state = steps.first
        for step in range(limit):
            latents[rows, step] = state
            logits = gpt.mel_head(state).float()
            penalised = torch.where(logits < 0, logits * repetition_penalty, logits / repetition_penalty)
            values, codes = torch.topk(torch.where(seen, penalised, logits) / temperature, top_k)
            likely = torch.softmax(values, dim=-1)
            likely = likely.masked_fill(likely.cumsum(-1) - likely >= top_p, 0.0)
            noise = torch.stack(
                [
                    torch.empty_like(likely[0], dtype=torch.float32).exponential_(generator=generator)
                    for generator in generators
                ]
            ).clamp(min=1e-12)
            # Log-space Gumbel-max avoids 0.0 / 0.0 = NaN when top-p masks probabilities to 0.
            scores = torch.where(
                likely > 0,
                torch.log(likely.clamp(min=1e-30)) - torch.log(noise),
                torch.full_like(likely, -torch.inf),
            )
            code = codes.gather(1, torch.argmax(scores, dim=-1, keepdim=True))
            seen.scatter_(1, code, True)
            ended = (code[:, 0] == gpt.stop_audio_token) & (lengths[rows] == 0)
            lengths[rows] = torch.where(ended, step + 1, lengths[rows])
            if (step + 1) % CHECK == 0:
                keep = lengths[rows] == 0
                running = int(keep.sum())
                if not running:
                    break
                if running <= len(rows) // 2:
                    rows, seen, code = rows[keep], seen[keep], code[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep)
            if step + 1 < limit:
                state = steps.step(code)
        return [
            None if not 0 < length < limit - 2 else row[:length]
            for row, length in zip(latents, lengths.tolist(), strict=True)
        ]
    finally:
        steps.reset()


class Steps:
    """The GPT's step for one more audio code with dynamic KV-cache growth and optional CUDA graph."""

    def __init__(self, gpt, prefixes, use_cuda_graph: bool = False) -> None:
        import torch

        self.gpt, self.blocks, self.heads = gpt, gpt.gpt.h, gpt.heads
        self.use_cuda_graph = use_cuda_graph
        sizes = [len(prefix) for prefix in prefixes]
        self.at = max(sizes)
        device = prefixes[0].device
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        self.code = torch.tensor([1], device=device)
        self.keys, self.values = [], []
        x = torch.nn.utils.rnn.pad_sequence(prefixes, batch_first=True, padding_side="left")
        mask = causal_mask(self.starts, self.at)
        for block in self.blocks:
            query, key, value = (
                part.view(len(prefixes), self.at, self.heads, -1).transpose(1, 2)
                for part in block.attn.c_attn(block.ln_1(x)).chunk(3, dim=-1)
            )
            attended = torch.nn.functional.scaled_dot_product_attention(query, key, value, attn_mask=mask)
            x = x + block.attn.c_proj(attended.transpose(1, 2).reshape(x.shape))
            x = x + block.mlp(block.ln_2(x))
            self.keys.append(key)
            self.values.append(value)
        self.first = gpt.final_norm(gpt.gpt.ln_f(x[:, -1]))
        self.graph = None
        self._fit()

    def reset(self) -> None:
        self.keys.clear()
        self.values.clear()
        self.graph = None

    def _fit(self, keep=None) -> None:
        width = (self.at // WINDOW + 1) * WINDOW
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        self.graph = None

    def keep(self, rows) -> None:
        self.starts = self.starts[rows]
        self._fit(rows)

    def step(self, ids):
        import torch

        if self.at == self.keys[0].shape[2]:
            self._fit()
        if not self.use_cuda_graph or ids.device.type != "cuda":
            self.ids = ids
            state = self._state()
        else:
            if self.graph is None:
                self.ids = ids.clone()
                self._state()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.state = self._state()
            else:
                self.ids.copy_(ids)
            self.graph.replay()
            state = self.state
        self.position += 1
        self.code += 1
        self.at += 1
        return state

    def _state(self):
        import torch

        gpt = self.gpt
        x = gpt.mel_embedding(self.ids) + gpt.mel_pos_embedding.emb.weight.index_select(0, self.code)
        rows, _, width = x.shape
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position),
            0.0,
            -torch.inf,
        )
        mask = mask[:, None, None, :]
        for block, keys, values in zip(self.blocks, self.keys, self.values, strict=True):
            query, key, value = (
                part.view(rows, 1, self.heads, -1).transpose(1, 2)
                for part in block.attn.c_attn(block.ln_1(x)).chunk(3, dim=-1)
            )
            keys.index_copy_(2, self.position, key)
            values.index_copy_(2, self.position, value)
            scores = torch.matmul(query, keys.transpose(-1, -2)).float() / query.shape[-1] ** 0.5 + mask
            attended = torch.matmul(torch.softmax(scores, dim=-1).to(values.dtype), values)
            x = x + block.attn.c_proj(attended.transpose(1, 2).reshape(rows, 1, width))
            x = x + block.mlp(block.ln_2(x))
        return gpt.final_norm(gpt.gpt.ln_f(x))[:, 0]
