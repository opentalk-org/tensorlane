from __future__ import annotations

import subprocess
import tempfile
from collections import defaultdict
from pathlib import Path

from ....common.runtime import (
    GenerationLimitError,
    autocast_ctx,
)
from ..inference import ordered, torch_override

MBD_RATE = 24000
ENHANCED_RATE = 48000
WINDOW = 256
CHECK = 16
END_OF_AUDIO = 2048
SECOND_STAGE_PAD = 1024
SECOND_STAGE_TOP_K = 200
NUM_CODEBOOKS = 8
MIN_WAV_SAMPLES = 9600


def _mbd_tokens_to_wav_deterministic(mbd, codes, row_seeds: list[int], device):
    """Run batched MultiBandDiffusion with per-row deterministic Gaussian noise."""
    import torch

    batch_size = len(row_seeds)
    generators = [torch.Generator(device=device).manual_seed(row_seed) for row_seed in row_seeds]
    orig_randn_like = torch.randn_like

    def _per_row_randn_like(tensor, *args, **kwargs):
        if tensor.ndim >= 1 and tensor.shape[0] == batch_size:
            out_dtype = kwargs.get("dtype", tensor.dtype)
            out_device = kwargs.get("device", tensor.device)
            return torch.stack(
                [
                    torch.randn(
                        tensor.shape[1:],
                        dtype=out_dtype,
                        device=out_device,
                        generator=gen,
                    )
                    for gen in generators
                ],
                dim=0,
            )
        return orig_randn_like(tensor, *args, **kwargs)

    with (
        torch.amp.autocast(device_type="cuda", dtype=torch.float32),
        torch_override(torch.randn_like, _per_row_randn_like),
    ):
        return mbd.tokens_to_wav(codes)


def _second_stage_batch(model, texts, stage1_tokens, speakers, seeds, device, dtype):
    """Batched non-causal stage-2 GPT + bucketed deterministic MultiBandDiffusion decode."""
    import torch
    from audiocraft.data.audio_utils import normalize_audio

    ctx_window = model.second_ctx_window
    padded_inputs: list[list[list[int]]] = []
    for norm_text, tokens in zip(texts, stage1_tokens, strict=True):
        _, codes = model.codebooks([tokens])
        text_tokens = model.second_tokenizer.encode(norm_text)
        hierarchies = [
            text_tokens + codes[0] + [SECOND_STAGE_PAD],
            [SECOND_STAGE_PAD] * len(text_tokens) + codes[1] + [SECOND_STAGE_PAD],
        ]
        padded_row = []
        for h in hierarchies:
            if len(h) > ctx_window:
                raise GenerationLimitError(
                    f"MetaVoice stage-2 sequence length {len(h)} exceeds context window {ctx_window}"
                )
            padded_row.append(h + [SECOND_STAGE_PAD] * (ctx_window - len(h)))
        padded_inputs.append(padded_row)

    in_x = torch.tensor(padded_inputs, dtype=torch.long, device=device)
    speaker_embs = torch.cat(speakers, dim=0) if model.second_speaker_cond else None

    with autocast_ctx(device, dtype):
        list_logits, _ = model.second_model(in_x, speaker_embs=speaker_embs)

    # Per-row deterministic float32 top-k sampling across all predicted codebooks.
    generators = [torch.Generator(device=device).manual_seed(row_seed) for row_seed in seeds]
    sampled_heads = []
    for head_logits in list_logits:
        logits_f32 = head_logits.float()
        top_v, _ = torch.topk(logits_f32, min(SECOND_STAGE_TOP_K, logits_f32.shape[-1]), dim=-1)
        logits_f32 = logits_f32.masked_fill(logits_f32 < top_v[..., -1:], -torch.inf)
        probs = torch.softmax(logits_f32, dim=-1)
        noise = torch.stack(
            [
                torch.empty(probs.shape[1:], device=device, dtype=torch.float32)
                .exponential_(generator=gen)
                .clamp_min(1e-7)
                for gen in generators
            ]
        )
        sampled_heads.append(torch.argmax(probs / noise, dim=-1))

    y = torch.stack(sampled_heads, dim=1)
    b_tokens = torch.cat([in_x, y], dim=1)

    extracted_codes: list[object] = []
    code_lengths: list[int] = []
    for row_tokens in b_tokens.tolist():
        _, audio_ids = model.tilted_decode(row_tokens)
        row_t = torch.tensor(audio_ids, dtype=torch.long, device=device)
        if row_t.shape[0] < NUM_CODEBOOKS:
            pad_cb = torch.zeros(
                (NUM_CODEBOOKS - row_t.shape[0], row_t.shape[1]),
                dtype=torch.long,
                device=device,
            )
            row_t = torch.cat([row_t, pad_cb], dim=0)
        extracted_codes.append(row_t)
        code_lengths.append(int(row_t.shape[1]))

    # Bucket by equal code length so codebook-0 padding never bleeds into shorter rows.
    buckets: dict[int, list[int]] = defaultdict(list)
    for b, length in enumerate(code_lengths):
        buckets[length].append(b)

    results: list[object | None] = [None] * len(extracted_codes)
    for bucket in buckets.values():
        bucket_codes = torch.stack([extracted_codes[b] for b in bucket], dim=0)
        bucket_seeds = [seeds[b] for b in bucket]
        wav_batch = _mbd_tokens_to_wav_deterministic(model.mbd, bucket_codes, bucket_seeds, device)
        for local_idx, b in enumerate(bucket):
            row_wav = wav_batch[local_idx].float().cpu()
            if row_wav.shape[-1] < MIN_WAV_SAMPLES:
                raise RuntimeError("MetaVoice predicted waveform shorter than 400 ms")
            normed = normalize_audio(
                row_wav,
                sample_rate=MBD_RATE,
                strategy="loudness",
                loudness_compressor=True,
            )
            results[b] = normed.squeeze(0).numpy()
    return ordered(results)


def _first_stage(
    model,
    prompts,
    speakers,
    seeds: list[int],
    top_p: float,
    guidance_scale: float,
    temperature: float,
    use_cuda_graph: bool,
):
    import torch

    device = prompts[0].device
    limit = model.config.block_size
    sizes = [len(prompt) for prompt in prompts]
    longest = max(sizes)
    inv_temp = 1.0 / max(temperature, 1e-5)
    generators = [torch.Generator(device).manual_seed(row_seed) for row_seed in seeds]
    budget = torch.tensor([limit - size for size in sizes], device=device)
    made = torch.zeros(len(prompts), limit, dtype=torch.int, device=device)
    lengths = torch.zeros(len(prompts), dtype=torch.long, device=device)
    rows = torch.arange(len(prompts), device=device)
    voice = model.speaker_cond_pos(torch.cat(speakers))[:, None]
    steps = _Steps(
        model,
        torch.tensor([longest - size for size in sizes] * 2, device=device),
        torch.cat([voice, torch.zeros_like(voice)]),
        use_cuda_graph=use_cuda_graph,
    )
    padded = [torch.nn.functional.pad(prompt, (longest - len(prompt), 0)) for prompt in prompts]
    logits = steps.prefill(torch.stack(padded).repeat(2, 1))
    for step in range(limit - min(sizes)):
        conditioned, unconditioned = logits.float().chunk(2)
        guided = (guidance_scale * conditioned + (1.0 - guidance_scale) * unconditioned) * inv_temp
        ordered, order = torch.sort(guided, descending=False)
        unlikely = ordered.softmax(dim=-1).cumsum(dim=-1) <= (1.0 - top_p)
        unlikely[:, -1] = False
        likely = guided.masked_fill(unlikely.scatter(1, order, unlikely), -torch.inf).softmax(dim=-1)
        noise = torch.stack(
            [
                torch.empty(likely.shape[1], device=device, dtype=torch.float32)
                .exponential_(generator=generator)
                .clamp_min(1e-7)
                for generator in generators
            ]
        )
        token = torch.argmax(likely / noise, dim=-1)
        made[rows, step] = token.int()
        ended = torch.where(token == END_OF_AUDIO, step + 1, -1)
        finished = (token == END_OF_AUDIO) | (step + 1 >= budget[rows])
        lengths[rows] = torch.where(finished & (lengths[rows] == 0), ended, lengths[rows])
        if (step + 1) % CHECK == 0:
            keep = lengths[rows] == 0
            running = int(keep.sum())
            if not running:
                break
            if running <= len(rows) // 2:
                rows, token = rows[keep], token[keep]
                generators = [
                    generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                ]
                steps.keep(keep.repeat(2))
        logits = steps.step(token.repeat(2))
    return [
        row[: length - 1].tolist() if length > 0 else None
        for row, length in zip(made, lengths.tolist(), strict=True)
    ]


class _Steps:
    """First-stage forward pass with growing KV windows and opt-in CUDA graph."""

    def __init__(self, model, starts, voice, use_cuda_graph: bool):
        self.model = model
        self.starts = starts
        self.voice = voice
        self.use_cuda_graph = use_cuda_graph
        self.keys = [None] * len(model.layers)
        self.values = [None] * len(model.layers)
        self.graph = None
        self.at = 0
        self.width = 0
        self.position = None
        self.tokens = None
        self.logits = None

    def prefill(self, tokens):
        import torch

        count = tokens.shape[1]
        self.at, self.width = count, (count // WINDOW + 1) * WINDOW
        self.position = torch.tensor([count], device=tokens.device)
        positions = torch.arange(count, device=tokens.device)
        places = torch.arange(self.width, device=tokens.device)
        seen = (places <= positions[:, None]) & (
            (places >= self.starts[:, None, None]) | (places == positions[:, None])
        )

        def write(memories, at, part):
            memories[at] = part.new_zeros(*part.shape[:2], self.width, part.shape[3])
            memories[at][:, :, :count] = part
            return memories[at]

        return self._logits(
            tokens,
            (positions - self.starts[:, None]).clamp(min=0),
            seen[:, None],
            write,
        )

    def step(self, tokens):
        import torch

        if self.at == self.width:
            self._fit(self.width + WINDOW)
        if not self.use_cuda_graph or tokens.device.type != "cuda":
            self.tokens = tokens[:, None]
            logits = self._step()
        else:
            if self.graph is None:
                self.tokens = tokens[:, None].clone()
                self._step()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.logits = self._step()
            else:
                self.tokens.copy_(tokens[:, None])
            self.graph.replay()
            logits = self.logits
        self.position += 1
        self.at += 1
        return logits

    def keep(self, rows):
        self.starts, self.voice = self.starts[rows], self.voice[rows]
        self._fit(self.width, rows)

    def _fit(self, width: int, rows=slice(None)):
        for memories in (self.keys, self.values):
            for at, memory in enumerate(memories):
                memory = memory[rows]
                memories[at] = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                memories[at][:, :, : memory.shape[2]] = memory
        self.width, self.graph = width, None

    def _step(self):
        import torch

        places = torch.arange(self.width, device=self.position.device)
        seen = (places >= self.starts[:, None]) & (places <= self.position)
        own = (self.position - self.starts).clamp(max=self.model.config.block_size - 1)[:, None]

        def write(memories, at, part):
            return memories[at].index_copy_(2, self.position, part)

        return self._logits(self.tokens, own, seen[:, None, None], write)

    def _logits(self, tokens, own, seen, write):
        import torch

        model = self.model
        rows, count = tokens.shape
        x = model.tok_embeddings(tokens) + model.pos_embeddings(own) + self.voice
        for at, layer in enumerate(model.layers):
            attention = layer.attention
            shared = attention.n_local_heads * attention.head_dim
            query, key, value = (
                part.view(rows, count, -1, attention.head_dim).transpose(1, 2)
                for part in attention.wqkv(layer.attention_norm(x)).split(
                    [attention.dim, shared, shared], dim=-1
                )
            )
            attended = torch.nn.functional.scaled_dot_product_attention(
                query,
                write(self.keys, at, key),
                write(self.values, at, value),
                attn_mask=seen,
            )
            x = x + attention.wo(attended.transpose(1, 2).reshape(rows, count, -1))
            x = x + layer.feed_forward(layer.ffn_norm(x))
        return model.output(model.norm(x[:, -1]))


def _enhance_batch(program: str, wavs: list, sample_rate: int) -> list:
    import soundfile
    import torch
    import torchaudio

    with tempfile.TemporaryDirectory() as scratch:
        out_dir = Path(scratch, "out")
        out_dir.mkdir()
        input_paths: list[str] = []
        lengths: list[int] = []
        for idx, samples in enumerate(wavs):
            wave = torchaudio.functional.resample(
                torch.from_numpy(samples).unsqueeze(0),
                sample_rate,
                ENHANCED_RATE,
                lowpass_filter_width=16,
            )
            lengths.append(int(wave.shape[1]))
            noisy = Path(scratch, f"noisy_{idx}.wav")
            padded = torch.nn.functional.pad(wave, (0, ENHANCED_RATE // 10))
            soundfile.write(noisy, padded.T.numpy(), ENHANCED_RATE, subtype="PCM_16")
            input_paths.append(str(noisy))
        subprocess.run(
            [program, "-D", "-o", str(out_dir), *input_paths],
            check=True,
            capture_output=True,
        )
        enhanced_list = []
        for idx, length in enumerate(lengths):
            enhanced, _ = soundfile.read(out_dir / f"noisy_{idx}.wav", dtype="float32")
            enhanced_list.append(enhanced[:length])
    return enhanced_list
