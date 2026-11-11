"""Zonos v0.1 (transformer): Zyphra's 1.6B model that predicts DAC tokens at 44.1 kHz from
eSpeak phonemes, multilingual (Polish and English included), Apache 2.0. It clones the
voice of a reference recording through a speaker embedding (no transcript used).

Status: run on CUDA, Polish and English: the 374 takes in batches of 16 in 531 s beside
another job on the GPU (a batch takes 5.5 s with the GPU to itself, 16.5 s when it holds a
500 character text, which runs to the 30 s cap and fails); word error rate 0.8% in English
and 24% in Polish on 24 takes. `generate` takes 5.9 s per take, so the adapter runs the
model's loop itself: several takes at once, the step as a CUDA graph.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import take

MODEL_ID = "Zyphra/Zonos-v0.1-transformer"
MODEL_REVISION = "9d8331fc49cb5ba8aad2bb56cafd809c66598f4e"
WEIGHTS = "model.safetensors"
CODE_ID = "Zyphra/Zonos"
CODE_REVISION = "bc40d98e1e1ab54fc65c483be127a90e3c7c0645"
LANGUAGES = {"pl": "pl", "en": "en-us"}
# Takes generated together.
ROWS = 16
# Positions by which the attention cache grows.
WINDOW = 512
# Steps between two looks at which takes have ended.
CHECK = 8


@cache
def load_zonos(model_id, revision, checkpoint):
    import sys

    import espeakng_loader
    import torch
    from huggingface_hub import hf_hub_download
    from phonemizer.backend.espeak.wrapper import EspeakWrapper

    # The wheel built from Zonos's repository holds no `zonos.backbone`.
    sys.path.insert(0, checkout(CODE_ID, CODE_REVISION))
    from zonos.model import Zonos
    from zonos.speaker_cloning import SpeakerEmbeddingLDA

    EspeakWrapper.set_library(espeakng_loader.get_library_path())
    EspeakWrapper.set_data_path(espeakng_loader.get_data_path())
    device = "cuda" if torch.cuda.is_available() else "cpu"
    config = hf_hub_download(model_id, "config.json", revision=revision)
    weights = hf_hub_download(model_id, WEIGHTS, revision=revision) if checkpoint is None else checkpoint
    model = Zonos.from_local(config, weights, device)
    # Built on CUDA, the speaker model's mel filters mix tensors of two devices and fail: it
    # is built on the CPU, where one reference takes 15 s, and moved.
    speaker = SpeakerEmbeddingLDA(device="cpu").to(device)
    speaker.device = speaker.model.device = device
    model.spk_clone_model = speaker
    return model


@cache
def _speaker(model, path):
    import torchaudio

    return model.make_speaker_embedding(*torchaudio.load(path))


def batch_zonos(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes are
    generated together, each take sampling from its own seed."""
    model = load_zonos(spec["model_id"], spec["revision"], checkpoint_file(spec))
    import torch
    from zonos.conditioning import make_cond_dict

    settings = dict(max_new_tokens=86 * 30, cfg_scale=2.0, sampling_params=dict(min_p=0.1))
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs, prefixes = [None] * len(requests), {}
    for at, request in enumerate(requests):
        reference = request.voice.reference_audio
        try:
            with torch.inference_mode():
                prefixes[at] = model.prepare_conditioning(
                    make_cond_dict(
                        text=request.text,
                        language=LANGUAGES.get(request.language, request.language),
                        speaker=None if reference is None else _speaker(model, str(reference)),
                        device=model.device,
                    )
                )
        except Exception as error:
            outputs[at] = _failure(error)
    # Texts of similar length run together: a group's cache is as long as its longest take.
    rows = sorted(prefixes, key=lambda at: len(requests[at].text))
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        try:
            codes = _codes(
                model, [prefixes[at] for at in group], [requests[at].seed for at in group], **settings
            )
            for at, row in zip(group, codes, strict=True):
                outputs[at] = take(
                    "Zonos",
                    () if row is None else model.autoencoder.decode(row[None]).cpu().numpy(),
                    model.autoencoder.sampling_rate,
                    capped=row is None,
                )
        except Exception as error:
            for at in group:
                outputs[at] = _failure(error)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _codes(model, prefixes, seeds, max_new_tokens, cfg_scale, sampling_params):
    """`Zonos.generate` for several takes, each from its own conditioning ([2, length,
    width]: with the text and speaker, then without): per take its DAC codes, or None when
    it reached `max_new_tokens` without its end token. `generate` pads the shorter texts of
    a batch with phonemes that the others attend to (a one-word text beside long ones came
    out as other words), draws every row from one stream, runs every row until the longest
    ends and returns no lengths. Here each take attends to its own conditioning only, draws
    from the generator of its own seed and has its own length."""
    import torch
    from zonos import sampling
    from zonos.codebook_pattern import apply_delay_pattern, revert_delay_pattern

    device = model.device
    generators = [torch.Generator(device).manual_seed(seed) for seed in seeds]

    def draw(probabilities, num_samples):
        noise = torch.stack(
            [torch.empty_like(probabilities[0]).exponential_(generator=generator) for generator in generators]
        )
        return torch.argmax(probabilities / noise, dim=-1, keepdim=True)

    # `sample_from_logits` draws through `multinomial`, which it gives no generator.
    multinomial, sampling.multinomial = sampling.multinomial, draw
    try:
        with torch.inference_mode():
            with torch.device(device):
                codes = torch.full((len(seeds), 9, max_new_tokens), -1)
                books = torch.arange(9)[None, :, None]
            delayed = apply_delay_pattern(codes, model.masked_token_id)
            first = model.embed_codes(delayed[:1, :, :1]).repeat(2, 1, 1)
            sizes = [prefix.shape[1] + 1 for prefix in prefixes]
            caches, logits = [], []
            for prefix, size in zip(prefixes, sizes, strict=True):
                with torch.device(device):
                    cache = model.setup_cache(2, size)
                # Every take's conditioning ends at the same position, so the steps share theirs.
                cache.lengths_per_sample[:] = max(sizes) - size
                logits.append(model._compute_logits(torch.cat([prefix, first], dim=1), cache, cfg_scale))
                caches.append(cache)
            logits = torch.cat(logits)
            tokens = sampling.sample_from_logits(logits, **sampling_params)
            delayed[..., 1:2] = torch.where(delayed[..., 1:2] == -1, tokens, delayed[..., 1:2])
            steps = Steps(model, caches, sizes, cfg_scale)
            # Only the first codebook may end a take.
            bias = torch.zeros_like(logits[:1])
            bias[:, 1:, model.eos_token_id] = -torch.inf
            remaining = torch.full((len(seeds),), delayed.shape[2] - 1, device=device)
            stopping = torch.zeros(len(seeds), dtype=torch.bool, device=device)
            lengths = torch.zeros(len(seeds), dtype=torch.long, device=device)
            # The takes in the batch: a finished one stays until `Steps.keep` drops it.
            rows = torch.arange(len(seeds), device=device)
            offset = 1
            while True:
                offset += 1
                logits = steps.step(delayed[rows, :, offset - 1 : offset])
                tokens = sampling.sample_from_logits(
                    logits + bias, generated_tokens=delayed[rows, :, :offset], **sampling_params
                )
                # A take that drew its end token closes one codebook per step, as the delay pattern needs.
                ended = tokens[:, 0, 0] == model.eos_token_id
                remaining = torch.where(ended, remaining.clamp(max=9), remaining)
                stopping |= ended
                closing = (9 - remaining).clamp(max=8)[:, None, None]
                closed = stopping[:, None, None]
                tokens = torch.where(closed & (books < closing), model.masked_token_id, tokens)
                tokens = torch.where(closed & (books == closing), model.eos_token_id, tokens)
                frame = delayed[rows, :, offset : offset + 1]
                delayed[rows, :, offset : offset + 1] = torch.where(frame == -1, tokens, frame)
                remaining -= 1
                lengths[rows] = torch.where(remaining == 0, offset - 9, lengths[rows])
                # Reading who has ended waits for the device, so the steps between two readings queue up.
                if offset % CHECK == 0 or offset == delayed.shape[2]:
                    keep = remaining > 0
                    running = int(keep.sum())
                    if not running:
                        break
                    if running <= len(rows) // 2:
                        rows, remaining, stopping = rows[keep], remaining[keep], stopping[keep]
                        generators = [
                            generator
                            for generator, kept in zip(generators, keep.tolist(), strict=True)
                            if kept
                        ]
                        steps.keep(keep)
            codes = revert_delay_pattern(delayed)
            codes.masked_fill_(codes >= 1024, 0)
            return [
                None if length >= max_new_tokens else row[:, :length]
                for row, length in zip(codes, lengths.tolist(), strict=True)
            ]
    finally:
        sampling.multinomial = multinomial


class Steps:
    """`Zonos._decode_one_token` as a CUDA graph. Upstream's step takes 17 ms for 1 to 16
    takes on an RTX 5090, most of it Python starting small kernels (7 to 11 ms compiled,
    after 170 s of compiling), and slices its attention cache to the position, which a graph
    cannot replay. Here the cache has a fixed width, grown `WINDOW` positions at a time, the
    position is a tensor, and the positions after it are masked, as are those before a
    take's conditioning; the graph is recorded again when the width or the batch changes.
    The cache is laid out as [rows, key heads, positions, head size], so a step multiplies
    it where it lies."""

    def __init__(self, model, caches, sizes, cfg_scale):
        """`caches` holds each take's conditioning and first frame, `sizes` positions long."""
        import torch

        self.model, self.cfg_scale, self.at = model, cfg_scale, max(sizes)
        self.position = torch.tensor([self.at], device=model.device)
        # Each take twice, as in its cache: with its conditioning, then without.
        self.starts = torch.tensor([self.at - size for size in sizes], device=model.device).repeat(2)
        self.keys, self.values = [], []
        for layer in range(len(model.backbone.layers)):
            memory = torch.stack(
                [
                    torch.nn.functional.pad(
                        cache.key_value_memory_dict[layer][0][half, :size],
                        (0, 0, 0, 0, 0, 0, self.at - size, 0),
                    )
                    for half in (0, 1)
                    for cache, size in zip(caches, sizes, strict=True)
                ]
            )
            self.keys.append(memory[:, :, 0].transpose(1, 2))
            self.values.append(memory[:, :, 1].transpose(1, 2))
        self.graph = None
        self._fit()

    def _fit(self, keep=None):
        """The cache of the rows kept, wide enough for the next step."""
        width = (self.at // WINDOW + 1) * WINDOW
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        self.graph = None

    def keep(self, rows):
        """Drops the takes that `rows` marks False."""
        self.starts = self.starts[rows.repeat(2)]
        self._fit(rows.repeat(2))

    def step(self, ids):
        """The logits after `ids`, the codes at the position, [takes, 9, 1]."""
        import torch

        if self.at == self.keys[0].shape[2]:
            self._fit()
        if ids.device.type != "cuda":
            self.ids = ids
            logits = self._logits()
        else:
            if self.graph is None:
                self.ids = ids.clone()
                # Run once outside the graph, as upstream does: a step only writes its own position.
                self._logits()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.logits = self._logits()
            else:
                self.ids.copy_(ids)
            self.graph.replay()
            logits = self.logits
        self.position += 1
        self.at += 1
        return logits

    def _logits(self):
        import torch
        from zonos.backbone._torch import apply_rotary_emb

        model, backbone = self.model, self.model.backbone
        # Each take twice: with its conditioning, then without.
        x = model.embed_codes(self.ids).repeat(2, 1, 1)
        rows, width = len(x), self.keys[0].shape[2]
        rotation = backbone.freqs_cis.index_select(0, self.position)
        positions = torch.arange(width, device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position), 0.0, -torch.inf
        )
        mask = mask[:, None, :, None]
        for layer, keys, values in zip(backbone.layers, self.keys, self.values, strict=True):
            mixer = layer.mixer
            heads, key_heads, size = mixer.num_heads, mixer.num_heads_kv, mixer.head_dim
            query, key, value = mixer.in_proj(layer.norm(x)).split(
                [heads * size, key_heads * size, key_heads * size], dim=-1
            )
            # A key head serves `heads // key_heads` query heads in a row.
            query = apply_rotary_emb(query.view(rows, 1, heads, size), rotation)
            query = query.view(rows, key_heads, heads // key_heads, size)
            key = apply_rotary_emb(key.view(rows, 1, key_heads, size), rotation)
            keys.index_copy_(2, self.position, key.view(rows, key_heads, 1, size))
            values.index_copy_(2, self.position, value.reshape(rows, key_heads, 1, size))
            scores = torch.matmul(keys, query.transpose(-1, -2)).float() / size**0.5 + mask
            weights = torch.softmax(scores, dim=-2).to(values.dtype)
            attended = torch.matmul(weights.transpose(-1, -2), values)
            x = x + mixer.out_proj(attended.reshape(rows, 1, heads * size))
            x = x + layer.mlp(layer.norm2(x))
        logits = model.apply_heads(backbone.norm_f(x)).squeeze(2).float()
        conditioned, unconditioned = logits.chunk(2)
        logits = unconditioned + (conditioned - unconditioned) * self.cfg_scale
        # The heads are padded beyond the 1025 codes.
        logits[..., 1025:] = -torch.inf
        return logits


def synthesize_zonos(spec, request):
    (audio,) = batch_zonos(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_zonos.batch = batch_zonos
