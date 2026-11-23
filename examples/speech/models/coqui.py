"""Coqui XTTS-v2: a 750M GPT over audio codes with a HiFi-GAN decoder, 24 kHz, 17 languages
(Polish and English included), Coqui Public Model License (non-commercial). It clones the
voice of a reference recording (no transcript used).

Status: run against the weights on CUDA, Polish and English: 24 takes in batches of 16 in
30 s, 27 s of it the first call (the load and 16 takes), 2.5 minutes projected for 374 takes;
96 takes in 27 s once loaded, 4 GB of GPU memory. Word error rate 6% in English and 11% in
Polish on 96 takes (10% and 11% by XTTS's own loop on the same takes): after a text of one to
three words the model often speaks on, in both. XTTS's `inference` takes one sentence at
16 ms a code (3.1 s per take), 92% of it in Hugging Face's `generate`, so the adapter runs the
GPT's loop itself: several sentences at once, the step as a CUDA graph.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "coqui/XTTS-v2"
MODEL_REVISION = "6c2b0d75eae4b7047358e3b6bd9325f857d43f77"
WEIGHTS = "model.pth"
FILES = ["config.json", WEIGHTS, "vocab.json"]
# Sentences generated together.
ROWS = 16
# Positions by which the attention cache grows.
WINDOW = 256
# Steps between two looks at which sentences have ended.
CHECK = 8
# The sentences of a take draw from seeds this far apart.
SENTENCE_SEED = 1_000_003


@cache
def load_coqui(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from TTS.tts.configs.xtts_config import XttsConfig
    from TTS.tts.models.xtts import Xtts

    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    config = XttsConfig()
    config.load_json(f"{path}/config.json")
    model = Xtts(config)
    model.load_checkpoint(config, checkpoint_dir=path, checkpoint_path=checkpoint)
    return model.to("cuda" if torch.cuda.is_available() else "cpu")


@cache
def _voice(model_id, revision, checkpoint, reference):
    """The conditioning of a reference recording, which `synthesize` computes for every call."""
    model = load_coqui(model_id, revision, checkpoint)
    config = model.config
    voice = model.clone_voice(
        reference,
        gpt_cond_len=config.gpt_cond_len,
        gpt_cond_chunk_len=config.gpt_cond_chunk_len,
        max_ref_length=config.max_ref_len,
        sound_norm_refs=config.sound_norm_refs,
    )
    return voice["gpt_conditioning_latents"], voice["speaker_embedding"]


def batch_coqui(spec, requests):
    """One audio per request, or the exception that take failed with. A text over the
    language's character limit (250 in English, 224 in Polish) is split at its sentences, as
    the model provides. Up to `ROWS` sentences are generated together, each sampling from
    the seed of its take."""
    import torch

    key = spec["model_id"], spec["revision"], checkpoint_file(spec)
    model = load_coqui(*key)
    settings = dict(temperature=0.75, repetition_penalty=5.0, top_k=50, top_p=0.85)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs = [None] * len(requests)
    # Per sentence: its take, its place in the take, the voice and the embeddings the GPT starts from.
    sentences = []
    for at, request in enumerate(requests):
        try:
            voice = _voice(*key, str(request.voice.reference_audio))
            with torch.inference_mode():
                sentences += [
                    (at, index, voice[1], prefix)
                    for index, prefix in enumerate(_prefixes(model, request.text, request.language, voice[0]))
                ]
        except Exception as error:
            outputs[at] = _failure(error)
    # Sentences of similar length run together: a group's cache is as long as its longest.
    sentences.sort(key=lambda sentence: len(sentence[3]))
    waves = {}
    for group in (sentences[at : at + ROWS] for at in range(0, len(sentences), ROWS)):
        try:
            made = _latents(
                model.gpt,
                [prefix for _, _, _, prefix in group],
                [requests[at].seed + SENTENCE_SEED * index for at, index, _, _ in group],
                **settings,
            )
            with torch.inference_mode():
                for (at, index, speaker, _), latents in zip(group, made, strict=True):
                    waves[at, index] = (
                        None
                        if latents is None
                        else model.hifigan_decoder(latents[None], g=speaker.to(latents.device)).flatten()
                    )
        except Exception as error:
            for at, _, _, _ in group:
                outputs[at] = _failure(error)
    for at in range(len(requests)):
        if outputs[at] is None:
            parts = [waves[key] for key in sorted(waves) if key[0] == at]
            capped = any(part is None for part in parts)
            samples = () if capped or not parts else torch.cat(parts).cpu().numpy()
            outputs[at] = take("XTTS-v2", samples, model.config.audio.output_sample_rate, capped=capped)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _prefixes(model, text, language, conditioning):
    """Per sentence of a text, what the GPT reads before the first audio code, [length, width]:
    the voice's conditioning, the sentence's tokens and the token that starts the audio."""
    import torch
    from TTS.tts.layers.xtts.tokenizer import split_sentence

    gpt = model.gpt
    device = gpt.mel_embedding.weight.device
    language = language.split("-")[0]
    prefixes = []
    for sentence in split_sentence(text, language, model.tokenizer.char_limits[language]):
        tokens = model.tokenizer.encode(sentence.strip().lower(), lang=language)
        if len(tokens) >= model.args.gpt_max_text_tokens:
            raise ValueError(f"XTTS-v2 reads at most {model.args.gpt_max_text_tokens} tokens in a sentence")
        tokens = torch.tensor([gpt.start_text_token, *tokens, gpt.stop_text_token], device=device)
        start = torch.tensor([gpt.start_audio_token], device=device)
        prefixes.append(
            torch.cat(
                [
                    conditioning[0].to(device),
                    gpt.text_embedding(tokens) + gpt.text_pos_embedding.emb.weight[: len(tokens)],
                    gpt.mel_embedding(start) + gpt.mel_pos_embedding.emb.weight[:1],
                ]
            )
        )
    return prefixes


def _latents(gpt, prefixes, seeds, temperature, repetition_penalty, top_k, top_p):
    """`GPT.generate` and the pass that reads the latents back, for several sentences: per
    sentence the GPT's state before each of its audio codes, [codes, width], which the
    vocoder turns into audio, or None when the sentence reached the GPT's limit of codes.
    `generate` takes one sentence, at 16 ms a code on an RTX 5090, most of it Python starting
    small kernels. Here each sentence attends to its own prefix only, and draws from the
    generator of its own seed as `generate` samples: the repetition penalty, the temperature,
    the `top_k` codes and of those the `top_p` mass."""
    import torch

    device = prefixes[0].device
    limit = gpt.max_gen_mel_tokens
    generators = [torch.Generator(device).manual_seed(seed) for seed in seeds]
    with torch.inference_mode():
        steps = Steps(gpt, prefixes)
        # `generate` penalises every id of its input, where the prefix stands as 1s.
        seen = torch.zeros(len(seeds), gpt.num_audio_tokens, dtype=torch.bool, device=device)
        seen[:, [1, gpt.start_audio_token]] = True
        latents = torch.zeros(len(seeds), limit, steps.first.shape[1], device=device)
        lengths = torch.zeros(len(seeds), dtype=torch.long, device=device)
        # The sentences in the batch: a finished one stays until `Steps.keep` drops it.
        rows = torch.arange(len(seeds), device=device)
        state = steps.first
        for step in range(limit):
            latents[rows, step] = state
            logits = gpt.mel_head(state)
            penalised = torch.where(logits < 0, logits * repetition_penalty, logits / repetition_penalty)
            values, codes = torch.topk(torch.where(seen, penalised, logits) / temperature, top_k)
            likely = torch.softmax(values, dim=-1)
            likely = likely.masked_fill(likely.cumsum(-1) - likely >= top_p, 0.0)
            noise = torch.stack(
                [torch.empty_like(likely[0]).exponential_(generator=generator) for generator in generators]
            )
            code = codes.gather(1, torch.argmax(likely / noise, dim=-1, keepdim=True))
            seen.scatter_(1, code, True)
            ended = (code[:, 0] == gpt.stop_audio_token) & (lengths[rows] == 0)
            lengths[rows] = torch.where(ended, step + 1, lengths[rows])
            # Reading who has ended waits for the device, so the steps between two readings queue up.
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
        # `generate` stops at the limit without saying so.
        return [
            None if not 0 < length < limit - 2 else row[:length]
            for row, length in zip(latents, lengths.tolist(), strict=True)
        ]


class Steps:
    """The GPT's step for one more audio code as a CUDA graph. The attention cache has a
    fixed width, grown `WINDOW` positions at a time; the position is a tensor, and the
    positions after it are masked, as are those before a sentence's prefix. The graph is
    recorded again when the width or the batch changes."""

    def __init__(self, gpt, prefixes):
        """Reads each sentence's prefix by itself; `first` is the state before the first code."""
        import torch

        self.gpt, self.blocks, self.heads = gpt, gpt.gpt.h, gpt.heads
        sizes = [len(prefix) for prefix in prefixes]
        self.at = max(sizes)
        device = prefixes[0].device
        # Every prefix ends at the same position, so the steps share theirs.
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        # The place of the next code among the audio codes.
        self.code = torch.tensor([1], device=device)
        keys, values, first = [[] for _ in self.blocks], [[] for _ in self.blocks], []
        for prefix, size in zip(prefixes, sizes, strict=True):
            x = prefix[None]
            for layer, block in enumerate(self.blocks):
                query, key, value = (
                    part.view(1, size, self.heads, -1).transpose(1, 2)
                    for part in block.attn.c_attn(block.ln_1(x)).chunk(3, dim=-1)
                )
                attended = torch.nn.functional.scaled_dot_product_attention(query, key, value, is_causal=True)
                x = x + block.attn.c_proj(attended.transpose(1, 2).reshape(x.shape))
                x = x + block.mlp(block.ln_2(x))
                for memory, part in ((keys, key), (values, value)):
                    memory[layer].append(torch.nn.functional.pad(part[0], (0, 0, self.at - size, 0)))
            first.append(x[0, -1])
        self.keys, self.values = [torch.stack(key) for key in keys], [torch.stack(value) for value in values]
        self.first = gpt.final_norm(gpt.gpt.ln_f(torch.stack(first)))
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
        """Drops the sentences that `rows` marks False."""
        self.starts = self.starts[rows]
        self._fit(rows)

    def step(self, ids):
        """The state after `ids`, the code each sentence drew, [sentences, 1]."""
        import torch

        if self.at == self.keys[0].shape[2]:
            self._fit()
        if ids.device.type != "cuda":
            self.ids = ids
            state = self._state()
        else:
            if self.graph is None:
                self.ids = ids.clone()
                # Run once outside the graph: a step only writes its own position.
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
            (positions >= self.starts[:, None]) & (positions <= self.position), 0.0, -torch.inf
        )
        mask = mask[:, None, None, :]
        for block, keys, values in zip(self.blocks, self.keys, self.values, strict=True):
            query, key, value = (
                part.view(rows, 1, self.heads, -1).transpose(1, 2)
                for part in block.attn.c_attn(block.ln_1(x)).chunk(3, dim=-1)
            )
            keys.index_copy_(2, self.position, key)
            values.index_copy_(2, self.position, value)
            scores = torch.matmul(query, keys.transpose(-1, -2)) / query.shape[-1] ** 0.5 + mask
            attended = torch.matmul(torch.softmax(scores, dim=-1), values)
            x = x + block.attn.c_proj(attended.transpose(1, 2).reshape(rows, 1, width))
            x = x + block.mlp(block.ln_2(x))
        return gpt.final_norm(gpt.gpt.ln_f(x))[:, 0]


def synthesize_coqui(spec, request):
    (audio,) = batch_coqui(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_coqui.batch = batch_coqui
