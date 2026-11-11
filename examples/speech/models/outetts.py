"""OuteTTS 1.0 1B: OuteAI's Llama 3.2 1B speech model over a 24 kHz DAC codec, 12 languages
with much training data (English among them) and 11 with moderate (Polish among them),
CC-BY-NC-SA 4.0 over the Llama 3.2 licence. It clones the voice of a reference recording, which
Whisper transcribes (the given transcript is not used: the model needs each word's time); without
a reference it speaks in the preset voice `voice.parameters["voice"]` names
("en-female-1-neutral" when it names none).

Status: run on CUDA (bfloat16), Polish and English: the 374 takes in batches of 16 in 310 s,
33 s of it the first batch with the load and Whisper, 9 GB of GPU memory. Word error rate 4.7%
on the 136 English takes and 14.9% on the 238 Polish ones: five Polish voices score 5% to 12%,
and with two (28% and 32%) about one take in five is fast gibberish, which the package's own
generation gives too (1 of 5 such takes tried; on 7 other Polish takes it scores 20% where the
adapter scores 22%). The package's `generate` needs 3.3 times a take's length, one text at a
time, so the adapter runs the Llama's steps itself (`Steps`): a batch of 16 takes is one call
of about 1650 steps, 5 ms each. The package's vLLM, EXL2 and llama.cpp backends were not tried.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "OuteAI/Llama-OuteTTS-1.0-1B"
MODEL_REVISION = "f445d0d301c7fc9e47fd545eb9f9d2912afe7a77"
WEIGHTS = "model.safetensors"
CODEC_ID = "ibm-research/DAC.speech.v1.0"
CODEC_REVISION = "1ea7f64cd0678415e2d8c32d67b190722cb9b149"
CODEC_WEIGHTS = "weights_24khz_1.5kbps_v1.0.pth"
WHISPER = "turbo"
# Chunks generated together.
ROWS = 32
# Positions by which the attention cache grows.
WINDOW = 1024
# Steps between two looks at which rows have ended.
CHECK = 16
# Ended rows that are worth recording the step again without them (0.25 s).
DROP = 8
# Tokens the repetition penalty looks back at (the package's `penalty_last_n`).
RECENT = 64


@cache
def load_outetts(model_id, revision, checkpoint):
    import outetts
    import torch
    from huggingface_hub import hf_hub_download, snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    interface = outetts.Interface(
        outetts.ModelConfig(
            model_path=path,
            tokenizer_path=path,
            interface_version=outetts.InterfaceVersion.V3,
            backend=outetts.Backend.HF,
            device=device,
            dtype=torch.bfloat16 if device == "cuda" else torch.float32,
            audio_codec_path=hf_hub_download(CODEC_ID, CODEC_WEIGHTS, revision=CODEC_REVISION),
        )
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        interface.model.model.load_state_dict(load_file(checkpoint))
    return interface


@cache
def _speaker(model_id, revision, checkpoint, reference, preset):
    """The speaker profile of a reference recording, as `create_speaker` makes it; that one
    loads Whisper again for every recording, 7 s each."""
    interface = load_outetts(model_id, revision, checkpoint)
    if reference is None:
        return interface.load_default_speaker(preset)
    from outetts.utils.preprocessing import text_normalizations

    codec = interface.audio_codec
    if codec.load_audio(reference).shape[-1] > 20 * codec.sr:
        raise ValueError("Speaker audio is longer than 20 seconds. Use a shorter clip for best results.")
    heard = _whisper().transcribe(reference, word_timestamps=True)
    words = [
        dict(word=word["word"].strip(), start=float(word["start"]), end=float(word["end"]))
        for segment in heard["segments"]
        for word in segment["words"]
    ]
    with open(reference, "rb") as file:
        recording = file.read()
    return interface.audio_processor.create_speaker_from_dict(
        {"audio": {"bytes": recording}, "text": text_normalizations(heard["text"]), "words": words}
    )


@cache
def _whisper():
    """Whisper, its weights kept with the Hub's files where the package would use
    `~/.cache/whisper`; a recording is read without the ffmpeg program Whisper runs."""
    import os

    import librosa
    import whisper
    from huggingface_hub import constants

    whisper.audio.load_audio = lambda path, sr=16000: librosa.load(path, sr=sr, mono=True)[0]
    return whisper.load_model(
        whisper._download(whisper._MODELS[WHISPER], os.path.join(constants.HF_HOME, "whisper"), False)
    )


def batch_outetts(spec, requests):
    """One audio per request, or the exception that take failed with. A text is cut into
    chunks of up to 30 words as the package's chunked generation cuts it, and the chunks of
    all takes are generated together, up to `ROWS` at once, each take sampling from its own
    seed. A chunk that reaches `max_length` tokens fails its take."""
    import copy

    import torch
    from outetts.utils.chunking import chunk_text
    from outetts.version.playback import ModelOutput

    model = spec["model_id"], spec["revision"], checkpoint_file(spec)
    interface = load_outetts(*model)
    settings = dict(temperature=0.4, repetition_penalty=1.1, top_k=40, top_p=0.9, min_p=0.05, max_length=8192)
    settings.update(spec.get("inference", {}))
    max_length = settings.pop("max_length")
    interface.check_generation_max_length(max_length)
    prompts, device = interface.prompt_processor, interface.model.device
    requests = list(requests)
    outputs, rows, tokens = [None] * len(requests), [], {}
    for at, request in enumerate(requests):
        try:
            reference = request.voice.reference_audio
            preset = request.voice.parameters.get("voice", "en-female-1-neutral")
            speaker = _speaker(*model, None if reference is None else str(reference), preset)
            mine = []
            for chunk in chunk_text(request.text):
                # `get_completion_prompt` writes into the speaker it is given.
                prompt = prompts.get_completion_prompt(chunk, copy.deepcopy(speaker))
                mine.append(prompts.tokenizer.encode(prompt, add_special_tokens=False))
            uniform = torch.rand(
                (len(mine), max_length),
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(request.seed),
            )
            rows += [(at, chunk, prompt, uniform[chunk]) for chunk, prompt in enumerate(mine)]
            tokens[at] = [None] * len(mine)
        except Exception as error:
            outputs[at] = _failure(error)
    # Prompts of similar length run together: a group's cache is as long as its longest row.
    rows.sort(key=lambda row: len(row[2]))
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        try:
            with torch.inference_mode():
                generated = _generate(
                    interface.model.model,
                    [prompt for _, _, prompt, _ in group],
                    torch.stack([draws for _, _, _, draws in group]),
                    max_length,
                    **settings,
                )
            for (at, chunk, _, _), row in zip(group, generated, strict=True):
                tokens[at][chunk] = row
        except Exception as error:
            for at, _, _, _ in group:
                outputs[at] = _failure(error)
    for at, mine in tokens.items():
        if outputs[at] is not None:
            continue
        try:
            capped = None in mine
            codes = prompts.extract_audio_from_tokens(
                [] if capped else [token for row in mine for token in row]
            )
            samples, rate = (), interface.audio_codec.sr
            if codes[0]:
                with torch.inference_mode():
                    audio = interface.audio_codec.decode(
                        torch.tensor([codes], dtype=torch.int64, device=device)
                    )
                output = ModelOutput(audio, rate)
                samples, rate = output.audio.flatten().float().cpu().numpy(), output.sr
            outputs[at] = take("OuteTTS", samples, rate, capped=capped)
        except Exception as error:
            outputs[at] = _failure(error)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _rotate(x, cos, sin):
    """`x`, [..., head size], with the rotary embedding of its position."""
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin


def _generate(llm, prompts, uniform, max_length, **sampling):
    """The tokens that follow each prompt, up to its end token, or None for a prompt that
    reaches `max_length` tokens without one. Row r draws step s from `uniform[r, s]`."""
    steps = Steps(llm, prompts, uniform, **sampling)
    end = llm.generation_config.eos_token_id
    budgets = [max_length - len(prompt) for prompt in prompts]
    # The rows in the batch, and those of them not yet ended.
    rows = list(range(len(prompts)))
    running = set(rows)
    generated = [None] * len(prompts)
    while running:
        for _ in range(CHECK):
            steps.step()
        # Reading who has ended waits for the device, so the steps between two readings queue up.
        ended = steps.ended.tolist()
        for at, row in enumerate(rows):
            if row in running and (ended[at] or steps.clock >= budgets[row]):
                running.remove(row)
                made = steps.tokens[at, : min(steps.clock, max(budgets[row], 0))].tolist()
                generated[row] = made[: made.index(end)] if end in made else None
        if running and len(rows) - len(running) >= DROP:
            steps.keep([row in running for row in rows])
            rows = [row for row in rows if row in running]
    return generated


class Steps:
    """One token for every row per step: the Llama's forward and the sampling of
    `generate` (repetition penalty over the last `RECENT` tokens, temperature, top-k, top-p,
    min-p) as one CUDA graph: 3 ms for one row, 5 ms for 16, 6 ms for 32 on an RTX 5090, a
    prompt of 2700 tokens each, where `generate` takes 20 ms a token for one row. Its
    attention cache grows by slicing, which a graph cannot replay. Here the cache has a fixed width, grown `WINDOW` positions at a time, laid out
    as [rows, key heads, positions, head size]; the prompts end at the same position, the
    position is a tensor, and the positions after it and before a row's prompt are masked.
    The graph is recorded again when the width or the batch changes."""

    def __init__(self, llm, prompts, uniform, temperature, repetition_penalty, top_k, top_p, min_p):
        import torch

        core, config, device = llm.model, llm.config, llm.device
        self.llm, self.uniform = llm, uniform
        self.temperature, self.penalty = temperature, repetition_penalty
        self.top_k, self.top_p, self.min_p = min(top_k, config.vocab_size), top_p, min_p
        sizes = [len(prompt) for prompt in prompts]
        # A step reads the token at `base + clock`: first each prompt's last token.
        self.base, self.clock = max(sizes) - 1, 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.tensor([self.base + 1 - size for size in sizes], device=device)
        self.ids = torch.tensor([prompt[-1] for prompt in prompts], device=device)
        self.recent = torch.tensor(
            [(prompt[:1] * RECENT + prompt)[-RECENT:] for prompt in prompts], device=device
        )
        self.tokens = torch.zeros((len(prompts), uniform.shape[1] + CHECK), dtype=torch.long, device=device)
        self.ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        self.end = llm.generation_config.eos_token_id
        shape = len(prompts), config.num_key_value_heads, self.base, config.head_dim
        self.keys = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.values = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.graph = None
        self._fit()
        made = []
        hooks = [
            projection.register_forward_hook(lambda module, inputs, output: made.append(output))
            for layer in core.layers
            for projection in (layer.self_attn.k_proj, layer.self_attn.v_proj)
        ]
        try:
            for row, (prompt, start) in enumerate(zip(prompts, self.starts.tolist(), strict=True)):
                made.clear()
                positions = torch.arange(start, self.base, device=device)
                core(
                    input_ids=torch.tensor([prompt[:-1]], device=device),
                    position_ids=positions[None],
                    use_cache=False,
                )
                for layer in range(len(core.layers)):
                    key, value = (
                        memory.view(-1, shape[1], shape[3]).transpose(0, 1)
                        for memory in made[2 * layer :][:2]
                    )
                    self.keys[layer][row, :, start : self.base] = _rotate(
                        key, self.cos[start : self.base], self.sin[start : self.base]
                    )
                    self.values[layer][row, :, start : self.base] = value
        finally:
            for hook in hooks:
                hook.remove()

    def _fit(self, keep=None):
        """The cache of the rows kept, wide enough for the next step."""
        import torch

        width = ((self.base + self.clock) // WINDOW + 1) * WINDOW
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        core = self.llm.model
        cos, sin = core.rotary_emb(
            core.embed_tokens.weight, torch.arange(width, device=self.llm.device)[None]
        )
        self.cos, self.sin = cos[0], sin[0]
        self.graph = None

    def keep(self, rows):
        """Drops the rows that `rows` marks False."""
        import torch

        rows = torch.tensor(rows, device=self.llm.device)
        self.starts, self.ids, self.recent = self.starts[rows], self.ids[rows], self.recent[rows]
        self.tokens, self.ended, self.uniform = self.tokens[rows], self.ended[rows], self.uniform[rows]
        self._fit(rows)

    def step(self):
        """Samples every row's next token into `tokens[:, clock]`."""
        import torch

        if self.base + self.clock == self.keys[0].shape[2]:
            self._fit()
        if self.ids.device.type != "cuda":
            token = self._step()
        else:
            if self.graph is None:
                # Run once outside the graph: a step run again writes what it wrote.
                self._step()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.token = self._step()
            self.graph.replay()
            token = self.token
        self.ids.copy_(token)
        self.time += 1
        self.clock += 1

    def _step(self):
        import torch

        llm, core = self.llm, self.llm.model
        position = self.time + self.base
        x = core.embed_tokens(self.ids)[:, None]
        # The token read joins the last `RECENT`; written here, running a step twice changes nothing.
        self.recent.index_copy_(1, (self.time - 1) % RECENT, self.ids[:, None])
        rows, width = len(x), self.keys[0].shape[2]
        positions = torch.arange(width, device=x.device)
        mask = torch.where((positions >= self.starts[:, None]) & (positions <= position), 0.0, -torch.inf)
        mask = mask[:, None, :, None]
        cos, sin = self.cos.index_select(0, position), self.sin.index_select(0, position)
        for layer, keys, values in zip(core.layers, self.keys, self.values, strict=True):
            attention = layer.self_attn
            key_heads, size = keys.shape[1], keys.shape[3]
            hidden = layer.input_layernorm(x)
            # A key head serves `heads // key_heads` query heads in a row.
            heads = torch.cat([attention.q_proj(hidden), attention.k_proj(hidden)], dim=-1)
            heads = _rotate(heads.view(rows, -1, size), cos, sin)
            keys.index_copy_(2, position, heads[:, -key_heads:, None])
            values.index_copy_(2, position, attention.v_proj(hidden).view(rows, key_heads, 1, size))
            query = heads[:, :-key_heads].reshape(rows, key_heads, -1, size)
            scores = torch.matmul(keys, query.transpose(-1, -2)).float() / size**0.5 + mask
            weights = torch.softmax(scores, dim=-2).to(values.dtype)
            attended = torch.matmul(weights.transpose(-1, -2), values)
            x = x + attention.o_proj(attended.reshape(rows, 1, -1))
            x = x + layer.mlp(layer.post_attention_layernorm(x))
        logits = llm.lm_head(core.norm(x))[:, 0].float()
        # The processors of `generate`, in its order; the package's repetition penalty looks
        # at the last `RECENT` tokens of prompt and output.
        seen = logits.gather(1, self.recent)
        logits.scatter_(1, self.recent, torch.where(seen <= 0, seen * self.penalty, seen / self.penalty))
        if self.temperature > 0:
            top, ids = (logits / self.temperature).topk(self.top_k)
            tail = top.softmax(-1).flip(-1).cumsum(-1).flip(-1)
            top[:, 1:] = top[:, 1:].masked_fill(tail[:, 1:] <= 1 - self.top_p, -torch.inf)
            likely = top.softmax(-1)
            top[:, 1:] = top[:, 1:].masked_fill(likely[:, 1:] < self.min_p * likely[:, :1], -torch.inf)
            cumulative = top.softmax(-1).double().cumsum(-1)
            draw = self.uniform.index_select(1, self.time.clamp(max=self.uniform.shape[1] - 1))
            target = draw * cumulative[:, -1:]
            # The tokens kept are the first of `top`; rounding must not pick one after them.
            last = (top > -torch.inf).sum(-1, keepdim=True) - 1
            token = ids.gather(1, torch.searchsorted(cumulative, target, right=True).minimum(last))
        else:
            token = logits.argmax(-1, keepdim=True)
        self.tokens.index_copy_(1, self.time, token)
        self.ended |= token[:, 0] == self.end
        return token[:, 0]


def synthesize_outetts(spec, request):
    (audio,) = batch_outetts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_outetts.batch = batch_outetts
