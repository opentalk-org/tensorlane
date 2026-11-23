"""VoxCPM2: OpenBMB's 2B tokenizer-free diffusion-autoregressive model, 30 languages (Polish
and English included, no language tag), Apache 2.0. It clones the voice of a reference
recording, and continues from it when the reference has a transcript.

Status: run against the weights on CUDA (bfloat16), Polish and English: 24 takes in batches
of 16 in 40 s beside other jobs on the GPU, 34 s of it the first call (the load and 16 takes),
5.2 minutes projected for 374 takes; 72 takes in 42 s once loaded, 6 GB of GPU memory. Word
error rate 0% in English and 6% in Polish on those 24 takes (0% and 4% by VoxCPM's own
`generate`), 2% and 4% on 72 others (2% and 5%). `generate` makes a 160 ms patch of one take
in 37 ms compiled, after 150 s of compiling, so the adapter runs the model's loop itself:
several takes at once, a patch of 16 takes in 70 ms as a CUDA graph. With the same noise it
stops each take at the patch `generate` stops it at.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "openbmb/VoxCPM2"
MODEL_REVISION = "7936080b41163874f38610f46f438e2c0757f9fd"
WEIGHTS = "model.safetensors"
# Takes generated together.
ROWS = 16
# Positions by which the attention caches grow.
WINDOW = 256
# Patches between two looks at which takes have ended.
CHECK = 4
# Tries of a take that comes out too long for its text, as `generate` retries it.
TRIES = 3
# The tries of a take draw from seeds this far apart.
TRY_SEED = 1_000_003


@cache
def load_voxcpm(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from voxcpm import VoxCPM

    path = snapshot_download(model_id, revision=revision)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    # The adapter runs the model's loop itself, so nothing is compiled.
    model = VoxCPM.from_pretrained(path, load_denoiser=False, device=device, optimize=False)
    if checkpoint is not None:
        from safetensors.torch import load_file

        # As `from_local` loads the published file, which holds neither the audio VAE nor LoRA weights.
        model.tts_model.load_state_dict(load_file(checkpoint), strict=False)
    return model


def batch_voxcpm(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes are
    generated together, each take drawing its noise from its own seed."""
    import re

    import torch

    core = load_voxcpm(spec["model_id"], spec["revision"], checkpoint_file(spec)).tts_model
    settings = dict(cfg_value=2.0, inference_timesteps=10, max_len=4096, retry_badcase_ratio_threshold=6.0)
    settings.update(spec.get("inference", {}))
    ratio, max_len = settings.pop("retry_badcase_ratio_threshold"), settings.pop("max_len")
    requests = list(requests)
    outputs = [None] * len(requests)
    # Per take: what the model reads before the first patch, and the patches at which the take is too long and stops.
    prompts, limits = {}, {}
    for at, request in enumerate(requests):
        try:
            text = re.sub(r"\s+", " ", request.text)
            if not text.strip():
                raise ValueError("target text must be a non-empty string")
            with torch.inference_mode():
                prompts[at] = _prompt(core, text, request.voice)
            tokens = len(core.text_tokenizer(text))
            limits[at] = tokens * ratio, min(int(tokens * ratio + 10), max_len)
        except Exception as error:
            outputs[at] = _failure(error)
    device = core.base_lm.norm.weight.device
    # Takes of similar length run together: a group runs until its longest take ends.
    rows = sorted(prompts, key=lambda at: len(requests[at].text))
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        try:
            patches = {}
            for attempt in range(TRIES):
                again = [at for at in group if at not in patches or len(patches[at]) >= limits[at][0]]
                if not again:
                    break
                made = _patches(
                    core,
                    [prompts[at] for at in again],
                    [
                        torch.Generator(device).manual_seed(requests[at].seed + TRY_SEED * attempt)
                        for at in again
                    ],
                    [limits[at][1] for at in again],
                    **settings,
                )
                patches.update(zip(again, made, strict=True))
            for at in group:
                outputs[at] = take(
                    "VoxCPM2",
                    _audio(core, prompts[at][4], patches[at]),
                    core.sample_rate,
                    capped=len(patches[at]) >= limits[at][1],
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


@cache
def _reference(core, path, padding):
    """The latent patches of a recording, which `generate` encodes for every take."""
    return core._encode_wav(path, padding_mode=padding)


def _prompt(core, text, voice):
    """What `generate` gives the model for one take: the token and the latent patch at each
    position, which of the two the position holds (two masks), and the last patches of the
    recording that the take continues, which the decoder reads before the take's own. The
    reference stands between its two marks; then the transcript and the text; then the
    recording again, which the take continues, when it has a transcript."""
    import torch

    reference = None if voice.reference_audio is None else str(voice.reference_audio)
    continued = reference is not None and voice.reference_text is not None
    words = core.text_tokenizer(voice.reference_text + text if continued else text)
    # A token and no patch, or a patch and no token.
    parts = []
    if reference is not None:
        parts += [
            [core.ref_audio_start_token],
            _reference(core, reference, "right"),
            [core.ref_audio_end_token],
        ]
    parts.append([*words, core.audio_start_token])
    if continued:
        parts.append(_reference(core, reference, "left"))
    empty = torch.zeros(1, core.patch_size, core.audio_vae.latent_dim)
    tokens = torch.cat(
        [
            torch.tensor(part) if isinstance(part, list) else torch.zeros(len(part), dtype=torch.long)
            for part in parts
        ]
    )
    patches = torch.cat(
        [empty.expand(len(part), -1, -1) if isinstance(part, list) else part for part in parts]
    )
    spoken = torch.cat([torch.full((len(part),), not isinstance(part, list)) for part in parts])
    context = parts[-1][-3:] if continued else patches[:0]
    return tokens, patches, ~spoken, spoken, context


def _audio(core, context, patches):
    """The samples of a take's patches, decoded after the patches it continues."""
    import torch

    latents = torch.cat([context.to(patches), patches]).permute(2, 0, 1).flatten(1)[None]
    with torch.inference_mode():
        samples = core.audio_vae.decode(latents.to(torch.float32))
    return samples.flatten()[len(context) * core.patch_size * core._decode_chunk_size :].cpu().numpy()


def _patches(core, prompts, generators, limits, cfg_value, inference_timesteps, min_len=2):
    """`VoxCPM2Model._inference` for several takes: per take its latent patches, [patches,
    patch size, width], `limits` of them when it did not stop before. `_inference` takes one
    prompt and makes a patch in 37 ms compiled on an RTX 5090, after 150 s of compiling.
    Here each take attends to its own prompt only and draws its noise from its own generator."""
    import torch

    with torch.inference_mode():
        steps = Steps(core, prompts, cfg_value, inference_timesteps)
        device, count = steps.hidden.device, len(prompts)
        caps = torch.tensor(limits, device=device)
        made = torch.zeros(count, max(limits), *steps.cond.shape[1:], dtype=steps.cond.dtype, device=device)
        lengths = torch.zeros(count, dtype=torch.long, device=device)
        # The takes in the batch: a finished one stays until `Steps.keep` drops it.
        rows = torch.arange(count, device=device)
        for step in range(max(limits)):
            noise = torch.stack(
                [
                    torch.randn(steps.cond.shape[2], steps.cond.shape[1], generator=generator, **steps.kind)
                    for generator in generators
                ]
            )
            patch, stop = steps.step(noise)
            made[rows, step] = patch
            ended = ((stop == 1) & (step > min_len)) | (step + 1 >= caps[rows])
            lengths[rows] = torch.where(ended & (lengths[rows] == 0), step + 1, lengths[rows])
            # Reading who has ended waits for the device, so the patches between two readings queue up.
            if (step + 1) % CHECK == 0:
                keep = lengths[rows] == 0
                running = int(keep.sum())
                if not running:
                    break
                if running <= len(rows) // 2:
                    rows = rows[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep)
        return [row[:length] for row, length in zip(made, lengths.tolist(), strict=True)]


class Steps:
    """The model's step for one more patch as a CUDA graph: the patch from the two language
    models' states, whether the take stops, and the states after the patch. The attention
    caches have a fixed width, grown `WINDOW` positions at a time; the position is a tensor,
    and the positions after it are masked, as are those before a take's prompt. The graph is
    recorded again when the width or the batch changes."""

    def __init__(self, core, prompts, cfg_value, inference_timesteps):
        """Reads each take's prompt by itself, as `_inference` does."""
        import torch

        self.core, self.cfg_value = core, cfg_value
        device, dtype = core.base_lm.norm.weight.device, core.base_lm.norm.weight.dtype
        self.kind = dict(device=device, dtype=dtype)
        sizes = [len(prompt[0]) for prompt in prompts]
        self.at = max(sizes)
        # Every prompt ends at the same position of the caches, so the steps share theirs.
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        # Each take's own position, which the rotary embedding turns by.
        self.places = torch.tensor(sizes, device=device)
        times = torch.linspace(1, 0, inference_timesteps + 1, **self.kind)
        self.times = times + torch.cos(torch.pi / 2 * times) - 1 + times
        scale = core.config.lm_config.scale_emb if core.config.lm_config.use_mup else 1.0
        hidden, residual, cond = [], [], []
        self.base = [([], []) for _ in core.base_lm.layers]
        self.rest = [([], []) for _ in core.residual_lm.layers]
        for (tokens, patches, text, spoken, _), size in zip(prompts, sizes, strict=True):
            patches = patches[None].to(**self.kind)
            text, spoken = text[None, :, None].to(device), spoken[None, :, None].to(device)
            heard = core.enc_to_lm_proj(core.feat_encoder(patches)) * spoken
            read = core.base_lm.embed_tokens(tokens[None].to(device)) * scale * text
            states, base = core.base_lm(inputs_embeds=read + heard, is_causal=True)
            states = core.fsq_layer(states) * spoken + states * text
            states_rest, rest = core.residual_lm(
                inputs_embeds=core.fusion_concat_proj(torch.cat((states, heard), dim=-1)), is_causal=True
            )
            for memory, filled in ((self.base, base), (self.rest, rest)):
                for (keys, values), (key, value) in zip(memory, filled, strict=True):
                    keys.append(torch.nn.functional.pad(key[0], (0, 0, self.at - size, 0)))
                    values.append(torch.nn.functional.pad(value[0], (0, 0, self.at - size, 0)))
            hidden.append(states[0, -1])
            residual.append(states_rest[0, -1])
            cond.append(patches[0, -1])
        self.base = [[torch.stack(keys), torch.stack(values)] for keys, values in self.base]
        self.rest = [[torch.stack(keys), torch.stack(values)] for keys, values in self.rest]
        # What a step reads and leaves for the next: the two models' states and the last patch.
        self.hidden, self.residual, self.cond = torch.stack(hidden), torch.stack(residual), torch.stack(cond)
        self.graph = None
        self._fit()

    def _fit(self, keep=None):
        """The caches of the rows kept, wide enough for the next step."""
        width = (self.at // WINDOW + 1) * WINDOW
        for memory in (self.base, self.rest):
            for pair in memory:
                for side, cached in enumerate(pair):
                    if keep is not None:
                        cached = cached[keep]
                    wider = cached.new_zeros(*cached.shape[:2], width, cached.shape[3])
                    wider[:, :, : cached.shape[2]] = cached
                    pair[side] = wider
        self.graph = None

    def keep(self, rows):
        """Drops the takes that `rows` marks False."""
        self.starts, self.places = self.starts[rows], self.places[rows]
        self.hidden, self.residual, self.cond = self.hidden[rows], self.residual[rows], self.cond[rows]
        self._fit(rows)

    def step(self, noise):
        """The next patch of each take, [takes, patch size, width], from `noise`, [takes,
        width, patch size], and whether the take stops after it, [takes]."""
        import torch

        if self.at == self.base[0][0].shape[2]:
            self._fit()
        if noise.device.type != "cuda":
            self.noise = noise
            patch, stop = self._patch()
        else:
            if self.graph is None:
                self.noise = noise.clone()
                # Run once outside the graph, then put back what a step leaves for the next.
                before = self.hidden.clone(), self.residual.clone(), self.cond.clone()
                self._patch()
                for state, kept in zip((self.hidden, self.residual, self.cond), before, strict=True):
                    state.copy_(kept)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.made = self._patch()
            else:
                self.noise.copy_(noise)
            self.graph.replay()
            patch, stop = self.made
        self.position += 1
        self.places += 1
        self.at += 1
        return patch, stop

    def _patch(self):
        import torch

        core = self.core
        mu = torch.cat((core.lm_to_dit_proj(self.hidden), core.res_to_dit_proj(self.residual)), dim=-1)
        patch = core.feat_decoder.solve_euler(
            x=self.noise,
            t_span=self.times,
            mu=mu,
            cond=self.cond.transpose(1, 2).contiguous(),
            cfg_value=self.cfg_value,
            use_cfg_zero_star=True,
        ).transpose(1, 2)
        stop = core.stop_head(core.stop_actn(core.stop_proj(self.hidden))).argmax(dim=-1)
        heard = core.enc_to_lm_proj(core.feat_encoder(patch[:, None]))[:, 0]
        positions = torch.arange(self.base[0][0].shape[2], device=heard.device)
        mask = (positions >= self.starts[:, None]) & (positions <= self.position)
        mask = mask[:, None, None, :]
        hidden = core.fsq_layer(self._state(core.base_lm, self.base, heard, mask))
        residual = self._state(
            core.residual_lm, self.rest, core.fusion_concat_proj(torch.cat((hidden, heard), dim=-1)), mask
        )
        self.hidden.copy_(hidden)
        self.residual.copy_(residual)
        self.cond.copy_(patch)
        return patch, stop

    def _state(self, model, memory, x, mask):
        """`MiniCPMModel.forward_step` for takes at different positions."""
        import torch

        turn = None
        if model.rope_emb is not None:
            turn = (
                model.rope_emb.cos_cached.index_select(0, self.places)[:, None, None],
                model.rope_emb.sin_cached.index_select(0, self.places)[:, None, None],
            )
        for layer, (keys, values) in zip(model.layers, memory, strict=True):
            attention = layer.self_attn
            scale = layer.scale_depth / layer.num_hidden_layers**0.5 if layer.use_mup else 1.0
            normed = layer.input_layernorm(x)
            query, key, value = (
                projection(normed).view(len(x), 1, heads, attention.head_dim).transpose(1, 2)
                for projection, heads in (
                    (attention.q_proj, attention.num_heads),
                    (attention.k_proj, attention.num_key_value_heads),
                    (attention.v_proj, attention.num_key_value_heads),
                )
            )
            if turn is not None:
                query, key = _turned(query, *turn), _turned(key, *turn)
            keys.index_copy_(2, self.position, key)
            values.index_copy_(2, self.position, value)
            attended = torch.nn.functional.scaled_dot_product_attention(
                query, keys, values, attn_mask=mask, enable_gqa=True
            )
            x = x + attention.o_proj(attended.transpose(1, 2).reshape(len(x), -1)) * scale
            x = x + layer.mlp(layer.post_attention_layernorm(x)) * scale
        return model.norm(x)


def _turned(x, cos, sin):
    """`x` turned by the rotary embedding of its position, in float32 as the model does."""
    import torch

    wide = x.float()
    half = wide.shape[-1] // 2
    return (wide * cos + torch.cat((-wide[..., half:], wide[..., :half]), dim=-1) * sin).to(x.dtype)


def synthesize_voxcpm(spec, request):
    (audio,) = batch_voxcpm(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_voxcpm.batch = batch_voxcpm
