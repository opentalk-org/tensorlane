"""FireRedTTS3 (base): FireRedTeam's 2.12B model, a Qwen3 backbone with a flow-matching head
over RedAE latents, 24 languages (Polish and English included), Apache 2.0. It clones the
voice of a reference recording and its transcript. Its code runs on CUDA only.

Status: run on CUDA (RTX 5090), Polish and English: the 374 takes in batches of 16 in 345 to
387 s, 13 GB of GPU memory; word error rate 11% in English (0% but for a one-word text) and
8% in Polish on 24 takes. `generate` takes one text and runs its sentences one after another
(2.6 to 6.8 s per take); the adapter runs the model's loop over the sentences of several
takes at once.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import take

MODEL_ID = "FireRedTeam/FireRedTTS3"
MODEL_REVISION = "dcf1bdcd1b8b25b382fa84c3e34eb82e3054a610"
WEIGHTS = "fireredtts3_base/model.safetensors"
FILES = ["fireredtts3_base/*", "redae/*", "campp/*", "text_tokenizer/*"]
CODE = ("FireRedTeam/FireRedTTS3", "7a1f3a7282ff184cc1c7f070556baaf5f08b5216")
LANGUAGES = {"pl": "Polish", "en": "English"}
# Sentences generated together.
ROWS = 16
# Patches of 160 ms after which the model's loop gives a sentence up, and before which it lets none end.
MOST, LEAST = 400, 6
# Steps between two looks at which sentences have ended.
CHECK = 4


@cache
def load_firered3(model_id, revision, checkpoint):
    import sys

    import torch
    from huggingface_hub import snapshot_download

    sys.path.insert(0, checkout(*CODE))
    from fireredtts3.core import FireRedTTS3

    model = FireRedTTS3(
        snapshot_download(model_id, revision=revision, allow_patterns=FILES), use_fasttext=False
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.tts_core.load_state_dict(load_file(checkpoint))
    # The backbone runs under bfloat16 autocast, which casts the float32 weights of its
    # linear layers at every step: kept in bfloat16 they give the same products.
    for module in model.tts_core.backbone_llm.modules():
        if isinstance(module, torch.nn.Linear):
            module.to(torch.bfloat16)
    return model


@cache
def _prompt(model, path):
    """What `generate` makes of a reference recording at every call: its latents, its
    speaker embedding, the backbone's inputs for it and its length in samples."""
    import torch
    import torchaudio

    audio, rate = torchaudio.load(path)
    codec, core = model.redae, model.tts_core
    with torch.inference_mode():
        audio = torchaudio.functional.resample(audio[:1], rate, codec.sample_rate)
        audio = codec.pad_to_multiple_of(audio, codec.downsample_rate * core.patch_size).to(model.device)
        latents = codec.encode(audio, codec.sample_rate).to(torch.float32)
        speaker = model.spk_extractor.forward(audio, codec.sample_rate).to(model.device)
        return latents, speaker, core.patch_encoder(latents), audio.shape[1]


def batch_firered3(spec, requests):
    """One audio per request, or the exception that take failed with. The sentences of the
    takes are generated `ROWS` at a time, each from its take's seed, and a take's sentences
    are joined as `generate` joins them."""
    model = load_firered3(spec["model_id"], spec["revision"], checkpoint_file(spec))
    import torch
    from fireredtts3.core import cross_fade
    from fireredtts3.utils.text_tokenizer import MULTI_DIALECT_TAGS, MULTI_LANG_TAGS

    settings = dict(stop_threshold=0.5, n_timesteps=10, inference_cfg=2.0)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs, sentences = [None] * len(requests), []
    for at, request in enumerate(requests):
        try:
            language = LANGUAGES.get(request.language, request.language)
            assert f"<|{language}|>" in MULTI_LANG_TAGS + MULTI_DIALECT_TAGS, f"invalid language: {language}"
            prompt = _prompt(model, str(request.voice.reference_audio))
            _, _, texts = model._apply_frontend(text=request.text, language=language)
            outputs[at] = [None] * len(texts)
            for part, text in enumerate(texts):
                tokens = model._tokenize_text(
                    f"<|{language}|><|sot|>{request.voice.reference_text}{text}<|eot|>"
                )
                sentences.append((at, part, prompt, tokens, len(text)))
        except Exception as error:
            outputs[at] = _failure(error)
    # Sentences of similar length run together: a group runs until its longest one ends.
    sentences.sort(key=lambda sentence: sentence[4])
    for group in (sentences[at : at + ROWS] for at in range(0, len(sentences), ROWS)):
        try:
            made = _latents(
                model.tts_core,
                [prompt for _, _, prompt, _, _ in group],
                [tokens for _, _, _, tokens, _ in group],
                [requests[at].seed for at, _, _, _, _ in group],
                **settings,
            )
            for (at, part, (prompt, _, _, samples), _, _), latents in zip(group, made, strict=True):
                if isinstance(outputs[at], list) and latents is not None:
                    audio, _ = model.redae.decode(torch.cat([prompt, latents[None]], dim=1))
                    outputs[at][part] = audio[:, samples:].cpu()
                elif isinstance(outputs[at], list):
                    outputs[at] = take("FireRedTTS3", (), model.redae.sample_rate, capped=True)
        except Exception as error:
            for at, _, _, _, _ in group:
                outputs[at] = _failure(error)
    rate = model.redae.sample_rate
    for at, parts in enumerate(outputs):
        if isinstance(parts, list):
            audio = parts[0]
            for part in parts[1:]:
                audio = cross_fade(audio, part, int(0.05 * rate))
            outputs[at] = take("FireRedTTS3", audio.numpy(), rate)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _latents(core, prompts, tokens, seeds, stop_threshold, n_timesteps, inference_cfg):
    """`FireRedTTS3BaseCore.generate` for several sentences at once: per sentence its
    latents, or None when it had not ended after `MOST` patches. The backbone's inputs are
    padded on the left and masked, each sentence draws its noise from the generator of its
    own seed, and a sentence that has ended leaves the batch once half of it has."""
    import torch

    device = core.device
    with torch.inference_mode():
        embeds = [
            torch.cat(
                [core.spk_proj_llm(speaker).unsqueeze(1), core.backbone_llm.embed_tokens(text), patches],
                dim=1,
            )[0]
            for (_, speaker, patches, _), text in zip(prompts, tokens, strict=True)
        ]
        width = max(len(embed) for embed in embeds)
        mask = torch.stack(
            [(torch.arange(width, device=device) >= width - len(embed)).long() for embed in embeds]
        )
        embeds = torch.stack(
            [torch.nn.functional.pad(embed, (0, 0, width - len(embed), 0)) for embed in embeds]
        )
        with torch.autocast(device.type, dtype=torch.bfloat16, enabled=device.type == "cuda"):
            output = core.backbone_llm(inputs_embeds=embeds, attention_mask=mask, use_cache=True)
        memory, hidden = output.past_key_values, output.last_hidden_state
        # The flow head reads the backbone's last outputs: here those of the prompt's last
        # patches, after zeros where the prompt is shorter.
        recent = hidden[:, -1 - core.history_patches :].float()
        for row, (_, _, patches, _) in enumerate(prompts):
            recent[row, : max(0, recent.shape[1] - patches.shape[1])] = 0
        history = torch.cat(
            [
                torch.nn.functional.pad(latents, (0, 0, core.history_length, 0))[:, -core.history_length :]
                for latents, _, _, _ in prompts
            ]
        )
        flow = Flow(core, torch.cat([speaker for _, speaker, _, _ in prompts]), n_timesteps, inference_cfg)
        generators = [torch.Generator(device).manual_seed(seed) for seed in seeds]
        made = torch.zeros(len(seeds), MOST * core.patch_size, core.redae_dim, device=device)
        lengths = torch.full((len(seeds),), -1, device=device)
        # The sentences in the batch: one that has ended stays until half of the batch has.
        rows = torch.arange(len(seeds), device=device)
        for step in range(MOST + 1):
            if step >= LEAST:
                ending = (torch.sigmoid(core.stop_head(hidden[:, -1]).squeeze(-1)) >= stop_threshold) & (
                    lengths[rows] < 0
                )
                lengths[rows] = torch.where(ending, step, lengths[rows])
                # Reading who has ended waits for the device, so the steps between two readings queue up.
                if step % CHECK == 0 or step == MOST:
                    keep = lengths[rows] < 0
                    running = int(keep.sum())
                    if not running or step == MOST:
                        break
                    if running <= len(rows) // 2:
                        rows, mask, recent, history = rows[keep], mask[keep], recent[keep], history[keep]
                        generators = [
                            generator
                            for generator, kept in zip(generators, keep.tolist(), strict=True)
                            if kept
                        ]
                        memory.batch_select_indices(keep.nonzero()[:, 0])
                        flow.keep(keep)
            noise = torch.stack(
                [
                    torch.randn(core.patch_size, core.redae_dim, generator=generator, device=device)
                    for generator in generators
                ]
            )
            patch, embeds = flow.step(history, recent, noise)
            made[rows, step * core.patch_size : (step + 1) * core.patch_size] = patch
            history = torch.cat([history[:, core.patch_size :], patch], dim=1)
            mask = torch.cat([mask, mask.new_ones(len(mask), 1)], dim=1)
            with torch.autocast(device.type, dtype=torch.bfloat16, enabled=device.type == "cuda"):
                output = core.backbone_llm(
                    inputs_embeds=embeds, attention_mask=mask, past_key_values=memory, use_cache=True
                )
            memory, hidden = output.past_key_values, output.last_hidden_state
            recent = torch.cat([recent[:, 1:], hidden[:, -1:].to(recent.dtype)], dim=1)
        return [
            None if length < 0 else latents[: length * core.patch_size]
            for latents, length in zip(made, lengths.tolist(), strict=True)
        ]


class Flow:
    """`FireRedTTS3BaseCore._flow_one_step` and the patch encoder after it, for several
    sentences, as one CUDA graph: the flow head runs `n_timesteps` times per patch on one
    shape, and its Python takes five times as long as its kernels. The graph is recorded
    again when the batch changes."""

    def __init__(self, core, speakers, n_timesteps, inference_cfg):
        import torch

        self.core, self.inference_cfg = core, inference_cfg
        self.speakers = core.spk_proj_dit(speakers)
        times = torch.linspace(0, 1, n_timesteps + 1, device=speakers.device)
        self.times = 1 - torch.cos(times * 0.5 * torch.pi)
        self.graph = None

    def keep(self, rows):
        """Drops the sentences that `rows` marks False."""
        self.speakers = self.speakers[rows]
        self.graph = None

    def step(self, history, recent, noise):
        """The next patch of each sentence, [sentences, patch size, latent size], and the
        backbone's input for it, [sentences, 1, hidden size]: from the latents of the
        patches before it, the backbone's last outputs and the patch's noise."""
        import torch

        if noise.device.type != "cuda":
            self.inputs = (history, recent, noise)
            return self._patch()
        if self.graph is None:
            self.inputs = (history.clone(), recent.clone(), noise.clone())
            self._patch()
            self.graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(self.graph):
                self.outputs = self._patch()
        else:
            for held, value in zip(self.inputs, (history, recent, noise), strict=True):
                held.copy_(value)
        self.graph.replay()
        return tuple(output.clone() for output in self.outputs)

    def _patch(self):
        import torch

        core = self.core
        history, recent, noise = self.inputs
        size = core.patch_size
        patches = torch.cat([history, noise], dim=1)
        condition = torch.cat(
            [
                core.dit_head(recent).repeat_interleave(size, dim=1),
                self.speakers.unsqueeze(1).repeat(1, patches.shape[1], 1),
            ],
            dim=-1,
        )
        for time, after in zip(self.times[:-1], self.times[1:], strict=True):
            inputs = torch.cat([patches, condition], dim=2)
            if self.inference_cfg > 0:
                inputs = torch.cat([inputs, torch.cat([patches, condition * 0], dim=2)])
            speed = core.dit(x=inputs, t=time.expand(len(inputs)))
            if self.inference_cfg > 0:
                guided, free = speed.chunk(2)
                speed = (1.0 + self.inference_cfg) * guided - self.inference_cfg * free
            # Only the new patch is denoised: the ones before it are the head's context.
            patches = torch.cat(
                [patches[:, :-size], patches[:, -size:] + (after - time) * speed[:, -size:]], dim=1
            )
        patch = patches[:, -size:]
        return patch, core.patch_encoder(patch.reshape(1, -1, patch.shape[-1])).transpose(0, 1)


def synthesize_firered3(spec, request):
    (audio,) = batch_firered3(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_firered3.batch = batch_firered3
