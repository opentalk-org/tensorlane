"""FireRedTTS3 (base): FireRedTeam's 2.12B model, a Qwen3 backbone with a flow-matching head
over RedAE latents, 24 languages (Polish and English included), Apache 2.0. It clones the
voice of a reference recording and its transcript. Its code runs on CUDA only.
"""

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)

LANGUAGES = {"pl": "Polish", "en": "English"}
# Patches of 160 ms after which the model's loop gives a sentence up, and before which it lets none end.
MOST, LEAST = 400, 6
# Steps between two looks at which sentences have ended.
CHECK = 4
_MAX_PROMPT_CACHE = 64
_PART_SEED_STRIDE = 1_000_003
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
FireRedPrecision = Literal["bf16", "fp16", "fp32"]


class FireRed3:
    """Stateful FireRedTTS3 op: loads weights once from `model_dir`, batches sentences across the
    incoming batch."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: FireRedPrecision = "bf16",
        stop_threshold: float = 0.5,
        n_timesteps: int = 10,
        inference_cfg: float = 2.0,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"FireRedTTS3 does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if not (0.0 < stop_threshold < 1.0):
            raise ValueError(f"FireRedTTS3 `stop_threshold` must be in (0, 1), got {stop_threshold!r}")
        if n_timesteps < 1:
            raise ValueError(f"FireRedTTS3 `n_timesteps` must be >= 1, got {n_timesteps!r}")
        if inference_cfg < 0.0:
            raise ValueError(f"FireRedTTS3 `inference_cfg` must be >= 0, got {inference_cfg!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: FireRedPrecision = precision
        self.stop_threshold = float(stop_threshold)
        self.n_timesteps = int(n_timesteps)
        self.inference_cfg = float(inference_cfg)
        self.compile_step = bool(compile_step)
        self._model = None
        self._dtype = None
        self._prompts: RefCache[tuple[object, object, object, int]] = RefCache(max_entries=_MAX_PROMPT_CACHE)

    def _load(self) -> None:

        import inspect

        import torch
        from fireredtts3.core import FireRedTTS3

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"FireRedTTS3 model directory not found at {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"FireRedTTS3 checkpoint not found at {self.checkpoint}")

        device, target_dtype = resolve_device_dtype(self.precision)
        init_params = inspect.signature(FireRedTTS3.__init__).parameters
        if "device" in init_params:
            model = FireRedTTS3(str(self.model_dir), use_fasttext=False, device="cpu")
            if self.checkpoint is not None:
                from safetensors.torch import load_file

                model.tts_core.load_state_dict(load_file(str(self.checkpoint)))
            if target_dtype != torch.float32:
                for module in model.tts_core.backbone_llm.modules():
                    if isinstance(module, torch.nn.Linear):
                        module.to(target_dtype)
            model.tts_core.to(device)
            model.redae.to(device)
            model.spk_extractor.to(device)
            model.device = device
        else:
            model = FireRedTTS3(str(self.model_dir), use_fasttext=False)
            if self.checkpoint is not None:
                from safetensors.torch import load_file

                model.tts_core.load_state_dict(load_file(str(self.checkpoint)))
            if model.device.type != "cuda":
                target_dtype = torch.float32
            if target_dtype != torch.float32:
                for module in model.tts_core.backbone_llm.modules():
                    if isinstance(module, torch.nn.Linear):
                        module.to(target_dtype)
                if model.device.type == "cuda":
                    torch.cuda.empty_cache()
        self._dtype = target_dtype
        self._model = model

    def _prompt(self, ref_bytes: bytes):
        """Reference recording's latents, speaker embedding, backbone inputs, and sample count.
        Cached on CPU when inactive and moved to the model device on use."""
        import torch

        assert self._model is not None
        device = self._model.device

        def compute(data: bytes):
            codec, core = self._model.redae, self._model.tts_core
            samples, _ = decode_wav_bytes(data, rate=codec.sample_rate)
            audio = torch.from_numpy(samples.copy()).unsqueeze(0)
            audio = codec.pad_to_multiple_of(audio, codec.downsample_rate * core.patch_size).to(device)
            latents = codec.encode(audio, codec.sample_rate).to(torch.float32)
            speaker = self._model.spk_extractor.forward(audio, codec.sample_rate).to(device)
            patches = core.patch_encoder(latents)
            samples_len = int(audio.shape[1])
            return latents.cpu(), speaker.cpu(), patches.cpu(), samples_len

        latents_cpu, speaker_cpu, patches_cpu, samples_len = self._prompts.get_or_compute(ref_bytes, compute)
        return (
            latents_cpu.to(device),
            speaker_cpu.to(device),
            patches_cpu.to(device),
            samples_len,
        )

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import torch
        from fireredtts3.core import cross_fade
        from fireredtts3.utils.text_tokenizer import MULTI_DIALECT_TAGS, MULTI_LANG_TAGS

        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        if self._model is None:
            self._load()
        assert self._model is not None
        model = self._model
        rate = int(model.redae.sample_rate)
        outputs: list[list[object] | None] = [None] * len(text)
        sentences = []
        with gpu_inference_guard(model.device):
            for at, (item_text, item_lang, ref_bytes, ref_text) in enumerate(
                zip(text, language, reference_audio, reference_text, strict=True)
            ):
                lang = LANGUAGES.get(item_lang, item_lang)
                if f"<|{lang}|>" not in MULTI_LANG_TAGS + MULTI_DIALECT_TAGS:
                    raise ValueError(f"invalid language: {lang}")
                prompt = self._prompt(ref_bytes)
                _, _, texts = model._apply_frontend(text=item_text, language=lang)
                outputs[at] = [None] * len(texts)
                for part, piece in enumerate(texts):
                    tokens = model._tokenize_text(f"<|{lang}|><|sot|>{ref_text or ''}{piece}<|eot|>")
                    sentences.append((at, part, prompt, tokens, len(piece)))
            sentences.sort(key=lambda sentence: sentence[4])
            if sentences:
                made = _latents(
                    model.tts_core,
                    [prompt for _, _, prompt, _, _ in sentences],
                    [tokens for _, _, _, tokens, _ in sentences],
                    [int(seed[at]) + part * _PART_SEED_STRIDE for at, part, _, _, _ in sentences],
                    stop_threshold=self.stop_threshold,
                    n_timesteps=self.n_timesteps,
                    inference_cfg=self.inference_cfg,
                    amp_dtype=self._dtype,
                    use_cuda_graph=self.compile_step,
                )
                combined = []
                total_frames = []
                for (
                    _at,
                    _part,
                    (prompt_latents, _, _, _samples_len),
                    _,
                    _,
                ), latents in zip(sentences, made, strict=True):
                    if latents is None:
                        raise GenerationLimitError("FireRedTTS3 reached its generation limit")
                    seq = torch.cat([prompt_latents[0], latents], dim=0)
                    combined.append(seq)
                    total_frames.append(int(seq.shape[0]))
                max_frames = max(total_frames)
                padded_latents = torch.zeros(
                    len(combined),
                    max_frames,
                    combined[0].shape[-1],
                    dtype=combined[0].dtype,
                    device=combined[0].device,
                )
                for idx, seq in enumerate(combined):
                    padded_latents[idx, : total_frames[idx]] = seq
                audio_batch, _ = model.redae.decode(padded_latents)
                downsample_rate = int(model.redae.downsample_rate)
                for idx, (
                    (at, part, (_prompt_latents, _, _, samples_len), _, _),
                    frames,
                ) in enumerate(zip(sentences, total_frames, strict=True)):
                    parts_list = outputs[at]
                    assert parts_list is not None
                    end_sample = frames * downsample_rate
                    parts_list[part] = audio_batch[idx : idx + 1, samples_len:end_sample].cpu()
            encoded: list[bytes] = []
            for parts in outputs:
                assert parts is not None and len(parts) > 0
                audio = parts[0]
                for part in parts[1:]:
                    audio = cross_fade(audio, part, int(0.05 * rate))
                encoded.append(encode_wav_bytes(audio, rate))
            return encoded


def _latents(
    core,
    prompts,
    tokens,
    seeds,
    stop_threshold: float,
    n_timesteps: int,
    inference_cfg: float,
    amp_dtype,
    use_cuda_graph: bool,
):
    """Batched `FireRedTTS3BaseCore.generate` with per-row RNG and dynamic batch shrinking."""
    import torch

    device = core.device
    embeds = [
        torch.cat(
            [
                core.spk_proj_llm(speaker).unsqueeze(1),
                core.backbone_llm.embed_tokens(tok),
                patches,
            ],
            dim=1,
        )[0]
        for (_, speaker, patches, _), tok in zip(prompts, tokens, strict=True)
    ]
    width = max(len(embed) for embed in embeds)
    mask = torch.stack(
        [(torch.arange(width, device=device) >= width - len(embed)).long() for embed in embeds]
    )
    position_ids = (mask.long().cumsum(-1) - 1).clamp(min=0)
    next_pos = position_ids[:, -1:] + 1
    embeds_t = torch.stack(
        [torch.nn.functional.pad(embed, (0, 0, width - len(embed), 0)) for embed in embeds]
    )
    with autocast_ctx(device, amp_dtype):
        output = core.backbone_llm(
            inputs_embeds=embeds_t,
            attention_mask=mask,
            position_ids=position_ids,
            use_cache=True,
        )
    memory, hidden = output.past_key_values, output.last_hidden_state
    recent = hidden[:, -1 - core.history_patches :].float()
    for row, (_, _, patches, _) in enumerate(prompts):
        recent[row, : max(0, recent.shape[1] - patches.shape[1])] = 0
    history = torch.cat(
        [
            torch.nn.functional.pad(latents, (0, 0, core.history_length, 0))[:, -core.history_length :]
            for latents, _, _, _ in prompts
        ]
    )
    flow = _Flow(
        core,
        torch.cat([speaker for _, speaker, _, _ in prompts]),
        n_timesteps,
        inference_cfg,
        amp_dtype=amp_dtype,
        use_cuda_graph=use_cuda_graph,
    )
    generators = [torch.Generator(device).manual_seed(row_seed) for row_seed in seeds]
    made = torch.zeros(len(seeds), MOST * core.patch_size, core.redae_dim, device=device)
    lengths = torch.full((len(seeds),), -1, device=device)
    rows = torch.arange(len(seeds), device=device)
    for step in range(MOST + 1):
        if step >= LEAST:
            stop_prob = torch.sigmoid(core.stop_head(hidden[:, -1].float()).squeeze(-1).float())
            ending = (stop_prob >= stop_threshold) & (lengths[rows] < 0)
            lengths[rows] = torch.where(ending, step, lengths[rows])
            if step % CHECK == 0 or step == MOST:
                keep = lengths[rows] < 0
                running = int(keep.sum())
                if not running or step == MOST:
                    break
                if running <= len(rows) // 2:
                    rows, mask, next_pos, recent, history = (
                        rows[keep],
                        mask[keep],
                        next_pos[keep],
                        recent[keep],
                        history[keep],
                    )
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    memory.batch_select_indices(keep.nonzero()[:, 0])
                    flow.keep(keep)
        noise = torch.stack(
            [
                torch.randn(core.patch_size, core.redae_dim, generator=generator, device=device)
                for generator in generators
            ]
        )
        patch, step_embeds = flow.step(history, recent, noise)
        made[rows, step * core.patch_size : (step + 1) * core.patch_size] = patch
        history = torch.cat([history[:, core.patch_size :], patch], dim=1)
        mask = torch.cat([mask, mask.new_ones(len(mask), 1)], dim=1)
        with autocast_ctx(device, amp_dtype):
            output = core.backbone_llm(
                inputs_embeds=step_embeds,
                attention_mask=mask,
                position_ids=next_pos,
                past_key_values=memory,
                use_cache=True,
            )
        next_pos = next_pos + 1
        memory, hidden = output.past_key_values, output.last_hidden_state
        recent = torch.cat([recent[:, 1:], hidden[:, -1:].to(recent.dtype)], dim=1)
    return [
        None if length < 0 else latents[: length * core.patch_size]
        for latents, length in zip(made, lengths.tolist(), strict=True)
    ]


class _Flow:
    """Flow-matching head + patch encoder for batched sentences, with opt-in CUDA graph."""

    def __init__(
        self,
        core,
        speakers,
        n_timesteps: int,
        inference_cfg: float,
        amp_dtype,
        use_cuda_graph: bool,
    ):
        import torch

        self.core = core
        self.inference_cfg = inference_cfg
        self.amp_dtype = amp_dtype
        self.use_cuda_graph = use_cuda_graph
        self.speakers = core.spk_proj_dit(speakers)
        times = torch.linspace(0, 1, n_timesteps + 1, device=speakers.device)
        self.times = 1 - torch.cos(times * 0.5 * torch.pi)
        self.graph = None
        self.inputs = None
        self.outputs = None

    def keep(self, rows):
        self.speakers = self.speakers[rows]
        self.graph = None

    def step(self, history, recent, noise):
        import torch

        if not self.use_cuda_graph or noise.device.type != "cuda":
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
            with autocast_ctx(inputs.device, self.amp_dtype):
                speed = core.dit(x=inputs, t=time.expand(len(inputs)))
            speed = speed.float()
            if self.inference_cfg > 0:
                guided, free = speed.chunk(2)
                speed = (1.0 + self.inference_cfg) * guided - self.inference_cfg * free
            patches = torch.cat(
                [
                    patches[:, :-size],
                    patches[:, -size:] + (after - time) * speed[:, -size:],
                ],
                dim=1,
            )
        patch = patches[:, -size:]
        return patch, core.patch_encoder(patch.reshape(1, -1, patch.shape[-1])).transpose(0, 1)
