"""Ming: a training-format flow language model over VAE latents, Polish and English. It
clones the voice of a reference recording (with its transcript) or speaks in a voice
described by JSON controls in `voice_id`.
"""

import hashlib
import json
from collections import OrderedDict
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
    row_rng,
)
from ..inference import ordered, single_only

_MAX_PROMPT_CACHE = 64
_MAX_CUDA_GRAPHS = 4
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")


class Ming:
    """Single-row adapter until the reference and prefix encoders support batching."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        config_path: Path | None = None,
        vae_checkpoint: Path | None = None,
        campplus_checkpoint: Path | None = None,
        tokenizer_path: Path | None = None,
        max_frames: int | None = None,
        temperature: float | None = None,
        cfg_scale: float | None = None,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Ming does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_frames is not None and max_frames <= 0:
            raise ValueError(f"max_frames must be positive, got {max_frames}")
        if temperature is not None and temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        if cfg_scale is not None and cfg_scale < 0:
            raise ValueError(f"cfg_scale must be non-negative, got {cfg_scale}")
        self.model_dir = Path(model_dir)
        self.checkpoint = (
            Path(checkpoint) if checkpoint is not None else self.model_dir / "checkpoint.safetensors"
        )
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.config_path = Path(config_path) if config_path is not None else self.model_dir / "config.json"
        self.vae_checkpoint = (
            Path(vae_checkpoint) if vae_checkpoint is not None else self.model_dir / "vae.safetensors"
        )
        self.campplus_checkpoint = (
            Path(campplus_checkpoint) if campplus_checkpoint is not None else self.model_dir / "campplus.onnx"
        )
        self.tokenizer_path = (
            Path(tokenizer_path) if tokenizer_path is not None else self.model_dir / "tokenizer.json"
        )
        self.max_frames = max_frames
        self.temperature = temperature
        self.cfg_scale = cfg_scale
        self.compile_step = compile_step
        self._state = None
        self._prompts: RefCache[dict[str, object]] = RefCache(max_entries=_MAX_PROMPT_CACHE)

    def _load(self) -> None:
        from types import SimpleNamespace

        import torch
        from tokenizers import Tokenizer
        from traintts.checkpoints import load_weights
        from traintts.data import decode_wav
        from traintts.modules.campplus import CAMPPlus
        from traintts.modules.ming import VAE, MingTTS
        from traintts.train_ming import encode, generate, make_ming_batch, prefixes_of

        device, dtype = resolve_device_dtype(self.precision)
        config = json.loads(self.config_path.read_text())
        architecture = {
            "model": config["model"],
            "tokenizer_sha256": hashlib.sha256(self.tokenizer_path.read_bytes()).hexdigest(),
        }
        with torch.device("meta"):
            model = MingTTS(config["model"])
            vae = VAE(config["vae"]).to(dtype)
        load_weights(str(self.checkpoint), model, architecture, "ming")
        load_weights(str(self.vae_checkpoint), vae, config["vae"], "ming_vae")
        # Cast weights on CPU before moving to GPU so VRAM never holds an fp32 copy.
        model = model.to(dtype=dtype).to(device).eval().requires_grad_(False)
        vae = vae.to(dtype=dtype)
        vae.decoder.head.window = torch.hann_window(vae.decoder.head.n_fft)
        vae = vae.to(device).eval().requires_grad_(False)
        vae.decoder.head.window = torch.hann_window(vae.decoder.head.n_fft, device=device)
        if any(tensor.is_meta for tensor in [*model.parameters(), *vae.parameters()]):
            raise ValueError("Ming checkpoint left unmaterialized parameters")
        if self.compile_step and device.type == "cuda":
            model.flow = _cuda_graphs(model.flow)
        self._state = SimpleNamespace(
            config=config,
            device=device,
            dtype=dtype,
            model=model,
            vae=vae,
            tokenizer=Tokenizer.from_file(str(self.tokenizer_path)),
            tokenizer_path=str(self.tokenizer_path),
            control_tokenizer=None,
            campplus=CAMPPlus(str(self.campplus_checkpoint), 1),
            generate=generate,
            decode_wav=decode_wav,
            encode=encode,
            make_batch=make_ming_batch,
            prefixes_of=prefixes_of,
        )

    def _clone_prefix(
        self,
        idx: int,
        item_text: str,
        item_lang: str,
        voice_str: str | None,
        ref_bytes: bytes,
        ref_text: str | None,
    ):
        import torch

        assert self._state is not None
        ming = self._state
        if not ref_text:
            raise ValueError("Ming reference conditioning needs reference_text")
        prompt = self._prompts.get_or_compute(ref_bytes, lambda raw: {"waveform": ming.decode_wav(raw)})
        row = {
            "id": f"row_{idx}",
            "text": item_text,
            "language": item_lang,
            "audio": torch.zeros(1920),
            "voice": prompt["waveform"],
            "voice_text": ref_text,
        }
        data = {
            **ming.config["data"],
            "max_voice_prompt_sec": max(
                ming.config["data"].get("max_voice_prompt_sec", 0),
                len(prompt["waveform"]) / 24000,
            ),
        }
        batch = ming.make_batch([row], ming.tokenizer, data, torch.zeros(1, dtype=torch.bool))
        if "latents" not in prompt:
            with (
                row_rng(ming.config["inference"]["seed"], ming.device),
                autocast_ctx(ming.device, ming.dtype),
            ):
                latents, mask = ming.encode(
                    ming.vae,
                    batch["voice_audio"],
                    batch["num_voice_prompt_frames"],
                    ming.device,
                )
            prompt["latents"] = latents[0][mask[0]].cpu()
            prompt["speaker"] = ming.campplus(prompt["waveform"], 24000)[None].cpu()
        latents_dev = prompt["latents"].to(ming.device)
        speaker_dev = prompt["speaker"].to(ming.device)
        controls = _parse_controls(voice_str)
        if controls:
            if controls.get("task") != "FREEFORM":
                raise ValueError("Reference voices accept FREEFORM style instructions")
            ids, positions, latent = _controlled_ids(
                ming,
                item_text,
                item_lang,
                controls,
                has_reference=True,
                prompt_text=ref_text,
                prompt_latent_steps=len(latents_dev),
            )
            if len(positions) != 1 or latent < 0:
                raise ValueError("Styled reference prompt has invalid conditioning slots")
            batch["prompt_ids"] = [torch.tensor(ids[:latent], dtype=torch.long)]
            batch["slots"] = positions
        with autocast_ctx(ming.device, ming.dtype):
            return ming.prefixes_of(ming.model, batch, [latents_dev], speaker_dev, range(1))

    def _native_prefix(self, item_text: str, item_lang: str, voice_str: str | None):
        import torch

        assert self._state is not None
        ming = self._state
        controls = _parse_controls(voice_str)
        ids, positions, latent = _controlled_ids(ming, item_text, item_lang, controls, has_reference=False)
        if len(positions) != 1 or latent != -1:
            raise ValueError("Native Ming prompt unexpectedly contains acoustic conditioning")
        prefix = ming.model.embed(torch.tensor(ids, device=ming.device))
        prefix[positions[0]] = 0
        return (
            [prefix.to(dtype=ming.dtype)],
            torch.zeros(1, ming.model.ldim, device=ming.device, dtype=ming.dtype),
        )

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import torch

        if not (
            len(text)
            == len(language)
            == len(voice_id)
            == len(reference_audio)
            == len(reference_text)
            == len(seed)
        ):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"voice_id={len(voice_id)}, reference_audio={len(reference_audio)}, "
                f"reference_text={len(reference_text)}, seed={len(seed)}"
            )
        if not text:
            return []
        single_only("ming", text)
        for item_lang in language:
            if not item_lang or not item_lang.strip():
                raise ValueError("Ming requires a non-empty language for every row")
        if self._state is None:
            self._load()
        assert self._state is not None
        ming = self._state
        settings = dict(ming.config["inference"])
        for param_name, param_val in (
            ("max_frames", self.max_frames),
            ("temperature", self.temperature),
            ("cfg_scale", self.cfg_scale),
        ):
            if param_val is not None:
                settings[param_name] = param_val

        prefixes = []
        histories = []
        n = len(text)
        outputs: list[bytes | None] = [None] * n
        with gpu_inference_guard(ming.device):
            for idx, (
                item_text,
                item_lang,
                voice_str,
                ref_bytes,
                ref_text,
            ) in enumerate(
                zip(
                    text,
                    language,
                    voice_id,
                    reference_audio,
                    reference_text,
                    strict=True,
                )
            ):
                prefix, history = (
                    self._native_prefix(item_text, item_lang, voice_str)
                    if ref_bytes is None
                    else self._clone_prefix(idx, item_text, item_lang, voice_str, ref_bytes, ref_text)
                )
                prefixes.extend(prefix)
                histories.append(history)

            order = sorted(range(n), key=lambda i: len(prefixes[i]))
            ordered_prefixes = [prefixes[i] for i in order]
            ordered_histories = torch.cat([histories[i] for i in order])
            generators = [torch.Generator(device=ming.device).manual_seed(seed[i]) for i in order]
            with autocast_ctx(ming.device, ming.dtype):
                latents = ming.generate(
                    ming.model,
                    ordered_prefixes,
                    ordered_histories,
                    dict(settings, generators=generators),
                )
                lengths = [len(lat) for lat in latents]
                for length in lengths:
                    if length >= settings["max_frames"]:
                        raise GenerationLimitError(
                            f"Ming reached its generation limit of {settings['max_frames']} frames"
                        )
                    if length < 5:
                        raise ValueError(f"Ming generation ended at {length} frames")

                vae_dtype = next(ming.vae.parameters()).dtype
                hop = int(ming.config["vae"]["hop"])
                sample_rate = int(ming.config["vae"]["sample_rate"])
                buckets: dict[int, list[int]] = {}
                for row_idx, length in enumerate(lengths):
                    buckets.setdefault(length, []).append(row_idx)
                for length, row_indices in buckets.items():
                    stacked = torch.stack(
                        [latents[row_idx].to(device=ming.device, dtype=vae_dtype) for row_idx in row_indices],
                        dim=0,
                    )
                    decoded = ming.vae.decoder(stacked).float()
                    samples = length * 4 * hop
                    for batch_pos, row_idx in enumerate(row_indices):
                        outputs[order[row_idx]] = encode_wav_bytes(decoded[batch_pos, :samples], sample_rate)
        return ordered(outputs)


def _parse_controls(voice_str: str | None) -> dict[str, object]:
    if not voice_str:
        return {}
    return json.loads(voice_str)


def _controlled_ids(
    ming,
    item_text: str,
    item_lang: str,
    controls: dict[str, object],
    *,
    has_reference: bool,
    prompt_text: str | None = None,
    prompt_latent_steps: int = 0,
):
    from prompt_contract import build_input_ids, validate_tokenizer
    from transformers import PreTrainedTokenizerFast
    from tts_tasks import build_task_generation_kwargs

    if controls.get("task") not in ("IP", "VOICE_DESIGN", "FREEFORM"):
        raise ValueError("Unsupported native Ming voice task")
    extra = set(controls) - {"task", "controls", "instruction", "instruction_schema"}
    if extra:
        raise ValueError(f"Unknown Ming voice fields: {sorted(extra)}")
    generated = build_task_generation_kwargs(
        **controls,
        text=item_text,
        language_id=item_lang,
        use_zero_spk_emb=not has_reference,
        use_spk_emb=has_reference,
        prompt_wav_path="reference.wav" if has_reference else None,
        prompt_text=prompt_text,
    )
    if ming.control_tokenizer is None:
        ming.control_tokenizer = PreTrainedTokenizerFast(tokenizer_file=ming.tokenizer_path)
        validate_tokenizer(ming.control_tokenizer, "dense")
    return build_input_ids(
        ming.control_tokenizer,
        "dense",
        generated["prompt"],
        generated["text"],
        num_speakers=1,
        instruction=generated["instruction"],
        prompt_text=prompt_text,
        prompt_latent_steps=prompt_latent_steps,
    )


def _cuda_graphs(module, max_graphs: int = _MAX_CUDA_GRAPHS):
    """Replay module from a bounded LRU of CUDA graphs per input shape."""
    import torch

    class Graphs(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.module = module
            self.graphs: OrderedDict[tuple, tuple] = OrderedDict()

        def forward(self, *args):
            key = tuple((tuple(value.shape), value.dtype, value.device) for value in args)
            if key in self.graphs:
                self.graphs.move_to_end(key)
            else:
                inputs = [value.clone() for value in args]
                stream = torch.cuda.Stream()
                stream.wait_stream(torch.cuda.current_stream())
                with torch.cuda.stream(stream):
                    for _ in range(3):
                        self.module(*inputs)
                torch.cuda.current_stream().wait_stream(stream)
                graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(graph):
                    output = self.module(*inputs)
                self.graphs[key] = (inputs, graph, output)
                if len(self.graphs) > max_graphs:
                    self.graphs.popitem(last=False)
            inputs, graph, output = self.graphs[key]
            for target, source in zip(inputs, args, strict=True):
                target.copy_(source)
            graph.replay()
            if isinstance(output, tuple):
                return tuple(tensor.clone() for tensor in output)
            return output.clone()

    return Graphs()
