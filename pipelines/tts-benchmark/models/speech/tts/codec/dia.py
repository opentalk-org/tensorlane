"""Dia 1.6B-0626: Nari Labs' 1.6B text-to-dialogue model over Descript Audio Codec codes,
44.1 kHz, English only, no Polish, Apache 2.0. It clones the voice of a reference recording
and its transcript; without a reference each take has a voice of its own.
"""

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..autoregressive import validate_references

SAMPLE_RATE = 44100
FRAME = 512
_MAX_REF_CACHE = 64
_SUPPORTED_PRECISIONS: tuple[Literal["bf16", "fp16", "fp32"], ...] = (
    "bf16",
    "fp16",
    "fp32",
)
_SUPPORTED_LANGUAGES = ("en",)


class Dia:
    """Stateful Dia op: loads weights from `model_dir` and batches incoming rows sorted by length."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "fp16",
        dac_dir: Path | None = None,
        max_tokens: int = 3072,
        cfg_scale: float = 4.0,
        temperature: float = 1.8,
        top_p: float = 0.90,
        cfg_filter_top_k: int = 50,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Dia does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_tokens < 1:
            raise ValueError(f"max_tokens must be >= 1, got {max_tokens}")
        if cfg_scale < 0:
            raise ValueError(f"cfg_scale must be >= 0, got {cfg_scale}")
        if temperature <= 0:
            raise ValueError(f"temperature must be > 0, got {temperature}")
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        if cfg_filter_top_k < 1:
            raise ValueError(f"cfg_filter_top_k must be >= 1, got {cfg_filter_top_k}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.dac_dir = Path(dac_dir) if dac_dir is not None else self.model_dir / "dac"
        self.max_tokens = max_tokens
        self.cfg_scale = cfg_scale
        self.temperature = temperature
        self.top_p = top_p
        self.cfg_filter_top_k = cfg_filter_top_k
        self._model = None
        self._device = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:
        import dac
        import torch
        from dia.config import DiaConfig
        from dia.model import Dia as DiaModel

        device, dtype = resolve_device_dtype(self.precision)
        compute_dtype = {
            torch.bfloat16: "bfloat16",
            torch.float16: "float16",
            torch.float32: "float32",
        }[dtype]
        config_path = self.model_dir / "config.json"
        config = DiaConfig.load(str(config_path))
        if config is None:
            raise FileNotFoundError(f"Dia config not found at {config_path}")
        weights = self.checkpoint if self.checkpoint is not None else self.model_dir / "pytorch_model.bin"
        # Load and cast weights on CPU before moving to CUDA to avoid fp32 + reduced-dtype spike.
        model = DiaModel(config, compute_dtype=compute_dtype, device=device, load_dac=False)
        state_dict = torch.load(str(weights), map_location="cpu", weights_only=True)
        model.model.load_state_dict(state_dict)
        del state_dict
        model.model.to(dtype=dtype).to(device).eval()

        dac_weights = self.dac_dir / "weights.pth" if self.dac_dir.is_dir() else self.dac_dir
        codec = dac.DAC.load(str(dac_weights))
        model.dac_model = codec.to(device).eval()
        model.load_dac = True
        self._model = model
        self._device = device

    def _encode_refs(self, references):
        import torch

        codec = self._model.dac_model
        waves = [torch.from_numpy(decode_wav_bytes(data, rate=SAMPLE_RATE)[0].copy()) for data in references]
        lengths = [(len(wave) + FRAME - 1) // FRAME for wave in waves]
        padded = torch.nn.utils.rnn.pad_sequence(waves, batch_first=True).to(self._device)
        audio = codec.preprocess(padded[:, None], SAMPLE_RATE)
        _, codes, _, _, _ = codec.encode(audio)
        if codes.ndim != 3 or codes.shape[0] != len(waves) or codes.shape[-1] != max(lengths):
            raise ValueError("Unexpected Dia DAC reference shape")
        return [row[:, :size].T.to("cpu", copy=True) for row, size in zip(codes, lengths, strict=True)]

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        validate_references(reference_audio, reference_text)
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"Dia only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")

        import torch
        from dia.audio import build_revert_indices, revert_audio_delay

        if self._model is None:
            self._load()
        assert self._model is not None
        model = self._model
        budget = self.max_tokens - max(model.config.delay_pattern) - 1
        order = sorted(range(len(text)), key=lambda idx: len(text[idx]))

        with gpu_inference_guard(self._device):
            refs = [reference_audio[idx] for idx in order]
            cached = iter(self._ref_cache.get_many([r for r in refs if r is not None], self._encode_refs))
            prompts = [next(cached).to(self._device) if r is not None else None for r in refs]
            texts = [
                f"[S1] {reference_text[idx]} {text[idx]}"
                if reference_audio[idx] is not None and reference_text[idx]
                else f"[S1] {text[idx]}"
                for idx in order
            ]
            frames = [len(prompt) if prompt is not None else 0 for prompt in prompts]
            sampler = _sampler(
                [seed[idx] for idx in order],
                [count - min(frames) for count in frames],
                self.max_tokens,
                model.config.decoder_config.num_channels,
                model.device,
            )

            # Bind per-call instance overrides (zero global monkey-patching, zero per-layer syncs).
            orig_prepare = model._prepare_generation
            orig_decoder_step = model._decoder_step
            orig_generate_output = model._generate_output
            start_step = min(frames)

            def prepared(*arguments, **options):
                state, output = orig_prepare(*arguments, **options)
                state.casual_attn_mask = _Unmasked()
                for cache in state.self_attn_cache:
                    cache.update = _make_written(cache, start_step)
                return state, output

            def decoder_step(
                tokens_bx1xc,
                dec_state,
                cfg_scale: float,
                temperature: float,
                top_p: float,
                top_k: int,
                current_idx: int,
            ):
                b = tokens_bx1xc.shape[0] // 2
                audio_eos_value = model.config.eos_token_id
                logits = model.model.decoder.decode_step(tokens_bx1xc, dec_state, current_idx)[:, -1]
                logits_b2cv = logits.view(b, 2, *logits.shape[1:])
                uncond, cond = logits_b2cv[:, 0], logits_b2cv[:, 1]
                guided = cond + cfg_scale * (cond - uncond)

                _, top_k_idx = torch.topk(guided, k=top_k, dim=-1)
                mask = torch.ones_like(guided, dtype=torch.bool).scatter(-1, top_k_idx, False)
                logits_bcv = cond.masked_fill(mask, -torch.inf)
                logits_bcv[:, :, audio_eos_value + 1 :] = -torch.inf
                logits_bcv[:, 1:, audio_eos_value:] = -torch.inf

                flat = logits_bcv.view(b * model.config.decoder_config.num_channels, -1).float()
                pred = _sample_next_token_deterministic(
                    flat,
                    temperature=temperature,
                    top_p=top_p,
                    top_k=top_k,
                    audio_eos_value=audio_eos_value,
                    sampler=sampler,
                )
                return pred.view(b, model.config.decoder_config.num_channels)

            def batched_generate_output(generated_codes, lengths_bx):
                num_channels = model.config.decoder_config.num_channels
                batch_size, seq_length = (
                    generated_codes.shape[0],
                    generated_codes.shape[1],
                )
                delay_pattern = model.config.delay_pattern
                max_delay = max(delay_pattern)
                revert_precomp = build_revert_indices(
                    B=batch_size,
                    T=seq_length,
                    C=num_channels,
                    delay_pattern=delay_pattern,
                )
                codebook = revert_audio_delay(
                    audio_BxTxC=generated_codes,
                    pad_value=model.config.pad_token_id,
                    precomp=revert_precomp,
                    T=seq_length,
                )[:, :-max_delay, :]
                codebook = codebook.masked_fill((codebook < 0) | (codebook > 1023), 0)

                lengths = [int(v) for v in lengths_bx.tolist()]
                max_len = max(lengths, default=0)
                if max_len == 0:
                    return [None] * batch_size
                codes_bct = codebook[:, :max_len, :].transpose(1, 2).contiguous()
                z_q, _, _ = model.dac_model.quantizer.from_codes(codes_bct)
                wav_batch = model.dac_model.decode(z_q).squeeze(1)
                return [
                    wav_batch[i, : lengths[i] * FRAME].float().cpu().numpy() if lengths[i] > 0 else None
                    for i in range(batch_size)
                ]

            model._prepare_generation = prepared
            model._decoder_step = decoder_step
            model._generate_output = batched_generate_output
            try:
                made = model.generate(
                    texts,
                    audio_prompt=prompts,
                    max_tokens=self.max_tokens,
                    cfg_scale=self.cfg_scale,
                    temperature=self.temperature,
                    top_p=self.top_p,
                    cfg_filter_top_k=self.cfg_filter_top_k,
                )
            finally:
                model._prepare_generation = orig_prepare
                model._decoder_step = orig_decoder_step
                model._generate_output = orig_generate_output

            made_list = made if isinstance(made, list) else [made]
            outputs: list[bytes | None] = [None] * len(text)
            for idx, samples, count in zip(order, made_list, frames, strict=True):
                if samples is not None and len(samples) >= (budget - count) * FRAME:
                    raise GenerationLimitError("Dia reached its generation limit")
                if samples is None or len(samples) == 0:
                    raise RuntimeError("Dia returned no audio")
                outputs[idx] = encode_wav_bytes(samples, SAMPLE_RATE)
            return [item for item in outputs if item is not None]


def _make_written(cache, start_step: int):
    """Per-cache `update` tracking step index on CPU (zero `int(tensor)` GPU syncs)."""
    step = start_step

    def update(keys, values, current_idx):
        nonlocal step
        end = step + 1
        cache.k[:, :, step:end], cache.v[:, :, step:end] = keys, values
        step = end
        return cache.k[:, :, :end], cache.v[:, :, :end]

    return update


class _Unmasked:
    """Causal mask placeholder when KV cache holds only written frames."""

    def __getitem__(self, step):
        return None


def _sample_next_token_deterministic(
    logits,
    temperature: float,
    top_p: float,
    top_k: int | None,
    audio_eos_value: int,
    sampler,
):
    import torch

    if temperature == 0.0:
        return torch.argmax(logits, dim=-1)
    logits = logits / temperature
    if audio_eos_value is not None and audio_eos_value >= 0:
        top_idx = torch.argmax(logits, dim=-1)
        eos_not_top = top_idx != audio_eos_value
        mask_not_top = torch.zeros_like(logits, dtype=torch.bool)
        mask_not_top[eos_not_top, audio_eos_value] = True
        logits = logits.masked_fill(mask_not_top, -torch.inf)
        eos_top = top_idx == audio_eos_value
        mask_top = torch.zeros_like(logits, dtype=torch.bool)
        mask_top[eos_top, :audio_eos_value] = True
        logits = logits.masked_fill(mask_top, -torch.inf)
    if top_k is not None:
        _, top_k_idx = torch.topk(logits, k=top_k, dim=-1)
        k_mask = torch.ones_like(logits, dtype=torch.bool).scatter(-1, top_k_idx, False)
        logits = logits.masked_fill(k_mask, -torch.inf)
    if top_p < 1.0:
        probs = torch.softmax(logits, dim=-1)
        sorted_probs, sorted_idx = torch.sort(probs, dim=-1, descending=True)
        remove_sorted = torch.roll(sorted_probs.cumsum(dim=-1) > top_p, shifts=1, dims=-1)
        remove_sorted[..., 0] = False
        remove = torch.zeros_like(remove_sorted).scatter(-1, sorted_idx, remove_sorted)
        logits = logits.masked_fill(remove, -torch.inf)
    final_probs = torch.softmax(logits, dim=-1)
    return sampler(final_probs, 1).squeeze(-1)


def _sampler(seeds, waits, steps, channels, device):
    """Per-row deterministic sampling independent of batch composition."""
    import torch

    uniform = torch.stack(
        [
            torch.rand(
                (steps, channels),
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(row_seed),
            ).clamp(1e-7, 1.0 - 1e-7)
            for row_seed in seeds
        ]
    )
    rows = torch.arange(len(seeds), device=device)
    waits_t = torch.tensor(waits, device=device)
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        probs = probabilities.double().clamp(min=0.0)
        cumulative = probs.cumsum(dim=-1)
        drawn = uniform[rows, (next(step) - waits_t).clamp(min=0)].reshape(-1, 1)
        chosen = torch.searchsorted(cumulative, drawn * cumulative[:, -1:], right=True)
        return chosen.clamp(max=probabilities.shape[-1] - 1)

    return multinomial
