"""LFM3-Audio 2B: Liquid AI's 2.0B speech and text model, used here for speech synthesis
only. 18 languages (Polish and English included), LFM Open License v1.0. It does not clone
voices: `voice_id` is `female` or `male`, and each take samples its speaker from its seed.

Loads weights and processor strictly offline from `model_dir` (and optional `checkpoint`),
runs length-sorted batched generation with per-row `torch.Generator` float32 sampling, and
decodes audio waveforms in a single batched codec pass.
"""

from __future__ import annotations

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    gpu_inference_guard,
    resolve_device_dtype,
)
from .lfm2_audio import _sample_codes_f32

SAMPLE_RATE = 24000
LANGUAGES = {"en": "American English", "pl": "Polish"}
DEFAULT_VOICE = "female"


def _decode_batch(codec, codes, lengths):
    """Causal Liquid Codec decoding with row-specific overlap-add normalization."""
    import torch

    decoder = codec.decoder
    embedded = codec.from_quantizer(codec.quantizer.decode(codes).mT.to(codec.from_quantizer.weight.dtype))
    frames = embedded.repeat_interleave(decoder.frame_stack, dim=1)
    states = decoder.lfm(inputs_embeds=frames, use_cache=False).last_hidden_state
    log_amp, angle = decoder.lin(states).float().chunk(2, dim=-1)
    spectrum = torch.polar(log_amp.exp(), angle).transpose(1, 2)
    return _synthesize_frames(spectrum, lengths * decoder.frame_stack, decoder.istft)


def _synthesize_frames(spectrum, lengths, istft):
    """Ignore padded frames in both the waveform and the window energy at a short row's tail."""
    import torch
    from torch.nn import functional as F

    width = spectrum.shape[-1]
    window = istft.window.float()[None, :, None]
    size, hop = window.shape[1], istft.hop_length
    trim = (size - hop) // 2
    valid = torch.arange(width, device=spectrum.device) < lengths[:, None, None]

    def overlap(frames):
        total = (width - 1) * hop + size
        samples = F.fold(frames, (1, total), (1, size), stride=(1, hop))
        return samples[:, 0, 0, trim : trim + width * hop]

    weighted = torch.fft.irfft(spectrum, n=istft.n_fft, dim=1) * window
    audio = overlap(weighted.masked_fill(~valid, 0))
    scale = overlap(window.square() * valid)
    return audio / scale.clamp_min(1e-12)


class LFM3Audio:
    """Stateful LFM3-Audio 2B TTS op with length-sorted batched generation and per-row RNG."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        max_new_tokens: int = 1024,
        audio_temperature: float = 1.0,
        audio_top_k: int | None = 128,
        audio_repetition_penalty: float = 1.1,
        audio_repetition_window: int = 4096,
        default_voice: str = DEFAULT_VOICE,
    ) -> None:
        if precision not in ("bf16", "fp16", "int8", "fp32"):
            raise ValueError(f"Unsupported LFM3Audio precision: {precision!r}")
        if precision == "int8" and checkpoint is not None:
            raise ValueError(
                "LFM3Audio does not support loading a custom safetensors checkpoint with precision='int8'"
            )
        if max_new_tokens <= 0:
            raise ValueError(f"LFM3Audio max_new_tokens must be positive, got {max_new_tokens!r}")
        if audio_temperature < 0:
            raise ValueError(f"LFM3Audio audio_temperature must be >= 0, got {audio_temperature!r}")
        if audio_top_k is not None and audio_top_k < 1:
            raise ValueError(f"LFM3Audio audio_top_k must be >= 1 or None, got {audio_top_k!r}")
        if audio_repetition_penalty <= 0:
            raise ValueError(
                f"LFM3Audio audio_repetition_penalty must be > 0, got {audio_repetition_penalty!r}"
            )
        if audio_repetition_window < 0:
            raise ValueError(
                f"LFM3Audio audio_repetition_window must be >= 0, got {audio_repetition_window!r}"
            )

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.precision: Precision = precision
        self.max_new_tokens = int(max_new_tokens)
        self.audio_temperature = float(audio_temperature)
        self.audio_top_k = audio_top_k
        self.audio_repetition_penalty = float(audio_repetition_penalty)
        self.audio_repetition_window = int(audio_repetition_window)
        self.default_voice = default_voice

        self._device = None
        self._dtype = None
        self.model = None
        self.processor = None
        self.codec = None

    def _load(self) -> None:
        from transformers import AutoModelForMultimodalLM, AutoProcessor

        device, dtype = resolve_device_dtype(self.precision)
        if self.precision == "int8":
            if device.type != "cuda":
                raise ValueError("LFM3Audio precision='int8' requires CUDA")
            from transformers import BitsAndBytesConfig

            load_kwargs: dict[str, object] = {
                "quantization_config": BitsAndBytesConfig(load_in_8bit=True),
                "device_map": {"": device},
            }
        else:
            load_kwargs = {"torch_dtype": dtype, "device_map": {"": device}}

        model = AutoModelForMultimodalLM.from_pretrained(
            str(self.model_dir),
            trust_remote_code=True,
            local_files_only=True,
            **load_kwargs,
        ).eval()

        if self.checkpoint is not None:
            if not self.checkpoint.is_file():
                raise FileNotFoundError(f"LFM3Audio checkpoint not found at {self.checkpoint}")
            from safetensors.torch import load_file

            state = {
                k: v.to(dtype=dtype) if v.is_floating_point() else v
                for k, v in load_file(str(self.checkpoint), device="cpu").items()
            }
            model.load_state_dict(state)
            del state

        processor = AutoProcessor.from_pretrained(
            str(self.model_dir),
            trust_remote_code=True,
            local_files_only=True,
        )
        self._device = device
        self._dtype = dtype
        self.model = model
        self.processor = processor
        self.codec = processor.audio_tokenizer.to(device=device).eval()

    def _sample_frame(self, hidden, history, order, draws):
        """One depth-decoder call per MaskGIT round over every unfinished utterance."""
        import torch

        codes = torch.zeros_like(order)
        masked = torch.ones_like(order, dtype=torch.bool)
        for books in order.split(self.model.config.maskgit_schedule, dim=1):
            logits = self.model.model.depth_decoder(hidden, codes, masked)
            selected = books.unsqueeze(-1).expand(-1, -1, logits.shape[-1])
            scores = logits.gather(1, selected).float()
            penalty = self.audio_repetition_penalty
            if history.shape[1] and penalty != 1.0:
                seen = history.transpose(1, 2).gather(1, books.unsqueeze(-1).expand(-1, -1, history.shape[1]))
                old = scores.gather(2, seen)
                scores.scatter_(2, seen, torch.where(old < 0, old * penalty, old / penalty))
            sampled = _sample_codes_f32(
                scores.flatten(0, 1),
                draws.gather(1, books).flatten(),
                temperature=self.audio_temperature,
                top_k=self.audio_top_k,
            )
            codes.scatter_(1, books, sampled.view_as(books))
            masked.scatter_(1, books, False)
        return codes

    def _generate(self, inputs, seeds):
        """Follow one speech block from its audio-start marker through each row's audio EOS."""
        import torch

        model, config = self.model.model, self.model.config
        ids, mask = inputs["input_ids"], inputs["attention_mask"]
        if not (ids[:, -1] == config.audio_start_token_id).all() or (mask[:, 1:] < mask[:, :-1]).any():
            raise ValueError("LFM3 expects left-padded prompts ending with the audio start token")
        device = ids.device
        width = self.max_new_tokens
        random = torch.stack(
            [
                torch.rand(
                    (2, width, config.num_codebooks),
                    generator=torch.Generator(device).manual_seed(seed),
                    device=device,
                )
                for seed in seeds
            ]
        )
        permutations = random[:, 0].argsort(-1)
        codes = ids.new_zeros(len(ids), width, config.num_codebooks)
        lengths = ids.new_zeros(len(ids))
        active = torch.arange(len(ids), device=device)
        pos = (mask.long().cumsum(1) - 1).clamp_min(0)
        state = model(input_ids=ids, attention_mask=mask, position_ids=pos, use_cache=True)
        for step in range(width):
            past = codes[active, max(0, step - self.audio_repetition_window) : step]
            frame = self._sample_frame(
                state.last_hidden_state[active, -1],
                past,
                permutations[active, step],
                random[active, 1, step],
            )
            keep = (frame != config.audio_eos_code).all(dim=1)
            active = active[keep]
            if not len(active):
                break
            if step + 1 == width:
                raise GenerationLimitError("LFM3-Audio reached its generation limit")
            frame = frame[keep]
            codes[active, step] = frame
            lengths[active] += 1
            # A static cache keeps its original row mapping. Finished slots get masked zeros.
            embeds = state.last_hidden_state.new_zeros(len(ids), 1, state.last_hidden_state.shape[-1])
            embeds[active, 0] = model.get_audio_out_embeds(frame).to(embeds.dtype)
            valid = mask.new_zeros(len(ids), 1)
            valid[active] = 1
            mask = torch.cat([mask, valid], dim=1)
            pos = pos[:, -1:] + valid
            state = model.language_model(
                inputs_embeds=embeds,
                attention_mask=mask,
                position_ids=pos,
                past_key_values=state.past_key_values,
                use_cache=True,
            )
        if (lengths == 0).any():
            raise RuntimeError("LFM3-Audio returned no audio")
        return codes[:, :step].transpose(1, 2), lengths

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to LFM3Audio must have the same length")
        if self.model is None:
            self._load()
        assert (
            self.model is not None
            and self.processor is not None
            and self.codec is not None
            and self._device is not None
        )

        processor = self.processor
        codec = self.codec
        order_idx = sorted(range(len(text)), key=lambda i: len(text[i]))
        conversations = [
            [
                {
                    "role": "system",
                    "content": f"Perform TTS in {LANGUAGES.get(language[i].lower().split('-', 1)[0], language[i])}"
                    f" using a {voice_id[i] or self.default_voice} voice.",
                },
                {"role": "user", "content": text[i]},
                {"role": "assistant", "content": "<|audio_start|>"},
            ]
            for i in order_idx
        ]

        with gpu_inference_guard(self._device):
            inputs = processor.apply_chat_template(
                conversations,
                continue_final_message=True,
                tokenize=True,
                return_dict=True,
                return_tensors="pt",
                processor_kwargs={"padding": True, "padding_side": "left"},
            ).to(self.model.device)
            codes, lengths = self._generate(inputs, [seed[i] for i in order_idx])
            waves = _decode_batch(codec, codes, lengths).cpu()
            sample_counts = (lengths * codec.config.frame_size).tolist()
            results = [b""] * len(text)
            for i, wave, size in zip(order_idx, waves, sample_counts, strict=True):
                results[i] = encode_wav_bytes(wave[:size], SAMPLE_RATE)
            return results
