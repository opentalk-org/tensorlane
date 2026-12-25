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
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..decoding.firered_latents import _latents

LANGUAGES = {"pl": "Polish", "en": "English"}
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
