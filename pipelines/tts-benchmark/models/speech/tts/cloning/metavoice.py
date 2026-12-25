"""MetaVoice-1B: MetaVoice's 1.2B English model (two GPT stages over Encodec tokens, then
multi-band diffusion and optional DeepFilterNet), no Polish, Apache 2.0. It clones the voice
of a reference recording of at least 30 s (no transcript used) and needs a GPU.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import ordered, shared_reference
from .metavoice_decode import (
    ENHANCED_RATE,
    MBD_RATE,
    SECOND_STAGE_PAD,
    _enhance_batch,
    _first_stage,
    _second_stage_batch,
)

Precision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS: tuple[Precision, ...] = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = ("en",)
WEIGHTS = "first_stage.pt"
SPEAKER_RATE = 16000
_MAX_SPEAKER_CACHE = 64


class MetaVoice:
    """Stateful MetaVoice-1B op with batched stage-1, stage-2, and MBD decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        mbd_dir: Path | None = None,
        precision: Precision = "bf16",
        enhancer_bin: Path | None = None,
        top_p: float = 0.95,
        guidance_scale: float = 3.0,
        temperature: float = 1.0,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"MetaVoice does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        if guidance_scale < 0:
            raise ValueError(f"guidance_scale must be >= 0, got {guidance_scale}")
        if temperature <= 0:
            raise ValueError(f"temperature must be > 0, got {temperature}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.mbd_dir = Path(mbd_dir) if mbd_dir is not None else self.model_dir / "mbd"
        self.precision: Precision = precision
        self.enhancer_bin = Path(enhancer_bin) if enhancer_bin is not None else None
        self.top_p = top_p
        self.guidance_scale = guidance_scale
        self.temperature = temperature
        self.compile_step = compile_step
        self._state = None
        self._device = None
        self._dtype = None
        self._speaker_cache: RefCache[object] = RefCache(max_entries=_MAX_SPEAKER_CACHE)

    def _load(self) -> None:
        from types import SimpleNamespace

        import torch
        from audiocraft.models import MultiBandDiffusion
        from fam.llm.adapters import FlattenedInterleavedEncodec2Codebook, TiltedEncodec
        from fam.llm.fast_inference_utils import _load_model
        from fam.llm.model import GPT, GPTConfig
        from fam.llm.utils import normalize_text
        from fam.quantiser.text.tokenise import TrainedBPETokeniser

        device, dtype = resolve_device_dtype(self.precision)
        if device.type != "cuda":
            raise RuntimeError("MetaVoice requires a CUDA GPU")

        first_ckpt = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        speaker_ckpt = self.model_dir / "speaker_encoder.pt"
        second_ckpt_path = self.model_dir / "second_stage.pt"
        for required in (first_ckpt, speaker_ckpt, second_ckpt_path):
            if not required.exists():
                raise FileNotFoundError(f"MetaVoice asset not found: {required}")
        if not self.mbd_dir.exists():
            raise FileNotFoundError(
                f"MetaVoice MultiBandDiffusion directory not found at {self.mbd_dir}; "
                "pass `mbd_dir` to avoid remote downloads"
            )

        first, tokenizer, speakers = _load_model(first_ckpt, speaker_ckpt, str(device), dtype)

        # Load stage-2 weights on CPU and cast before moving to CUDA to avoid VRAM spikes.
        ckpt = torch.load(str(second_ckpt_path), map_location="cpu", weights_only=True)
        model_args = ckpt["model_args"]
        meta = ckpt.get("meta", {})
        speaker_emb_size = meta["speaker_emb_size"] if meta.get("speaker_cond") else None
        second_model = GPT(GPTConfig(**model_args), speaker_emb_dim=speaker_emb_size)
        state_dict = {k.removeprefix("_orig_mod."): v for k, v in ckpt["model"].items()}
        second_model.load_state_dict(state_dict)
        del state_dict, ckpt
        second_model = second_model.to(dtype=dtype).to(device).eval()
        second_tokenizer = TrainedBPETokeniser(**meta["tokenizer"])

        if hasattr(MultiBandDiffusion, "get_pretrained"):
            mbd = MultiBandDiffusion.get_pretrained(str(self.mbd_dir), device=device)
        else:
            raise RuntimeError("MetaVoice requires a backend that loads local MBD weights")

        enhancer = self.enhancer_bin
        self._device = device
        self._dtype = dtype
        self._state = SimpleNamespace(
            first=first,
            tokenizer=tokenizer,
            speakers=speakers,
            second_model=second_model,
            second_tokenizer=second_tokenizer,
            second_ctx_window=int(model_args["block_size"]),
            second_speaker_cond=bool(meta.get("speaker_cond")),
            mbd=mbd,
            normalize_text=normalize_text,
            codebooks=FlattenedInterleavedEncodec2Codebook(end_of_audio_token=SECOND_STAGE_PAD).decode,
            tilted_decode=TiltedEncodec(end_of_audio_token=SECOND_STAGE_PAD).decode,
            enhancer=str(enhancer) if enhancer is not None else None,
        )

    def _encode_speaker(self, ref_bytes: bytes):
        import librosa

        assert self._state is not None
        samples, rate = decode_wav_bytes(ref_bytes, rate=SPEAKER_RATE)
        if len(samples) / rate < 30.0:
            raise ValueError("MetaVoice needs a reference recording of at least 30 seconds")
        trimmed, _ = librosa.effects.trim(samples, top_db=20)
        return self._state.speakers.embed_utterance(trimmed, numpy=False).unsqueeze(0).cpu()

    def _speaker(self, ref_bytes: bytes, device, dtype):
        cached = self._speaker_cache.get_or_compute(ref_bytes, self._encode_speaker)
        return cached.to(device=device, dtype=dtype)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        import torch

        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        shared = shared_reference("metavoice", reference_audio)
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"MetaVoice only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")
        if self._state is None:
            self._load()
        assert self._state is not None and self._device is not None and self._dtype is not None
        model = self._state
        device, dtype = self._device, self._dtype

        with gpu_inference_guard(device):
            speaker = self._speaker(shared, device, dtype)
            takes = []
            for at, item_text in enumerate(text):
                norm_text = model.normalize_text(item_text)
                prompt = torch.tensor(model.tokenizer.encode(norm_text), dtype=torch.int, device=device)
                takes.append((at, norm_text, prompt, speaker))
            takes.sort(key=lambda entry: len(entry[2]))

            ordered_seeds = [seed[at] for at, _, _, _ in takes]
            made = _first_stage(
                model.first,
                [prompt for _, _, prompt, _ in takes],
                [speaker for _, _, _, speaker in takes],
                ordered_seeds,
                top_p=self.top_p,
                guidance_scale=self.guidance_scale,
                temperature=self.temperature,
                use_cuda_graph=self.compile_step,
            )
            stage1_tokens: list[list[int]] = []
            for (_, _, prompt, _), codes in zip(takes, made, strict=True):
                if codes is None:
                    raise GenerationLimitError("MetaVoice reached its generation limit")
                stage1_tokens.append(prompt.tolist() + codes)

            wavs = _second_stage_batch(
                model=model,
                texts=[norm_text for _, norm_text, _, _ in takes],
                stage1_tokens=stage1_tokens,
                speakers=[speaker for _, _, _, speaker in takes],
                seeds=ordered_seeds,
                device=device,
                dtype=dtype,
            )

            if model.enhancer is not None:
                enhanced_wavs = _enhance_batch(model.enhancer, wavs, MBD_RATE)
                wav_rate = ENHANCED_RATE
            else:
                enhanced_wavs = wavs
                wav_rate = MBD_RATE

            outputs: list[bytes | None] = [None] * len(text)
            for (at, _, _, _), samples in zip(takes, enhanced_wavs, strict=True):
                outputs[at] = encode_wav_bytes(samples, wav_rate)
            return ordered(outputs)
