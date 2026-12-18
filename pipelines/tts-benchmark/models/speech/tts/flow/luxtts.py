"""LuxTTS: a 123M-parameter ZipVoice distilled to 4 flow-matching steps, with a 48 kHz
LinaCodec vocoder. English only (no Polish), Apache 2.0 by its repository and model card.
Clones the voice of a reference recording using `reference_text` when provided, or a local
Whisper directory (`whisper_dir`) when `reference_text` is omitted.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import ordered

Precision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS: tuple[Precision, ...] = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = ("en",)
_MAX_PROMPT_CACHE = 64
_PROMPT_RATE = 24000
_WHISPER_RATE = 16000
_OUTPUT_RATE = 48000
_FEAT_SCALE = 0.1
_TARGET_RMS = 0.1
_ENCODE_RMS = 0.001
_DEFAULT_HOP_48K = 512


class LuxTTS:
    """Stateful LuxTTS op with true batched flow-matching and vocoder decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        whisper_dir: Path | None = None,
        precision: Precision = "bf16",
        num_steps: int = 4,
        guidance_scale: float = 3.0,
        t_shift: float = 0.5,
        speed: float = 1.0,
        return_smooth: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"LuxTTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if num_steps < 1:
            raise ValueError(f"num_steps must be >= 1, got {num_steps}")
        if guidance_scale < 0:
            raise ValueError(f"guidance_scale must be >= 0, got {guidance_scale}")
        if t_shift <= 0:
            raise ValueError(f"t_shift must be > 0, got {t_shift}")
        if speed <= 0:
            raise ValueError(f"speed must be > 0, got {speed}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.whisper_dir = Path(whisper_dir) if whisper_dir is not None else None
        self.precision: Precision = precision
        self.num_steps = num_steps
        self.guidance_scale = guidance_scale
        self.t_shift = t_shift
        self.speed = speed
        self.return_smooth = return_smooth

        self._model = None
        self._vocoder = None
        self._tokenizer = None
        self._feature_extractor = None
        self._device = None
        self._dtype = None
        self._hop_48k: int = _DEFAULT_HOP_48K
        self._prompt_cache: RefCache[tuple[list[int], object, float]] = RefCache(
            max_entries=_MAX_PROMPT_CACHE
        )

    def _load(self) -> None:
        import torch
        from linacodec.vocoder.vocos import Vocos
        from torch.nn.utils import parametrize
        from zipvoice.models.zipvoice_distill import ZipVoiceDistill
        from zipvoice.tokenizer.tokenizer import EmiliaTokenizer
        from zipvoice.utils.checkpoint import load_checkpoint
        from zipvoice.utils.feature import VocosFbank

        device, dtype = resolve_device_dtype(self.precision)
        config_path = self.model_dir / "config.json"
        token_path = self.model_dir / "tokens.txt"
        ckpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / "model.pt"
        vocoder_cfg = self.model_dir / "vocoder" / "config.yaml"
        vocoder_bin = self.model_dir / "vocoder" / "vocos.bin"

        for required in (config_path, token_path, ckpt_path, vocoder_cfg, vocoder_bin):
            if not required.exists():
                raise FileNotFoundError(f"LuxTTS asset not found: {required}")

        model_config = json.loads(config_path.read_text())
        tokenizer = EmiliaTokenizer(token_file=str(token_path))
        model = ZipVoiceDistill(
            **model_config["model"],
            vocab_size=tokenizer.vocab_size,
            pad_id=tokenizer.pad_id,
        )
        # Load on CPU and cast before moving to CUDA to avoid an fp32 + reduced-dtype VRAM spike.
        load_checkpoint(filename=str(ckpt_path), model=model, strict=True)
        model = model.to(dtype=dtype).to(device).eval()

        vocoder = Vocos.from_hparams(str(vocoder_cfg))
        parametrize.remove_parametrizations(vocoder.upsampler.upsample_layers[0], "weight")
        parametrize.remove_parametrizations(vocoder.upsampler.upsample_layers[1], "weight")
        vocoder_state = torch.load(str(vocoder_bin), map_location="cpu", weights_only=True)
        vocoder.load_state_dict(vocoder_state)
        del vocoder_state
        vocoder.freq_range = 12000
        vocoder.return_48k = not self.return_smooth
        vocoder = vocoder.to(device).eval()

        hop_24k = getattr(getattr(vocoder.head, "istft", None), "hop_length", None)
        self._hop_48k = int(hop_24k) * 2 if hop_24k is not None else _DEFAULT_HOP_48K
        self._device = device
        self._dtype = dtype
        self._model = model
        self._vocoder = vocoder
        self._tokenizer = tokenizer
        self._feature_extractor = VocosFbank()

    def _transcribe_refs_batch(self, refs_by_key: dict[str, bytes]) -> dict[str, str]:
        """Batch Whisper ASR over all uncached refs and immediately free Whisper from VRAM."""
        import torch
        from transformers import AutoModelForSpeechSeq2Seq, AutoProcessor, pipeline

        whisper_path = self.whisper_dir if self.whisper_dir is not None else self.model_dir / "whisper"
        if not whisper_path.exists():
            raise FileNotFoundError(
                f"LuxTTS requires `reference_text` or a local Whisper directory at {whisper_path}; "
                "pass `whisper_dir` to avoid remote downloads"
            )
        assert self._device is not None
        asr_model = None
        transcriber = None
        try:
            asr_model = AutoModelForSpeechSeq2Seq.from_pretrained(
                str(whisper_path),
                torch_dtype=self._dtype,
                local_files_only=True,
            ).to(self._device)
            processor = AutoProcessor.from_pretrained(str(whisper_path), local_files_only=True)
            transcriber = pipeline(
                "automatic-speech-recognition",
                model=asr_model,
                tokenizer=processor.tokenizer,
                feature_extractor=processor.feature_extractor,
                device=self._device,
            )
            keys = list(refs_by_key)
            wavs = [decode_wav_bytes(refs_by_key[k], rate=_WHISPER_RATE)[0] for k in keys]
            results = transcriber(wavs, batch_size=len(wavs))
            transcripts: dict[str, str] = {}
            for key, res in zip(keys, results, strict=True):
                transcript = str(res["text"]).strip()
                if not transcript:
                    raise ValueError("LuxTTS reference transcription was empty")
                transcripts[key] = transcript
            return transcripts
        finally:
            del transcriber, asr_model
            if self._device.type == "cuda":
                torch.cuda.empty_cache()

    def _encode_prompt(self, ref_bytes: bytes, prompt_text: str) -> tuple[list[int], object, float]:
        import torch
        from zipvoice.utils.infer import rms_norm

        assert self._tokenizer is not None and self._feature_extractor is not None
        wav_24k, _ = decode_wav_bytes(ref_bytes, rate=_PROMPT_RATE)
        prompt_wav = torch.from_numpy(wav_24k.copy()).unsqueeze(0)
        prompt_wav, prompt_rms = rms_norm(prompt_wav, _ENCODE_RMS)
        prompt_features = self._feature_extractor.extract(prompt_wav, sampling_rate=_PROMPT_RATE)
        prompt_features = (prompt_features * _FEAT_SCALE).cpu()
        prompt_tokens = self._tokenizer.texts_to_token_ids([prompt_text])[0]
        return prompt_tokens, prompt_features, float(prompt_rms)

    def _prepare_prompts(
        self, reference_audio: list[bytes], reference_text: list[str | None]
    ) -> list[tuple[list[int], object, float]]:
        # Resolve all ASR misses before changing the cache. An earlier insert
        # can otherwise evict a later requested prompt during this very batch.
        needed = [
            raw
            for raw, text in zip(reference_audio, reference_text, strict=True)
            if not (text and text.strip())
        ]

        def encode_missing(missing):
            transcripts = self._transcribe_refs_batch({str(i): raw for i, raw in enumerate(missing)})
            return [self._encode_prompt(raw, transcripts[str(i)]) for i, raw in enumerate(missing)]

        inferred = iter(self._prompt_cache.get_many(needed, encode_missing, salt="asr"))
        encoded = []
        for raw, text in zip(reference_audio, reference_text, strict=True):
            if text and text.strip():
                phrase = text.strip()
                encoded.append(
                    self._prompt_cache.get_or_compute(
                        raw,
                        lambda data, phrase=phrase: self._encode_prompt(data, phrase),
                        salt="text:" + phrase,
                    )
                )
            else:
                encoded.append(next(inferred))
        return encoded

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import torch
        from zipvoice.utils.common import make_pad_mask

        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"LuxTTS only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")
        if self._model is None:
            self._load()
        assert (
            self._model is not None
            and self._vocoder is not None
            and self._tokenizer is not None
            and self._device is not None
            and self._dtype is not None
        )

        model = self._model
        vocoder = self._vocoder
        device = self._device
        dtype = self._dtype

        with gpu_inference_guard(device):
            encoded = self._prepare_prompts(reference_audio, reference_text)
            order = sorted(range(len(text)), key=lambda idx: len(text[idx]))
            ordered_texts = [text[idx] for idx in order]
            ordered_tokens = self._tokenizer.texts_to_token_ids(ordered_texts)
            ordered_prompt_tokens = [encoded[idx][0] for idx in order]
            ordered_prompt_feats = [encoded[idx][1] for idx in order]
            ordered_prompt_rms = [encoded[idx][2] for idx in order]
            ordered_seeds = [seed[idx] for idx in order]

            batch_size = len(order)
            prompt_lens = [int(feat.size(0)) for feat in ordered_prompt_feats]
            max_prompt_len = max(prompt_lens)
            feat_dim = int(ordered_prompt_feats[0].size(-1))

            prompt_features = torch.zeros(batch_size, max_prompt_len, feat_dim, device=device, dtype=dtype)
            for b, (feat, plen) in enumerate(zip(ordered_prompt_feats, prompt_lens, strict=True)):
                prompt_features[b, :plen] = feat.to(device=device, dtype=dtype)
            prompt_features_lens = torch.tensor(prompt_lens, device=device, dtype=torch.long)

            with autocast_ctx(device, dtype):
                text_condition, padding_mask = model.forward_text_inference_ratio_duration(
                    tokens=ordered_tokens,
                    prompt_tokens=ordered_prompt_tokens,
                    prompt_features_lens=prompt_features_lens,
                    speed=self.speed * 1.3,
                )
                num_frames = int(text_condition.shape[1])
                speech_condition = torch.nn.functional.pad(
                    prompt_features, (0, 0, 0, num_frames - max_prompt_len)
                )
                speech_condition_mask = make_pad_mask(prompt_features_lens, num_frames)
                speech_condition = torch.where(
                    speech_condition_mask.unsqueeze(-1),
                    torch.zeros_like(speech_condition),
                    speech_condition,
                )

                # Per-row deterministic initial noise independent of batch composition.
                valid_lens = (~padding_mask).sum(-1).tolist()
                x0 = torch.zeros(
                    batch_size,
                    num_frames,
                    feat_dim,
                    device=device,
                    dtype=text_condition.dtype,
                )
                for b, (vlen, row_seed) in enumerate(zip(valid_lens, ordered_seeds, strict=True)):
                    gen = torch.Generator(device=device).manual_seed(row_seed)
                    x0[b, :vlen] = torch.randn(
                        (vlen, feat_dim),
                        device=device,
                        dtype=torch.float32,
                        generator=gen,
                    ).to(text_condition.dtype)

                x1 = model.solver.sample(
                    x=x0,
                    text_condition=text_condition,
                    speech_condition=speech_condition,
                    padding_mask=padding_mask,
                    num_step=self.num_steps,
                    guidance_scale=self.guidance_scale,
                    t_shift=self.t_shift,
                )

            gen_lens = [int(v) for v in ((~padding_mask).sum(-1) - prompt_features_lens).tolist()]
            if any(glen <= 0 for glen in gen_lens):
                raise RuntimeError("LuxTTS produced zero acoustic frames")

            # Bucket by equal frame length so ConvNeXt/upsampler biases never bleed across padding.
            buckets: dict[int, list[int]] = defaultdict(list)
            for b, glen in enumerate(gen_lens):
                buckets[glen].append(b)

            outputs: list[bytes | None] = [None] * batch_size
            for glen, bucket in buckets.items():
                feats = torch.stack([x1[b, prompt_lens[b] : prompt_lens[b] + glen].float() for b in bucket])
                wavs = vocoder.decode(feats.permute(0, 2, 1) / _FEAT_SCALE).clamp(-1.0, 1.0)
                wavs_cpu = wavs.float().cpu().numpy()
                exact_samples = min(wavs_cpu.shape[1], glen * self._hop_48k)
                for local_idx, b in enumerate(bucket):
                    row_wav = wavs_cpu[local_idx, :exact_samples]
                    rms = ordered_prompt_rms[b]
                    if rms < _TARGET_RMS:
                        row_wav = row_wav * (rms / _TARGET_RMS)
                    outputs[order[b]] = encode_wav_bytes(row_wav, _OUTPUT_RATE)

            return ordered(outputs)
