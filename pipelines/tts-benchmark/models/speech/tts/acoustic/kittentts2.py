"""KittenTTS 2: KittenML's 1.7B speech language model over S3 codec tokens (ternary weights),
16 languages including Polish and English.

Supports both built-in voices (`voice_id`) and zero-shot voice cloning (`reference_audio`
bytes + `reference_text`). Loads all LM, speaker encoder, and S3Gen vocoder weights strictly
offline from `model_dir` / `s3gen_dir` (zero `hf_hub_download`, zero `/tmp` files), caches
cloned reference conditioning in a bounded `RefCache`, runs batched left-padded prefill and
batched GPU autoregressive decoding with per-row `torch.Generator` float32 sampling, and
returns mono PCM16 WAV bytes.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
    row_rng,
)
from ..inference import single_only
from .kitten_decode import _generate_batch

WEIGHTS = "lm/model-ternary.safetensors"
S3GEN_WEIGHTS = "s3gen_meanflow.safetensors"
DEFAULT_VOICES: dict[str, str] = {"en": "Bruno", "pl": "PolishNewsAnchor"}

Kitten2Precision = Literal["bf16", "fp16", "fp32"]


class KittenTTS2:
    """Single-row S3 synthesis with batched autoregressive chunk generation."""

    def __init__(
        self,
        model_dir: Path,
        s3gen_dir: Path | None = None,
        checkpoint: Path | None = None,
        precision: Kitten2Precision = "bf16",
        preset: str = "stable",
        max_new_tokens: int = 1000,
        use_cuda_graph: bool = False,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported KittenTTS2 precision {precision!r}")
        if max_new_tokens <= 0:
            raise ValueError(f"KittenTTS2 max_new_tokens must be positive, got {max_new_tokens!r}")

        self.model_dir = Path(model_dir)
        self.s3gen_dir = Path(s3gen_dir) if s3gen_dir is not None else None
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Kitten2Precision = precision
        self.preset = preset
        self.max_new_tokens = int(max_new_tokens)
        self.use_cuda_graph = bool(use_cuda_graph)

        self._device = None
        self._dtype = None
        self._config: dict[str, object] = {}
        self._token_map = None
        self._tokenizer = None
        self._lm = None
        self._s3gen = None
        self._speaker_model = None
        self._voices: dict[str, dict[str, str]] = {}
        self._voice_cache: dict[str, dict[str, object]] = {}
        self._ref_cache: RefCache[dict[str, object]] = RefCache(max_entries=64)

    def _resolve_s3gen_path(self) -> Path:
        candidates: list[Path] = []
        if self.s3gen_dir is not None:
            candidates.append(self.s3gen_dir if self.s3gen_dir.is_file() else self.s3gen_dir / S3GEN_WEIGHTS)
        candidates.append(self.model_dir / S3GEN_WEIGHTS)
        for path in candidates:
            if path.is_file():
                return path
        raise FileNotFoundError(
            f"KittenTTS2 S3Gen weights ({S3GEN_WEIGHTS}) not found in {candidates}; "
            "pass s3gen_dir pointing to a local asset directory (zero hidden downloads)"
        )

    def _load(self) -> None:
        from kittenml.kittentts2.s3gen import S3Gen
        from kittenml.kittentts2.speaker import (
            SPEAKER_EMBEDDING_DIM,
            attach_speaker_head,
        )
        from kittenml.kittentts2.tokens import TokenMap
        from kittenml.kittentts2.weights import load_lm_weights
        from safetensors.torch import load_file
        from transformers import AutoConfig, AutoModelForCausalLM, AutoTokenizer

        config_path = self.model_dir / "config.json"
        if not config_path.is_file():
            raise FileNotFoundError(f"KittenTTS2 config not found at {config_path}")
        config = json.loads(config_path.read_text(encoding="utf-8"))
        lm_dir = self.model_dir / config.get("lm_dir", "lm")
        if not lm_dir.is_dir():
            raise FileNotFoundError(f"KittenTTS2 LM directory not found at {lm_dir}")

        s3gen_path = self._resolve_s3gen_path()
        device, dtype = resolve_device_dtype(self.precision)

        tokenizer = AutoTokenizer.from_pretrained(str(lm_dir), local_files_only=True)
        lm_config = AutoConfig.from_pretrained(str(lm_dir), local_files_only=True)

        if self.checkpoint is not None:
            if not self.checkpoint.is_file():
                raise FileNotFoundError(f"KittenTTS2 checkpoint not found at {self.checkpoint}")
            raw_state = load_file(str(self.checkpoint), device="cpu")
        else:
            weights_name = config.get("default_weights", "packed")
            raw_state = load_lm_weights(self.model_dir, config, weights_name, lm_dir=lm_dir)

        # Cast floating weights on CPU before moving to GPU so we never hold fp32 + bf16 in VRAM.
        state = {k: v.to(dtype=dtype) if v.is_floating_point() else v for k, v in raw_state.items()}
        del raw_state

        attn = "sdpa"
        lm = AutoModelForCausalLM.from_config(lm_config, dtype=dtype, attn_implementation=attn)
        missing, _ = lm.load_state_dict(state, strict=False, assign=True)
        lm.tie_weights()
        unfilled = [n for n in missing if n != "lm_head.weight"]
        if unfilled:
            raise ValueError(f"KittenTTS2 checkpoint missing weights: {unfilled[:5]}")
        lm = lm.to(device=device).eval()
        attach_speaker_head(
            lm,
            str(lm_dir),
            device,
            dtype,
            spk_dim=int(config.get("speaker_embedding_dim", SPEAKER_EMBEDDING_DIM)),
            state=state,
        )
        del state

        s3gen = S3Gen(meanflow=True, flow=True)
        s3gen_state = load_file(str(s3gen_path), device="cpu")
        s3gen.load_state_dict(s3gen_state, strict=True)
        del s3gen_state
        s3gen = s3gen.to(device=device).eval()

        voices: dict[str, dict[str, str]] = {}
        voices_path = self.model_dir / config.get("voices", "voices/voices.json")
        if voices_path.is_file():
            entries = json.loads(voices_path.read_text(encoding="utf-8"))
            root = voices_path.parent
            voices = {
                name: {
                    **spec,
                    "reference": str(root / spec["reference"]),
                    "artifacts": str(root / spec["artifacts"]),
                }
                for name, spec in entries.items()
            }

        self._device = device
        self._dtype = dtype
        self._config = config
        self._token_map = TokenMap.from_config(config)
        self._tokenizer = tokenizer
        self._lm = lm
        self._s3gen = s3gen
        self._voices = voices

    def _speaker_encoder(self):
        if self._speaker_model is None:
            from kittenml.kittentts2.speaker_embedding import (
                load_speaker_embedding_model,
            )

            spk_path = self.model_dir / self._config.get("speaker_embedding", "speaker/model.safetensors")
            if not spk_path.is_file():
                raise FileNotFoundError(f"KittenTTS2 speaker encoder not found at {spk_path}")
            self._speaker_model = load_speaker_embedding_model(spk_path, device=self._device)
        return self._speaker_model

    def _build_reference(
        self,
        embedding,
        ref_tokens: list[int],
        transcript: str,
        conditioning: dict[str, object],
    ) -> dict[str, object]:
        import numpy as np
        import torch
        from kittenml.kittentts2.prompt import build_reference_prefix

        assert self._tokenizer is not None and self._token_map is not None
        transcript_ids = self._tokenizer.encode(transcript.strip(), add_special_tokens=False)
        emb_tensor = torch.tensor(
            np.asarray(embedding, dtype=np.float32),
            device=self._device,
            dtype=self._dtype,
        ).unsqueeze(0)
        return {
            "prefix": build_reference_prefix(self._token_map, transcript_ids, ref_tokens),
            "embedding": emb_tensor,
            "conditioning": conditioning,
        }

    def _voice_reference(self, voice: str) -> dict[str, object]:
        if voice not in self._voices:
            raise ValueError(f"Voice {voice!r} not available. Choose from: {sorted(self._voices)}")
        cached = self._voice_cache.get(voice)
        if cached is not None:
            return cached

        import numpy as np
        from kittenml.kittentts2.s3gen import S3GEN_SR
        from kittenml.kittentts2.vocoder import (
            DECODER_COND_SECONDS,
            DECODER_MIN_SECONDS,
        )

        assert self._s3gen is not None
        spec = self._voices[voice]
        with np.load(spec["artifacts"]) as artifacts:
            embedding = np.asarray(artifacts["embedding"], dtype=np.float32)
            ref_tokens = artifacts["reference_tokens"].tolist()
        wav24, _ = decode_wav_bytes(Path(spec["reference"]), rate=S3GEN_SR)
        needed = int(DECODER_MIN_SECONDS * S3GEN_SR)
        if len(wav24) < needed:
            wav24 = np.tile(wav24, int(np.ceil(needed / len(wav24))))
        wav24 = wav24[: int(DECODER_COND_SECONDS * S3GEN_SR)].astype(np.float32)
        conditioning = self._s3gen.embed_ref(wav24, S3GEN_SR, device=self._device)
        built = self._build_reference(embedding, ref_tokens, spec["transcript"], conditioning)
        self._voice_cache[voice] = built
        return built

    def _clone_reference(self, ref_bytes: bytes, ref_text: str | None) -> dict[str, object]:
        if not ref_text or not ref_text.strip():
            raise ValueError(
                "KittenTTS 2 requires reference_text when reference_audio is provided (offline mode)"
            )
        transcript = ref_text.strip()

        def compute(raw_bytes: bytes) -> dict[str, object]:
            import numpy as np
            import torch
            from kittenml.kittentts2.s3gen import S3_SR, S3GEN_SR
            from kittenml.kittentts2.vocoder import (
                DECODER_COND_SECONDS,
                DECODER_MIN_SECONDS,
            )

            assert self._s3gen is not None
            wav16, _ = decode_wav_bytes(raw_bytes, rate=S3_SR)
            wav16_t = torch.from_numpy(np.ascontiguousarray(wav16)).float().to(self._device)
            raw_emb = self._speaker_encoder()(wav16_t.view(1, 1, -1)).squeeze(0).float().cpu().numpy()
            norm = float(np.linalg.norm(raw_emb))
            embedding = (raw_emb / norm).astype(np.float32) if norm > 0 else raw_emb

            tok_out, tok_lens = self._s3gen.tokenizer(wav16_t.unsqueeze(0))
            ref_tokens = tok_out[0, : int(tok_lens[0].item())].long().cpu().tolist()

            wav24, _ = decode_wav_bytes(raw_bytes, rate=S3GEN_SR)
            needed = int(DECODER_MIN_SECONDS * S3GEN_SR)
            if len(wav24) < needed:
                wav24 = np.tile(wav24, int(np.ceil(needed / len(wav24))))
            wav24 = wav24[: int(DECODER_COND_SECONDS * S3GEN_SR)].astype(np.float32)
            conditioning = self._s3gen.embed_ref(wav24, S3GEN_SR, device=self._device)
            return self._build_reference(embedding, ref_tokens, transcript, conditioning)

        return self._ref_cache.get_or_compute(ref_bytes, compute, salt=transcript)

    def _decode_s3(self, conditioning: dict[str, object], audio_ids: list[int]):
        import torch
        from kittenml.kittentts2.s3gen import S3GEN_SIL, SPEECH_VOCAB_SIZE
        from kittenml.kittentts2.vocoder import CFM_TIMESTEPS

        assert self._s3gen is not None
        valid = [t for t in audio_ids if 0 <= t < SPEECH_VOCAB_SIZE]
        if not valid:
            raise RuntimeError("KittenTTS 2 produced no valid S3 codec tokens")
        tokens = torch.tensor(valid, dtype=torch.long, device=self._device)
        tokens = torch.cat(
            [
                tokens,
                torch.full((3,), int(S3GEN_SIL), dtype=torch.long, device=self._device),
            ]
        )
        wav, _ = self._s3gen.inference(
            speech_tokens=tokens, ref_dict=conditioning, n_cfm_timesteps=CFM_TIMESTEPS
        )
        return wav.squeeze().detach().cpu().float().numpy()

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        single_only("kittentts2", text)
        if not (
            len(text)
            == len(language)
            == len(voice_id)
            == len(reference_audio)
            == len(reference_text)
            == len(seed)
        ):
            raise ValueError("All batched inputs to KittenTTS2 must have the same length")
        if self._lm is None:
            self._load()
        assert (
            self._lm is not None
            and self._tokenizer is not None
            and self._token_map is not None
            and self._s3gen is not None
            and self._device is not None
        )

        import numpy as np
        import torch
        from kittenml.kittentts2 import text as text_utils
        from kittenml.kittentts2.model import (
            ADVANCED_OPTIONS,
            CHARS_PER_SECOND,
            CHUNK_BUDGET_SLACK,
            MIN_CHUNK_BUDGET,
            TOKENS_PER_SECOND,
        )
        from kittenml.kittentts2.prompt import build_generation_prompt
        from kittenml.kittentts2.s3gen import S3GEN_SR

        presets = self._config.get("decode_presets", {})
        if not isinstance(presets, dict) or self.preset not in presets:
            raise ValueError(f"Unknown KittenTTS2 preset {self.preset!r}")
        preset_cfg = dict(presets[self.preset])

        generation_cfg = self._config.get("generation", {})
        if not isinstance(generation_cfg, dict):
            generation_cfg = {}
        use_ref_prompt = bool(generation_cfg.get("use_reference_prompt", True))
        chunk_chars = generation_cfg.get("chunk_chars", text_utils.CHUNK_CHARS)
        chunk_min_chars = generation_cfg.get("chunk_min_chars", text_utils.CHUNK_MIN_CHARS)
        rep_window = generation_cfg.get("repetition_window", ADVANCED_OPTIONS["repetition_window"])
        chunk_gap_s = float(ADVANCED_OPTIONS["chunk_gap_s"])

        sampling = {
            "temperature": float(preset_cfg["temperature"]),
            "top_k": preset_cfg.get("top_k"),
            "top_p": float(preset_cfg["top_p"]),
            "min_p": preset_cfg.get("min_p"),
            "repetition_penalty": float(ADVANCED_OPTIONS["repetition_penalty"]),
            "repetition_window": rep_window,
            "token_run_penalty": ADVANCED_OPTIONS["token_run_penalty"],
            "token_run_grace": int(ADVANCED_OPTIONS["token_run_grace"]),
        }

        with gpu_inference_guard(self._device):
            rows: list[tuple] = []
            tokens: dict[int, list[list[int] | None]] = {}
            joins: dict[int, dict[str, object]] = {}

            for at, (
                row_text,
                row_lang,
                row_voice,
                ref_bytes,
                ref_txt,
                row_seed,
            ) in enumerate(
                zip(
                    text,
                    language,
                    voice_id,
                    reference_audio,
                    reference_text,
                    seed,
                    strict=True,
                )
            ):
                if ref_bytes is None:
                    lang_key = row_lang.lower().split("-", 1)[0]
                    if row_voice is None and lang_key not in DEFAULT_VOICES:
                        raise ValueError(
                            f"KittenTTS2 has no default voice for language {row_lang!r}; pass voice_id"
                        )
                    chosen = row_voice or DEFAULT_VOICES[lang_key]
                    reference = self._voice_reference(chosen)
                else:
                    reference = self._clone_reference(ref_bytes, ref_txt)

                norm_text = (
                    text_utils.normalize_text(row_text)
                    if row_lang.lower().split("-", 1)[0] == "en" and hasattr(text_utils, "normalize_text")
                    else row_text
                )
                chunk_fn = getattr(text_utils, "split_for_synthesis", None) or text_utils.chunk_text
                chunks = chunk_fn(norm_text, max_chars=chunk_chars, min_chars=chunk_min_chars)
                if not chunks:
                    raise ValueError(f"KittenTTS2 received empty text at row {at}")

                uniform = torch.rand(
                    (len(chunks), self.max_new_tokens),
                    dtype=torch.float32,
                    device=self._device,
                    generator=torch.Generator(self._device).manual_seed(int(row_seed) & 0xFFFFFFFF),
                ).clamp(1e-6, 1.0 - 1e-6)

                single_chunk = len(chunks) == 1
                for chunk_idx, chunk in enumerate(chunks):
                    budget = (
                        self.max_new_tokens
                        if single_chunk
                        else min(
                            self.max_new_tokens,
                            max(
                                MIN_CHUNK_BUDGET,
                                int((len(chunk) / CHARS_PER_SECOND) * TOKENS_PER_SECOND * CHUNK_BUDGET_SLACK),
                            ),
                        )
                    )
                    prompt = build_generation_prompt(
                        self._token_map,
                        self._tokenizer.encode(chunk, add_special_tokens=False),
                        reference_prefix=reference["prefix"] if use_ref_prompt else None,
                        emotion_ids=None,
                    )
                    rows.append(
                        (
                            at,
                            chunk_idx,
                            len(prompt),
                            prompt,
                            reference["embedding"],
                            budget,
                            uniform[chunk_idx],
                        )
                    )

                tokens[at] = [None] * len(chunks)
                joins[at] = reference["conditioning"]

            rows.sort(key=lambda item: -item[2])
            if rows:
                generated = _generate_batch(
                    self._lm,
                    self._token_map,
                    [item[3] for item in rows],
                    [item[4] for item in rows],
                    [item[5] for item in rows],
                    torch.stack([item[6] for item in rows]),
                    use_cuda_graph=self.use_cuda_graph,
                    **sampling,
                )
                for (at, chunk_idx, *_), seq in zip(rows, generated, strict=True):
                    tokens[at][chunk_idx] = seq

            gap_samples = np.zeros(round(chunk_gap_s * S3GEN_SR), dtype=np.float32)
            outputs: list[bytes] = []
            for at in range(len(text)):
                chunk_tokens = tokens[at]
                if not chunk_tokens or any(seq is None for seq in chunk_tokens):
                    raise GenerationLimitError(
                        f"KittenTTS 2 reached max_new_tokens={self.max_new_tokens} without EOS"
                    )
                conditioning = joins[at]
                pieces = []
                for chunk_idx, seq in enumerate(chunk_tokens):
                    if seq is not None:
                        with row_rng((int(seed[at]) + chunk_idx) & 0xFFFFFFFF, self._device):
                            pieces.append(self._decode_s3(conditioning, seq))
                if len(pieces) == 1:
                    audio = pieces[0]
                else:
                    joined: list[np.ndarray] = []
                    for idx, piece in enumerate(pieces):
                        if idx > 0 and gap_samples.size:
                            joined.append(gap_samples)
                        joined.append(piece)
                    audio = np.concatenate(joined)
                outputs.append(encode_wav_bytes(audio, S3GEN_SR))

        return outputs
