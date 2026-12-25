"""Hojo-TTS-Light 40M: HojoAI's 84.5M ONNX model (40.4M language model, 13.3M fine model,
30.8M decoder) at 24 kHz, Chinese and English (no Polish), Apache 2.0. Fixed voices only
(15 presets, default `hojo_en_m_02`); no voice cloning.

Loads ONNX weights from `model_dir` and imports `onnx_model` from the worker environment
with zero runtime downloads, configures ORT thread limits (`intra_op_threads`/`inter_op_threads`),
keeps LM KV caches GPU-resident via ONNX Runtime IO binding, and uses per-row
`np.random.RandomState(seed)` for batch-invariant determinism.
"""

from __future__ import annotations

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError
from ..inference import single_only

WEIGHTS = "Hojo-TTS-Light-40M-llm.onnx"
DEFAULT_VOICE = "hojo_en_m_02"
SUPPORTED_LANGUAGES = frozenset({"en", "zh"})


def _load_onnx_runtime_module(model_dir: Path, module_name: str, runtime_path: Path | None = None):
    """Use only the module installed in the isolated model environment."""
    if runtime_path is not None:
        raise ValueError("Install onnx_model in the worker environment")
    import onnx_model

    return onnx_model


def _build_ort_session(
    onnx_path: str | Path,
    provider: str,
    intra_op_threads: int,
    inter_op_threads: int,
):
    import onnxruntime

    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = intra_op_threads
    options.inter_op_num_threads = inter_op_threads
    if provider == "cuda":
        from onnxruntime.capi.onnxruntime_pybind11_state import (
            EPFail,
            Fail,
            RuntimeException,
        )

        providers = ["CUDAExecutionProvider", "CPUExecutionProvider"]
        try:
            return onnxruntime.InferenceSession(str(onnx_path), sess_options=options, providers=providers)
        except (EPFail, Fail, RuntimeException):
            # Some CUDA kernels cannot load a fused graph. Report the second failure to the caller.
            options.graph_optimization_level = onnxruntime.GraphOptimizationLevel.ORT_ENABLE_BASIC
            return onnxruntime.InferenceSession(str(onnx_path), sess_options=options, providers=providers)
    return onnxruntime.InferenceSession(
        str(onnx_path), sess_options=options, providers=["CPUExecutionProvider"]
    )


def _load_hojo_onnx(
    model_dir: Path,
    checkpoint: Path | None,
    module_name: str,
    intra_op_threads: int,
    inter_op_threads: int,
    runtime_path: Path | None = None,
):
    import onnxruntime

    runtime = _load_onnx_runtime_module(model_dir, module_name, runtime_path)
    provider = "cuda" if "CUDAExecutionProvider" in onnxruntime.get_available_providers() else "cpu"
    if provider == "cuda" and hasattr(onnxruntime, "preload_dlls"):
        onnxruntime.preload_dlls(cuda=True, cudnn=True)

    original_session = runtime._build_ort_session
    runtime._build_ort_session = lambda path, prov, *_args, **_kwargs: _build_ort_session(
        path, prov, intra_op_threads, inter_op_threads
    )
    try:
        model = runtime.HojoTTSLightOnnx(str(model_dir), provider=provider)
    finally:
        runtime._build_ort_session = original_session
    if checkpoint is not None:
        if not checkpoint.is_file():
            raise FileNotFoundError(f"Hojo checkpoint not found: {checkpoint}")
        model.lm = _build_ort_session(checkpoint, provider, intra_op_threads, inter_op_threads)
    return model, type(model).generate.__globals__


class Hojo40M:
    """Stateful Hojo-TTS-Light 40M ONNX op with GPU-resident KV-cache IO binding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        runtime_path: Path | None = None,
        default_voice: str = DEFAULT_VOICE,
        max_new_tokens: int = 2048,
        min_new_tokens: int = 10,
        temperature: float = 0.8,
        top_p: float = 0.95,
        repetition_penalty: float = 1.1,
        intra_op_threads: int = 1,
        inter_op_threads: int = 1,
    ) -> None:
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.runtime_path = Path(runtime_path) if runtime_path is not None else None
        self.default_voice = default_voice
        self.max_new_tokens = max_new_tokens
        self.min_new_tokens = min_new_tokens
        self.temperature = temperature
        self.top_p = top_p
        self.repetition_penalty = repetition_penalty
        self.intra_op_threads = intra_op_threads
        self.inter_op_threads = inter_op_threads
        self._model = None
        self._runtime: dict | None = None

    def _load(self) -> None:
        self._model, self._runtime = _load_hojo_onnx(
            self.model_dir,
            self.checkpoint,
            "hojo_onnx_model_40m",
            self.intra_op_threads,
            self.inter_op_threads,
            self.runtime_path,
        )

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        single_only("hojo_40m", text, language, voice_id, seed)
        if not text:
            return []
        if self._model is None or self._runtime is None:
            self._load()

        model, runtime = self._model, self._runtime
        row_text, row_lang, row_voice, row_seed = (
            text[0],
            language[0],
            voice_id[0],
            seed[0],
        )
        lang_base = row_lang.lower().split("-", 1)[0]
        if lang_base not in SUPPORTED_LANGUAGES:
            raise ValueError(f"Hojo-TTS-Light 40M does not support language {row_lang!r}")
        voice = row_voice or self.default_voice
        samples = _speak(
            model,
            runtime,
            row_text,
            voice,
            int(row_seed),
            max_new_tokens=self.max_new_tokens,
            min_new_tokens=self.min_new_tokens,
            temperature=self.temperature,
            top_p=self.top_p,
            repetition_penalty=self.repetition_penalty,
        )
        return [encode_wav_bytes(samples, int(model.sample_rate))]


def _sample(
    logits,
    generated: list[int],
    rng,
    temperature: float,
    top_p: float,
    repetition_penalty: float,
) -> int:
    """Sample next token from per-row `rng` instead of numpy's global generator."""
    import numpy as np

    row = logits.astype(np.float32).copy()
    if repetition_penalty != 1.0 and generated:
        for token in set(generated):
            row[token] = (
                row[token] / repetition_penalty if row[token] > 0 else row[token] * repetition_penalty
            )
    if temperature <= 0.0:
        return int(row.argmax())
    row = row / temperature
    probabilities = np.exp(row - row.max())
    probabilities = probabilities / probabilities.sum()
    if top_p < 1.0:
        order = np.argsort(probabilities)[::-1]
        beyond = np.cumsum(probabilities[order]) > top_p
        if beyond.any():
            kept = np.zeros_like(probabilities, dtype=bool)
            kept[order[: int(np.argmax(beyond)) + 1]] = True
            probabilities = np.where(kept, probabilities, 0.0)
            probabilities = probabilities / probabilities.sum()
    return int(rng.choice(len(probabilities), p=probabilities))


def _tokens(
    model,
    runtime: dict,
    input_ids,
    speaker_embeds,
    rng,
    max_new_tokens: int,
    min_new_tokens: int,
    temperature: float,
    top_p: float,
    repetition_penalty: float,
):
    import numpy as np
    import onnxruntime

    outputs = [output.name for output in model.lm.get_outputs()]
    cache_at = model._lm_past_start
    on_gpu = model.lm.get_providers()[0] == "CUDAExecutionProvider"
    empty_past = list(runtime["empty_lm_past"](model.num_layers).items())
    input_types = {inp.name: inp.type for inp in model.lm.get_inputs()}

    def _to_ort_if_bf16(name: str, arr):
        if "bfloat16" in input_types.get(name, ""):
            u16 = (np.ascontiguousarray(arr, dtype=np.float32).view(np.uint32) >> 16).astype(np.uint16)
            return u16, onnxruntime.OrtValue.ortvalue_from_numpy_with_onnx_type(u16, 16)
        return None

    def step(embeddings, position: int, cached):
        binding = model.lm.io_binding()
        keep_alive = []
        emb_ort = _to_ort_if_bf16("inputs_embeds", embeddings)
        if emb_ort is not None:
            keep_alive.append(emb_ort)
            binding.bind_ortvalue_input("inputs_embeds", emb_ort[1])
        else:
            binding.bind_cpu_input("inputs_embeds", embeddings)
        positions = np.arange(position, position + embeddings.shape[1], dtype=np.int64)[None, :]
        binding.bind_cpu_input("position_ids", positions)
        for at, (name, nothing) in enumerate(empty_past):
            if cached is None:
                nothing_ort = _to_ort_if_bf16(name, nothing)
                if nothing_ort is not None:
                    keep_alive.append(nothing_ort)
                    binding.bind_ortvalue_input(name, nothing_ort[1])
                else:
                    binding.bind_cpu_input(name, nothing)
            else:
                binding.bind_ortvalue_input(name, cached[at])
        for at, name in enumerate(outputs):
            binding.bind_output(name, "cuda" if on_gpu and at >= cache_at else "cpu")
        model.lm.run_with_iobinding(binding)
        made = binding.get_outputs()
        return (
            made[model._lm_logits_index].numpy(),
            made[model._lm_hidden_index].numpy(),
            made[cache_at:],
        )

    prompt = model._prepare_inputs_embeds(input_ids, speaker_embeds=speaker_embeds, inject_speaker=True)
    logits, hidden, cached = step(prompt, 0, None)
    hidden_states, generated = [hidden], []
    ended = False
    while True:
        token = _sample(logits[0, -1], generated, rng, temperature, top_p, repetition_penalty)
        generated.append(token)
        ended = len(generated) >= min_new_tokens and token == model.speech_end_id
        if ended or len(generated) >= max_new_tokens:
            break
        embedding = model._prepare_inputs_embeds(np.array([[token]], dtype=np.int64))
        logits, hidden, cached = step(embedding, input_ids.shape[1] + len(generated) - 1, cached)
        hidden_states.append(hidden)
    if not ended:
        raise GenerationLimitError("Hojo-TTS-Light 40M reached its generation limit")
    return np.array(generated, dtype=np.int64), np.concatenate(hidden_states, axis=1)


def _speak(
    model,
    runtime: dict,
    text: str,
    voice: str,
    seed: int,
    max_new_tokens: int,
    min_new_tokens: int,
    temperature: float,
    top_p: float,
    repetition_penalty: float,
):
    import numpy as np

    prompt = runtime["build_speaker_prompt"](text)
    input_ids = model.tokenizer(prompt, add_special_tokens=True, return_tensors="np")["input_ids"]
    input_ids = input_ids.astype(np.int64)
    generated, hidden = _tokens(
        model,
        runtime,
        input_ids,
        model.voices.get_speaker_embeds(voice),
        np.random.RandomState(seed),
        max_new_tokens=max_new_tokens,
        min_new_tokens=min_new_tokens,
        temperature=temperature,
        top_p=top_p,
        repetition_penalty=repetition_penalty,
    )
    bits = model._bits_from_coarse(input_ids, generated, hidden, model.voices.get_speaker_vec(voice))
    magnitude, phase = model.codec_decode.run(None, {"bits": bits})
    return runtime["wav_from_mag_phase"](magnitude, phase, model.istft)
