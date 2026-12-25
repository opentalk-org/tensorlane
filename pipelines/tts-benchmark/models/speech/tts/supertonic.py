"""Supertonic 3: Supertone's 99M flow-matching model as four ONNX graphs (44.1 kHz, 31
languages including English and Polish, ten fixed voices M1-M5 and F1-F5, no cloning).

Loads ONNX graphs and voice styles directly from `model_dir` (and optional `checkpoint`
override for `vector_estimator.onnx`), enables `CUDAExecutionProvider` when available,
batches rows across all four ONNX graphs (`dp_ort`, `text_enc_ort`, `vector_est_ort`,
`vocoder_ort`) sorted by text length, and generates batch-invariant per-row PCG64 latent
noise directly without touching global NumPy RNG.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

from ...audio.wav import encode_wav_bytes
from ...common.batching import packs
from ...common.synthesis import Synthesis

WEIGHTS = "onnx/vector_estimator.onnx"
DEFAULT_VOICE = "M1"
MAX_CHUNK_CHARS = 300


def _masked_graph(path, stage):
    """Make Supertonic 3's edge-padded convolutions respect each row's own length.

    The exported Pad(mode="edge") sees the last column of the *batch*. Before
    each of these convolutions fill every shorter row's tail from its last
    valid frame, so the existing Pad also extends the correct value. Only a
    [batch, channels, 1] slice is gathered, independently of sequence length.
    """
    import onnx
    from onnx import TensorProto as T
    from onnx import helper as h

    model = onnx.load(path)
    graph = model.graph
    if stage == "vocoder":
        # The decoder operates after the latent time axis has been expanded.
        mask = "frame_mask"
        graph.input.append(h.make_tensor_value_info(mask, T.FLOAT, ["batch_size", 1, "frame_length"]))
    elif stage == "text_encoder":
        mask = "text_mask"
    else:
        # The duration graph prepends a sentence token. The estimator tiles
        # its batch for guidance. Reuse those transformed masks directly.
        op, source = ("Concat", "text_mask") if stage == "duration_predictor" else ("Tile", "latent_mask")
        (mask,) = [n.output[0] for n in graph.node if n.op_type == op and source in n.input]

    graph.initializer.extend(
        [
            h.make_tensor("edge_axis", T.INT64, [1], [2]),
            h.make_tensor("edge_one", T.INT64, [1], [1]),
        ]
    )
    nodes = []
    count = 0
    for node in graph.node:
        if node.op_type == "Pad" and any(a.name == "mode" and a.s == b"edge" for a in node.attribute):
            if not count:
                nodes.extend(
                    [
                        h.make_node("Cast", [mask], ["edge_valid"], to=T.BOOL),
                        h.make_node("ReduceSum", [mask, "edge_axis"], ["edge_count"], keepdims=1),
                        h.make_node("Cast", ["edge_count"], ["edge_length"], to=T.INT64),
                        h.make_node("Sub", ["edge_length", "edge_one"], ["edge_index"]),
                    ]
                )
            x = node.input[0]
            name = f"edge_{count}"
            nodes.extend(
                [
                    h.make_node("Shape", [x], [name + "_channels"], start=1, end=2),
                    h.make_node(
                        "Concat",
                        ["edge_one", name + "_channels", "edge_one"],
                        [name + "_shape"],
                        axis=0,
                    ),
                    h.make_node("Expand", ["edge_index", name + "_shape"], [name + "_indices"]),
                    h.make_node(
                        "GatherElements",
                        [x, name + "_indices"],
                        [name + "_last"],
                        axis=2,
                    ),
                    h.make_node("Where", ["edge_valid", x, name + "_last"], [name + "_filled"]),
                ]
            )
            node.input[0] = name + "_filled"
            count += 1
        nodes.append(node)
    expected = {
        "duration_predictor": 6,
        "text_encoder": 6,
        "vector_estimator": 28,
        "vocoder": 12,
    }
    if count != expected[stage]:
        raise ValueError(f"Unexpected Supertonic 3 {stage} graph: {count} edge padding operations")
    del graph.node[:]
    graph.node.extend(nodes)
    return model.SerializeToString()


def _encode_text(processor, texts, languages):
    """The tokenizer accepts one language. Combine its outputs before any network runs."""
    import numpy as np

    groups = {}
    for i, lang in enumerate(languages):
        groups.setdefault(lang, []).append(i)
    encoded = [(rows, *processor([texts[i] for i in rows], lang)) for lang, rows in groups.items()]
    width = max(ids.shape[1] for _, ids, _ in encoded)
    tokens = np.zeros((len(texts), width), dtype=np.int64)
    mask = np.zeros((len(texts), 1, width), dtype=np.float32)
    for rows, ids, valid in encoded:
        tokens[rows, : ids.shape[1]] = ids
        mask[rows, :, : ids.shape[1]] = valid
    return tokens, mask


def _chunk_text(text: str, max_chars: int = MAX_CHUNK_CHARS) -> list[str]:
    """Split long text on sentence boundaries so every chunk fits Supertonic's sequence budget."""
    stripped = text.strip()
    if len(stripped) <= max_chars:
        return [stripped]
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", stripped) if s.strip()]
    chunks: list[str] = []
    current = ""
    for sentence in sentences:
        if len(sentence) > max_chars:
            if current:
                chunks.append(current)
                current = ""
            words = (
                word[i : i + max_chars] for word in sentence.split() for i in range(0, len(word), max_chars)
            )
            for word in words:
                candidate = f"{current} {word}".strip() if current else word
                if len(candidate) > max_chars and current:
                    chunks.append(current)
                    current = word
                else:
                    current = candidate
        else:
            candidate = f"{current} {sentence}".strip() if current else sentence
            if len(candidate) > max_chars and current:
                chunks.append(current)
                current = sentence
            else:
                current = candidate
    if current:
        chunks.append(current)
    return chunks or [stripped]


class Supertonic:
    """Stateful Supertonic 3 ONNX op with true batched ONNX inference and per-row PCG64 noise."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        total_steps: int = 8,
        speed: float = 1.05,
        default_voice: str = DEFAULT_VOICE,
        intra_op_threads: int = 0,
        inter_op_threads: int = 1,
    ) -> None:
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        if total_steps < 1 or not speed > 0:
            raise ValueError("Supertonic needs positive speed and step count")
        self.total_steps = total_steps
        self.speed = speed
        self.default_voice = default_voice
        self.intra_op_threads = intra_op_threads
        self.inter_op_threads = inter_op_threads
        self._model = None
        self._styles: dict[str, object] = {}

    def _build_session(self, stage: str, providers: list[str]):
        import onnxruntime

        onnx_path = self.model_dir / "onnx" / f"{stage}.onnx"
        if stage == "vector_estimator" and self.checkpoint is not None:
            onnx_path = self.checkpoint
        if not onnx_path.is_file():
            raise FileNotFoundError(f"Supertonic ONNX model not found: {onnx_path}")
        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = self.intra_op_threads
        options.inter_op_num_threads = self.inter_op_threads
        return onnxruntime.InferenceSession(
            _masked_graph(onnx_path, stage), sess_options=options, providers=providers
        )

    def _load(self) -> None:
        import onnxruntime
        from supertonic.core import Supertonic as Core
        from supertonic.loader import load_configs, load_text_processor

        available = onnxruntime.get_available_providers()
        use_cuda = "CUDAExecutionProvider" in available
        providers = (
            ["CUDAExecutionProvider", "CPUExecutionProvider"] if use_cuda else ["CPUExecutionProvider"]
        )
        if use_cuda and hasattr(onnxruntime, "preload_dlls"):
            onnxruntime.preload_dlls(cuda=True, cudnn=True)

        self._model = Core(
            load_configs(self.model_dir),
            load_text_processor(self.model_dir),
            self._build_session("duration_predictor", providers),
            self._build_session("text_encoder", providers),
            self._build_session("vector_estimator", providers),
            self._build_session("vocoder", providers),
        )

    def _voice_style(self, voice_name: str):
        if voice_name not in self._styles:
            from supertonic.loader import load_voice_style_from_name

            if Path(voice_name).name != voice_name:
                raise ValueError("Expected a Supertonic voice name")
            self._styles[voice_name] = load_voice_style_from_name(self.model_dir, voice_name)
        return self._styles[voice_name]

    def _sample_batch_noise(self, duration, seeds: list[int]):
        """Compute `(noisy_latent, latent_mask)` directly with per-row PCG64 slices (zero global RNG)."""
        import numpy as np

        tts_core = self._model
        sample_rate = int(tts_core.sample_rate)
        chunk_size = int(tts_core.base_chunk_size) * int(tts_core.chunk_compress_factor)
        latent_dim = int(tts_core.ldim) * int(tts_core.chunk_compress_factor)

        wav_lengths = np.maximum(1, (duration * sample_rate).astype(np.int64))
        latent_lengths = (wav_lengths + chunk_size - 1) // chunk_size
        max_latent_len = int(latent_lengths.max())
        batch_size = len(seeds)

        latent_mask = (np.arange(max_latent_len, dtype=np.int64)[None, :] < latent_lengths[:, None]).astype(
            np.float32
        )[:, None, :]

        noisy_latent = np.zeros((batch_size, latent_dim, max_latent_len), dtype=np.float32)
        for i, row_seed in enumerate(seeds):
            row_len = int(latent_lengths[i])
            rng = np.random.Generator(np.random.PCG64(int(row_seed)))
            noisy_latent[i, :, :row_len] = rng.standard_normal((latent_dim, row_len), dtype=np.float32)
        return noisy_latent, latent_mask, wav_lengths

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Input batch columns must have equal length")
        if not text:
            return []

        import numpy as np

        if self._model is None:
            self._load()

        tts_core = self._model
        sample_rate = int(self._model.sample_rate)

        # Chunk long texts first, batch ALL chunks across all rows, then concatenate per row.
        chunk_items: list[tuple[int, str, str, object, int]] = []
        for row_idx, (row_text, row_lang, row_voice, row_seed) in enumerate(
            zip(text, language, voice_id, seed, strict=True)
        ):
            normalized = row_text.replace("„", '"')
            lang_code = row_lang.lower().split("-", 1)[0]
            style = self._voice_style(row_voice or self.default_voice)
            chunks = _chunk_text(normalized)
            for chunk_idx, chunk in enumerate(chunks):
                if chunk_idx == 0:
                    chunk_seed = int(row_seed)
                else:
                    digest = hashlib.sha256(f"{int(row_seed)}:{chunk_idx}".encode()).digest()
                    chunk_seed = int.from_bytes(digest[:8], "little")
                chunk_items.append((row_idx, chunk, lang_code, style, chunk_seed))

        chunk_audio: dict[int, object] = {}
        for order in packs([len(chunk[1]) for chunk in chunk_items], max_rows=32, budget=4096):
            batch_size = len(order)
            ordered_texts = [chunk_items[i][1] for i in order]
            ordered_seeds = [chunk_items[i][4] for i in order]
            style_ttl = np.concatenate([chunk_items[i][3].ttl for i in order], axis=0)
            style_dp = np.concatenate([chunk_items[i][3].dp for i in order], axis=0)

            text_ids, text_mask = _encode_text(
                tts_core.text_processor,
                ordered_texts,
                [chunk_items[i][2] for i in order],
            )
            (dur_onnx,) = tts_core.dp_ort.run(
                None,
                {"text_ids": text_ids, "style_dp": style_dp, "text_mask": text_mask},
            )
            duration = np.asarray(dur_onnx, dtype=np.float32).reshape(-1) / self.speed

            (text_emb,) = tts_core.text_enc_ort.run(
                None,
                {"text_ids": text_ids, "style_ttl": style_ttl, "text_mask": text_mask},
            )

            xt, latent_mask, wav_lengths = self._sample_batch_noise(duration, ordered_seeds)
            total_step_arr = np.full((batch_size,), float(self.total_steps), dtype=np.float32)
            for step in range(self.total_steps):
                current_step_arr = np.full((batch_size,), float(step), dtype=np.float32)
                (xt,) = tts_core.vector_est_ort.run(
                    None,
                    {
                        "noisy_latent": xt,
                        "text_emb": text_emb,
                        "style_ttl": style_ttl,
                        "text_mask": text_mask,
                        "latent_mask": latent_mask,
                        "current_step": current_step_arr,
                        "total_step": total_step_arr,
                    },
                )

            frame_mask = np.repeat(latent_mask, tts_core.chunk_compress_factor, axis=2)
            (wav_batch,) = tts_core.vocoder_ort.run(None, {"latent": xt, "frame_mask": frame_mask})
            wav_batch = np.asarray(wav_batch, dtype=np.float32).reshape(batch_size, -1)

            for b, orig_idx in enumerate(order):
                chunk_audio[orig_idx] = wav_batch[b, : int(wav_lengths[b])]

        row_chunks: list[list[object]] = [[] for _ in text]
        for orig_idx, item in enumerate(chunk_items):
            row_chunks[item[0]].append(chunk_audio[orig_idx])

        return [
            encode_wav_bytes(
                np.concatenate(chunks) if chunks else np.empty(0, dtype=np.float32),
                sample_rate,
            )
            for chunks in row_chunks
        ]


class SupertonicSynthesis(Synthesis):
    def __init__(self):
        super().__init__(lambda path: Supertonic(path, intra_op_threads=2))

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
            voice_id=voice_id,
            seed=seed,
        )
