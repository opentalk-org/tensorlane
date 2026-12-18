"""KittenTTS Nano 0.1: KittenML's 15M-parameter ONNX model, English only, Apache 2.0.

Speaks eight fixed voices (`expr-voice-2-m` ... `expr-voice-5-f`) without cloning.
Loads weights and voices directly from `model_dir` (and optional `checkpoint`) in a
single bounded-thread ONNX Runtime session and batches eSpeak phonemization across the
entire batch.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from ....audio.wav import encode_wav_bytes

WEIGHTS = "kitten_tts_nano_v0_1.onnx"
SAMPLE_RATE = 24000
MAX_TOKENS = 512
DEFAULT_VOICE = "expr-voice-2-m"

_TOKEN_RE = re.compile(r"\w+|[^\w\s]")


def _build_symbol_table() -> dict[str, int]:
    symbols = (
        "$",
        *';:,.!?¡¿—…"«»"" ',
        *"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz",
        *"ɑɐɒæɓʙβɔɕçɗɖðʤəɘɚɛɜɝɞɟʄɡɠɢʛɦɧħɥʜɨɪʝɭɬɫɮʟɱɯɰŋɳɲɴøɵɸθœɶʘɹɺɾɻʀʁɽʂʃʈʧʉʊʋⱱʌɣɤʍχʎʏʑʐʒʔʡʕʢǀǁǂǃˈˌːˑʼʴʰʱʲʷˠˤ˞↓↑→↗↘'̩'ᵻ",
    )
    return {ch: idx for idx, ch in enumerate(symbols)}


class KittenOnnxRunner:
    """Shared ONNX Runtime runner for KittenTTS Nano 0.1 and 0.8 (zero double-load)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None,
        default_weights: str,
        *,
        intra_op_threads: int = 0,
        inter_op_threads: int = 1,
        with_preprocessor: bool = False,
    ) -> None:
        import numpy as np
        import onnxruntime
        import phonemizer

        config_path = model_dir / "config.json"
        if not config_path.is_file():
            raise FileNotFoundError(f"KittenTTS config not found at {config_path}")
        config = json.loads(config_path.read_text(encoding="utf-8"))

        weights_path = checkpoint if checkpoint is not None else model_dir / default_weights
        if not weights_path.is_file():
            raise FileNotFoundError(f"KittenTTS ONNX weights not found at {weights_path}")

        voices_path = model_dir / config["voices"]
        if not voices_path.is_file():
            raise FileNotFoundError(f"KittenTTS voices file not found at {voices_path}")

        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = intra_op_threads
        options.inter_op_num_threads = inter_op_threads
        available = onnxruntime.get_available_providers()
        if "CUDAExecutionProvider" in available:
            if hasattr(onnxruntime, "preload_dlls"):
                onnxruntime.preload_dlls(cuda=True, cudnn=True)
            providers = ["CUDAExecutionProvider", "CPUExecutionProvider"]
        else:
            providers = ["CPUExecutionProvider"]
        self.session = onnxruntime.InferenceSession(
            str(weights_path), sess_options=options, providers=providers
        )

        # Verified on exported KittenTTS ONNX graphs: outputs contain only a single unmasked
        # waveform tensor (no y_lengths) and inputs lack input_lengths/attention_mask, so
        # distinct utterances cannot be batched without corrupting shorter rows.

        with np.load(voices_path) as data:
            self.voices: dict[str, np.ndarray] = {
                k: np.asarray(data[k], dtype=np.float32) for k in data.files
            }

        self.speed_priors: dict[str, float] = {
            str(k): float(v) for k, v in config.get("speed_priors", {}).items()
        }
        self.voice_aliases: dict[str, str] = {
            str(k): str(v) for k, v in config.get("voice_aliases", {}).items()
        }
        self.symbol_table = _build_symbol_table()
        self.phonemizer = phonemizer.backend.EspeakBackend(
            language="en-us", preserve_punctuation=True, with_stress=True
        )
        self.preprocessor = None
        if with_preprocessor:
            from kittentts.preprocess import TextPreprocessor

            self.preprocessor = TextPreprocessor(remove_punctuation=False)

    def resolve_voice(self, voice: str) -> str:
        resolved = self.voice_aliases.get(voice, voice)
        if resolved not in self.voices:
            raise ValueError(f"Voice {voice!r} not available. Choose from: {sorted(self.voices)}")
        return resolved

    def phonemize_batch(self, texts: list[str], *, append_sep: bool) -> list[list[int]]:
        """Batch-phonemize all text chunks in a single eSpeak backend call."""
        phonemes_list = self.phonemizer.phonemize(texts)
        table = self.symbol_table
        encoded: list[list[int]] = []
        for raw in phonemes_list:
            spaced = " ".join(_TOKEN_RE.findall(raw))
            ids = [table[ch] for ch in spaced if ch in table]
            if append_sep:
                encoded.append([0, *ids, 10, 0])
            else:
                encoded.append([0, *ids, 0])
        return encoded

    def style_vector(self, voice: str, text_len: int, *, indexed_by_len: bool):
        bank = self.voices[voice]
        if indexed_by_len and bank.ndim == 2 and bank.shape[0] > 1:
            ref_id = min(text_len, bank.shape[0] - 1)
            return bank[ref_id : ref_id + 1]
        return bank if bank.ndim == 2 else bank[None, :]

    def run_chunks(
        self,
        token_seqs: list[list[int]],
        styles: list[object],
        speeds: list[float],
        *,
        trim_start: int,
        trim_end: int,
    ) -> list[object]:
        """Require a dynamic export with output lengths on multi-item calls.

        The original export has neither an attention mask nor an audio length
        output. An input length bucket alone cannot recover generated lengths.
        """
        import numpy as np

        from ..inference import exact_groups

        if len(token_seqs) != len(styles) or len(styles) != len(speeds):
            raise ValueError("Token, style and speed counts must agree")
        names = {param.name for param in self.session.get_inputs()}
        outputs = [param.name for param in self.session.get_outputs()]
        length_name = next(
            (name for name in ("audio_lengths", "sample_lengths") if name in outputs),
            None,
        )
        if len(token_seqs) > 1 and length_name is None:
            raise NotImplementedError("Batched KittenTTS requires an ONNX export with audio_lengths")
        results = [None] * len(token_seqs)
        # Exports without input_lengths can only pack equal-length phonemes.
        keyed = [
            (speed, None if "input_lengths" in names else len(tokens))
            for speed, tokens in zip(speeds, token_seqs, strict=True)
        ]
        for rows in exact_groups(keyed):
            lengths = np.asarray([len(token_seqs[i]) for i in rows], dtype=np.int64)
            ids = np.zeros((len(rows), int(lengths.max())), dtype=np.int64)
            for pos, index in enumerate(rows):
                ids[pos, : lengths[pos]] = token_seqs[index]
            inputs = {
                "input_ids": ids,
                "style": np.stack([np.asarray(styles[i], dtype=np.float32).reshape(-1) for i in rows]),
                "speed": np.asarray([speeds[rows[0]]], dtype=np.float32),
            }
            if "input_lengths" in names:
                inputs["input_lengths"] = lengths
            if len(rows) == 1 and len(outputs) == 1:
                (raw,) = self.session.run(None, inputs)
                samples = np.asarray(raw, dtype=np.float32).reshape(1, -1)
                counts = [samples.shape[1]]
            else:
                audio_name = next(name for name in outputs if name != length_name)
                samples, counts = self.session.run([audio_name, length_name], inputs)
                if samples.shape[0] != len(rows):
                    raise RuntimeError("KittenTTS returned the wrong batch size")
                samples = samples.reshape(len(rows), -1)
            for pos, (index, count) in enumerate(zip(rows, counts, strict=True)):
                if not trim_start + trim_end < int(count) <= samples.shape[1]:
                    raise RuntimeError("Invalid KittenTTS output length")
                results[index] = samples[pos, trim_start : int(count) - trim_end]
        return results


class KittenTTS:
    """Stateful KittenTTS Nano 0.1 op: caches ONNX session on `self`, zero downloads."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        speed: float = 1.0,
        default_voice: str = DEFAULT_VOICE,
        intra_op_threads: int = 0,
        inter_op_threads: int = 1,
    ) -> None:
        if speed <= 0:
            raise ValueError(f"KittenTTS speed must be positive, got {speed!r}")
        if intra_op_threads < 0 or inter_op_threads < 1:
            raise ValueError("KittenTTS ONNX thread counts must be intra>=0, inter>=1")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.speed = float(speed)
        self.default_voice = default_voice
        self.intra_op_threads = int(intra_op_threads)
        self.inter_op_threads = int(inter_op_threads)
        self._runner: KittenOnnxRunner | None = None

    def _load(self) -> None:
        self._runner = KittenOnnxRunner(
            self.model_dir,
            self.checkpoint,
            WEIGHTS,
            intra_op_threads=self.intra_op_threads,
            inter_op_threads=self.inter_op_threads,
            with_preprocessor=False,
        )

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
            raise ValueError("All batched inputs to KittenTTS must have the same length")
        if self._runner is None:
            self._load()
        assert self._runner is not None

        # KittenTTS ONNX graph is deterministic (no stochastic sampling ops).
        _ = seed
        resolved_voices: list[str] = []
        for row_lang, row_voice in zip(language, voice_id, strict=True):
            if row_lang.lower().split("-", 1)[0] != "en":
                raise ValueError(f"KittenTTS Nano 0.1 only supports English, not {row_lang!r}")
            resolved_voices.append(self._runner.resolve_voice(row_voice or self.default_voice))

        token_seqs = self._runner.phonemize_batch(text, append_sep=False)
        for seq in token_seqs:
            if len(seq) > MAX_TOKENS:
                raise ValueError(f"KittenTTS Nano 0.1 input exceeds {MAX_TOKENS} tokens ({len(seq)})")

        styles = [
            self._runner.style_vector(voice, len(row_text), indexed_by_len=False)
            for voice, row_text in zip(resolved_voices, text, strict=True)
        ]
        speeds = [self.speed * self._runner.speed_priors.get(voice, 1.0) for voice in resolved_voices]
        wavs = self._runner.run_chunks(token_seqs, styles, speeds, trim_start=5000, trim_end=10000)
        return [encode_wav_bytes(wav, SAMPLE_RATE) for wav in wavs]
